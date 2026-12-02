"""Evaluate the two detectors on the test days (`split.test_start` on): their alert rate on the unmodified traffic,
and their detection rate on anomalies injected into copies of it (`models/inject.py`). The detectors run unchanged:
the batch gap rule (`find_gaps`, with the same feed-outage guard and shutdown-spot labels) and the off-route rule
(`flag_offroute`, against the lanes learned from the training days). Like the lanes, the shutdown spots used here
are learned from the training days only (`training_spots`); the served spots file, learned from every day for the
live feed, is not used. An isolation forest per detector, fitted on
training days and given the rule's alert budget, is scored on the same injections (`models/isoforest.py`).
Results go to data/eval/ only.
"""

import json

import numpy as np
import pandas as pd
import pyarrow.dataset as ds
from pyspark.sql import functions as F

from models.gaps import (
    REPORT_COLUMNS, coverage_ends, feed_down_minutes, find_gaps, label_known_spots, shutdown_spots,
)
from models.inject import (
    delete_stretches, detection_table, gap_detections, pick_gap_anchors, pick_route_stretches, shift_sideways,
)
from models.isoforest import (
    GAP_FEATURES, ROUTE_FEATURES, anomaly_score, budget_threshold, fit_forest, gap_points, route_points,
)
from models.offroute import checked_reports, episodes, flag_offroute
from pipeline.config import load_config
from pipeline.spark import get_spark


def to_pandas_ts(df) -> pd.DataFrame:
    """A Spark frame with an `epoch` column (seconds) as pandas with `ts` (naive UTC; no time zone conversion)."""
    out = df.toPandas()
    out["ts"] = pd.to_datetime(out.pop("epoch"), unit="s")
    return out


def training_days(cfg: dict, rng: np.random.Generator) -> list[str]:
    """`isolation_forest.train_days` cleaned days before the test start, chosen at random (seeded)."""
    days = sorted(p.name.removeprefix("date=") for p in cfg["paths"]["clean"].glob("date=*"))
    before = [d for d in days if d < str(cfg["split"]["test_start"])]
    n = min(cfg["evaluation"]["isolation_forest"]["train_days"], len(before))
    return sorted(rng.choice(before, size=n, replace=False).tolist())


def training_spots(cfg: dict) -> pd.DataFrame:
    """Shutdown spots (`models.gaps.shutdown_spots`) learned only from the gaps in `paths.gaps` (`make gaps`) that
    started and ended before `split.test_start`: the last training block can run straight into the first test
    block, and a gap resumed on a test day would carry that day into the spots."""
    test_start = pd.Timestamp(cfg["split"]["test_start"])
    gaps = ds.dataset(cfg["paths"]["gaps"], format="parquet", partitioning="hive").to_table(
        filter=ds.field("date") < str(cfg["split"]["test_start"]),
        columns=["mmsi", "lat", "lon", "gap_s", "moved_km", "resumed_ts"],
    ).to_pandas()
    return shutdown_spots(gaps[gaps["resumed_ts"] < test_start], cfg["signal_gap"])


def evaluate_gaps(cfg: dict, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    g, e = cfg["signal_gap"], cfg["evaluation"]
    f = e["isolation_forest"]
    test_start = cfg["split"]["test_start"]
    data = ds.dataset(cfg["paths"]["clean"], format="parquet", partitioning="hive")
    reports = data.to_table(filter=ds.field("date") >= str(test_start), columns=REPORT_COLUMNS).to_pandas()
    days = sorted(set(reports["ts"].dt.date))
    ends = coverage_ends(days)
    down = feed_down_minutes(reports.groupby(reports["ts"].dt.floor("min")).size(), days, g["outage_fraction"])
    spots = training_spots(cfg)
    print(f"signal gaps: {len(reports):,} reports on {len(days)} test days; {len(spots)} shutdown spots learned from "
          f"the training days' gaps")

    # Alerts on the unmodified traffic: no ground truth, so some are real silences; an upper bound on false alerts.
    natural = label_known_spots(
        pd.concat([find_gaps(v, cfg, ends, down) for _, v in reports.groupby("mmsi")], ignore_index=True), spots, g)
    class_a = reports[reports["status"].notna()]
    vessel_days = len(class_a.assign(day=class_a["ts"].dt.date)[["mmsi", "day"]].drop_duplicates())
    shown = int((~natural["known_spot"]).sum())
    alerts = {"vessel_days": vessel_days, "gaps": len(natural), "gaps_outside_spots": shown,
              "per_100_vessel_days": 100 * shown / vessel_days, "per_day": shown / len(days)}
    print(f"  unmodified: {len(natural):,} gaps, {shown:,} outside shutdown spots over {vessel_days:,} Class A "
          f"vessel-days ({alerts['per_100_vessel_days']:.1f} per 100 vessel-days, {alerts['per_day']:.1f} a day)")

    # The isolation forest: fitted on training days, flagging as many unmodified test reports as the rule's gaps.
    # Its own generator, so the injections below are the same as without the forest.
    days = training_days(cfg, np.random.default_rng(e["seed"] + 1))
    train = data.to_table(filter=ds.field("date").isin(days), columns=REPORT_COLUMNS).to_pandas()
    forest = fit_forest(gap_points(train, g["median_intervals"]), GAP_FEATURES, f["max_rows"], e["seed"])
    threshold = budget_threshold(anomaly_score(forest, gap_points(reports, g["median_intervals"]), GAP_FEATURES),
                                 len(natural))
    alerts["forest_budget"] = len(natural)
    print(f"  isolation forest: fitted on {train['ts'].dt.date.nunique()} training days, flags as many unmodified "
          f"reports as the rule's {len(natural):,} gaps")

    results = []
    for minutes in e["gap_minutes"]:
        anchors = pick_gap_anchors(reports, minutes, e["injections"], ends, e["normal_interval_seconds"], rng,
                                   g["moving_knots"], g["regular_window_seconds"])
        modified = delete_stretches(reports, anchors, minutes)
        found = gap_detections(modified, anchors, cfg, ends, down, spots)
        points = gap_points(modified[modified["mmsi"].isin(anchors["mmsi"])], g["median_intervals"])
        points = points.assign(forest_detected=anomaly_score(forest, points, GAP_FEATURES) >= threshold)
        found = found.merge(points.rename(columns={"ts": "anchor_ts"})[["mmsi", "anchor_ts", "forest_detected"]],
                            on=["mmsi", "anchor_ts"], how="left").fillna({"forest_detected": False})
        results.append(found.assign(minutes=minutes))
        print(f"  {minutes:>4} min silences: rule {found['detected'].sum()}, forest {found['forest_detected'].sum()} "
              f"of {len(found)} detected")
    return pd.concat(results, ignore_index=True), alerts


def evaluate_offroute(cfg: dict, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    e, o = cfg["evaluation"], cfg["offroute"]
    spark = get_spark(cfg, "vessel-watch-eval")
    test = spark.read.parquet(str(cfg["paths"]["clean"])).where(F.col("date") >= F.lit(cfg["split"]["test_start"]))
    lanes = spark.read.parquet(str(cfg["paths"]["ship_lanes"])).cache()
    epoch = F.unix_timestamp("ts").alias("epoch")
    checked = to_pandas_ts(checked_reports(test, cfg).select("mmsi", "name", "vessel_type", "sog", "cog", "lat", "lon", epoch))
    flagged = to_pandas_ts(flag_offroute(test, lanes, cfg).select("mmsi", "name", "vessel_type", "lat", "lon", "lane_ships", epoch))
    checked["flagged"] = pd.MultiIndex.from_frame(checked[["mmsi", "ts"]]).isin(pd.MultiIndex.from_frame(flagged[["mmsi", "ts"]]))
    days = checked["ts"].dt.date.nunique()
    ship_days = len(checked.assign(day=checked["ts"].dt.date)[["mmsi", "day"]].drop_duplicates())
    natural = episodes(flagged, o["episode_gap_minutes"])
    alerts = {"ship_days": ship_days, "checked_reports": len(checked), "flagged_reports": len(flagged),
              "alerts": len(natural), "per_100_ship_days": 100 * len(natural) / ship_days, "per_day": len(natural) / days}
    print(f"off-route: {len(checked):,} checked reports on {days} test days")
    print(f"  unmodified: {len(natural)} alerts over {ship_days:,} ship-days ({alerts['per_100_ship_days']:.1f} per "
          f"100 ship-days, {alerts['per_day']:.1f} a day)")

    # The isolation forest: fitted on training days' checked reports, flagging as many unmodified test reports
    # as the rule did.
    f = e["isolation_forest"]
    train = spark.read.parquet(str(cfg["paths"]["clean"])).where(F.col("date") < F.lit(cfg["split"]["test_start"]))
    train_points = route_points(checked_reports(train, cfg).select("lat", "lon", "cog", "sog").toPandas())
    forest = fit_forest(train_points, ROUTE_FEATURES, f["max_rows"], e["seed"])
    threshold = budget_threshold(anomaly_score(forest, route_points(checked), ROUTE_FEATURES), len(flagged))
    alerts["forest_budget"] = len(flagged)
    print(f"  isolation forest: fitted on {len(train_points):,} training reports, flags as many unmodified "
          f"reports as the rule's {len(flagged):,}")

    # The same stretches for every distance, shifted to the same side, so the distances compare like for like.
    stretches = pick_route_stretches(checked, e["route_minutes"], e["route_min_reports"], e["injections"], rng)
    side_seed = int(rng.integers(2**32))
    results = []
    for meters in e["shift_meters"]:
        shifted = shift_sideways(stretches, meters, np.random.default_rng(side_seed))
        rows = spark.createDataFrame(shifted[["stretch", "mmsi", "vessel_type", "sog", "lat", "lon"]])
        hit = {r.stretch for r in flag_offroute(rows, lanes, cfg).select("stretch").distinct().collect()}
        found = (stretches.groupby("stretch").agg(mmsi=("mmsi", "first"), date=("date", "first"), reports=("ts", "size"))
                 .reset_index().assign(meters=meters))
        found["detected"] = found["stretch"].isin(hit)
        caught = shifted.assign(score=anomaly_score(forest, route_points(shifted), ROUTE_FEATURES)).groupby("stretch")["score"].max()
        found["forest_detected"] = found["stretch"].map(caught >= threshold).fillna(False).astype(bool)
        results.append(found)
        print(f"  {meters:>5} m shifts: rule {found['detected'].sum()}, forest {found['forest_detected'].sum()} "
              f"of {len(found)} detected")
    spark.stop()
    return pd.concat(results, ignore_index=True), alerts


def main() -> None:
    cfg = load_config()
    e = cfg["evaluation"]
    rng = np.random.default_rng(e["seed"])
    out = cfg["paths"]["eval"]
    out.mkdir(parents=True, exist_ok=True)

    gaps, gap_alerts = evaluate_gaps(cfg, rng)
    routes, route_alerts = evaluate_offroute(cfg, rng)
    gap_rates = detection_table(gaps.assign(shown=gaps["detected"] & ~gaps["known_spot"]), "minutes", ["state"])
    shown_rates = detection_table(gaps.assign(detected=gaps["detected"] & ~gaps["known_spot"]), "minutes")
    route_rates = detection_table(routes, "meters")
    gap_forest = detection_table(gaps.assign(detected=gaps["forest_detected"]), "minutes", ["state"])
    route_forest = detection_table(routes.assign(detected=routes["forest_detected"]), "meters")
    print("\nsignal gaps detected, by silence length and state:\n" + gap_rates.round(3).to_string(index=False))
    print("\nsignal gaps detected outside shutdown spots (shown on the dashboard by default):\n"
          + shown_rates.round(3).to_string(index=False))
    print("\noff-route stretches detected, by sideways shift:\n" + route_rates.round(3).to_string(index=False))
    print("\nisolation forest, signal gaps:\n" + gap_forest.round(3).to_string(index=False))
    print("\nisolation forest, off-route:\n" + route_forest.round(3).to_string(index=False))

    gaps.to_parquet(out / "gap_injections.parquet", index=False)
    routes.to_parquet(out / "route_injections.parquet", index=False)
    summary = {
        "test_start": str(cfg["split"]["test_start"]), "settings": e,
        "gap": {"unmodified": gap_alerts, "detection": gap_rates.to_dict("records"),
                "detection_outside_spots": shown_rates.to_dict("records"),
                "forest_detection": gap_forest.to_dict("records")},
        "offroute": {"unmodified": route_alerts, "detection": route_rates.to_dict("records"),
                     "forest_detection": route_forest.to_dict("records")},
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"\nwrote {out}/gap_injections.parquet, route_injections.parquet, summary.json")


if __name__ == "__main__":
    main()
