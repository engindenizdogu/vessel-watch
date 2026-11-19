"""Evaluate the two detectors on the test days (`split.test_start` on): their alert rate on the unmodified traffic,
and their detection rate on anomalies injected into copies of it (`models/inject.py`). The detectors run unchanged:
the batch gap rule (`find_gaps`, with the same feed-outage guard and shutdown-spot labels) and the off-route rule
(`flag_offroute`, against the lanes learned from the training days). Results go to data/eval/ only.
"""

import json

import numpy as np
import pandas as pd
import pyarrow.dataset as ds
from pyspark.sql import functions as F

from models.gaps import REPORT_COLUMNS, coverage_ends, feed_down_minutes, find_gaps, label_known_spots
from models.inject import (
    delete_stretches, detection_table, gap_detections, pick_gap_anchors, pick_route_stretches, shift_sideways,
)
from models.offroute import checked_reports, episodes, flag_offroute
from pipeline.config import load_config
from pipeline.spark import get_spark


def to_pandas_ts(df) -> pd.DataFrame:
    """A Spark frame with an `epoch` column (seconds) as pandas with `ts` (naive UTC; no time zone conversion)."""
    out = df.toPandas()
    out["ts"] = pd.to_datetime(out.pop("epoch"), unit="s")
    return out


def evaluate_gaps(cfg: dict, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    g, e = cfg["signal_gap"], cfg["evaluation"]
    test_start = cfg["split"]["test_start"]
    data = ds.dataset(cfg["paths"]["clean"], format="parquet", partitioning="hive")
    reports = data.to_table(filter=ds.field("date") >= str(test_start), columns=REPORT_COLUMNS).to_pandas()
    days = sorted(set(reports["ts"].dt.date))
    ends = coverage_ends(days)
    down = feed_down_minutes(reports.groupby(reports["ts"].dt.floor("min")).size(), days, g["outage_fraction"])
    spots = pd.read_parquet(cfg["paths"]["shutdown_spots"])
    print(f"signal gaps: {len(reports):,} reports on {len(days)} test days")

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

    results = []
    for minutes in e["gap_minutes"]:
        anchors = pick_gap_anchors(reports, minutes, e["injections"], ends, e["normal_interval_seconds"], rng,
                                   g["moving_knots"], g["regular_window_seconds"])
        found = gap_detections(delete_stretches(reports, anchors, minutes), anchors, cfg, ends, down, spots)
        results.append(found.assign(minutes=minutes))
        print(f"  {minutes:>4} min silences: {found['detected'].sum()} of {len(found)} detected")
    return pd.concat(results, ignore_index=True), alerts


def evaluate_offroute(cfg: dict, rng: np.random.Generator) -> tuple[pd.DataFrame, dict]:
    e, o = cfg["evaluation"], cfg["offroute"]
    spark = get_spark(cfg, "vessel-watch-eval")
    test = spark.read.parquet(str(cfg["paths"]["clean"])).where(F.col("date") >= F.lit(cfg["split"]["test_start"]))
    lanes = spark.read.parquet(str(cfg["paths"]["ship_lanes"])).cache()
    epoch = F.unix_timestamp("ts").alias("epoch")
    checked = to_pandas_ts(checked_reports(test, cfg).select("mmsi", "name", "vessel_type", "sog", "lat", "lon", epoch))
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
        results.append(found)
        print(f"  {meters:>5} m shifts: {found['detected'].sum()} of {len(found)} detected")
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
    print("\nsignal gaps detected, by silence length and state:\n" + gap_rates.round(3).to_string(index=False))
    print("\nsignal gaps detected outside shutdown spots (shown on the dashboard by default):\n"
          + shown_rates.round(3).to_string(index=False))
    print("\noff-route stretches detected, by sideways shift:\n" + route_rates.round(3).to_string(index=False))

    gaps.to_parquet(out / "gap_injections.parquet", index=False)
    routes.to_parquet(out / "route_injections.parquet", index=False)
    summary = {
        "test_start": str(cfg["split"]["test_start"]), "settings": e,
        "gap": {"unmodified": gap_alerts, "detection": gap_rates.to_dict("records"),
                "detection_outside_spots": shown_rates.to_dict("records")},
        "offroute": {"unmodified": route_alerts, "detection": route_rates.to_dict("records")},
    }
    (out / "summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(f"\nwrote {out}/gap_injections.parquet, route_injections.parquet, summary.json")


if __name__ == "__main__":
    main()
