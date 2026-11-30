"""Injected anomalies for evaluating the two detectors. Evaluation only: the modified reports live in memory for
the evaluation job and are never written to the clean history, the serving folders, or training data.

There is no ground truth for real anomalies, so known ones are made from normal test-day traffic:
- Signal gap: delete a stretch of a Class A vessel's reports where it was reporting normally, so it goes silent
  for that long and then reappears. Detected if the gap rule raises a gap at the last report kept.
- Off-route: shift a short stretch of a cargo ship's or tanker's track sideways (perpendicular to its course)
  where it was on the usual lanes. Detected if the off-route rule flags any shifted report.

Each injection is at a different vessel and day, chosen with a seeded random generator. The detectors themselves
are not reimplemented here: the evaluation job runs `models.gaps.find_gaps` and `models.offroute.flag_offroute`.
"""

from datetime import date, datetime
from typing import Any

import numpy as np
import pandas as pd

from models.gaps import KM_PER_DEG_LAT, find_gaps, is_moving, label_known_spots

GAP_PICK_COLUMNS = ["mmsi", "anchor_ts", "date", "state", "lat", "lon"]


def _one_per_vessel_day(candidates: pd.DataFrame, n: int, rng: np.random.Generator) -> pd.DataFrame:
    """Up to `n` candidates in random order, at most one per vessel and day."""
    shuffled = candidates.sample(frac=1, random_state=rng.integers(2**32)) if len(candidates) else candidates
    return shuffled.drop_duplicates(["mmsi", "date"]).head(n).reset_index(drop=True)


def pick_gap_anchors(
    reports: pd.DataFrame, minutes: float, n: int, coverage_end: dict[date, datetime], max_interval_s: float,
    rng: np.random.Generator, moving_knots: float, before_s: float,
) -> pd.DataFrame:
    """Up to `n` reports to silence a Class A vessel after, for `minutes` (GAP_PICK_COLUMNS). The vessel must have
    reports inside that stretch (so something is deleted) and one after it on the same run of days, and must have
    been reporting normally, with no interval longer than `max_interval_s`, from `before_s` seconds before the
    anchor (the gap rule's window for "reporting regularly") to the first report after the stretch. Random
    reports are tried until enough qualify."""
    a = reports[reports["status"].notna()].sort_values(["mmsi", "ts"], kind="stable").reset_index(drop=True)
    secs = a["ts"].to_numpy(dtype="datetime64[s]").astype(np.int64)
    first = np.r_[0, np.flatnonzero(np.diff(a["mmsi"].to_numpy())) + 1]
    ends = np.r_[first[1:], len(a)]  # each vessel's rows are [first, end)
    vessel_start, vessel_end = np.repeat(first, ends - first), np.repeat(ends, ends - first)
    span = minutes * 60
    picks = []
    for i in rng.permutation(len(a)):
        if len(picks) >= n * 3:  # enough to keep one per vessel-day after de-duplication
            break
        if secs[i] - secs[vessel_start[i]] < before_s:  # not seen long enough before the anchor
            continue
        j = np.searchsorted(secs[i:vessel_end[i]], secs[i] + span, side="right") + i  # first report after the stretch
        if j >= vessel_end[i] or j <= i + 1:
            continue
        k = np.searchsorted(secs[vessel_start[i]:i], secs[i] - before_s, side="right") + vessel_start[i] - 1
        if np.max(np.diff(secs[k:j + 1])) > max_interval_s:
            continue
        run_end = coverage_end[a.at[i, "ts"].date()]
        if a.at[j, "ts"] >= run_end:
            continue
        picks.append(i)
    chosen = a.loc[picks]
    out = pd.DataFrame({
        "mmsi": chosen["mmsi"].to_numpy(), "anchor_ts": chosen["ts"].to_numpy(), "date": chosen["ts"].dt.date.to_numpy(),
        "state": np.where(is_moving(chosen["sog"], moving_knots), "moving", "stopped"),
        "lat": chosen["lat"].to_numpy(), "lon": chosen["lon"].to_numpy(),
    })
    return _one_per_vessel_day(out, n, rng)[GAP_PICK_COLUMNS]


def delete_stretches(reports: pd.DataFrame, anchors: pd.DataFrame, minutes: float) -> pd.DataFrame:
    """`reports` without each anchored vessel's reports in (anchor, anchor + `minutes`]."""
    hit = reports[["mmsi", "ts"]].reset_index().merge(anchors[["mmsi", "anchor_ts"]], on="mmsi")
    inside = (hit["ts"] > hit["anchor_ts"]) & (hit["ts"] <= hit["anchor_ts"] + pd.Timedelta(minutes=minutes))
    return reports.drop(index=hit.loc[inside, "index"])


def gap_detections(
    modified: pd.DataFrame, anchors: pd.DataFrame, cfg: dict[str, Any], coverage_end: dict[date, datetime],
    down_minutes: pd.DatetimeIndex, spots: pd.DataFrame,
) -> pd.DataFrame:
    """`anchors` plus `detected` (the gap rule raised a gap at the anchor report, on the modified reports),
    `known_spot` (that gap starts at a shutdown spot, so the dashboard hides it by default), and `threshold_s`."""
    vessels = modified[modified["mmsi"].isin(anchors["mmsi"])]
    found = [find_gaps(v, cfg, coverage_end, down_minutes) for _, v in vessels.groupby("mmsi")]
    gaps = pd.concat(found, ignore_index=True) if found else pd.DataFrame(columns=["mmsi", "last_ts"])
    if not gaps.empty and not spots.empty:
        gaps = label_known_spots(gaps, spots, cfg["signal_gap"])
    elif not gaps.empty:
        gaps = gaps.assign(known_spot=False)
    hits = gaps.rename(columns={"last_ts": "anchor_ts"})[["mmsi", "anchor_ts", "known_spot", "threshold_s"]]
    out = anchors.merge(hits, on=["mmsi", "anchor_ts"], how="left")
    return out.assign(detected=out["threshold_s"].notna(), known_spot=out["known_spot"].eq(True))


def pick_route_stretches(
    checked: pd.DataFrame, minutes: float, min_reports: int, n: int, rng: np.random.Generator,
) -> pd.DataFrame:
    """Up to `n` stretches of a checked ship's reports (cargo or tanker under way; `checked` has a `flagged`
    column from the off-route rule on the unmodified data) lasting about `minutes` from a random report, with at
    least `min_reports` reports, all checked and none already off-route. Returns those reports with `stretch`
    (the stretch's number) and `date`."""
    c = checked.sort_values(["mmsi", "ts"], kind="stable").reset_index(drop=True)
    secs = c["ts"].to_numpy(dtype="datetime64[s]").astype(np.int64)
    mmsi = c["mmsi"].to_numpy()
    flagged = c["flagged"].to_numpy()
    span = minutes * 60
    stretches, seen = [], set()
    for i in rng.permutation(len(c)):
        if len(stretches) >= n:
            break
        key = (mmsi[i], c.at[i, "ts"].date())
        if key in seen:
            continue
        j = np.searchsorted(secs, secs[i] + span, side="right")
        rows = np.arange(i, j)
        rows = rows[mmsi[rows] == mmsi[i]]
        # Consecutive checked reports only: a gap of more than a few minutes means it stopped or left in between.
        if len(rows) < min_reports or flagged[rows].any() or np.max(np.diff(secs[rows]), initial=0) > span / 2:
            continue
        seen.add(key)
        stretches.append(c.loc[rows].assign(stretch=len(stretches), date=key[1]))
    return pd.concat(stretches, ignore_index=True) if stretches else c.head(0).assign(stretch=0, date=None)


def shift_sideways(stretches: pd.DataFrame, meters: float, rng: np.random.Generator) -> pd.DataFrame:
    """Each stretch moved `meters` perpendicular to its ship's course, to a random side per stretch (the course
    is the stretch's mean direction of travel, from its first to last report)."""
    first = stretches.groupby("stretch")[["lat", "lon"]].first()
    last = stretches.groupby("stretch")[["lat", "lon"]].last()
    north = (last["lat"] - first["lat"]) * KM_PER_DEG_LAT
    east = (last["lon"] - first["lon"]) * KM_PER_DEG_LAT * np.cos(np.radians(first["lat"]))
    course = np.arctan2(east, north)  # radians clockwise from north
    side = pd.Series(rng.choice([-1, 1], size=len(first)), index=first.index)
    across = (course + side * np.pi / 2).reindex(stretches["stretch"]).to_numpy()
    km, lat = meters / 1000, stretches["lat"].to_numpy(dtype=float)
    dlat = km * np.cos(across) / KM_PER_DEG_LAT
    dlon = km * np.sin(across) / (KM_PER_DEG_LAT * np.cos(np.radians(lat)))
    return stretches.assign(lat=lat + dlat, lon=stretches["lon"].to_numpy(dtype=float) + dlon)


def detection_table(results: pd.DataFrame, setting: str, by: list[str] | None = None) -> pd.DataFrame:
    """Detection rate per `setting` value (and `by` columns): injections, detected, and the rate."""
    keys = [setting, *(by or [])]
    return (results.groupby(keys).agg(injected=("detected", "size"), detected=("detected", "sum"))
            .assign(rate=lambda d: d["detected"] / d["injected"]).reset_index())
