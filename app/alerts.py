"""Alert feed: signal gaps and off-route alerts from the streaming job's serving Parquet, for the Live page.

The rules stay in `models/`: gap events go through the same feed-outage guard and shutdown-spot labels as the
batch job (`confirmed_gaps`, `label_known_spots`), and off-route reports are grouped into alerts by `episodes`.
"""

from datetime import datetime
from typing import Any

import numpy as np
import pandas as pd

from models.gaps import confirmed_gaps, label_known_spots
from models.offroute import episodes


def gap_alerts(
    events: pd.DataFrame, minutes: pd.DataFrame, spots: pd.DataFrame, cfg: dict[str, Any], as_of: datetime,
) -> pd.DataFrame:
    """Confirmed gaps from the stream's `events` (gap_events rows) and reports per minute (`minutes`: minute,
    reports), labeled `known_spot`, with `open` (no report since, as of `as_of`) and `silent_s` (the gap's
    length so far, or in full once it ended). Newest alert first."""
    if events.empty:
        return pd.DataFrame()
    counts = minutes.set_index("minute")["reports"].sort_index() if not minutes.empty else pd.Series(dtype=float)
    gaps = confirmed_gaps(events, counts, cfg)
    if spots.empty:
        gaps = gaps.assign(known_spot=False)
    else:
        gaps = label_known_spots(gaps, spots, cfg["signal_gap"])
    is_open = gaps["resumed_ts"].isna() | (gaps["resumed_ts"] > as_of)
    silent = np.where(is_open, (pd.Timestamp(as_of) - gaps["last_ts"]).dt.total_seconds(), gaps["gap_s"])
    return gaps.assign(open=is_open, silent_s=silent).sort_values("alert_ts", ascending=False).reset_index(drop=True)


def offroute_alerts(reports: pd.DataFrame, cfg: dict[str, Any], as_of: datetime) -> pd.DataFrame:
    """Off-route alerts (`episodes`) from the stream's off-route reports, with `ongoing`: the ship's last
    flagged report is recent enough that its next one would still join this alert. Newest first."""
    if reports.empty:
        return pd.DataFrame()
    gap = cfg["offroute"]["episode_gap_minutes"]
    alerts = episodes(reports.drop_duplicates(["mmsi", "ts"]), gap)  # a retried micro-batch can repeat reports
    ongoing = alerts["end"] >= pd.Timestamp(as_of) - pd.Timedelta(minutes=gap)
    return alerts.assign(ongoing=ongoing).sort_values("end", ascending=False).reset_index(drop=True)


def duration(seconds: float) -> str:
    """A length of time as text: "45 min", "3 h 05 min", or "2 d 4 h"."""
    m = int(seconds // 60)
    if m < 60:
        return f"{m} min"
    if m < 24 * 60:
        return f"{m // 60} h {m % 60:02d} min"
    return f"{m // 1440} d {m % 1440 // 60} h"


def alert_rings(gaps: pd.DataFrame, offroute: pd.DataFrame) -> pd.DataFrame:
    """Map rings for the alerts still active: silent vessels at their last report, off-route ships at the
    middle of their off-route stretch."""
    rings = []
    g = gaps[gaps["open"]] if not gaps.empty else gaps
    if not g.empty:  # text columns of an empty frame are not strings, so skip it
        rings.append(pd.DataFrame({"lat": g["lat"], "lon": g["lon"], "mmsi": g["mmsi"], "tip": "Alert: silent for "
                                   + g["silent_s"].map(duration) + "\n" + g["name"].fillna("(no name)")
                                   + "\nMMSI " + g["mmsi"].astype(str) + "\nClick to see its last track"}))
    o = offroute[offroute["ongoing"]] if not offroute.empty else offroute
    if not o.empty:
        rings.append(pd.DataFrame({"lat": o["lat"], "lon": o["lon"], "mmsi": o["mmsi"], "tip": "Alert: off the usual "
                                   "lanes\n" + o["name"].fillna("(no name)") + "\nMMSI " + o["mmsi"].astype(str)
                                   + "\nClick to see its route"}))
    return pd.concat(rings, ignore_index=True) if rings else pd.DataFrame()
