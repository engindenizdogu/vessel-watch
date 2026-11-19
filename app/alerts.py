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
    alerts = episodes(reports, gap)
    ongoing = alerts["end"] >= pd.Timestamp(as_of) - pd.Timedelta(minutes=gap)
    return alerts.assign(ongoing=ongoing).sort_values("end", ascending=False).reset_index(drop=True)
