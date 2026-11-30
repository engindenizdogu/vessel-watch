"""Port stays: how long ships stay inside the harbor, from an inbound crossing of the sea entrance gate to the
same vessel's next outbound one.

The history comes in blocks of consecutive days, so a ship still inside when its block ends has an unknown stay,
only a lower bound. Dropping those would make the stays look short, since long stays are the likeliest to run past
the end of a block. The share still in port after t hours is estimated with Kaplan-Meier instead, which counts
them as "stayed at least this long".
"""

from datetime import date, datetime

import numpy as np
import pandas as pd


def port_stays(crossings: pd.DataFrame, gate: str, ends: dict[date, datetime], min_hours: float) -> pd.DataFrame:
    """One row per inbound crossing of `gate` (crossings layout: mmsi, name, vessel_type, gate, direction, ts),
    paired with the vessel's next crossing of that gate. If that one is outbound and comes before the end of the
    run of consecutive days with data (`ends`, from `models.gaps.coverage_ends`), the ship left; if there is none
    before then, the stay is cut off at the end of the data. An inbound crossing followed by another inbound one
    (the outbound crossing was missed) and completed stays under `min_hours` (a ship turning at the line) are
    dropped. Columns: mmsi, name, vessel_type, in_ts, out_ts (NaT if cut off), hours (the stay, or the time seen
    inside until the data ended), left (True for a completed stay)."""
    c = crossings[crossings["gate"] == gate].sort_values(["mmsi", "ts"])
    following = c.groupby("mmsi")[["direction", "ts"]].shift(-1)
    data_end = pd.to_datetime(c["ts"].dt.date.map(ends))
    seen = following["ts"] < data_end  # the vessel crossed again before the data ended
    left = seen & (following["direction"] == "out")
    out_ts = following["ts"].where(left)
    stays = pd.DataFrame({
        "mmsi": c["mmsi"], "name": c["name"], "vessel_type": c["vessel_type"], "in_ts": c["ts"], "out_ts": out_ts,
        "hours": (out_ts.fillna(data_end) - c["ts"]).dt.total_seconds() / 3600, "left": left,
    })[(c["direction"] == "in") & (left | ~seen)]
    return stays[~(stays["left"] & (stays["hours"] < min_hours))].reset_index(drop=True)


def still_in_port(hours: pd.Series, left: pd.Series, grid: np.ndarray) -> pd.Series:
    """Kaplan-Meier estimate of the share of ships still in port at each of `grid`'s hours after arriving, from
    completed stays (`left` True) and stays cut off when the data ended (`left` False: in port at least `hours`)."""
    hours, left = hours.to_numpy(dtype=float), left.to_numpy(dtype=bool)
    times, departures = np.unique(hours[left], return_counts=True)
    at_risk = len(hours) - np.searchsorted(np.sort(hours), times, side="left")  # still inside just before each time
    # The curve steps down at each departure time; before the first one, every ship is still in port.
    share = np.concatenate([[1.0], np.cumprod(1 - departures / at_risk)])
    return pd.Series(share[np.searchsorted(times, grid, side="right")], index=grid)


def hours_until_left(curve: pd.Series, share_left: float) -> float:
    """Hours after arriving by which `share_left` of the ships had left, from a `still_in_port` curve (the median
    stay for 0.5); NaN if the curve never gets there."""
    reached = curve[curve <= 1 - share_left]
    return float(reached.index[0]) if len(reached) else np.nan
