"""Shared forecast features, imported by the baseline, training, and serving so they use one code path.

The target is a count of gate crossings per time bin, built from the hourly crossings table (`make gates`).
Lags are looked up by timestamp, never by row position: the history is sampled in blocks of consecutive days,
and a row shift would quietly reach across a hole between blocks into a different month.
"""

from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd


def target_series(hourly: pd.DataFrame, target: dict[str, Any], bin_hours: int, max_outage_minutes: int) -> pd.Series:
    """Crossings per `bin_hours` bin (UTC, aligned to midnight) at `target`'s gate and direction for its vessel
    groups, indexed by the bin's start. A bin is missing (NaN) if any of its hours has `max_outage_minutes` or
    more feed-outage minutes: a broken hour is unknown, not quiet."""
    rows = hourly[
        (hourly["gate"] == target["gate"])
        & (hourly["direction"] == target["direction"])
        & hourly["group"].isin(target["groups"])
    ]
    per_hour = rows.groupby("hour")["crossings"].sum()
    broken = rows.groupby("hour")["outage_minutes"].max() >= max_outage_minutes
    per_hour = per_hour.where(~broken).astype(float)
    return per_hour.groupby(per_hour.index.floor(f"{bin_hours}h")).sum(min_count=bin_hours).rename("y")


def lagged(y: pd.Series, hours: int) -> pd.Series:
    """`y`'s value `hours` earlier, looked up by timestamp; NaN where that time is missing or not in `y`."""
    return pd.Series(y.reindex(y.index - pd.Timedelta(hours=hours)).to_numpy(), index=y.index)


def window_mean(y: pd.Series, bin_hours: int, ends_hours_before: int, hours: int) -> pd.Series:
    """Mean of `y` over the `hours` that end `ends_hours_before` before each bin starts, by timestamp; NaN
    unless at least half of that window's bins are known (holes between blocks and outage bins count as unknown)."""
    regular = y.asfreq(f"{bin_hours}h")
    n = hours // bin_hours
    trailing = regular.rolling(n, min_periods=(n + 1) // 2).mean()  # labelled by the window's last bin
    return pd.Series(trailing.reindex(y.index - pd.Timedelta(hours=ends_hours_before + bin_hours)).to_numpy(), index=y.index)


def forecast_features(y: pd.Series, bin_hours: int, horizon_hours: int) -> pd.DataFrame:
    """Features for forecasting each bin of `y` up to `horizon_hours` ahead: calendar fields, plus values of
    bins that start at least `horizon_hours` before it. A forecast made at time T covers the bins from T to
    T + horizon; for the farthest one, the last bin that has ended by T is the one `horizon_hours` earlier.
    Missing values stay NaN; the model handles them."""
    if horizon_hours > 168:
        raise ValueError("the last-week lag would be unknown at forecast time")
    days = -(-horizon_hours // 24)  # whole days back, so the same-time-of-day lags are known at forecast time
    same_time = pd.concat([lagged(y, 24 * k) for k in range(days, days + 7)], axis=1)
    return pd.DataFrame({
        "hour_of_day": y.index.hour,
        "day_of_week": y.index.dayofweek,
        "same_time_last_day": lagged(y, 24 * days),
        "same_time_last_week": lagged(y, 168),
        "same_time_mean_7d": same_time.mean(axis=1).where(same_time.notna().sum(axis=1) >= 3),
        "mean_last_day": window_mean(y, bin_hours, horizon_hours - bin_hours, 24),
        "mean_last_week": window_mean(y, bin_hours, horizon_hours - bin_hours, 168),
    }, index=y.index)


def tide_features(index: pd.DatetimeIndex, bin_hours: int, hourly: pd.DataFrame, high_low: pd.DataFrame) -> pd.DataFrame:
    """Tide inputs for bins starting at `index`, from predictions (`make tides`): the mean predicted water level
    over the bin (`hourly`: ts, height_m), and where the bin's middle falls in the tidal cycle (`high_low`: ts,
    type H or L), as the sine and cosine of the phase since the previous high water (0 at high water, about half a
    cycle at low water). Predictions are published years ahead, so these are known at forecast time; a bin outside
    the predictions gets NaN."""
    level = hourly.set_index("ts")["height_m"]
    mean_level = level.groupby(level.index.floor(f"{bin_hours}h")).mean().reindex(index)
    highs = np.sort(high_low.loc[high_low["type"] == "H", "ts"].to_numpy())
    mid = (index + pd.Timedelta(hours=bin_hours / 2)).to_numpy()
    i = np.searchsorted(highs, mid, side="right")
    inside = (i > 0) & (i < len(highs))
    i = np.clip(i, 1, len(highs) - 1)
    phase = 2 * np.pi * (mid - highs[i - 1]) / (highs[i] - highs[i - 1])
    return pd.DataFrame({
        "tide_level": mean_level.to_numpy(),
        "tide_sin": np.where(inside, np.sin(phase), np.nan),
        "tide_cos": np.where(inside, np.cos(phase), np.nan),
    }, index=index)


Tides = tuple[pd.DataFrame, pd.DataFrame]  # hourly levels and high and low water, from `make tides`


def load_tides(cfg: dict[str, Any]) -> Tides | None:
    """The tide predictions (`make tides`) if the forecast uses them (`forecast.tides`), else None."""
    if not cfg["forecast"]["tides"]:
        return None
    folder = Path(cfg["paths"]["tides"])
    if not (folder / "hourly.parquet").exists():
        raise FileNotFoundError(f"forecast.tides is on but {folder} has no predictions: run make tides")
    return pd.read_parquet(folder / "hourly.parquet"), pd.read_parquet(folder / "high_low.parquet")


def model_features(y: pd.Series, bin_hours: int, horizon_hours: int, tides: Tides | None) -> pd.DataFrame:
    """The forecast models' inputs for each bin of `y`: `forecast_features`, plus `tide_features` when tide
    predictions are given. Training, evaluation, and serving all build them here."""
    X = forecast_features(y, bin_hours, horizon_hours)
    return X if tides is None else X.join(tide_features(y.index, bin_hours, *tides))
