"""Forecast data for the dashboard pages, cached: the saved models and the forecast window around a time, from
live history (gate crossings found with the batch rule) or from the NOAA hourly table (replay)."""

from datetime import datetime, timedelta
from typing import Any

import pandas as pd
import streamlit as st

from app.queries import read_window
from models.forecast import forecast_window, latest_model, poisson_range, saved_models
from pipeline.config import load_config
from pipeline.features import Tides, load_tides
from pipeline.gates import live_hourly_table

cfg = load_config()


@st.cache_resource(ttl=3600)
def forecast_model(bin_hours: int, kind: str | None = None) -> dict[str, Any] | None:
    """The newest saved `kind` model (default: `forecast.serving_model`) for `bin_hours` bins, reloaded hourly so a
    new `make train` shows up."""
    return latest_model(cfg["paths"]["forecast_models"], bin_hours, kind or cfg["forecast"]["serving_model"])


@st.cache_resource(ttl=3600)
def all_models() -> list[dict[str, Any]]:
    """Every saved model, newest first."""
    return saved_models(cfg["paths"]["forecast_models"])


@st.cache_resource
def tides() -> Tides | None:
    """The tide predictions, if the forecast uses them (`forecast.tides`); fixed, so loaded once."""
    return load_tides(cfg)


@st.cache_data(ttl=3600, show_spinner=False)
def noaa_hourly() -> pd.DataFrame:
    return pd.read_parquet(cfg["paths"]["crossings_hourly"])


@st.cache_data(ttl=3600, show_spinner="Updating the forecast...")
def forecast_data(
    feed: str, origin: datetime, bin_hours: int, past_hours: int, kind: str | None = None,
) -> tuple[pd.DataFrame, int]:
    """The forecast window of the `kind` model (default: the serving one) around `origin` (an hour, so cached per
    hour): `past_hours` before it, forecast vs actual with the forecast's likely range (`low`, `high`), and the
    horizon after it; with how many of the 8 days before `origin` have data."""
    saved = forecast_model(bin_hours, kind)
    # Features reach back a week plus a horizon before each bin, and the window starts `past_hours` earlier.
    start = origin - timedelta(hours=past_hours + saved["horizon_hours"] + 168)
    if feed == "Live":
        hourly = live_hourly_table(read_window(cfg["paths"]["live_history"], "ts", start, origin), cfg)
    else:
        hourly = noaa_hourly()
    window = forecast_window(saved, hourly, origin, past_hours, tides())
    window["low"], window["high"] = poisson_range(window["forecast"], cfg["forecast"]["range_level"])
    days = set(hourly["hour"].dt.date) if not hourly.empty else set()
    known = sum((origin - timedelta(days=d)).date() in days for d in range(1, 9))
    return window, known
