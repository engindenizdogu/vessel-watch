"""Live page: each vessel's latest position from the live feed or a replay (serving Parquet), refreshed on a timer."""

from datetime import datetime, time, timedelta, timezone

import pandas as pd
import streamlit as st

from app.alerts import gap_alerts, offroute_alerts
from app.charts import for_display, forecast_chart, gate_overlay, spots_switch, vessel_map
from app.queries import gate_rates, latest_positions, latest_report_time, load_shutdown_spots, parquet_glob, read_window
from models.forecast import forecast_window, latest_model
from pipeline.config import load_config
from pipeline.gates import live_hourly_table, vessel_group

cfg = load_config()
dash = cfg["dashboard"]
GLOB = parquet_glob(cfg["paths"]["positions"])
REPLAY = cfg["paths"]["replay_serving"] / "positions"
SERVING = {"Live": cfg["paths"]["serving"], "Replay": cfg["paths"]["replay_serving"]}
SPOTS = load_shutdown_spots(cfg["paths"]["shutdown_spots"])
RATES = gate_rates(cfg["paths"]["crossings_hourly"], cfg["gates"]["target"]["groups"])
GATES = gate_overlay(cfg["gates"]["lines"], RATES, cfg["gates"]["target"]["gate"])

st.title("New York Harbor: Live Vessel Traffic")
t = cfg["gates"]["target"]
target = RATES[(RATES["gate"] == t["gate"]) & (RATES["direction"] == t["direction"])]["ships"] if not RATES.empty else []
PER_DAY = f" (about {target.iloc[0]:.0f} a day in the NOAA history)" if len(target) else ""


def intro() -> tuple[str, bool]:
    """The page's description, then the Feed switch and the map's shutdown spot switch; returns both."""
    st.markdown(
        "Vessel Watch follows ship traffic in New York Harbor using AIS, the position reports that vessels "
        "broadcast every few seconds to minutes. Live reports from [AISStream](https://aisstream.io/) flow "
        "through Kafka into Spark Structured Streaming, which cleans them and writes them to Parquet about every "
        f"{cfg['stream']['trigger_seconds']} seconds. This page reads the Parquet with DuckDB, refreshes every "
        f"{dash['refresh_seconds']} seconds, and shows each vessel's latest position from the last "
        f"{dash['recent_minutes']} minutes. The **History** page replays days from "
        "[NOAA's AIS archive](https://hub.marinecadastre.gov/pages/vesseltraffic), cleaned with the same Spark "
        "code, and the **Data Dictionary** page explains every column."
    )
    st.markdown(
        "The orange lines on the map are **gates** across the harbor's entrances: the sea entrance between Sandy "
        "Hook and Rockaway Point, the Narrows under the Verrazzano Bridge, the East River at Throgs Neck, and the "
        "Hudson at the George Washington Bridge. Each time a vessel's track crosses one, it is counted in or out. "
        "The forecast below predicts how many cargo ships and tankers will enter from the sea in the next 24 "
        f"hours{PER_DAY}, at the sea entrance only (the bold gate); the other gates are counted but not forecast."
    )
    st.caption("AISStream → Kafka → Spark Structured Streaming → Parquet (DuckDB for querying) → Streamlit")
    c1, c2 = st.columns(2, vertical_alignment="bottom")
    feed = c1.radio(
        "Feed", ["Live", "Replay"], horizontal=True, key="feed",
        help="Replay sends NOAA history through the same Kafka topic and Spark job at an accelerated speed "
        "(`make stream RUN=replay`, then `make replay`); the map's clock is then the latest replayed report.",
    )
    with c2:
        show = spots_switch("live_map_spots")
    return feed, show


def duration(seconds: float) -> str:
    """A length of time as text: "45 min", "3 h 05 min", or "2 d 4 h"."""
    m = int(seconds // 60)
    if m < 60:
        return f"{m} min"
    if m < 24 * 60:
        return f"{m // 60} h {m % 60:02d} min"
    return f"{m // 1440} d {m % 1440 // 60} h"


def local(ts: pd.Series) -> pd.Series:
    """Naive UTC timestamps as short local-time text."""
    return ts.dt.tz_localize("UTC").dt.tz_convert(dash["timezone"]).dt.strftime("%b %d, %H:%M")


def load_alerts(feed: str, as_of: datetime) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Gap alerts and off-route alerts raised in the last `dashboard.alert_hours` up to `as_of`."""
    folder = SERVING[feed]
    start = as_of - timedelta(hours=dash["alert_hours"])
    events = read_window(folder / "gap_events", "alert_ts", start, as_of, days_before=1)  # filed by last report
    # The outage guard needs whole days of counts (a missing minute counts as an outage), from the oldest gap's day.
    first_day = datetime.combine(start.date() - timedelta(days=1), time())
    minutes = read_window(folder / "minute_counts", "minute", first_day - timedelta(seconds=1), as_of)
    offroute = read_window(folder / "offroute", "ts", start, as_of)
    return gap_alerts(events, minutes, SPOTS, cfg, as_of), offroute_alerts(offroute, cfg, as_of)


@st.cache_resource(ttl=3600)
def forecast_model() -> dict | None:
    """The newest saved model for the chart's bin size, reloaded hourly so a new `make train` shows up."""
    return latest_model(cfg["paths"]["forecast_models"], dash["forecast_bin_hours"])


@st.cache_data(ttl=3600, show_spinner=False)
def noaa_hourly() -> pd.DataFrame:
    return pd.read_parquet(cfg["paths"]["crossings_hourly"])


@st.cache_data(ttl=3600, show_spinner="Updating the forecast...")
def forecast_data(feed: str, origin: datetime) -> tuple[pd.DataFrame, int]:
    """The chart's window around `origin` (the hour, cached per hour) and how many of the 8 days before it have
    data: live history for the live feed (crossings found here, with the batch rule), the NOAA table for replay."""
    saved = forecast_model()
    # Features reach back a week plus a horizon before each bin, and the chart starts `forecast_past_hours` earlier.
    start = origin - timedelta(hours=dash["forecast_past_hours"] + saved["horizon_hours"] + 168)
    if feed == "Live":
        hourly = live_hourly_table(read_window(cfg["paths"]["live_history"], "ts", start, origin), cfg)
    else:
        hourly = noaa_hourly()
    window = forecast_window(saved, hourly, origin, dash["forecast_past_hours"])
    days = set(hourly["hour"].dt.date) if not hourly.empty else set()
    known = sum((origin - timedelta(days=d)).date() in days for d in range(1, 9))
    return window, known


def forecast_section(feed: str, as_of: datetime) -> None:
    """Expected cargo ships and tankers entering from the sea, next 24 hours, beside what came in lately."""
    st.subheader("Arrival forecast")
    saved = forecast_model()
    if saved is None:
        st.info("No forecast model yet: run `make train`.")
        return
    window, known = forecast_data(feed, pd.Timestamp(as_of).floor("h").to_pydatetime())
    ahead, past = window[window["future"]], window[~window["future"]]
    b, h = saved["bin_hours"], saved["horizon_hours"]
    c1, c2 = st.columns(2)
    c1.metric(f"Expected in the next {h} hours", f"{ahead['forecast'].sum():.0f}",
              help="Sum of the forecasts for the coming bins (expected values, so not whole ships)")
    seen = past["actual"].dropna()
    c2.metric(f"Entered in the last {dash['forecast_past_hours']} hours", f"{seen.sum():.0f}" if len(seen) else "n/a",
              help="Counted at the sea entrance gate in the complete bins with data")
    st.altair_chart(forecast_chart(window, dash["timezone"], as_of), width="stretch")
    source = ("live history (gate crossings found from the stored live reports)" if feed == "Live"
              else "the NOAA gate counts (the saved model was trained on all NOAA days, the replayed ones too, "
                   "so this is not a test)")
    st.caption(
        f"Cargo ships and tankers entering the harbor at the sea entrance gate (the bold gate on the map), per "
        f"{b}-hour bin. Blue: the model's forecast, made from data at least {h} hours older than each bin, so the "
        f"line before \"now\" shows what was forecast a day earlier. Gray: what actually came in (bins with a "
        f"feed outage are left out). Data: {source}; {known} of the 8 days before now have data, and the forecast "
        f"falls back on the time of day and day of the week where they don't. Model: {saved['file']}."
    )


def alert_rings(gaps: pd.DataFrame, offroute: pd.DataFrame) -> pd.DataFrame:
    """Map rings for the alerts still active: silent vessels at their last report, off-route ships at the
    middle of their off-route stretch."""
    rings = []
    if not gaps.empty:
        g = gaps[gaps["open"]]
        rings.append(pd.DataFrame({"lat": g["lat"], "lon": g["lon"], "tip": "Alert: silent for "
                                   + g["silent_s"].map(duration) + "\n" + g["name"].fillna("(no name)")
                                   + "\nMMSI " + g["mmsi"].astype(str)}))
    if not offroute.empty:
        o = offroute[offroute["ongoing"]]
        rings.append(pd.DataFrame({"lat": o["lat"], "lon": o["lon"], "tip": "Alert: off the usual lanes\n"
                                   + o["name"].fillna("(no name)") + "\nMMSI " + o["mmsi"].astype(str)}))
    return pd.concat(rings, ignore_index=True) if rings else pd.DataFrame()


def group_names(vessel_type: pd.Series) -> pd.Series:
    """AIS type codes as vessel group names ("tug / tow")."""
    return vessel_group(vessel_type, cfg["vessel_groups"]).str.replace("_", " / ")


def gap_table(gaps: pd.DataFrame, show_spots: bool) -> pd.DataFrame:
    table = pd.DataFrame({
        "Status": gaps["open"].map({True: "Silent", False: "Reporting again"}),
        "Vessel": gaps["name"].fillna("(no name)"),
        "MMSI": gaps["mmsi"].astype(str),
        "Type": group_names(gaps["vessel_type"]),
        "Last seen": gaps["state"],
        "Last report": local(gaps["last_ts"]),
        "Silent for": gaps["silent_s"].map(duration),
        "Usually reports within": gaps["threshold_s"].map(duration),
        "Routine spot": gaps["known_spot"],
    })
    return table if show_spots else table.drop(columns="Routine spot")


def offroute_table(offroute: pd.DataFrame) -> pd.DataFrame:
    return pd.DataFrame({
        "Status": offroute["ongoing"].map({True: "Off route", False: "Ended"}),
        "Vessel": offroute["name"].fillna("(no name)"),
        "MMSI": offroute["mmsi"].astype(str),
        "Type": group_names(offroute["vessel_type"]),
        "From": local(offroute["start"]),
        "To": local(offroute["end"]),
        "Reports": offroute["reports"],
    })


def alert_header() -> bool:
    """The alert section's title, rules, and the shutdown-spot switch; returns the switch."""
    st.subheader(f"Alerts in the last {dash['alert_hours']} hours")
    g = cfg["signal_gap"]
    st.markdown(
        "**Signal gap:** a vessel that was reporting regularly has gone quiet for much longer than usual "
        f"({g['interval_multiplier']} times its recent interval, and at least {g['min_moving_seconds'] // 60} "
        f"minutes when moving or {g['min_stopped_seconds'] // 60} when stopped). Gaps across a feed outage, when "
        "the whole feed went quiet, are dropped. **Off-route:** a cargo ship or tanker under way where no such "
        "ship moved in the NOAA training days. The Data Dictionary page describes both (Tables 4 and 9)."
    )
    return st.toggle("Show gaps at routine shutdown spots", value=False,
                     help="Berths where vessels routinely switch AIS off (gray rings on the map)")


def alert_feed(gaps: pd.DataFrame, offroute: pd.DataFrame, show_spots: bool, hidden_spot_gaps: int) -> None:
    """Alert counts, then one table per detector, newest first. `gaps` are the ones shown."""
    hours = dash["alert_hours"]
    c1, c2, c3 = st.columns(3)
    c1.metric("Silent now", int(gaps["open"].sum()) if not gaps.empty else 0,
              help="Signal gaps with no report since (routine shutdown spots excluded unless shown)")
    c2.metric("Signal gaps", len(gaps), help="Raised in the window, open or ended")
    c3.metric("Off-route alerts", len(offroute), help="Ongoing or ended")
    gap_tab, off_tab = st.tabs([f"Signal gaps ({len(gaps)})", f"Off-route ({len(offroute)})"])
    with gap_tab:
        hidden = "" if show_spots else f" {hidden_spot_gaps} more at routine shutdown spots are hidden."
        if gaps.empty:
            st.caption(f"No signal gaps in the last {hours} hours.{hidden}")
        else:
            st.caption("Newest alert first. \"Last seen\" is whether the vessel was moving or stopped at its "
                       f"last report.{hidden}")
            st.dataframe(gap_table(gaps, show_spots), hide_index=True, width="stretch")
    with off_tab:
        if offroute.empty:
            st.caption(f"No off-route alerts in the last {hours} hours.")
        else:
            st.caption("Newest first. Reports of one ship at most "
                       f"{cfg['offroute']['episode_gap_minutes']} minutes apart are one alert.")
            st.dataframe(offroute_table(offroute), hide_index=True, width="stretch")


@st.fragment(run_every=dash["refresh_seconds"])
def live_page() -> None:
    """Map on the left, description, feed switch, and counts on the right; forecast, alerts, and the vessel
    table below. All in one fragment, so the whole page refreshes together."""
    left, right = st.columns([3, 2], gap="large")
    with right:
        feed, map_spots = intro()
        counts = st.container()
    minutes = dash["recent_minutes"]
    if feed == "Live":
        glob, as_of, hint = GLOB, datetime.now(timezone.utc).replace(tzinfo=None), "`make live` and `make stream`"
    else:
        glob, as_of, hint = parquet_glob(REPLAY), latest_report_time(REPLAY), "`make stream RUN=replay` and `make replay`"
    df = latest_positions(glob, minutes, as_of) if as_of else pd.DataFrame()
    if df.empty:
        counts.info(f"No position reports in the last {minutes} minutes. Are {hint} running?")
        with left:
            vessel_map(df, cfg["harbor_bbox"], SPOTS if map_spots else None, GATES, height=dash["map_height_px"])
        return

    # Sections below the map row, in page order; the alert switch is read before the map draws its rings.
    forecast_box, alert_box, table_box = st.container(), st.container(), st.container()
    with alert_box:
        show_spots = alert_header()
    gaps, offroute = load_alerts(feed, as_of)
    hidden_spot_gaps = 0
    if not gaps.empty and not show_spots:
        hidden_spot_gaps = int(gaps["known_spot"].sum())
        gaps = gaps[~gaps["known_spot"]]

    c1, c2 = counts.columns(2)
    c1.metric(f"Vessels (last {minutes} min)", len(df))
    latest = df["ts"].max().tz_localize("UTC").tz_convert(dash["timezone"])
    c2.metric("Latest report", latest.strftime("%H:%M:%S %Z" if feed == "Live" else "%Y-%m-%d %H:%M %Z"))

    shown = for_display(df, dash["timezone"])
    with left:
        vessel_map(shown, cfg["harbor_bbox"], SPOTS if map_spots else None, GATES, alert_rings(gaps, offroute),
                   height=dash["map_height_px"])
    with forecast_box:
        forecast_section(feed, as_of)
    with alert_box:
        alert_feed(gaps, offroute, show_spots, hidden_spot_gaps)
    with table_box:
        st.subheader("Vessels on the map")
        st.dataframe(shown.sort_values("ts", ascending=False), hide_index=True, width="stretch")


live_page()
