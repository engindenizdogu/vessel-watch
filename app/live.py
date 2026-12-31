"""Live page: each vessel's latest position from the live feed or a replay (serving Parquet), refreshed on a timer.
Since AISStream closed (config `simulation`), it shows the simulation, a replay that runs in a loop, instead."""

from datetime import datetime, time, timedelta

import pandas as pd
import streamlit as st
from streamlit.delta_generator import DeltaGenerator

from app.alerts import alert_rings, duration, gap_alerts, offroute_alerts
from app.charts import for_display, forecast_chart, gate_overlay, how_to_read, spots_switch, tag, vessel_map
from app.focus import (
    follow_panel, follow_track, followed, map_key, scroll_to_map, selectable_table, take_click,
)
from app.forecasts import forecast_data, forecast_model
from app.queries import gate_rates, latest_positions, latest_report_time, load_shutdown_spots, parquet_glob, read_window
from models.forecast import poisson_range, range_coverage
from pipeline.config import load_config
from pipeline.gates import vessel_group

cfg = load_config()
dash = cfg["dashboard"]
GLOB = parquet_glob(cfg["paths"]["positions"])
REPLAY = cfg["paths"]["replay_serving"] / "positions"
SERVING = {"Live": cfg["paths"]["serving"], "Replay": cfg["paths"]["replay_serving"]}
SIM = cfg["simulation"]
PACE = "in real time" if SIM["speed"] == 1 else f"{SIM['speed']:g} times faster than real time"
SPOTS = load_shutdown_spots(cfg["paths"]["shutdown_spots"])
RATES = gate_rates(cfg["paths"]["crossings_hourly"], cfg["gates"]["target"]["groups"])
GATES = gate_overlay(cfg["gates"]["lines"], RATES, cfg["gates"]["target"]["gate"])

t = cfg["gates"]["target"]
target = RATES[(RATES["gate"] == t["gate"]) & (RATES["direction"] == t["direction"])]["ships"] if not RATES.empty else []
PER_DAY = f" (about {target.iloc[0]:.0f} cargo ships and tankers a day)" if len(target) else ""


def map_notes(feed: str) -> None:
    """Under the map: where the positions come from (keeps the AISStream attribution) and what the gates are."""
    if feed == "Live":
        source = "[AISStream](https://aisstream.io/)"
    elif SIM["enabled"]:
        source = f"the simulation: past NOAA days played {PACE} through the same Kafka topic and Spark job"
    else:
        source = "a replay of NOAA history through the same pipeline"
    st.caption(
        f"""
- Positions from {source}: each vessel at its latest report from the last {dash['recent_minutes']} minutes,
  refreshed every {dash['refresh_seconds']} s.
- {tag("gate", "Gates")} count vessels entering and leaving the harbor. The bold one, the **sea entrance**, is the
  gate the arrival forecast is for{PER_DAY}.
""",
        unsafe_allow_html=True,
    )


def controls() -> tuple[str, bool, DeltaGenerator, DeltaGenerator]:
    """The Feed switch (only where a replay has written data and the live feed is on, so never on the public
    server) and the shutdown spot switch, with two slots for the counts beside them. The simulation shows the
    replay feed only."""
    if SIM["enabled"] or latest_report_time(REPLAY) is None:
        c2, c3, c4 = st.columns([1, 1, 1.3], vertical_alignment="center")
        feed = "Replay" if SIM["enabled"] else "Live"
    else:
        c1, c2, c3, c4 = st.columns([1.3, 1, 1, 1.3], vertical_alignment="center")
        feed = c1.radio(
            "Feed", ["Live", "Replay"], horizontal=True, key="feed",
            help="Replay sends NOAA history through the same Kafka topic and Spark job at an accelerated speed "
            "(`make stream RUN=replay`, then `make replay`); the map's clock is then the latest replayed report.",
        )
    with c2:
        show = spots_switch("live_map_spots")
    return feed, show, c3, c4


def local(ts: pd.Series) -> pd.Series:
    """Naive UTC timestamps as short local-time text."""
    return ts.dt.tz_localize("UTC").dt.tz_convert(dash["timezone"]).dt.strftime("%b %d, %H:%M")


@st.cache_data(ttl=dash["refresh_seconds"], show_spinner=False)
def positions_at(glob: str, minutes: int, as_of: datetime) -> pd.DataFrame:
    """Each vessel's latest position up to `as_of`, shared by every viewer for one refresh period."""
    return latest_positions(glob, minutes, as_of)


@st.cache_data(ttl=dash["refresh_seconds"], show_spinner=False)
def load_alerts(feed: str, as_of: datetime) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Gap alerts and off-route alerts raised in the last `dashboard.alert_hours` up to `as_of`, shared by every
    viewer for one refresh period."""
    folder = SERVING[feed]
    start = as_of - timedelta(hours=dash["alert_hours"])
    events = read_window(folder / "gap_events", "alert_ts", start, as_of, days_before=1)  # filed by last report
    # The outage guard needs whole days of counts (a missing minute counts as an outage), from the oldest gap's day.
    first_day = datetime.combine(start.date() - timedelta(days=1), time())
    minutes = read_window(folder / "minute_counts", "minute", first_day - timedelta(seconds=1), as_of)
    offroute = read_window(folder / "offroute", "ts", start, as_of)
    return gap_alerts(events, minutes, SPOTS, cfg, as_of), offroute_alerts(offroute, cfg, as_of)


def forecast_section(feed: str, as_of: datetime) -> None:
    """Expected cargo ships and tankers entering from the sea, next 24 hours, beside what came in lately."""
    st.subheader("Arrival forecast")
    saved = forecast_model(dash["forecast_bin_hours"])
    if saved is None:
        st.info("No forecast model yet: run `make train`.")
        return
    window, known = forecast_data(feed, pd.Timestamp(as_of).floor("h").to_pydatetime(), dash["forecast_bin_hours"],
                                  dash["forecast_past_hours"])
    ahead, past = window[window["future"]], window[~window["future"]]
    b, h = saved["bin_hours"], saved["horizon_hours"]
    c1, c2 = st.columns(2)
    level = cfg["forecast"]["range_level"]
    total = ahead["forecast"].sum()
    low, high = poisson_range(pd.Series([total]), level)
    c1.metric(f"Expected in the next {h} hours", f"{total:.0f} ({low[0]:.0f} to {high[0]:.0f})",
              help="Sum of the forecasts for the coming bins (expected values, so not whole ships), and its "
              f"{level:.0%} likely range, treating the bins as independent Poisson counts")
    seen = past["actual"].dropna()
    c2.metric(f"Entered in the last {dash['forecast_past_hours']} hours", f"{seen.sum():.0f}" if len(seen) else "n/a",
              help="Counted at the sea entrance gate in the complete bins with data")
    st.altair_chart(forecast_chart(window, dash["timezone"], as_of), width="stretch")
    tested = saved.get("test_forecasts")
    held = f"{range_coverage(tested['actual'], tested['model'], level)['inside']:.0%}" if tested is not None else "n/a"
    source = (f"live gate crossings, {known} of the last 8 days available" if feed == "Live"
              else "NOAA gate counts (the model was trained on these days too, so not a test)")
    st.caption(f"{tag('forecast', 'Forecast', '━')}, {tag('range', 'likely range', '▮')}, and "
               f"{tag('actual', 'actual', '●')} cargo ships and tankers entering at the sea entrance, per {b}-hour bin. "
               "Left of \"now\", what was forecast a day earlier.", unsafe_allow_html=True)
    how_to_read(f"""
- {tag("forecast", "Forecast", "━")}: expected cargo ships and tankers entering at the sea entrance, per {b}-hour bin,
  made a day ahead. Left of "now", it shows what was forecast a day earlier.
- {tag("range", "Likely range", "▮")}: the counts a Poisson forecast gives at least {level:.0%} probability. Counts
  are whole and small, so it holds more: {held} of actual counts on the test days.
- {tag("actual", "Actual", "●")}: ships that came in (bins with a feed outage are left out).
- Data: {source}. Model: {saved['file']} (details on the Models page).
""")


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
    """The alert section's title, the rules in short, and the shutdown-spot switch; returns the switch."""
    st.subheader(f"Alerts in the last {dash['alert_hours']} hours")
    st.caption(f"{tag('alert', 'Signal gaps')}: vessels that went silent. {tag('alert', 'Off-route')}: cargo ships and "
               "tankers outside the usual lanes. Red rings on the map mark the ones still active.",
               unsafe_allow_html=True)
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
            st.caption("Newest alert first; click a row to follow the vessel on the map. \"Last seen\" is "
                       f"whether it was moving or stopped at its last report.{hidden}")
            selectable_table("live", "gaps", gap_table(gaps, show_spots), gaps["mmsi"])
    with off_tab:
        if offroute.empty:
            st.caption(f"No off-route alerts in the last {hours} hours.")
        else:
            st.caption("Newest first; click a row to follow the ship on the map. Reports of one ship at most "
                       f"{cfg['offroute']['episode_gap_minutes']} minutes apart are one alert.")
            selectable_table("live", "offroute", offroute_table(offroute), offroute["mmsi"])
    g = cfg["signal_gap"]
    how_to_read(f"""
- {tag("alert", "Signal gap")}: a vessel that was reporting regularly went silent much longer than usual
  ({g['min_moving_seconds'] // 60} min or more moving, {g['min_stopped_seconds'] // 60} min or more stopped).
- {tag("alert", "Off-route")}: a cargo ship or tanker under way outside the usual shipping lanes.
- Rules in the Data Dictionary (Tables 4 and 9); detection rates on the Models page.
""")


@st.fragment(run_every=dash["refresh_seconds"])
def live_page() -> None:
    """Switches and counts, the map with its vessel table, then the forecast and the alerts, in one column. All in
    one fragment, so the whole page refreshes together."""
    take_click("live", ["vessels", "gaps", "offroute"])
    feed, map_spots, count1, count2 = controls()
    follow_box = st.container()
    minutes = dash["recent_minutes"]
    if feed == "Live":
        # Rounded down to the refresh period, so every viewer asks for the same moment and shares the cached reads.
        now = pd.Timestamp.now(tz="UTC").tz_localize(None).floor(f"{dash['refresh_seconds']}s").to_pydatetime()
        glob, as_of, hint = GLOB, now, "`make live` and `make stream`"
    else:
        run = ("`make stream RUN=simulate` and `make simulate`" if SIM["enabled"]
               else "`make stream RUN=replay` and `make replay`")
        glob, as_of, hint = parquet_glob(REPLAY), latest_report_time(REPLAY), run
    df = positions_at(glob, minutes, as_of) if as_of else pd.DataFrame()
    if df.empty:
        if feed == "Live":
            st.info(f"No vessel reports in the last {minutes} minutes: the live feed may be briefly down. The page "
                    f"refreshes every {dash['refresh_seconds']} s.")
        elif SIM["enabled"]:
            st.info(f"No simulated reports yet: the simulation may be restarting. The page refreshes every "
                    f"{dash['refresh_seconds']} s.")
        else:
            st.info("No replayed reports in this view yet.")
        st.caption(f"Running the pipeline yourself? This needs {hint}.")
        vessel_map(df, cfg["harbor_bbox"], SPOTS if map_spots else None, GATES, height=dash["map_height_px"],
                   moving_knots=cfg["signal_gap"]["moving_knots"])
        map_notes(feed)
        return
    count1.metric(f"Vessels (last {minutes} min)", len(df))
    latest = df["ts"].max().tz_localize("UTC").tz_convert(dash["timezone"])
    count2.metric("Latest report", latest.strftime("%H:%M:%S %Z" if feed == "Live" else "%b %d %Y, %H:%M"),
                  help=None if feed == "Live" else f"Replayed NOAA time, New York time ({latest:%Z})")

    # Sections below the map, in page order; the alert switch is read before the map draws its rings.
    map_box, forecast_box, alert_box = st.container(), st.container(), st.container()
    with alert_box:
        show_spots = alert_header()
    gaps, offroute = load_alerts(feed, as_of)
    hidden_spot_gaps = 0
    if not gaps.empty and not show_spots:
        hidden_spot_gaps = int(gaps["known_spot"].sum())
        gaps = gaps[~gaps["known_spot"]]

    mmsi, track = followed("live"), None
    if mmsi is not None:
        track = follow_track(glob, mmsi, as_of, dash["alert_hours"], dash["track_minutes"])
        with follow_box:
            follow_panel("live", mmsi, track, dash["timezone"], dash["alert_hours"])
    shown = for_display(df, dash["timezone"])
    with map_box:
        vessel_map(shown, cfg["harbor_bbox"], SPOTS if map_spots else None, GATES, alert_rings(gaps, offroute),
                   height=dash["map_height_px"], track=track,
                   moving_knots=cfg["signal_gap"]["moving_knots"], key=map_key("live"))
        map_notes(feed)
        scroll_to_map("live")
        with st.expander("Vessels on the map", key="live_vessels"):
            st.caption(f"{len(shown)} vessels, latest report first; click a row to follow the vessel on the map.")
            newest = shown.sort_values("ts", ascending=False)
            selectable_table("live", "vessels", newest, newest["mmsi"])
    with forecast_box:
        forecast_section(feed, as_of)
    with alert_box:
        alert_feed(gaps, offroute, show_spots, hidden_spot_gaps)


live_page()
