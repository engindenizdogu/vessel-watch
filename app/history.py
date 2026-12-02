"""History page: the harbor at a chosen time on a cleaned NOAA day, vessels per hour for that day, and how long
cargo ships and tankers stay in port over the whole history."""

from datetime import date, datetime, time, timedelta

import numpy as np
import pandas as pd
import streamlit as st

from app.charts import (
    for_display, gate_overlay, hourly_chart, how_to_read, spots_switch, stay_chart, tag, takeaway, vessel_map,
)
from app.focus import (
    follow_panel, follow_track, followed, map_key, scroll_to_map, selectable_table, take_click,
)
from app.queries import (
    available_days, gate_rates, latest_positions, load_shutdown_spots, local_to_utc, parquet_glob, vessels_per_hour,
)
from pipeline.config import load_config
from pipeline.stays import hours_until_left, still_in_port

cfg = load_config()
dash = cfg["dashboard"]
TZ = dash["timezone"]
GLOB = parquet_glob(cfg["paths"]["clean"])
STEP = timedelta(minutes=dash["history_step_minutes"])
SPOTS = load_shutdown_spots(cfg["paths"]["shutdown_spots"])
GATES = gate_overlay(
    cfg["gates"]["lines"], gate_rates(cfg["paths"]["crossings_hourly"], cfg["gates"]["target"]["groups"]),
    cfg["gates"]["target"]["gate"],
)

days = available_days(cfg["paths"]["clean"])
if not days:
    st.info("No cleaned NOAA days yet. Run `make history`.")
    st.stop()
st.session_state.setdefault("t", time(12, 0))
playing = st.session_state.get("playing", False)  # sets the fragment's timer; the switch itself is inside it


@st.cache_data(ttl=3600, max_entries=600, show_spinner=False)
def positions_at(as_of: datetime) -> pd.DataFrame:
    """Each vessel's latest position up to `as_of` on the cleaned history (fixed data, so cached; Play revisits
    the same times)."""
    return latest_positions(GLOB, dash["recent_minutes"], as_of)


@st.cache_data(ttl=3600, show_spinner=False)
def hourly_vessels(day: date) -> pd.DataFrame:
    """Vessels per hour over a New York day, computed once per day instead of on every Play step."""
    return vessels_per_hour(GLOB, local_to_utc(day, time(0), TZ), local_to_utc(day + timedelta(days=1), time(0), TZ))


@st.fragment(run_every=dash["play_seconds"] if playing else None)
def history_page() -> None:
    """Day, Play, and time controls with the counts, the map, then vessels per hour, in one column."""
    take_click("history", ["vessels"])
    c1, c2, c3 = st.columns([2, 1, 1.3], vertical_alignment="bottom")
    day = c1.selectbox("Day (NOAA archive)", days, index=len(days) - 1, format_func=lambda d: f"{d:%a %Y-%m-%d}",
                       key="day")
    c2.toggle("Play", key="playing",
              help=f"Advance {STEP.seconds // 60} minutes every {dash['play_seconds']} s, looping over the day")
    with c3:
        map_spots = spots_switch("history_map_spots")
    if st.session_state.playing != playing:
        st.rerun()  # the whole page, so the fragment's timer starts or stops
    if playing:  # step before the slider is drawn; .time() wraps past midnight back to 00:00
        st.session_state.t = (datetime.combine(day, st.session_state.t) + STEP).time()
    last = (datetime.combine(day, time(0)) - STEP).time()
    s1, m1, m2 = st.columns([2, 1, 1.3], vertical_alignment="bottom")
    t = s1.slider("Time (New York)", min_value=time(0), max_value=last, step=STEP, key="t", format="HH:mm")

    minutes = dash["recent_minutes"]
    df = positions_at(local_to_utc(day, t, TZ))
    m1.metric(f"Vessels (last {minutes} min)", len(df))
    latest = df["ts"].max().tz_localize("UTC").tz_convert(TZ) if not df.empty else None
    m2.metric("Latest report", f"{latest:%H:%M:%S %Z}" if latest is not None else "n/a",
              help="The newest report up to the chosen time; near the end of a day it can lag if the next day's NOAA "
              "file is not in the sample")
    if df.empty:
        st.info(f"No reports in the {minutes} minutes before {t:%H:%M}. NOAA files are UTC days, so late evening "
                "in New York needs the next day's file, which may not be in the sample.")
    mmsi, track = followed("history"), None
    if mmsi is not None:  # its track on the chosen day, up to the chosen time; it moves along while playing
        track = follow_track(GLOB, mmsi, local_to_utc(day, t, TZ), 24, dash["track_minutes"])
        follow_panel("history", mmsi, track, TZ, 24)
    shown = for_display(df, TZ) if not df.empty else df
    vessel_map(shown, cfg["harbor_bbox"], SPOTS if map_spots else None, GATES, height=dash["map_height_px"],
               track=track, moving_knots=cfg["signal_gap"]["moving_knots"], key=map_key("history"))
    scroll_to_map("history")
    if not df.empty:
        with st.expander("Vessels on the map", key="history_vessels"):
            st.caption(f"{len(df)} vessels, latest report first; click a row to follow the vessel on the map.")
            newest = shown.sort_values("ts", ascending=False)
            selectable_table("history", "vessels", newest, newest["mmsi"])

    hourly = hourly_vessels(day)
    local = hourly["hour"].dt.tz_localize("UTC").dt.tz_convert(TZ)
    hourly = hourly.assign(hour=local.dt.strftime("%H"), period=local.dt.strftime("%H:00-%H:59"))
    st.subheader("Vessels per hour")
    st.altair_chart(hourly_chart(hourly, f"{t:%H}"), width="stretch")
    st.caption("Different vessels reporting in each hour of the chosen day (New York time); the darker bar is the hour "
               "on the map.")


st.markdown(
    f"Where every {tag('vessel', 'vessel')} was at a chosen time on a day from "
    "[NOAA's AIS archive](https://hub.marinecadastre.gov/pages/vesseltraffic) (2023 and July to December 2024), "
    "cleaned with the same code as the live feed. Pick a day and a time, or press **Play** to step through the day; "
    "times are New York time.",
    unsafe_allow_html=True,
)
st.subheader("The harbor on a past day")
history_page()


GROUP_NAMES = {"cargo": "Cargo ships", "tanker": "Tankers"}


@st.cache_data(ttl=3600, show_spinner=False)
def stay_curves() -> tuple[pd.DataFrame, dict[str, float], int, int] | None:
    """From `make stays`: the share of arrivals still in port, hour by hour for `dashboard.stay_days` days, per
    vessel group; each group's median stay in hours; the arrivals; and those cut off by the end of the data."""
    path = cfg["paths"]["port_stays"]
    if not path.exists():
        return None
    stays = pd.read_parquet(path)
    hours = np.arange(0, dash["stay_days"] * 24 + 1)
    fine = np.arange(0, stays["hours"].max() + 0.1, 0.1)
    curves, medians = [], {}
    for group, g in stays.groupby("group"):
        name = GROUP_NAMES.get(group, group)
        curve = still_in_port(g["hours"], g["left"], hours)
        curves.append(pd.DataFrame({"group": name, "hours": hours, "days": hours / 24, "share": curve.to_numpy()}))
        medians[name] = hours_until_left(still_in_port(g["hours"], g["left"], fine), 0.5)
    return pd.concat(curves, ignore_index=True), medians, len(stays), int((~stays["left"]).sum())


def stays_section() -> None:
    st.subheader(f"Port stays (all {len(days)} days)")
    data = stay_curves()
    if data is None:
        st.info("Run `make stays` (after `make gates`) to see how long ships stay in port.")
        return
    curves, medians, arrivals, cut_off = data
    (first, first_median), *rest = medians.items()
    text = ", ".join([f"half of {first.lower()} leave within {first_median:.0f} hours of arriving",
                      *(f"half of {name.lower()} within {median:.0f} hours" for name, median in rest)])
    takeaway(f"{text[0].upper() + text[1:]}; {cut_off / arrivals:.0%} were still in port when their block of days "
             "ended, counted as \"stayed at least this long\".")
    columns = st.columns(len(medians) + 1)
    for column, (name, median) in zip(columns, medians.items()):
        column.metric(f"Median stay, {name.lower()}", f"{median:.0f} h",
                      help="Half of the arrivals had left by then (Kaplan-Meier estimate, see below)")
    columns[-1].metric("Arrivals counted", f"{arrivals:,}",
                       help=f"{cut_off:,} of them were still in port when their block of days ended")
    st.altair_chart(stay_chart(curves), width="stretch")
    how_to_read(f"""
- A stay runs from a ship's inbound crossing of the {tag("gate", "sea entrance gate")} (the forecast's) to its next
  outbound one, for every cargo ship and tanker in the history.
- The history comes in blocks of {cfg['history']['block_days']} days, so {cut_off:,} of the {arrivals:,} ships
  ({cut_off / arrivals:.0%}) were still in port when their block ended. Dropping them would make stays look short;
  the curves (Kaplan-Meier) count them as "stayed at least this long".
- Few ships are followed for more than a week, so the curves stop at {dash['stay_days']} days.
""")


stays_section()
