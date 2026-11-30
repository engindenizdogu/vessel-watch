"""Following a vessel: click it on the map (a vessel or a red alert ring) or click its row in a table (the page
then scrolls up to the map); the map centers on that vessel and draws its recent track, up to its last report.

A click is turned into the vessel's MMSI at the start of the next run, using the row order the table had when
it was clicked (tables re-sort on every refresh). The tables and the map then start fresh with nothing selected,
so a stale selection can never point at another vessel; the followed MMSI is kept until "Stop following".
"""

from datetime import datetime, timedelta

import pandas as pd
import streamlit as st

from app.queries import vessel_track


MAP_LAYERS = ("vessels-moving", "vessels-stopped", "alerts")  # clickable map layers whose objects carry an mmsi


def map_key(page: str) -> str:
    """The page map's widget key; it changes with the tables' keys once a click is used up."""
    return f"{page}_map_{st.session_state[f'{page}_tables']}"


def take_click(page: str, tables: list[str]) -> None:
    """Turn a vessel or red ring clicked on the map, or a row clicked in one of the page's `tables`, since the
    last run, into the followed vessel. Only a table click scrolls back up to the map."""
    gen = st.session_state.setdefault(f"{page}_tables", 0)
    clicked = st.session_state.get(f"{page}_map_{gen}")
    objects = clicked["selection"]["objects"] if clicked else {}
    for layer in MAP_LAYERS:
        for obj in objects.get(layer, []):
            if obj.get("mmsi") is not None:
                st.session_state[f"{page}_focus"] = int(obj["mmsi"])
                st.session_state[f"{page}_tables"] = gen + 1
                return
    for name in tables:
        state = st.session_state.get(f"{page}_{name}_{gen}")
        rows = state["selection"]["rows"] if state else []
        order = st.session_state.get(f"{page}_{name}_order", [])
        if rows and rows[0] < len(order):
            st.session_state[f"{page}_focus"] = order[rows[0]]
            st.session_state[f"{page}_tables"] = gen + 1  # new table keys: the click is used up
            st.session_state[f"{page}_scroll"] = True
            return


def scroll_to_map(page: str) -> None:
    """After a click in a table below, scroll the page back up to the map (once per click)."""
    if st.session_state.pop(f"{page}_scroll", False):
        # The click count makes each script new, so Streamlit runs it again; the delay lets the map render first.
        st.html(f"""<script data-click="{st.session_state[f'{page}_tables']}">
            setTimeout(() => document.querySelector('[data-testid="stDeckGlJsonChart"]')
                ?.scrollIntoView({{behavior: "smooth", block: "center"}}), 150);
        </script>""", unsafe_allow_javascript=True)


def selectable_table(page: str, name: str, table: pd.DataFrame, mmsi: pd.Series) -> None:
    """Show `table` with single-row selection; `mmsi` gives each row's vessel, in the same order."""
    st.session_state[f"{page}_{name}_order"] = [int(m) for m in mmsi]
    st.dataframe(table, hide_index=True, width="stretch", on_select="rerun", selection_mode="single-row",
                 key=f"{page}_{name}_{st.session_state[f'{page}_tables']}")


def followed(page: str) -> int | None:
    return st.session_state.get(f"{page}_focus")


def follow_track(glob: str, mmsi: int, as_of: datetime, lookback_hours: float, minutes: int) -> pd.DataFrame:
    """The followed vessel's reports in the `minutes` up to its latest report within `lookback_hours` before
    `as_of`, oldest first (a vessel that went silent keeps its last known track)."""
    track = vessel_track(glob, mmsi, as_of - timedelta(hours=lookback_hours), as_of)
    if track.empty:
        return track
    return track[track["ts"] >= track["ts"].max() - pd.Timedelta(minutes=minutes)].reset_index(drop=True)


def follow_panel(page: str, mmsi: int, track: pd.DataFrame, tz: str, lookback_hours: float) -> None:
    """Who is followed, with their latest report, and the button that stops it."""
    if track.empty:
        st.warning(f"Following MMSI {mmsi}: no reports in the last {lookback_hours:g} hours.")
    else:
        last = track.iloc[-1]
        when = pd.Timestamp(last["ts"]).tz_localize("UTC").tz_convert(tz).strftime("%b %d, %H:%M")
        speed = "n/a" if pd.isna(last["sog"]) else f"{last['sog']:g} kn"
        name = last["name"] if isinstance(last["name"], str) and last["name"] else "(no name)"
        st.markdown(f"**Following {name}** (MMSI {mmsi}): last report {when}, speed {speed}.")
    # A callback runs before the next run, so the map is drawn without the vessel straight away.
    st.button("Stop following", icon=":material/close:", key=f"{page}_stop",
              on_click=lambda: st.session_state.pop(f"{page}_focus", None))
