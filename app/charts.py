"""Map and chart components shared by the dashboard pages."""

from datetime import datetime

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

# One hue (blue) from the dataviz reference ramp: the selected hour is the darker step, the rest recede.
SELECTED = "#2a78d6"
OTHER = "#86b6ef"
# Forecast chart: the forecast is the subject (blue line); actual counts are context, in a neutral gray.
ACTUAL = "#a3a29a"
# The base map is always Carto's light "Positron" style (no API key), in both page themes, so the map colors are
# the light-surface steps: categorical slots 1-2 (vessels blue, gates orange), which pass the palette validator.
# Shutdown spots are neutral gray rings: context, not a category. Alerts are rings in the reserved status
# "critical" red (#d03b3b), named in the caption and tooltip.
MAP_STYLE = "light"
MAP_COLORS = {"vessel": [42, 120, 214], "gate": [235, 104, 52], "spot": [110, 110, 110], "alert": [208, 59, 59]}


def for_display(df: pd.DataFrame, tz: str) -> pd.DataFrame:
    """Copy of `df` with `ts` as local time text and missing names filled (pydeck tooltips need plain values)."""
    local = df["ts"].dt.tz_localize("UTC").dt.tz_convert(tz)
    return df.assign(ts=local.dt.strftime("%Y-%m-%d %H:%M:%S %Z"), name=df["name"].fillna("(no name)"))


def _text(values: pd.Series, unit: str = "") -> pd.Series:
    """Values as tooltip text, "n/a" when missing."""
    return values.map(lambda v: "n/a" if pd.isna(v) else f"{v:g}{unit}")


def gate_overlay(lines: list[dict], rates: pd.DataFrame, forecast_gate: str) -> list[dict]:
    """Gate lines (`gates.lines` in config.yaml) with hover text from `gate_rates` (per-day crossings);
    `forecast` marks the gate whose inbound cargo ships and tankers are forecast (`gates.target`)."""
    rows = []
    for g in lines:
        r = rates[rates["gate"] == g["name"]].set_index("direction") if not rates.empty else pd.DataFrame()
        tip = f"Gate: {g['label']}"
        if {"in", "out"} <= set(r.index):
            tip += (f"\nPer day in the NOAA history: {r.at['in', 'ships']:.1f} cargo ships and tankers in, "
                    f"{r.at['out', 'ships']:.1f} out\nAll vessels: {r.at['in', 'all']:.1f} in, {r.at['out', 'all']:.1f} out")
        forecast = g["name"] == forecast_gate
        tip += ("\nForecast: cargo ships and tankers entering here, per hour" if forecast
                else "\nCounted only (no forecast)")
        label = g["label"].split(" (")[0] + (" · forecast" if forecast else "")
        (ax, ay), (bx, by) = g["line"]
        rows.append({"path": g["line"], "label": label, "tip": tip, "mid": [(ax + bx) / 2, (ay + by) / 2],
                     "forecast": forecast})
    return rows


def spots_switch(key: str) -> bool:
    """The map's switch for the shutdown spot rings (on by default); shared so both pages word it the same."""
    return st.toggle("Shutdown spots", value=True, key=key,
                     help="Gray rings on the map: berths where vessels routinely switch AIS off. Only hides them "
                     "from the map; alerts are still labeled with them.")


def vessel_map(
    df: pd.DataFrame, box: dict[str, float], spots: pd.DataFrame | None = None, gates: list[dict] | None = None,
    alerts: pd.DataFrame | None = None, height: int = 500,
) -> None:
    """Draw the tracked area's outline, labeled gates, shutdown spots as rings, one dot per vessel, and alerts
    as red rings.

    `df` (from `for_display`), `spots`, and `alerts` (lat, lon, tip) may be empty; the outline is drawn either
    way so the map always shows the area covered. `gates` come from `gate_overlay`. Hover shows details.
    """
    c = MAP_COLORS
    corners = [(box["lon_min"], box["lat_min"]), (box["lon_max"], box["lat_min"]),
               (box["lon_max"], box["lat_max"]), (box["lon_min"], box["lat_max"])]
    layers = [pdk.Layer(
        "PathLayer", data=[{"path": corners + corners[:1]}], get_path="path",
        get_color=[128, 128, 128, 220], width_min_pixels=2,  # mid gray reads on light and dark base maps
    )]
    gates = gates or []
    if gates:  # the forecast gate in full color and wider; the counted-only gates faded and thinner
        for forecast, alpha, width in [(False, 110, 3), (True, 255, 6)]:
            layers.append(pdk.Layer(
                "PathLayer", data=[g for g in gates if g["forecast"] == forecast], get_path="path",
                get_color=c["gate"] + [alpha], width_min_pixels=width, cap_rounded=True, pickable=True,
            ))
        layers.append(pdk.Layer(  # label just above the gate's middle
            "TextLayer", data=gates, get_position="mid", get_text="label", get_size=13, get_color=[40, 40, 40, 255],
            get_alignment_baseline="'bottom'", get_pixel_offset=[0, -6], background=True,
            get_background_color=[255, 255, 255, 200],
        ))
    has_spots = spots is not None and not spots.empty
    if has_spots:
        tips = (
            "Shutdown spot: " + spots["vessels"].astype(str) + " vessels went silent here "
            + spots["silences"].astype(str) + " times\nMedian silence " + _text(spots["median_silence_h"].round(1), " h")
        )
        layers.append(pdk.Layer(
            "ScatterplotLayer", data=spots.assign(tip=tips), get_position=["lon", "lat"], get_radius=110,
            radius_min_pixels=5, get_fill_color=c["spot"] + [40], stroked=True, get_line_color=c["spot"] + [230],
            line_width_min_pixels=2, pickable=True,
        ))
    if not df.empty:
        tips = (
            df["name"] + "\nMMSI " + df["mmsi"].astype(str) + "\nSOG " + _text(df["sog"], " kn")
            + "\nCOG " + _text(df["cog"], "°") + "\n" + df["ts"]
        )
        layers.append(pdk.Layer(
            "ScatterplotLayer", data=df.assign(tip=tips), get_position=["lon", "lat"],
            get_fill_color=c["vessel"] + [200], get_radius=80, radius_min_pixels=2, pickable=True,
        ))
    has_alerts = alerts is not None and not alerts.empty
    if has_alerts:  # above the vessel dots, wider than them, so the ring frames the vessel it flags
        layers.append(pdk.Layer(
            "ScatterplotLayer", data=alerts, get_position=["lon", "lat"], get_radius=250, radius_min_pixels=9,
            filled=False, stroked=True, get_line_color=c["alert"] + [255], line_width_min_pixels=3, pickable=True,
        ))
    st.pydeck_chart(pdk.Deck(
        layers=layers,
        initial_view_state=pdk.ViewState(
            latitude=(box["lat_min"] + box["lat_max"]) / 2,
            longitude=(box["lon_min"] + box["lon_max"]) / 2,
            zoom=10,
        ),
        tooltip={"text": "{tip}"},
        map_style=MAP_STYLE,
        map_provider="carto",
    ), height=height)
    spot_note = (
        " Gray rings: shutdown spots, berths where several vessels have switched AIS off for an hour or more "
        "and reappeared in place (learned from the NOAA history), so a vessel going silent there is routine."
        if has_spots else ""
    )
    alert_note = " Red rings: alerts (a vessel gone silent, or a ship off the usual lanes)." if has_alerts else ""
    gate_note = (
        " Orange lines: gates across the harbor's entrances, where vessels are counted in and out. The bold one, "
        "marked \"forecast\", is the gate the arrival forecast is for; the faded ones are counted only."
        if gates else ""
    )
    st.caption(
        f"Gray outline: the area tracked, New York Harbor and its approaches ({box['lat_min']:.2f} to "
        f"{box['lat_max']:.2f}° N, {-box['lon_max']:.2f} to {-box['lon_min']:.2f}° W).{gate_note}{spot_note}{alert_note} "
        "Hover over any of them for details."
    )


def hourly_chart(df: pd.DataFrame, selected: str) -> alt.Chart:
    """Bars of `vessels` per `hour` label ("00" to "23"), with the `selected` hour darker; `period` is the tooltip."""
    hours = [f"{h:02d}" for h in range(24)]  # fixed domain, so hours without data show as gaps
    return (
        alt.Chart(df)
        .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
        .encode(
            x=alt.X("hour:O", title="Hour (New York time)", scale=alt.Scale(domain=hours, paddingInner=0.2),
                    axis=alt.Axis(labelAngle=0)),
            y=alt.Y("vessels:Q", title="Vessels"),
            color=alt.when(alt.datum.hour == selected).then(alt.value(SELECTED)).otherwise(alt.value(OTHER)),
            tooltip=[alt.Tooltip("period:N", title="Hour"), alt.Tooltip("vessels:Q", title="Vessels")],
        )
        .properties(height=220)
    )


def forecast_chart(window: pd.DataFrame, tz: str, now: datetime) -> alt.LayerChart:
    """Actual counts as gray bars spanning each bin and the forecast as a blue line through the bin middles,
    with a rule at `now` (naive UTC). Times are shown in `tz`; `window` comes from `models.forecast.forecast_window`."""
    def local(ts: pd.Series | pd.DatetimeIndex) -> pd.Series:
        return pd.Series(pd.DatetimeIndex(ts).tz_localize("UTC").tz_convert(tz).tz_localize(None))

    step = window["bin"].iloc[1] - window["bin"].iloc[0]
    start, end = local(window["bin"]), local(window["bin"] + step)
    period = start.dt.strftime("%a %H:%M") + " to " + end.dt.strftime("%H:%M")
    rows = pd.concat([
        pd.DataFrame({"start": start, "end": end, "mid": start + step / 2, "period": period,
                      "value": window["actual"].to_numpy(), "series": "Actual"}),
        pd.DataFrame({"start": start, "end": end, "mid": start + step / 2, "period": period,
                      "value": window["forecast"].round(2).to_numpy(), "series": "Forecast"}),
    ]).dropna(subset=["value"])
    # Local wall-clock times stored as naive values on a UTC scale, so the browser's own time zone is not applied.
    x_scale = alt.Scale(type="utc")
    color = alt.Color("series:N", title=None, scale=alt.Scale(domain=["Actual", "Forecast"], range=[ACTUAL, SELECTED]),
                      legend=alt.Legend(orient="top"))
    tooltip = [alt.Tooltip("period:N", title="Time"), alt.Tooltip("series:N", title="Series"),
               alt.Tooltip("value:Q", title="Ships", format=".2~f")]
    base = alt.Chart(rows)
    bars = base.transform_filter(alt.datum.series == "Actual").mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
        x=alt.X("start:T", scale=x_scale, title=f"Time ({tz.split('/')[-1].replace('_', ' ')})",
                axis=alt.Axis(format="%a %H:%M", labelAngle=0)),
        x2="end:T", y=alt.Y("value:Q", title="Cargo ships and tankers entering"), color=color, tooltip=tooltip,
    )
    line = base.transform_filter(alt.datum.series == "Forecast").mark_line(strokeWidth=2, point=alt.OverlayMarkDef(size=60)).encode(
        x=alt.X("mid:T", scale=x_scale), y="value:Q", color=color, tooltip=tooltip,
    )
    now_df = pd.DataFrame({"t": local(pd.DatetimeIndex([now]))})
    rule = alt.Chart(now_df).mark_rule(strokeDash=[4, 4], color="#898781").encode(x=alt.X("t:T", scale=x_scale))
    label = alt.Chart(now_df).mark_text(text="now", align="left", dx=4, dy=-4, baseline="top", color="#898781").encode(
        x=alt.X("t:T", scale=x_scale), y=alt.value(0))
    return alt.layer(bars, line, rule, label).properties(height=260)
