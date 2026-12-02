"""Map and chart components shared by the dashboard pages."""

from datetime import datetime
from typing import Any

import altair as alt
import pandas as pd
import pydeck as pdk
import streamlit as st

# One hue (blue) from the dataviz reference ramp: the selected hour is the darker step, the rest recede.
SELECTED = "#2a78d6"
OTHER = "#86b6ef"
# Forecast charts: the forecast is the subject (blue line); actual counts are context, neutral gray dots, dark
# enough to stand out on the light blue likely range. On the Models page the baseline it is compared with is
# categorical slot 2 (orange), dashed as a second cue.
ACTUAL = "#6e6e6e"
BASELINE = "#eb6834"
# The base map is always Carto's light "Positron" style (no API key), in both page themes, so the map colors are
# the light-surface steps: categorical slots 1-2 (vessels blue, gates orange), which pass the palette validator.
# Shutdown spots are neutral gray rings: context, not a category. Alerts are rings in the reserved status
# "critical" red (#d03b3b), named in the caption and tooltip. A followed vessel is teal (#199e70, categorical slot
# 3's darker step, 3:1 contrast on the light map), with a white border like the other vessels. For red-green color
# blindness it is ΔE 7.2 from the alert red, in the floor band that needs a second cue: the shape (filled marker and
# line against an empty ring) and the "Following" line beside the map.
MAP_STYLE = "light"
MAP_COLORS = {"vessel": [42, 120, 214], "gate": [235, 104, 52], "spot": [110, 110, 110], "alert": [208, 59, 59],
              "focus": [25, 158, 112]}


TRIANGLE = "▲"
# Font atlas for the triangles: signed distance fields keep edges and outlines sharp at any size; the outline is
# measured in atlas pixels (of `fontSize`), so it scales with the triangle, and needs `buffer` room around it.
TRIANGLE_FONT = {"sdf": True, "fontSize": 64, "buffer": 10, "radius": 12, "cutoff": 0.25}
TRIANGLE_OUTLINE = 7  # atlas pixels: about 1.5 px around the smallest triangles


# The map's colors as text, so page text and legends can name a map element in its own color and symbol.
HEX = {"vessel": "#2a78d6", "gate": "#eb6834", "spot": "#6e6e6e", "alert": "#d03b3b", "focus": "#199e70",
       "outline": "#808080", "forecast": SELECTED, "actual": ACTUAL, "baseline": BASELINE, "range": OTHER}
GLYPH = {"vessel": "▲", "stopped": "●", "gate": "━", "spot": "◯", "alert": "◯", "focus": "▲", "outline": "▭"}


def tag(kind: str, text: str, glyph: str | None = None) -> str:
    """`text` in bold, in the map color of `kind`, after its map symbol (`glyph` overrides it; "" for none).
    HTML for `st.markdown(..., unsafe_allow_html=True)`."""
    mark = GLYPH.get(kind, "") if glyph is None else glyph
    return f'<span style="color:{HEX[kind]};font-weight:600">{mark + " " if mark else ""}{text}</span>'


def _triangles(layer_id: str, data: pd.DataFrame | list[dict], fill: list[int], outline: list[int], meters: float,
               min_px: float, max_px: float) -> pdk.Layer:
    """Course triangles (rows with lon, lat, angle): a "▲" character per vessel with its own outline, drawn as a
    signed distance field, so the outline stays crisp and bright when zoomed out (a thin stroke in a shrunk image
    blurs to gray) and every triangle keeps its border where they overlap. Sized on the ground (`meters`, the
    font size), within pixel limits. String props need inner quotes: pydeck reads a bare string as a field."""
    return pdk.Layer(
        "TextLayer", id=layer_id, data=data, get_position=["lon", "lat"], get_text="glyph", get_angle="angle",
        get_color=fill + [255], get_size=meters, size_units="'meters'", size_min_pixels=min_px,
        size_max_pixels=max_px, get_text_anchor="'middle'", get_alignment_baseline="'center'",
        character_set=f"'{TRIANGLE}'", font_family="'Arial, Helvetica, sans-serif'", font_settings=TRIANGLE_FONT,
        outline_width=TRIANGLE_OUTLINE, outline_color=outline + [255], pickable=True,
    )


def _moving(sog: pd.Series, cog: pd.Series, knots: float) -> pd.Series:
    """True where a vessel is under way (`knots` or more) and has a course to point along."""
    return (sog.astype(float) >= knots).fillna(False) & cog.notna()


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


def takeaway(text: str) -> None:
    """A section's conclusion in a sentence or two, in a callout box at its top; computed from the results."""
    st.info(text, icon=":material/lightbulb:")


def how_to_read(text: str) -> None:
    """A section's method notes (markdown bullets that may hold colored `tag`s), collapsed under its chart."""
    with st.expander("How to read this", icon=":material/help:"):
        st.markdown(text, unsafe_allow_html=True)


def card_row(cards: list[tuple[str, str]]) -> None:
    """A row of bordered boxes (title, text that may hold colored `tag`s), such as a page's introduction; they stack
    on a phone."""
    for col, (title, text) in zip(st.columns(len(cards)), cards):
        with col.container(border=True, height="stretch"):
            st.markdown(f"**{title}**")
            st.caption(text, unsafe_allow_html=True)


def spots_switch(key: str) -> bool:
    """The map's switch for the shutdown spot rings (off by default); shared so both pages word it the same."""
    return st.toggle("Spots on map", value=False, key=key,
                     help="Gray rings on the map: berths where vessels routinely switch AIS off. Only shows or hides "
                     "them on the map; alerts are labeled with them either way.")


def vessel_map(
    df: pd.DataFrame, box: dict[str, float], spots: pd.DataFrame | None = None, gates: list[dict] | None = None,
    alerts: pd.DataFrame | None = None, height: int = 500, track: pd.DataFrame | None = None,
    moving_knots: float = 1.0, key: str | None = None,
) -> None:
    """Draw the tracked area's outline, labeled gates, shutdown spots as rings, vessels (triangles along their course
    when moving at `moving_knots` or more, dots when stopped), alerts as red rings, and a followed vessel's
    `track` (lat, lon, sog, cog, oldest first) as a line ending at its latest report, with the map centered there.

    `df` (from `for_display`), `spots`, and `alerts` (lat, lon, tip) may be empty; the outline is drawn either
    way so the map always shows the area covered. `gates` come from `gate_overlay`. Hover shows details. With a
    `key`, a click selects one object; layers have fixed ids ("vessels-moving", "vessels-stopped", "alerts") so
    the page can tell what was clicked (`app.focus.take_click`).
    """
    c = MAP_COLORS
    corners = [(box["lon_min"], box["lat_min"]), (box["lon_max"], box["lat_min"]),
               (box["lon_max"], box["lat_max"]), (box["lon_min"], box["lat_max"])]
    layers = [pdk.Layer(
        "PathLayer", id="outline", data=[{"path": corners + corners[:1]}], get_path="path",
        get_color=[128, 128, 128, 220], width_min_pixels=2,  # mid gray reads on light and dark base maps
    )]
    gates = gates or []
    if gates:  # the forecast gate in full color and wider; the counted-only gates faded and thinner
        for forecast, alpha, width in [(False, 110, 3), (True, 255, 6)]:
            layers.append(pdk.Layer(
                "PathLayer", id=f"gates-{'forecast' if forecast else 'counted'}",
                data=[g for g in gates if g["forecast"] == forecast], get_path="path",
                get_color=c["gate"] + [alpha], width_min_pixels=width, cap_rounded=True, pickable=True,
            ))
        layers.append(pdk.Layer(  # label just above the gate's middle
            "TextLayer", id="gate-labels", data=gates, get_position="mid", get_text="label", get_size=13, get_color=[40, 40, 40, 255],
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
            "ScatterplotLayer", id="spots", data=spots.assign(tip=tips), get_position=["lon", "lat"], get_radius=110,
            radius_min_pixels=5, get_fill_color=c["spot"] + [40], stroked=True, get_line_color=c["spot"] + [230],
            line_width_min_pixels=2, pickable=True,
        ))
    if not df.empty:
        tips = (
            df["name"] + "\nMMSI " + df["mmsi"].astype(str) + "\nSOG " + _text(df["sog"], " kn")
            + "\nCOG " + _text(df["cog"], "°") + "\n" + df["ts"]
        )
        shown = df.assign(tip=tips)
        moving = _moving(df["sog"], df["cog"], moving_knots)
        # Stopped vessels: solid dots with a white ring, like the triangles' border. Both are sized on the ground, so
        # they grow as the map zooms in, within pixel limits.
        layers.append(pdk.Layer(
            "ScatterplotLayer", id="vessels-stopped", data=shown[~moving], get_position=["lon", "lat"],
            get_fill_color=c["vessel"] + [255], get_radius=60, radius_min_pixels=3, radius_max_pixels=10,
            stroked=True, get_line_color=[255, 255, 255, 255], line_width_min_pixels=1, pickable=True,
        ))
        # Icon angles turn counterclockwise; a course is clockwise from north.
        arrows = shown[moving].assign(glyph=TRIANGLE, angle=-shown.loc[moving, "cog"].astype(float))
        layers.append(_triangles("vessels-moving", arrows, c["vessel"], [255, 255, 255], meters=200, min_px=14, max_px=52))
    has_alerts = alerts is not None and not alerts.empty
    if has_alerts:  # above the vessel dots, wider than them, so the ring frames the vessel it flags
        layers.append(pdk.Layer(
            "ScatterplotLayer", id="alerts", data=alerts, get_position=["lon", "lat"], get_radius=250, radius_min_pixels=9,
            filled=False, stroked=True, get_line_color=c["alert"] + [255], line_width_min_pixels=3, pickable=True,
        ))
    following = track is not None and not track.empty
    if following:  # on top of everything: the recent track and a large marker at the latest report, teal with white borders
        last = track.iloc[-1]
        path = [{"path": track[["lon", "lat"]].to_numpy().tolist()}]
        for part, color, width in [("outline", [255, 255, 255], 7), ("line", c["focus"], 4)]:  # white underneath as a border
            layers.append(pdk.Layer("PathLayer", id=f"track-{part}", data=path, get_path="path", get_color=color + [255],
                                    width_min_pixels=width, joint_rounded=True, cap_rounded=True))
        name = last["name"] if isinstance(last["name"], str) and last["name"] else "(no name)"
        here = {"lon": last["lon"], "lat": last["lat"], "tip": f"Following: {name}"}
        if _moving(track["sog"].tail(1), track["cog"].tail(1), moving_knots).iloc[0]:
            layers.append(_triangles("followed", [here | {"glyph": TRIANGLE, "angle": -float(last["cog"])}], c["focus"], [255, 255, 255],
                                     meters=400, min_px=28, max_px=84))
        else:
            layers.append(pdk.Layer(
                "ScatterplotLayer", id="followed", data=[here], get_position=["lon", "lat"], get_radius=120,
                radius_min_pixels=9,
                radius_max_pixels=20,
                get_fill_color=c["focus"] + [255], stroked=True, get_line_color=[255, 255, 255, 255],
                line_width_min_pixels=2, pickable=True,
            ))
        center, zoom = (last["lat"], last["lon"]), 13
    else:
        center, zoom = ((box["lat_min"] + box["lat_max"]) / 2, (box["lon_min"] + box["lon_max"]) / 2), 10
    st.pydeck_chart(pdk.Deck(
        layers=layers,
        initial_view_state=pdk.ViewState(latitude=center[0], longitude=center[1], zoom=zoom),
        tooltip={"text": "{tip}"},
        map_style=MAP_STYLE,
        map_provider="carto",
    ), height=height, key=key, on_select="rerun" if key else "ignore", selection_mode="single-object")
    items = [tag("outline", "Tracked area")]
    if not df.empty:
        items += [tag("vessel", "Moving vessel"), tag("vessel", "Stopped", GLYPH["stopped"])]
    if following:
        items.append(tag("focus", "Followed vessel"))
    if gates:
        items.append(tag("gate", "Gate (bold: forecast)"))
    if has_spots:
        items.append(tag("spot", "Shutdown spot"))
    if has_alerts:
        items.append(tag("alert", "Alert"))
    hint = "Hover for details; click a vessel or an alert to follow it." if key else "Hover for details."
    st.markdown(" &nbsp;·&nbsp; ".join(items), unsafe_allow_html=True)
    st.caption(f"{hint} Moving: {moving_knots:g} knot or more, pointing along its course.")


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


RANGE = "Likely range"


def _range_band(base: dict[str, Any], low: pd.Series, high: pd.Series, x_scale: alt.Scale, color: alt.Color,
                x_type: str = "T") -> alt.Chart:
    """The forecast's likely range (`models.forecast.poisson_range`) as a light blue box over each bin, from `low`
    to `high` ships; `base` holds the bins' start, end (times, or positions with `x_type` "Q"), and period label."""
    rows = pd.DataFrame(base | {"low": low.to_numpy(), "high": high.to_numpy(), "series": RANGE}).dropna(subset=["low"])
    rows["range"] = rows["low"].astype(int).astype(str) + " to " + rows["high"].astype(int).astype(str) + " ships"
    return alt.Chart(rows).mark_rect(opacity=0.45).encode(
        x=alt.X(f"start:{x_type}", scale=x_scale), x2=f"end:{x_type}", y="low:Q", y2="high:Q", color=color,
        tooltip=[alt.Tooltip("period:N", title="Time"), alt.Tooltip("range:N", title=RANGE)],
    )


def forecast_chart(window: pd.DataFrame, tz: str, now: datetime) -> alt.LayerChart:
    """Actual counts as dark gray dots at each bin's middle, the forecast as a blue line through the bin middles
    over its likely range (light blue boxes), and a rule at `now` (naive UTC). Times are shown in `tz`; `window` comes from
    `app.forecasts.forecast_data` (`models.forecast.forecast_window` plus the range's `low` and `high`)."""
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
    color = alt.Color("series:N", title=None, legend=alt.Legend(orient="top"),
                      scale=alt.Scale(domain=["Actual", "Forecast", RANGE], range=[ACTUAL, SELECTED, OTHER]))
    tooltip = [alt.Tooltip("period:N", title="Time"), alt.Tooltip("series:N", title="Series"),
               alt.Tooltip("value:Q", title="Ships", format=".2~f")]
    base = alt.Chart(rows)
    line = base.transform_filter(alt.datum.series == "Forecast").mark_line(strokeWidth=2).encode(
        x=alt.X("mid:T", scale=x_scale, title=f"Time ({tz.split('/')[-1].replace('_', ' ')})",
                axis=alt.Axis(format="%a %H:%M", labelAngle=0)),
        y=alt.Y("value:Q", title="Cargo ships and tankers entering"), color=color, tooltip=tooltip,
    )
    dots = base.transform_filter(alt.datum.series == "Actual").mark_point(filled=True, size=50, opacity=1).encode(
        x=alt.X("mid:T", scale=x_scale), y="value:Q", color=color, tooltip=tooltip,
    )
    now_df = pd.DataFrame({"t": local(pd.DatetimeIndex([now]))})
    rule = alt.Chart(now_df).mark_rule(strokeDash=[4, 4], color="#898781").encode(x=alt.X("t:T", scale=x_scale))
    label = alt.Chart(now_df).mark_text(text="now", align="left", dx=4, dy=-4, baseline="top", color="#898781").encode(
        x=alt.X("t:T", scale=x_scale), y=alt.value(0))
    band = _range_band({"start": start, "end": end, "period": period}, window["low"], window["high"], x_scale, color)
    return alt.layer(band, line, dots, rule, label).properties(height=260)


def test_block_chart(tested: pd.DataFrame, bin_hours: int, tz: str, baseline: str) -> alt.LayerChart:
    """The test block: actual counts as dark gray dots per bin, the model's forecast as a blue line over its likely
    range (`low` to `high`, light blue boxes), and `baseline` (a column of `tested`, from `make train`) as a dashed
    orange line. Times in `tz`."""
    start = pd.Series(pd.DatetimeIndex(tested["bin"]).tz_localize("UTC").tz_convert(tz).tz_localize(None))
    step = pd.Timedelta(hours=bin_hours)
    period = start.dt.strftime("%a %b %d, %H:%M") + " to " + (start + step).dt.strftime("%H:%M")
    base = {"start": start, "end": start + step, "mid": start + step / 2, "period": period}
    rows = pd.concat([
        pd.DataFrame(base | {"value": tested["actual"].to_numpy(), "series": "Actual"}),
        pd.DataFrame(base | {"value": tested["model"].round(2).to_numpy(), "series": "Model"}),
        pd.DataFrame(base | {"value": tested[baseline].round(2).to_numpy(), "series": "Time-of-day mean"}),
    ]).dropna(subset=["value"])
    x_scale = alt.Scale(type="utc")  # local wall-clock values, shown as stored
    color = alt.Color("series:N", title=None, legend=alt.Legend(orient="top"),
                      scale=alt.Scale(domain=["Actual", "Model", "Time-of-day mean", RANGE],
                                      range=[ACTUAL, SELECTED, BASELINE, OTHER]))
    tooltip = [alt.Tooltip("period:N", title="Time"), alt.Tooltip("series:N", title="Series"),
               alt.Tooltip("value:Q", title="Ships", format=".2~f")]
    chart = alt.Chart(rows)
    dots = chart.transform_filter(alt.datum.series == "Actual").mark_point(filled=True, size=35, opacity=1).encode(
        x=alt.X("mid:T", scale=x_scale), y="value:Q", color=color, tooltip=tooltip,
    )
    lines = chart.transform_filter(alt.datum.series != "Actual").mark_line(strokeWidth=2).encode(
        x=alt.X("mid:T", scale=x_scale, title=f"Time ({tz.split('/')[-1].replace('_', ' ')})",
                axis=alt.Axis(format="%b %d", labelAngle=0)),
        y=alt.Y("value:Q", title="Cargo ships and tankers entering"), color=color, tooltip=tooltip,
        strokeDash=alt.StrokeDash("series:N", legend=None, scale=alt.Scale(domain=["Model", "Time-of-day mean"],
                                                                            range=[[1, 0], [5, 3]])),
    )
    band = _range_band({"start": base["start"], "end": base["end"], "period": period}, tested["low"], tested["high"],
                       x_scale, color)
    return alt.layer(band, lines, dots).properties(height=280)


def daily_test_chart(daily: pd.DataFrame, side_by_side: bool = False) -> alt.LayerChart:
    """Test days as daily totals (`day`, `block`, `actual`, `model`, `baseline`, `low`, `high`; one row per day, in
    date order): actual ships as dark gray dots, the model's forecast as a blue line over its likely range (light
    blue boxes), and the baseline as a dashed orange line. The lines break between the sampled blocks instead of
    crossing the months between them. Days are UTC, like NOAA's daily files.

    `side_by_side` drops the calendar axis: the days are placed one after another, so the blocks sit next to each
    other with a dashed line between them and their dates along the bottom; no day is added or removed."""
    height = 280
    day = pd.Series(pd.to_datetime(daily["day"]).to_numpy())
    if side_by_side:
        x_type, x_scale = "Q", alt.Scale(domain=[0, len(daily)], nice=False, zero=True)
        start = pd.Series(range(len(daily)), dtype=float)
        end, mid = start + 1, start + 0.5
        axis = alt.Axis(labels=False, ticks=False, grid=False, domain=False,
                        title="Test days, blocks side by side (the weeks between blocks have no data)")
    else:
        x_type, x_scale = "T", alt.Scale(type="utc")
        one = pd.Timedelta(days=1)
        start, end, mid = day, day + one, day + one / 2
        axis = alt.Axis(format="%b %d", labelAngle=0, title="Day (UTC)")
    base = {"start": start, "end": end, "mid": mid, "period": day.dt.strftime("%a %b %d, %Y"),
            "block": daily["block"].astype(str).to_numpy()}
    rows = pd.concat([
        pd.DataFrame(base | {"value": daily["actual"].to_numpy(), "series": "Actual"}),
        pd.DataFrame(base | {"value": daily["model"].round(1).to_numpy(), "series": "Model"}),
        pd.DataFrame(base | {"value": daily["baseline"].round(1).to_numpy(), "series": "Time-of-day mean"}),
    ])
    color = alt.Color("series:N", title=None, legend=alt.Legend(orient="top"),
                      scale=alt.Scale(domain=["Actual", "Model", "Time-of-day mean", RANGE],
                                      range=[ACTUAL, SELECTED, BASELINE, OTHER]))
    tooltip = [alt.Tooltip("period:N", title="Day (UTC)"), alt.Tooltip("series:N", title="Series"),
               alt.Tooltip("value:Q", title="Ships", format=".1~f")]
    chart = alt.Chart(rows)
    dots = chart.transform_filter(alt.datum.series == "Actual").mark_point(filled=True, size=45, opacity=1).encode(
        x=alt.X(f"mid:{x_type}", scale=x_scale, axis=axis),
        y=alt.Y("value:Q", title="Cargo ships and tankers entering per day"), color=color, tooltip=tooltip,
    )
    lines = chart.transform_filter(alt.datum.series != "Actual").mark_line(strokeWidth=2).encode(
        x=alt.X(f"mid:{x_type}", scale=x_scale), y="value:Q", color=color, detail="block:N", tooltip=tooltip,
        strokeDash=alt.StrokeDash("series:N", legend=None, scale=alt.Scale(domain=["Model", "Time-of-day mean"],
                                                                            range=[[1, 0], [5, 3]])),
    )
    band = _range_band(base, daily["low"], daily["high"], x_scale, color, x_type)
    if not side_by_side:
        return alt.layer(band, lines, dots).properties(height=height)
    # One section per block: a dashed line where it starts (after the first) and its dates along the bottom.
    blocks = (pd.DataFrame({"block": base["block"], "day": day, "pos": start})
              .groupby("block", sort=False).agg(first=("day", "min"), last=("day", "max"), lo=("pos", "min"),
                                                hi=("pos", "max")).reset_index())
    blocks["label"] = [f"{a:%b} {a.day}–{b.day}" if a.month == b.month else f"{a:%b} {a.day}–{b:%b} {b.day}"
                       for a, b in zip(blocks["first"], blocks["last"])]
    blocks["center"] = (blocks["lo"] + blocks["hi"] + 1) / 2
    gray = "#898781"
    separators = alt.Chart(blocks[blocks["lo"] > 0]).mark_rule(strokeDash=[4, 4], color=gray).encode(
        x=alt.X("lo:Q", scale=x_scale))
    labels = alt.Chart(blocks).mark_text(fontSize=11, color=gray, baseline="bottom", dy=-4).encode(
        x=alt.X("center:Q", scale=x_scale), y=alt.value(height), text="label:N")
    return alt.layer(band, separators, lines, dots, labels).properties(height=height)


def rolling_chart(blocks: pd.DataFrame, means: pd.DataFrame) -> alt.LayerChart:
    """Each model's MAE minus the time-of-day mean's in each test block of the rolling-origin evaluation: one row
    per model, a light blue dot per block (`model`, `block`, `diff`, `model_mae`, `tod_mae`) and a dark blue tick at
    the mean (`model`, `diff`, `better`), with a dashed rule at zero (the time-of-day mean). Left of zero is better."""
    order = list(dict.fromkeys(blocks["model"]))
    x = alt.X("diff:Q", title="MAE minus the time-of-day mean's (ships per bin; left is better)")
    y = alt.Y("model:N", title=None, sort=order, axis=alt.Axis(labelLimit=200))
    dots = alt.Chart(blocks).mark_point(filled=True, size=90, color=OTHER, opacity=0.9, stroke="white", strokeWidth=1.5).encode(
        x=x, y=y,
        tooltip=[alt.Tooltip("model:N", title="Model"), alt.Tooltip("block:N", title="Test block"),
                 alt.Tooltip("model_mae:Q", title="Model MAE", format=".3f"),
                 alt.Tooltip("tod_mae:Q", title="Time-of-day mean MAE", format=".3f"),
                 alt.Tooltip("diff:Q", title="Difference", format="+.3f")],
    )
    ticks = alt.Chart(means).mark_tick(color=SELECTED, thickness=3, size=26).encode(
        x=x, y=y,
        tooltip=[alt.Tooltip("model:N", title="Model"), alt.Tooltip("diff:Q", title="Mean difference", format="+.3f"),
                 alt.Tooltip("better:N", title="Lower MAE in")],
    )
    zero = alt.Chart(pd.DataFrame({"x": [0]})).mark_rule(strokeDash=[4, 4], color="#898781").encode(x="x:Q")
    return alt.layer(zero, dots, ticks).properties(height=60 * len(order))


def stay_chart(curves: pd.DataFrame) -> alt.LayerChart:
    """Share of arrivals still in port (`share`, 0-1) against days since arrival (`days`), one step line per
    `group` in categorical order (blue, orange), labeled at its right end, with a dashed rule at half (where the
    median stay reads off) and a tooltip on every point (`hours`)."""
    names = list(dict.fromkeys(curves["group"]))
    color = alt.Color("group:N", title=None, legend=alt.Legend(orient="top"),
                      scale=alt.Scale(domain=names, range=[SELECTED, BASELINE][:len(names)]))
    x = alt.X("days:Q", title="Days since arrival", axis=alt.Axis(tickMinStep=1, format="d"),
              scale=alt.Scale(domain=[0, float(curves["days"].max())], nice=False))
    y = alt.Y("share:Q", title="Still in port", scale=alt.Scale(domain=[0, 1]), axis=alt.Axis(format="%"))
    base = alt.Chart(curves).encode(x=x, y=y, color=color)
    lines = base.mark_line(strokeWidth=2, interpolate="step-after")
    hover = base.mark_point(size=120, opacity=0).encode(tooltip=[
        alt.Tooltip("group:N", title="Vessels"), alt.Tooltip("hours:Q", title="Hours since arrival"),
        alt.Tooltip("share:Q", title="Still in port", format=".0%")])
    ends = curves[curves["days"] == curves["days"].max()]
    labels = alt.Chart(ends).mark_text(align="right", dx=-4, dy=-8, color="#898781").encode(
        x=x, y=y, text="group:N")
    half = pd.DataFrame({"share": [0.5], "label": ["half have left"]})
    rule = alt.Chart(half).mark_rule(strokeDash=[4, 4], color="#898781").encode(y="share:Q")
    rule_label = alt.Chart(half).mark_text(align="left", dx=4, dy=-6, color="#898781").encode(
        x=alt.value(0), y="share:Q", text="label:N")
    return alt.layer(rule, rule_label, lines, hover, labels).properties(height=260)


def importance_chart(importance: pd.DataFrame) -> alt.Chart:
    """Permutation importance (`feature` labels, `mae_increase`, `std`) as horizontal bars, most important on top."""
    return (
        alt.Chart(importance)
        .mark_bar(color=SELECTED, cornerRadiusTopRight=4, cornerRadiusBottomRight=4)
        .encode(
            x=alt.X("mae_increase:Q", title="Increase in MAE when the feature is shuffled"),
            y=alt.Y("label:N", title=None, sort="-x"),
            tooltip=[alt.Tooltip("label:N", title="Feature"),
                     alt.Tooltip("mae_increase:Q", title="MAE increase", format=".3f"),
                     alt.Tooltip("std:Q", title="Std over 10 shuffles", format=".3f")],
        )
        .properties(height=34 * len(importance))
    )


def detection_chart(rates: pd.DataFrame, x: str, x_title: str) -> alt.LayerChart:
    """Detection rate (`rate`, 0-1) against an injected setting `x`, one line with points per `series` (in
    categorical order: blue, orange, then gray for a summary series); with one series there is no legend."""
    names = list(dict.fromkeys(rates["series"]))
    color = alt.Color("series:N", title=None, scale=alt.Scale(domain=names, range=[SELECTED, BASELINE, ACTUAL][:len(names)]),
                      legend=alt.Legend(orient="top") if len(names) > 1 else None)
    base = alt.Chart(rates).encode(
        x=alt.X(f"{x}:O", title=x_title, axis=alt.Axis(labelAngle=0)),
        y=alt.Y("rate:Q", title="Detected", scale=alt.Scale(domain=[0, 1]), axis=alt.Axis(format="%")),
        color=color,
        tooltip=[alt.Tooltip(f"{x}:O", title=x_title), alt.Tooltip("series:N", title="Vessels"),
                 alt.Tooltip("rate:Q", title="Detected", format=".0%"), alt.Tooltip("detected:Q", title="Caught"),
                 alt.Tooltip("injected:Q", title="Injected")],
    )
    return alt.layer(base.mark_line(strokeWidth=2), base.mark_point(size=70, filled=True)).properties(height=240)
