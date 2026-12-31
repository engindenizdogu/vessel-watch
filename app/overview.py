"""Overview page: what the project does, how the data flows, and how each result is computed. Thresholds and
settings are read from config.yaml, so the text follows the configuration; scores live on the Models page."""

import math

import streamlit as st

from app.charts import card_row, how_to_read, tag
from app.forecasts import forecast_model
from app.queries import available_days, gate_rates, row_count
from models.forecast import MODEL_NAMES, TOD
from pipeline.config import load_config

cfg = load_config()
dash, box, g, o, f, ev = (cfg[k] for k in ["dashboard", "harbor_bbox", "signal_gap", "offroute", "forecast", "evaluation"])
target = cfg["gates"]["target"]


@st.cache_data(ttl=3600, show_spinner=False)
def facts() -> tuple[int, int, float | None]:
    """Cleaned NOAA days and reports, and the forecast target's crossings per day in that history (None before
    `make gates`)."""
    clean = cfg["paths"]["clean"]
    days, reports = len(available_days(clean)), row_count(clean)
    rates = gate_rates(cfg["paths"]["crossings_hourly"], target["groups"])
    if rates.empty:
        return days, reports, None
    row = rates[(rates["gate"] == target["gate"]) & (rates["direction"] == target["direction"])]
    return days, reports, float(row["ships"].iloc[0]) if len(row) else None


days, reports, per_day = facts()
north_km = (box["lat_max"] - box["lat_min"]) * 111.2
east_km = (box["lon_max"] - box["lon_min"]) * 111.32 * math.cos(math.radians((box["lat_min"] + box["lat_max"]) / 2))


def bullets(text: str) -> None:
    st.markdown(text, unsafe_allow_html=True)


def in_short(text: str) -> None:
    """A method tab's one-sentence summary, in a box at its top."""
    st.info(text, icon=":material/summarize:")


def plain(name: str) -> str:
    """A model name inside a sentence: lowercase, except proper nouns ("Poisson regression")."""
    return name if name.startswith("Poisson") else name[0].lower() + name[1:]


def type_codes(ranges: list[list[int]]) -> str:
    return ", ".join(f"{a}" if a == b else f"{a}-{b}" for a, b in ranges)


# Process boxes tinted, stored data as white cylinders, Kafka in the masthead navy, the dashboard in vessel blue.
# Two shaded regions: what runs offline on the laptop and what runs live on the server. Right-angled arrows
# (splines=ortho), which cannot carry labels, so the producers are named in the legend. Fixed colors that read on
# the light and the dark page background.
PIPELINE = """
digraph {
  rankdir=LR; bgcolor="transparent"; nodesep=0.3; ranksep=0.45; pad=0.05; splines=ortho;
  node [shape=box, style="rounded,filled", fillcolor="#e3ebf1", color="#8ea6ba", fontname="Helvetica",
        fontsize=13, fontcolor="#14283c", margin="0.12,0.06"];
  edge [color="#7a8fa1", arrowsize=0.6, penwidth=1.2, fontname="Helvetica", fontsize=11, fontcolor="#7a8fa1"];
  subgraph cluster_offline {
    label="Offline (laptop)"; labeljust=l; style="rounded,filled"; fillcolor="#f4f6f8"; color="#d5dde4";
    fontname="Helvetica"; fontsize=12; fontcolor="#5b6b79";
    noaa; tides; batch; clean; jobs; learned;
  }
  subgraph cluster_live {
    label="Live (server)"; labeljust=l; style="rounded,filled"; fillcolor="#eef4fb"; color="#cddcec";
    fontname="Helvetica"; fontsize=12; fontcolor="#5b6b79";
    ais; kafka; stream; serving; history; app;
    {rank=same; stream; serving}  // positions and alerts directly under the stream
  }
  ais [label="AISStream\\nlive feed"];
  noaa [label="NOAA archive\\ndaily CSVs"];
  tides [label="NOAA tide\\npredictions"];
  batch [label="Spark batch\\ncleaning"];
  clean [label="Clean history\\nParquet", shape=cylinder, fillcolor="#ffffff"];
  jobs [label="Batch jobs: gates,\\ngaps, lanes, training"];
  learned [label="Lanes, spots,\\nmodel files", shape=cylinder, fillcolor="#ffffff"];
  kafka [label="Kafka\\nais.raw", fillcolor="#12304d", color="#12304d", fontcolor="#f3f6f9"];
  stream [label="Spark Structured\\nStreaming"];
  serving [label="Positions,\\nalerts", shape=cylinder, fillcolor="#ffffff"];
  history [label="Live\\nhistory", shape=cylinder, fillcolor="#ffffff"];
  app [label="Dashboard\\nDuckDB reads", fillcolor="#2a78d6", color="#2a78d6", fontcolor="#ffffff"];
  ais -> kafka;
  noaa -> batch -> clean;
  clean -> kafka;
  clean -> jobs -> learned;
  tides -> jobs;
  tides -> app [style=dashed, constraint=false];
  kafka -> stream;
  serving -> stream [dir=back];  // drawn as stream -> serving; declared reversed to place serving below
  serving -> app;
  stream -> history -> app;
  learned -> stream [style=dashed, constraint=false];
  learned -> app [style=dashed, constraint=false];
}
"""

area = f"about {north_km:.0f} by {east_km:.0f} km"
# AISStream closed on December 31, 2026: on the server, the simulation took the live producer's place.
sim = cfg["simulation"]
pace = ("in real time, so the Live page's clock shows the real time of day on a past date" if sim["speed"] == 1
        else f"{sim['speed']:g} times faster than real time")
SIMULATION = "" if not sim["enabled"] else f"""
- **Simulation:** AISStream closed on December 31, 2026, so on the server a simulation now takes the live
  producer's place: it plays the clean history in a loop through the same topic and streaming job
  (`make simulate`), {pace}."""
bullets(f"""
Ships broadcast their position, speed, and course every few seconds to few minutes over AIS (the Automatic
Identification System). Vessel Watch collects these reports for New York Harbor and its approaches from two sources,
days sampled from NOAA's AIS archive (2023 and July to December 2024) and a live feed, for three tasks:
""")
card_row([
    ("Clean", "Both sources into one table with Spark, with the same code for history and the live stream."),
    ("Forecast", "How many cargo ships and tankers will enter the harbor from the sea, a day ahead."),
    ("Flag", f"Vessels that go silent or sail outside the usual shipping lanes, as {tag('alert', 'alerts')} on the "
             "Live page."),
])
m1, m2, m3, m4 = st.columns(4)
m1.metric("NOAA days cleaned", f"{days:,}",
          help=f"Mostly {cfg['history']['blocks']} random blocks of {cfg['history']['block_days']} consecutive days; "
          f"{len(cfg['history']['skip_days'])} days damaged at the source are skipped")
m2.metric("Reports cleaned", f"{reports / 1e6:.1f} M" if reports else "n/a", help="Position reports in the harbor box")
m3.metric("Area", f"{north_km:.0f} × {east_km:.0f} km", help="North-south by east-west")
m4.metric("Ships entering a day", f"about {per_day:.0f}" if per_day else "n/a",
          help="Cargo ships and tankers crossing the sea entrance inbound, on average in the NOAA history: the "
          "forecast's target")
st.caption("Questions? The chat button at the bottom right of every page answers questions about the project, with a "
           f"small AI model ({cfg['chat']['model']} on OpenRouter) that knows only a written briefing on it.")

st.subheader("How the data flows")
st.graphviz_chart(PIPELINE, width="stretch")
st.caption("""
- Gray region: runs offline, on a laptop. Blue region: runs live, on the server.
- Solid arrows: reports flowing through. Into Kafka: the live producer (from AISStream) and the replay producer (from
  the clean history).
- Dashed arrows: learned tables, model files, and tide predictions, copied to the server and read when the stream
  or the dashboard starts.
""")
how_to_read(f"""
- **Live:** a producer reads AISStream over a WebSocket and sends each message to the Kafka topic
  `{cfg['kafka']['topic_raw']}`, keyed by the vessel's MMSI (its radio ID), so each vessel's reports stay in order
  on one of {cfg['kafka']['partitions']} partitions.{SIMULATION}
- **Streaming:** one Spark Structured Streaming job reads the topic every {cfg['stream']['trigger_seconds']} s,
  cleans the reports, runs both detectors, and writes positions and alerts to Parquet. It also keeps every live
  report as history, compacted once an hour into one file per day.
- **History:** NOAA publishes one CSV per day for all US waters (about 1 GB). A Spark batch job crops each day to
  the harbor and cleans it into Parquet files by date. Batch jobs then count gate crossings, learn shutdown spots
  and ship lanes, and train the forecast; the stream reads the learned lanes (dashed lines).
- **Replay:** cleaned history goes back through the same topic and streaming job, {cfg['replay']['speed']} times
  faster than real time, so the live path can be checked against the batch results. A replay demo runs Kafka and the
  stream on the laptop too: the diagram shows where each part runs for the public site.
- **Dashboard:** reads the Parquet through DuckDB, read-only. The stream never writes to DuckDB, which allows only
  one writer at a time.
- **One cleaning module** (`pipeline/clean.py`) serves the batch job, the stream, and training, so the forecast
  is always given data cleaned the way its training data was.
""")

st.subheader("How it works")
cleaning, gates, forecast, gaps, offroute, testing = st.tabs(
    ["Cleaning", "Gates", "Forecast", "Signal gaps", "Off-route", "Testing"])

c = cfg["cleaning"]
with cleaning:
    in_short("Seven steps, the same code for history and the live stream: crop to the harbor box, drop broken and "
             "non-ship reports, blank the \"not available\" codes, then drop duplicates and impossible jumps.")
    bullets(f"""
Each step runs in this order, and the batch job logs the row count after each one so data loss is visible:

1. **Crop to the harbor box** (latitude {box['lat_min']:.2f} to {box['lat_max']:.2f}, longitude
   {box['lon_min']:.2f} to {box['lon_max']:.2f}). First, so every later step reads less data; it also drops
   the "not available" positions (91, 181).
2. **Drop reports missing a key:** a timestamp, MMSI, latitude, or longitude.
3. **Keep ship MMSIs only:** 9 digits from {c['mmsi_min']:,} to {c['mmsi_max']:,} (first digit 2-7). Base stations,
   buoys and other aids to navigation, handhelds, and search-and-rescue units are dropped.
4. **Blank the "not available" codes:** speed 102.3, course 360, heading 511.
5. **Tidy vessel names:** trim spaces; a blank name becomes empty.
6. **Drop duplicates:** one report per MMSI and timestamp.
7. **Drop position spikes:** a report whose implied speed (distance over time) from both the previous and the
   next report of that vessel is over {c['max_implied_knots']} knots. Checking both sides drops a single bad fix
   without dropping the good report after it.

Steps 1-5 look at one report at a time, so the stream runs them on every message. Steps 6 and 7 need each
vessel's other reports: live data gets them in the hourly compaction into live history.
""")

lines = cfg["gates"]["lines"]
groups = cfg["vessel_groups"]
with gates:
    in_short(f"A crossing is two consecutive reports of a vessel, at most {cfg['gates']['max_gap_minutes']} minutes "
             "apart, whose straight track crosses a line across a harbor entrance; it is in when it ends on the "
             "harbor side.")
    bullets(f"""
- A {tag("gate", "gate")} is a line across one of the harbor's {len(lines)} entrances:
  {"; ".join(l['label'] for l in lines)}.
- A **crossing** is two consecutive reports of one vessel, at most {cfg['gates']['max_gap_minutes']} minutes apart,
  whose straight track crosses the line. It is **in** when the track ends on the harbor side, **out** otherwise.
- Crossings are counted per hour, gate, direction, and vessel group, with zero for hours without any. Groups come
  from the AIS ship type: cargo {type_codes(groups['cargo'])}, tanker {type_codes(groups['tanker'])},
  passenger {type_codes(groups['passenger'])}, tug and tow {type_codes(groups['tug_tow'])}.
- An hour with {f['max_outage_minutes']} or more minutes of feed outage (see signal gaps) counts as missing, not
  as an hour with few ships.
""")

TIDE_INPUTS = ("; and the tide at Sandy Hook from NOAA's predictions (published years ahead): the predicted water "
               "level and where the bin falls in the tidal cycle" if f["tides"] else "")
served = forecast_model(dash["forecast_bin_hours"])
bins = " and ".join(f"{b}-hour" for b in f["bin_hours"])
with forecast:
    in_short(f"Cargo ships and tankers entering at the sea entrance per {dash['forecast_bin_hours']}-hour period, a "
             f"day ahead, from the time of day and week, recent counts{', and the tide' if f['tides'] else ''}: three "
             "Poisson models against four baselines, tested on later days than they were trained on.")
    bullets(f"""
- **Target:** cargo ships and tankers entering at the sea entrance gate, per {bins} bin. The Live page shows the
  {dash['forecast_bin_hours']}-hour forecast.
- **A day ahead:** every input of a bin comes from bins that started {f['horizon_hours']} hours or more before it,
  so a forecast made now covers the next {f['horizon_hours']} hours without using anything it could not know.
- **Inputs:** hour of day and day of week; the count at the same time a day and a week earlier; the mean at that
  time over the last 7 days; the mean of the last day and of the last week{TIDE_INPUTS}.
- **Models:** {", ".join(plain(m) for m in MODEL_NAMES.values())}, all predicting the expected count of a Poisson
  distribution, which suits small counts that are often zero. Their settings are fixed in advance, not tuned on
  the test days. The Live page uses the {plain(MODEL_NAMES[f['serving_model']])}.
- **Likely range:** a Poisson mean also gives a range of counts, from the smallest to the largest that leave at
  most {(1 - f['range_level']) / 2:.0%} of the probability on either side, so at least {f['range_level']:.0%} in
  between (mean 1.5 ships: 0 to 3). It is checked on the test days by how often the actual count lands inside.
- **Split by time, never shuffled:** trained on the days before {cfg['split']['test_start']:%B %d, %Y}, tested on
  the days from then on. After testing, each model is refitted on all days and saved as a new version.
- **Baselines to beat:** the same time last week, the same time yesterday, the mean at that time of day over the
  training days, and always zero.
- **Scores** over the $n$ test bins, with forecast $\\hat y_i$ and actual count $y_i$ (lower is better; RMSE
  weighs big misses more):
""")
    st.latex(r"\text{MAE} = \frac{1}{n}\sum_{i=1}^{n} \lvert \hat y_i - y_i \rvert"
             r"\qquad \text{RMSE} = \sqrt{\frac{1}{n}\sum_{i=1}^{n} (\hat y_i - y_i)^2}")
if served is not None:
    scores = {r["forecast"]: r["MAE"] for r in served["test_scores"]["all_test_bins"]}
    model, tod = scores["model"], scores[TOD]
    verdict = "below" if model < tod else "not below"
    forecast.markdown(f"""
- **Result:** on the test days, the MAE of the {plain(MODEL_NAMES[f['serving_model']])} model
  ({served['bin_hours']}-hour bins) is {model:.3f}, {verdict} the time-of-day mean's {tod:.3f}. Every score is on
  the Models page.
""")

with gaps:
    in_short(f"A regular reporter that goes quiet longer than max({g['min_moving_seconds'] // 60} or "
             f"{g['min_stopped_seconds'] // 60} minutes, {g['interval_multiplier']} × its usual interval), unless it "
             "was near the edge, the feed itself was down, or the data ended. Gaps at known shutdown berths are "
             "labeled routine.")
    bullets(f"""
- **Who:** Class A vessels (the larger ships, which report a navigational status) that were reporting regularly:
  {g['regular_reports']} or more reports in the {g['regular_window_seconds'] // 60} minutes before.
- **Alert:** the vessel stays silent longer than its threshold, set by its state at the last report and by how
  often it usually reports:
""")
    st.latex(rf"\text{{threshold}} = \max\big(m_{{\text{{state}}}},\ {g['interval_multiplier']} \times "
             rf"\text{{median of its last {g['median_intervals']} report intervals}}\big)")
    bullets(f"""
- **States:** moving at {g['moving_knots']:g} knot or more ($m$ = {g['min_moving_seconds'] // 60} min) or stopped,
  which includes anchored and moored ($m$ = {g['min_stopped_seconds'] // 60} min).
- **Not raised:** for a vessel last seen within {g['edge_km']:g} km of the box edge (it probably left), past the
  end of the data, or across a **feed outage**, a minute with fewer than {g['outage_fraction']:.0%} of the day's
  median reports per minute, or none (the archive has some).
- **Shutdown spots:** berths where vessels routinely switch AIS off, learned from history: grid cells of
  {g['spot_cell_deg']}° (about 200 m) where {g['spot_min_vessels']} or more vessels went silent for
  {g['spot_min_silence_seconds'] // 3600} hour or more and came back within {g['spot_max_move_km'] * 1000:.0f} m.
  Gaps that start at one are labeled routine and hidden by default.
- **In the stream**, Spark keeps each vessel's recent report times as state (`applyInPandasWithState`). A gap is
  the absence of messages, so a timer raises it: an event-time timeout fires once the stream's clock (the newest
  report, less {cfg['stream']['watermark_seconds'] // 60} minutes for late messages) passes the threshold.
""")

with offroute:
    in_short(f"A cargo ship or tanker under way in a grid cell where no such ship moved, in it or its 8 neighbours, "
             "during the training days: a learned map of where big ships sail.")
    bullets(f"""
- **Ship lanes**, learned from the training days: the harbor is divided into grid cells of {o['cell_deg']}°
  (about 560 by 420 m); a cell is in a lane when a cargo ship or tanker moved through it at {o['min_knots']:g} knots
  or more.
- **Alert:** a cargo ship or tanker under way in a cell where no such ship moved, in the cell or any of its 8
  neighbours. Flagged reports of one ship at most {o['episode_gap_minutes']} minutes apart are one alert.
- Other vessels are not checked: pleasure boats, tugs, and ferries go anywhere or keep their own routes.
""")

with testing:
    in_short("No labels exist for real anomalies, so known ones are planted in in-memory copies of the test days and "
             "run through the unchanged rules; a learned isolation forest gets the same number of alerts for "
             "comparison.")
    bullets(f"""
- AIS has no labels for real anomalies, so known ones are **injected** into copies of test-day traffic held in
  memory (never into stored data) and run through the unchanged rules:
  silences of {min(ev['gap_minutes'])} to {max(ev['gap_minutes'])} minutes made by deleting reports, and
  {ev['route_minutes']}-minute stretches of a ship's track shifted {min(ev['shift_meters']):,} to
  {max(ev['shift_meters']):,} m sideways.
- **Detection rate:** the share of injected anomalies a detector raises. **Alerts on unmodified traffic:** an
  upper bound on false alerts, since some may be real.
- The shutdown spots and ship lanes used in the test are learned from the training days only, so no test day
  shapes the rules it is scored on.
- An **isolation forest**, a learned anomaly detector, gets the same alert budget as each rule for comparison.
  Results on the Models page.
""")

st.subheader("Built with")
st.markdown("""
| Part | Tools |
| :-- | :-- |
| Processing | Apache Spark 3.5 (PySpark), batch and Structured Streaming |
| Messaging | Apache Kafka 4.3, one broker in Docker |
| Storage and queries | Parquet files by date, DuckDB |
| Models | pandas, scikit-learn |
| Dashboard | Streamlit, pydeck (map), Altair (charts) |
| Hosting | One Azure virtual machine runs the live side; batch jobs and training run offline |
""")
st.caption("Sources: [NOAA MarineCadastre AIS archive](https://hub.marinecadastre.gov/pages/vesseltraffic) and "
           "[AISStream](https://aisstream.io/); details in the Data Dictionary.")
