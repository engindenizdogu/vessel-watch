"""Models page, in two tabs. Arrival forecast: the model's test results against the baselines, what it relies on,
how its forecasts compare with what came in on the live feed, and every saved version. Anomaly detectors: their
detection rates on injected anomalies and alert rates on unmodified traffic (`make evaluate`)."""

import json
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from app.charts import detection_chart, forecast_chart, importance_chart, rolling_chart, tag, test_block_chart
from app.forecasts import all_models, forecast_data, forecast_model
from models.forecast import MODEL_NAMES, TOD, poisson_range, range_coverage, rolling_summary, tide_effect
from pipeline.config import load_config

cfg = load_config()
dash = cfg["dashboard"]
TZ = dash["timezone"]
LIVE_DAYS = 7
LEVEL = cfg["forecast"]["range_level"]
FEATURES = {
    "hour_of_day": "Hour of day",
    "day_of_week": "Day of week",
    "same_time_last_day": "Same time, a day earlier",
    "same_time_last_week": "Same time, a week earlier",
    "same_time_mean_7d": "Same time, mean of the last 7 days",
    "mean_last_day": "Mean of the last day",
    "mean_last_week": "Mean of the last week",
    "tide_level": "Tide: predicted water level",
    "tide_sin": "Tide: place in the cycle (sine)",
    "tide_cos": "Tide: place in the cycle (cosine)",
}


def scores(saved: dict, which: str) -> pd.DataFrame:
    return pd.DataFrame(saved["test_scores"][which]).set_index("forecast")


def bullets(text: str) -> None:
    """Markdown bullets that may hold colored `tag`s."""
    st.markdown(text, unsafe_allow_html=True)


def notes(text: str) -> None:
    """Small bullets under a chart or table."""
    st.caption(text, unsafe_allow_html=True)


MODEL, TOD_MEAN, ACTUAL = tag("forecast", "Model", "━"), tag("baseline", "Time-of-day mean", "┅"), tag("actual", "Actual", "▮")
RANGE = tag("range", "Likely range", "▮")


def compare_models(bin_hours: int, kinds: list[str]) -> None:
    """The newest model of each kind against the time-of-day mean, on every test bin."""
    rows, tod = [], None
    for kind in kinds:
        wide = scores(forecast_model(bin_hours, kind), "all_test_bins")
        tod = wide.loc[TOD]
        rows.append({"Model": MODEL_NAMES[kind], "MAE": wide.loc["model", "MAE"], "RMSE": wide.loc["model", "RMSE"]})
    rows.append({"Model": "Time-of-day mean (baseline)", "MAE": tod["MAE"], "RMSE": tod["RMSE"]})
    table = pd.DataFrame(rows).round(3)
    best = table.loc[table["MAE"].idxmin(), "Model"]
    st.markdown("**Models compared**")
    st.dataframe(table, hide_index=True, width="stretch")
    notes(f"""
- Every test bin, in ships per bin; lower is better. Lowest MAE: **{best}**.
- Differences of a few thousandths are within noise at this test size.
""")


@st.cache_data(ttl=600)
def rolling_scores() -> pd.DataFrame | None:
    """Per-block scores of the rolling-origin evaluation (`make rolling`); None if it has not run."""
    path = cfg["paths"]["eval"] / "forecast_rolling.parquet"
    return pd.read_parquet(path) if path.exists() else None


def rolling_section(bin_hours: int) -> None:
    """The rolling-origin evaluation for `bin_hours` bins: each model against the time-of-day mean, block by block."""
    st.markdown("**Across the test blocks (rolling origin)**")
    both = rolling_scores()
    both = None if both is None else both[both["bin_hours"] == bin_hours]
    tides = cfg["forecast"]["tides"]
    rows = None if both is None else both[(both["scope"] == "every bin") & (both["tides"] == tides)]
    if rows is None or rows.empty:
        st.info("Not run yet for this bin size and these inputs: run `make rolling`.")
        return
    summary = rolling_summary(rows).set_index("forecast")
    models = [name for name in MODEL_NAMES.values() if name in summary.index]
    n = int(summary.loc[TOD, "blocks"])
    mae = rows.pivot(index="fold", columns="forecast", values="MAE")
    span = pd.Timedelta(days=cfg["history"]["block_days"] - 1)
    labels = {fold: f"{fold:%b %d} to {fold + span:%b %d, %Y}" for fold in mae.index}
    blocks = pd.DataFrame([{
        "model": m, "block": labels[fold], "diff": mae.loc[fold, m] - mae.loc[fold, TOD],
        "model_mae": mae.loc[fold, m], "tod_mae": mae.loc[fold, TOD],
    } for m in models for fold in mae.index])
    means = pd.DataFrame([{"model": m, "diff": summary.loc[m, "MAE vs time-of-day"],
                           "better": f"{summary.loc[m, 'blocks better']} of {n} blocks"} for m in models])
    st.altair_chart(rolling_chart(blocks, means), width="stretch")
    table = pd.DataFrame([{
        "Forecast": name if name != TOD else "Time-of-day mean (baseline)",
        "MAE": summary.loc[name, "MAE"], "RMSE": summary.loc[name, "RMSE"],
        **({"MAE vs time-of-day": summary.loc[name, "MAE vs time-of-day"], "± sd": summary.loc[name, "difference sd"],
            "Lower MAE in": f"{summary.loc[name, 'blocks better']} of {n}"} if name != TOD else {}),
    } for name in [*models, TOD]]).round(3)
    st.dataframe(table, hide_index=True, width="stretch")
    always = [m for m in models if summary.loc[m, "blocks better"] == n]
    verdict = (f"Only the {' and the '.join(m.lower() for m in always)} beat the time-of-day mean in every block."
               if always else "No model beats the time-of-day mean in every block.")
    notes(f"""
- Each of the {n} sampled blocks of {cfg['history']['block_days']} days from {cfg['split']['test_start']:%B %d, %Y}
  on is tested in turn, after training only on the days before it; MAE and RMSE are means over the blocks.
- {tag("range", "Dots", "●")}: one block each; {tag("forecast", "tick", "┃")}: the mean. Left of the dashed line is
  better than the time-of-day mean. A model with dots on both sides has no reliable edge.
- {verdict} Blocks differ in how busy they are, so the difference within each block, and its spread (± sd), is
  the fairer comparison.
""")
    if tides and both["tides"].nunique() == 2:
        effect = tide_effect(both)
        st.markdown("**What the tide inputs add**")
        st.dataframe(pd.DataFrame({
            "Model": effect["forecast"], "MAE without tides": effect["without"], "MAE with tides": effect["with tides"],
            "Difference": effect["difference"], "± sd": effect["difference sd"],
            "Lower MAE in": [f"{b} of {n}" for b, n in zip(effect["blocks better"], effect["blocks"])],
        }).round(3), hide_index=True, width="stretch")
        notes("""
- The same blocks, run without and with the tide inputs: NOAA's predicted water level at Sandy Hook and where the
  bin falls in the tidal cycle. Predictions are published years ahead, so a day-ahead forecast may use them.
- Ships drawing the most water time the channel with the tide: arrivals peak 1.5 to 2.5 hours before high water.
  The tidal cycle (12.4 hours) drifts against the clock, so the time-of-day mean cannot see this.
""")


def score_table(table: pd.DataFrame) -> pd.DataFrame:
    return table.rename_axis("Forecast").reset_index().rename(columns={"bins": "Bins"}).round(3)


def forecast_tab() -> None:
    models = all_models()
    if not models:
        st.info("No saved model yet. Run `make gates`, then `make train`.")
        return

    bullets(f"""
- **Forecasts** cargo ships and tankers entering at the sea entrance gate, per time bin, a day ahead.
- **Three models**, trained offline (`make train`) on the NOAA history with the same features: gradient-boosted
  trees, Poisson regression, and a random forest. The Live page uses the
  {MODEL_NAMES[cfg['forecast']['serving_model']].lower()}.
- **Tested** on the days from {cfg['split']['test_start']:%B %d, %Y} on, after training only on earlier days.
- **The bar to beat:** the {TOD_MEAN}, the average count at that time of day in the training days.
""")
    bins = sorted({m["bin_hours"] for m in models})
    default = bins.index(dash["forecast_bin_hours"]) if dash["forecast_bin_hours"] in bins else 0
    bin_hours = st.radio("Bin size", bins, index=default, horizontal=True, format_func=lambda b: f"{b} hour{'s' * (b > 1)}",
                         help="A model is trained for each bin size; the Live page shows the "
                         f"{dash['forecast_bin_hours']}-hour one")
    kinds = [k for k in MODEL_NAMES if forecast_model(bin_hours, k) is not None]
    compare_models(bin_hours, kinds)
    rolling_section(bin_hours)
    serving = cfg["forecast"]["serving_model"]
    kind = st.radio("Model", kinds, index=kinds.index(serving) if serving in kinds else 0, horizontal=True,
                    format_func=MODEL_NAMES.get, help="Shows the chosen model's details below")
    saved = forecast_model(bin_hours, kind)
    wide = scores(saved, "all_test_bins")
    model, tod = wide.loc["model"], wide.loc[TOD]
    name = MODEL_NAMES[kind].lower() + " model"

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Model MAE", f"{model['MAE']:.3f}", f"{model['MAE'] - tod['MAE']:+.3f} vs time-of-day mean",
              delta_color="inverse", help="Mean absolute error on every test bin, in ships per bin; lower is better")
    c2.metric("Model RMSE", f"{model['RMSE']:.3f}", f"{model['RMSE'] - tod['RMSE']:+.3f} vs time-of-day mean",
              delta_color="inverse", help="Root mean squared error on every test bin; weighs big misses more")
    c3.metric("Training bins", f"{saved.get('train_bins', 'n/a'):,}" if "train_bins" in saved else "n/a")
    c4.metric("Test bins", f"{int(model['bins']):,}")
    beats = model["MAE"] < tod["MAE"] and model["RMSE"] < tod["RMSE"]
    margin = min(1 - model["MAE"] / tod["MAE"], 1 - model["RMSE"] / tod["RMSE"])
    if beats and margin < 0.02:
        st.info(f"On the test days the {name} beats the time-of-day mean on both MAE and RMSE, but by under 2%: "
                "within noise at this test size.")
    elif beats:
        st.success(f"On the test days the {name} beats the time-of-day mean on both MAE and RMSE.")
    else:
        st.warning(f"On the test days the {name} does not beat the time-of-day mean on both MAE and RMSE. More "
                   "history should help; this is reported as is.")
    notes(f"""
- Version {saved['file']}, trained on {saved['trained_on'][0][:10]} to {saved['trained_on'][1][:10]}.
- Scores come from the fit on the days before {saved['test_start']}; the saved model is refitted on all days.
""")

    st.subheader("Test days: forecast against actual")
    if "test_forecasts" in saved:
        tested = saved["test_forecasts"].copy()
        tested["low"], tested["high"] = poisson_range(tested["model"], LEVEL)
        st.altair_chart(test_block_chart(tested, bin_hours, TZ, TOD), width="stretch")
        cover = range_coverage(tested["actual"], tested["model"], LEVEL)
        r1, r2, r3 = st.columns(3)
        r1.metric("Actual counts in the likely range", f"{cover['inside']:.0%}",
                  help=f"Share of test bins whose actual count fell inside the model's {LEVEL:.0%} likely range")
        r2.metric("Expected if Poisson", f"{cover['expected']:.0%}",
                  help="The share a Poisson count with the forecast mean would put inside, averaged over the test bins")
        r3.metric("Test bins", f"{cover['bins']:,}")
        notes(f"""
- {ACTUAL}: ships that came in per {bin_hours}-hour bin; {MODEL}: its forecast; {TOD_MEAN}: the baseline.
- {RANGE}: the counts a Poisson count with the forecast mean reaches with at least {LEVEL:.0%} probability. Counts
  are whole and small, so the range holds more than {LEVEL:.0%}; the check is whether the actual counts land
  inside as often as a Poisson count would. Fewer would mean arrivals vary more than the model assumes.
- The test days are blocks of consecutive days, so the chart jumps between blocks.
""")
    else:
        st.info("This model was saved before test forecasts were stored. Run `make train` to see them.")

    st.subheader("Scores on the test days")
    left, right = st.columns(2)
    with left:
        st.dataframe(score_table(wide), hide_index=True, width="stretch")
        notes("Every test bin, in ships per bin; lower is better.")
    with right:
        st.dataframe(score_table(scores(saved, "shared")), hide_index=True, width="stretch")
        notes("""
- Only bins with a value a week earlier, so every baseline can be scored.
- "Always zero" shows how much MAE rewards forecasting no ships.
""")

    st.subheader("What the model relies on")
    if "importance" in saved:
        importance = saved["importance"].assign(label=lambda d: d["feature"].map(FEATURES).fillna(d["feature"]))
        st.altair_chart(importance_chart(importance), width="stretch")
        notes("""
- How much the model's error grows when one feature is shuffled (test days, 10 shuffles).
- Near zero: the feature adds nothing the others don't already give.
- When hour of day dominates, the model is close to a time-of-day profile, so the time-of-day mean is hard to beat.
""")
    else:
        st.info("This model was saved before feature importance was stored. Run `make train` to see it.")

    st.subheader(f"On the live feed, last {LIVE_DAYS} days")
    now = datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    window, known = forecast_data("Live", now, bin_hours, LIVE_DAYS * 24, kind)
    past = window[~window["future"]].dropna(subset=["actual"])
    if past.empty:
        st.info(f"No complete bins of live data in the last {LIVE_DAYS} days here. The live history is kept where the "
                "live pipeline runs (`data/live/history/`); on the server, this section fills in as it runs.")
    else:
        errors = {"model": (past["forecast"] - past["actual"]).abs().mean()}
        if "time_of_day_means" in saved:
            tod_live = past["bin"].dt.strftime("%H:%M").map(saved["time_of_day_means"])
            errors["tod"] = (tod_live - past["actual"]).abs().mean()
        cover = range_coverage(past["actual"], past["forecast"], LEVEL)
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Bins with live data", f"{len(past)}", help="Complete bins without a feed outage")
        m2.metric("Model MAE (live)", f"{errors['model']:.3f}")
        m3.metric("Time-of-day mean MAE (live)", f"{errors['tod']:.3f}" if "tod" in errors else "n/a")
        m4.metric("In the likely range (live)", f"{cover['inside']:.0%}",
                  help=f"Share of live bins whose actual count fell inside the model's {LEVEL:.0%} likely range; "
                  f"{cover['expected']:.0%} if counts were Poisson with the forecast mean")
    st.altair_chart(forecast_chart(window, TZ, now), width="stretch")
    notes(f"""
- {tag("forecast", "Forecast", "━")} made a day before each bin, with its {RANGE}, against {tag("actual", "actual", "▮")} live gate crossings.
- {known} of the last 8 days have live data. Live data come from AISStream, training from NOAA: this checks
  whether the model carries over.
""")

    st.subheader("Saved versions")
    versions = pd.DataFrame([{
        "Version": m["file"], "Model": MODEL_NAMES.get(m["kind"], m["kind"]), "Bin size": f"{m['bin_hours']} h",
        "Trained on": f"{m['trained_on'][0][:10]} to {m['trained_on'][1][:10]}", "Test from": m["test_start"],
        "Model MAE": scores(m, "all_test_bins").loc["model", "MAE"], "Time-of-day MAE": scores(m, "all_test_bins").loc[TOD, "MAE"],
        "Model RMSE": scores(m, "all_test_bins").loc["model", "RMSE"], "Time-of-day RMSE": scores(m, "all_test_bins").loc[TOD, "RMSE"],
    } for m in models]).round(3)
    st.dataframe(versions, hide_index=True, width="stretch")
    notes(f"""
- Every model `make train` saved, newest first. The Live page uses the newest
  {MODEL_NAMES[cfg['forecast']['serving_model']].lower()} for {dash['forecast_bin_hours']}-hour bins.
- Versions with a different "Test from" were tested on different days.
""")


@st.cache_data(ttl=600)
def evaluation() -> dict | None:
    """The detector evaluation summary from `make evaluate`; None if it has not run."""
    path = cfg["paths"]["eval"] / "summary.json"
    return json.loads(path.read_text()) if path.exists() else None


def forest_table(rule: list[dict], forest: list[dict] | None, setting: str, label: str, budget: int | None) -> None:
    """The rule's detection rate beside the isolation forest's, per injected setting (all vessel states together),
    when `make evaluate` has scored the forest."""
    if not forest:
        return
    def rates(rows: list[dict]) -> pd.Series:
        t = pd.DataFrame(rows).groupby(setting)[["detected", "injected"]].sum()
        return t["detected"] / t["injected"]
    table = pd.DataFrame({"Rule": rates(rule), "Isolation forest": rates(forest)}).rename_axis(label)
    st.markdown("**Against an isolation forest**")
    st.dataframe((table * 100).round(0).astype(int).astype(str) + "%", width="stretch")
    notes(f"""
- An isolation forest learns what normal reports look like from 14 training days and flags the easiest to isolate.
- Same alert budget as the rule: it may flag {budget:,} unmodified test reports, as many as the rule raised.
- It finds unusual combinations, not unusual behavior: its budget goes mostly to slow-reporting stopped vessels,
  so the rule, built for the question, catches far more.
""")


def detectors_tab() -> None:
    bullets(f"""
- Both {tag("alert", "detectors")} are rules (Live page, Data Dictionary).
- AIS data has no labels for real anomalies, so known ones are **injected**: planted in copies of normal
  test-day traffic and run through the unchanged rules (`make evaluate`).
- **Detection rate:** the share of planted anomalies a detector raises.
- **Alerts on unmodified traffic:** an upper bound on false alerts, since some may be real.
""")
    e = evaluation()
    if e is None:
        st.info("No evaluation yet. Run `make evaluate` (after `make gaps` and `make offroute`).")
        return
    s = e["settings"]
    gap, route = e["gap"], e["offroute"]

    st.subheader("Signal gaps")
    m1, m2, m3 = st.columns(3)
    long_rates = [r for r in gap["detection"] if r["minutes"] >= 30]
    caught = sum(r["detected"] for r in long_rates) / sum(r["injected"] for r in long_rates)
    m1.metric("Detected, silences of 30 min or more", f"{caught:.0%}", help="Moving and stopped vessels together")
    m2.metric("Alerts on unmodified traffic", f"{gap['unmodified']['per_day']:.0f} a day",
              help="Gaps outside shutdown spots on the test days; an upper bound on false alerts")
    m3.metric("Per 100 vessel-days", f"{gap['unmodified']['per_100_vessel_days']:.1f}",
              help=f"Over {gap['unmodified']['vessel_days']:,} Class A vessel-days")
    rates = pd.DataFrame(gap["detection"]).assign(series=lambda d: d["state"].str.capitalize())
    st.altair_chart(detection_chart(rates, "minutes", "Silence injected (minutes)"), width="stretch")
    g = cfg["signal_gap"]
    notes(f"""
- Planted by deleting {s['injections']} stretches of reports per length, where the vessel was reporting normally.
- The rule waits {g['min_moving_seconds'] // 60} min for a {tag("vessel", "moving", "")} vessel and
  {g['min_stopped_seconds'] // 60} min for a {tag("baseline", "stopped", "")} one, so shorter silences are not meant to be caught.
- Longer ones missed are the rule's own exclusions: near the edge of the tracked area, across a feed outage, or not
  yet reporting regularly.
""")
    shown = pd.DataFrame(gap["detection_outside_spots"]).set_index("minutes")
    table = (pd.DataFrame(gap["detection"]).pivot(index="minutes", columns="state", values="rate")
             .rename(columns=str.capitalize).assign(**{"Outside shutdown spots": shown["rate"]})
             .rename_axis(index="Silence (minutes)", columns=None))
    st.dataframe((table * 100).round(0).astype(int).astype(str) + "%", width="stretch")
    notes("""
- "Outside shutdown spots": only the gaps the dashboard shows by default.
- Silences planted at a berth where vessels routinely switch AIS off are detected but hidden as routine.
""")

    forest_table(gap["detection"], gap.get("forest_detection"), "minutes", "Silence (minutes)",
                 gap["unmodified"].get("forest_budget"))

    st.subheader("Off-route")
    m1, m2, m3 = st.columns(3)
    by_shift = {r["meters"]: r for r in route["detection"]}
    for col, meters in zip([m1, m2], [m for m in (1000, 2000) if m in by_shift]):
        col.metric(f"Detected, {meters / 1000:g} km sideways", f"{by_shift[meters]['rate']:.0%}")
    m3.metric("Alerts on unmodified traffic", f"{route['unmodified']['alerts']}",
              help=f"Over {route['unmodified']['ship_days']:,} cargo ship and tanker days on the test days")
    shifts = pd.DataFrame(route["detection"]).assign(series="Off-route")
    st.altair_chart(detection_chart(shifts, "meters", "Sideways shift injected (meters)"), width="stretch")
    o = cfg["offroute"]
    notes(f"""
- Planted by shifting {s['route_minutes']} minutes of a cargo ship's or tanker's track sideways, off its course
  ({next(iter(by_shift.values()))['injected']} stretches, the same for every distance).
- The lanes ({o['cell_deg']}° cells, about 500 m, plus neighbours) tolerate about a kilometre of detour:
  smaller ones are not caught, and in exchange normal traffic raised few alerts: {route['unmodified']['alerts']} on
  the test days, {route['unmodified']['per_day']:.1f} a day.
""")
    forest_table(route["detection"], route.get("forest_detection"), "meters", "Sideways shift (meters)",
                 route["unmodified"].get("forest_budget"))
    st.caption(f"Test days from {e['test_start']}; seed {s['seed']}.")


st.title("Models")
forecast, detectors = st.tabs(["Arrival forecast", "Anomaly detectors"])
with forecast:
    forecast_tab()
with detectors:
    detectors_tab()
