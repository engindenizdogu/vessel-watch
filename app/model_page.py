"""Models page, in two tabs. Arrival forecast: the model's test results against the baselines, what it relies on,
how its forecasts compare with what came in on the live feed, and every saved version. Anomaly detectors: their
detection rates on injected anomalies and alert rates on unmodified traffic (`make evaluate`)."""

import json
from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from app.charts import (
    card_row, daily_test_chart, detection_chart, forecast_chart, how_to_read, importance_chart, rolling_chart, tag,
    takeaway, test_block_chart,
)
from app.forecasts import all_models, forecast_data, forecast_model
from app.queries import latest_report_time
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


def notes(text: str) -> None:
    """Small bullets under a chart or table."""
    st.caption(text, unsafe_allow_html=True)


def plain(name: str) -> str:
    """A model or forecast name inside a sentence: lowercase, except proper nouns ("Poisson regression")."""
    return name if name.startswith("Poisson") else name[0].lower() + name[1:]


def pct(value: float) -> str:
    """A share as a percentage with one decimal when under 10% ("1.5%"), whole otherwise ("94%")."""
    return f"{value:.1%}" if abs(value) < 0.1 else f"{value:.0%}"


MODEL, TOD_MEAN, ACTUAL = tag("forecast", "Model", "━"), tag("baseline", "Time-of-day mean", "┅"), tag("actual", "Actual", "●")
RANGE = tag("range", "Likely range", "▮")


def forecast_cards() -> list[tuple[str, str]]:
    """The forecast in four boxes: what it predicts, the models, the test days, and the baseline to beat."""
    return [
        ("Target", "Cargo ships and tankers entering the harbor at the sea entrance, per time bin, forecast a day "
                   "ahead."),
        ("Models", f"Gradient-boosted trees, Poisson regression, and a random forest, trained offline on NOAA history. "
                   f"The Live page uses the {plain(MODEL_NAMES[cfg['forecast']['serving_model']])}."),
        ("Tested on", f"The days from {cfg['split']['test_start']:%B %d, %Y} on, after training only on earlier "
                      "days. Never shuffled."),
        ("Bar to beat", f"The {TOD_MEAN}: one average count per time slot of the day (00:00 to 03:00, and so on), "
                        "from the training days, reused unchanged every day."),
    ]


def compare_models(bin_hours: int, kinds: list[str]) -> None:
    """The newest model of each kind against the time-of-day mean, on every test bin."""
    rows, tod, zero = [], None, None
    for kind in kinds:
        wide = scores(forecast_model(bin_hours, kind), "all_test_bins")
        tod, zero = wide.loc[TOD], wide.loc["always zero"]
        rows.append({"Model": MODEL_NAMES[kind], "MAE": wide.loc["model", "MAE"], "RMSE": wide.loc["model", "RMSE"]})
    rows.append({"Model": "Time-of-day mean (baseline)", "MAE": tod["MAE"], "RMSE": tod["RMSE"]})
    table = pd.DataFrame(rows).round(3)
    best = table.loc[table["MAE"].idxmin()]
    st.subheader("Models compared")
    if best["Model"].startswith("Time-of-day"):
        text = f"No model has a lower error than the time-of-day mean ({tod['MAE']:.3f} ships per bin)."
    else:
        verb = "have" if best["Model"].endswith("trees") else "has"
        text = (f"The {plain(best['Model'])} {verb} the lowest error: {best['MAE']:.3f} ships per {bin_hours}-hour bin, "
                f"{pct(1 - best['MAE'] / tod['MAE'])} below the time-of-day mean ({tod['MAE']:.3f}).")
    if zero["MAE"] < best["MAE"]:
        text += (f" Forecasting zero ships scores lower still ({zero['MAE']:.3f}): with {bin_hours}-hour bins most "
                 "are empty, and MAE rewards forecasting nothing.")
    takeaway(text)
    st.dataframe(table, hide_index=True, width="stretch")
    how_to_read("""
- Every test bin, in ships per bin; lower is better. MAE is the average miss; RMSE weighs big misses more.
- Differences of a few thousandths are within noise at this test size; the rolling-origin section below checks
  whether an edge holds across the test blocks.
""")
    all_baselines(bin_hours, kinds)


def all_baselines(bin_hours: int, kinds: list[str]) -> None:
    """In a collapsed expander: the models and every baseline on the bins they can all score (those with a value a
    week earlier), the only place the seasonal-naive baselines appear."""
    rows, base = [], None
    for kind in kinds:
        shared = scores(forecast_model(bin_hours, kind), "shared")
        rows.append({"Forecast": MODEL_NAMES[kind], "MAE": shared.loc["model", "MAE"], "RMSE": shared.loc["model", "RMSE"]})
        base = shared.drop(index="model")
    if base is None:
        return
    rows += [{"Forecast": "Time-of-day mean (baseline)" if name == TOD else name.capitalize(), "MAE": r["MAE"],
              "RMSE": r["RMSE"]} for name, r in base.iterrows()]
    with st.expander(f"All baselines, on the {int(base['bins'].iloc[0]):,} test bins with a week of history"):
        st.dataframe(pd.DataFrame(rows).round(3), hide_index=True, width="stretch")
        notes("""
- Only bins with a value a week earlier, so every baseline can be scored: a block's first week has none, so the
  scores differ slightly from the table above.
- Same time last week (seasonal naive) and same time yesterday each use one past count, a random draw itself, so
  its noise adds to the error; the time-of-day mean averages hundreds of training days.
- "Always zero" shows how much MAE rewards forecasting no ships; with 1-hour bins it has the lowest MAE.
""")


@st.cache_data(ttl=600)
def rolling_scores() -> pd.DataFrame | None:
    """Per-block scores of the rolling-origin evaluation (`make rolling`); None if it has not run."""
    path = cfg["paths"]["eval"] / "forecast_rolling.parquet"
    return pd.read_parquet(path) if path.exists() else None


def rolling_section(bin_hours: int) -> None:
    """The rolling-origin evaluation for `bin_hours` bins: each model against the time-of-day mean, block by block."""
    st.subheader("Across the test blocks (rolling origin)")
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
    counts = [f"{plain(m)} in {summary.loc[m, 'blocks better']} of {n}" for m in summary.index if m in models]
    takeaway(f"Each test block scored on its own, after training on every day before it. Lower error than the "
             f"time-of-day mean: {', '.join(counts)} blocks.")
    st.altair_chart(rolling_chart(blocks, means), width="stretch")
    notes(f"{tag('range', 'Dots', '●')}: one block each; {tag('forecast', 'tick', '┃')}: the mean over the blocks. "
          "Left of the dashed line is better than the time-of-day mean.")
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
    how_to_read(f"""
- Each of the {n} sampled blocks of {cfg['history']['block_days']} days from {cfg['split']['test_start']:%B %d, %Y}
  on is tested in turn, after training only on the days before it (like cross-validation, but never training on
  later days); MAE and RMSE are means over the blocks.
- One test period can be lucky: the blocks differ far more from each other than the models do. A model with dots on
  both sides of the dashed line has no reliable edge.
- {verdict} Blocks differ in how busy they are, so the difference within each block, and its spread (± sd), is
  the fairer comparison.
""")
    if tides and both["tides"].nunique() == 2:
        effect = tide_effect(both)
        st.subheader("What the tide inputs add")
        served = MODEL_NAMES[cfg["forecast"]["serving_model"]]
        row = effect.set_index("forecast").loc[served] if served in set(effect["forecast"]) else None
        if row is not None:
            change = "lowered" if row["difference"] < 0 else "raised"
            takeaway(f"In the same blocks, the tide inputs {change} the {plain(served)}'s error by "
                     f"{pct(abs(row['difference']) / row['without'])} ({row['without']:.3f} to {row['with tides']:.3f}), "
                     f"lower in {int(row['blocks better'])} of {int(row['blocks'])} blocks.")
        st.dataframe(pd.DataFrame({
            "Model": effect["forecast"], "MAE without tides": effect["without"], "MAE with tides": effect["with tides"],
            "Difference": effect["difference"], "± sd": effect["difference sd"],
            "Lower MAE in": [f"{b} of {n}" for b, n in zip(effect["blocks better"], effect["blocks"])],
        }).round(3), hide_index=True, width="stretch")
        how_to_read("""
- The same blocks, run without and with the tide inputs: NOAA's predicted water level at Sandy Hook and where the
  bin falls in the tidal cycle. Predictions are published years ahead, so a day-ahead forecast may use them.
- Ships drawing the most water time the channel with the tide: arrivals peak 1.5 to 2.5 hours before high water.
  The tidal cycle (12.4 hours) drifts about 50 minutes a day against the clock, so the time-of-day mean cannot see
  this.
""")


def test_blocks(days: pd.Series, block_days: int) -> pd.Series:
    """The first day of the sampled block each test day (midnight UTC) belongs to. Blocks are `block_days`
    consecutive days and never overlap, so a new block starts at the first day `block_days` or more after the
    previous start (a block whose first day is missing would start a day late)."""
    starts, start = {}, None
    for day in sorted(days.unique()):
        if start is None or day >= start + pd.Timedelta(days=block_days):
            start = day
        starts[day] = start
    return days.map(starts)


def daily_totals(tested: pd.DataFrame, bin_hours: int) -> pd.DataFrame:
    """Test forecasts (`make train`'s `test_forecasts`, with `low`, `high`, `block`) summed per UTC day, on days where
    every bin has an actual count: day, block, actual, model, baseline (the time-of-day mean), and the likely range of
    the day's total (its bins treated as independent Poisson counts)."""
    daily = tested.assign(day=tested["bin"].dt.normalize()).groupby(["day", "block"]).agg(
        known=("actual", "count"), actual=("actual", "sum"), model=("model", "sum"), baseline=(TOD, "sum"),
    ).reset_index()
    daily = daily[daily["known"] == 24 // bin_hours].reset_index(drop=True)
    daily["low"], daily["high"] = poisson_range(daily["model"], LEVEL)
    return daily


def forecast_tab() -> None:
    models = all_models()
    if not models:
        st.info("No saved model yet. Run `make gates`, then `make train`.")
        return

    card_row(forecast_cards())
    bins = sorted({m["bin_hours"] for m in models})
    default = bins.index(dash["forecast_bin_hours"]) if dash["forecast_bin_hours"] in bins else 0
    bin_hours = st.radio("Bin size", bins, index=default, horizontal=True, format_func=lambda b: f"{b} hour{'s' * (b > 1)}",
                         help="A model is trained for each bin size; the Live page shows the "
                         f"{dash['forecast_bin_hours']}-hour one")
    kinds = [k for k in MODEL_NAMES if forecast_model(bin_hours, k) is not None]
    compare_models(bin_hours, kinds)

    st.subheader("Model details")
    with st.container(border=True):
        serving = cfg["forecast"]["serving_model"]
        kind = st.radio("Model", kinds, index=kinds.index(serving) if serving in kinds else 0, horizontal=True,
                        format_func=MODEL_NAMES.get, help="Shows the chosen model's details on the rest of the page")
        saved = forecast_model(bin_hours, kind)
        wide = scores(saved, "all_test_bins")
        model, tod = wide.loc["model"], wide.loc[TOD]
        name = plain(MODEL_NAMES[kind]) + " model"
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
        notes(f"Version {saved['file']}, trained on {saved['trained_on'][0][:10]} to {saved['trained_on'][1][:10]}. "
              f"Scores come from the fit on the days before {saved['test_start']}; the saved model is refitted on all "
              "days.")

    st.subheader("Test days: forecast against actual")
    if "test_forecasts" in saved:
        tested = saved["test_forecasts"].copy()
        tested["low"], tested["high"] = poisson_range(tested["model"], LEVEL)
        block_days = cfg["history"]["block_days"]
        tested["block"] = test_blocks(tested["bin"].dt.normalize(), block_days)
        daily = daily_totals(tested, bin_hours)
        cover = range_coverage(tested["actual"], tested["model"], LEVEL)
        miss = {k: (daily[k] - daily["actual"]).abs().mean() for k in ["model", "baseline"]}
        gap = cover["inside"] - cover["expected"]
        fit = ("as a calibrated forecast should" if abs(gap) <= 0.02 else
               "fewer than a Poisson count would: arrivals vary more than the model assumes" if gap < 0 else
               "more than a Poisson count would: the ranges are wider than needed")
        takeaway(f"Per day, the model misses by {miss['model']:.2f} ships and the time-of-day mean by "
                 f"{miss['baseline']:.2f}, out of about {daily['actual'].mean():.0f} a day: day-to-day swings are "
                 f"mostly chance. Per bin, {pct(cover['inside'])} of actual counts fell in the likely range, {fit} "
                 f"(Poisson: {pct(cover['expected'])}).")
        daily_view, side_view = "Daily totals", "Blocks side by side"
        view = st.radio("View", [daily_view, side_view, f"One block, {bin_hours}-hour bins"], horizontal=True,
                        help="Daily totals add up each day's bins, on the calendar or with the test blocks side by "
                        "side; one block shows every bin of one sampled block")
        if view in (daily_view, side_view):
            st.altair_chart(daily_test_chart(daily, side_by_side=view == side_view), width="stretch")
            layout = ("The test blocks sit side by side, with a dashed line between them: the weeks between blocks "
                      "have no data, so they are left out. " if view == side_view else "")
            notes(f"Each day's total over its {24 // bin_hours} bins (UTC days, NOAA's daily files), on the "
                  f"{len(daily)} test days where every bin has a count. {layout}The time-of-day mean is flat here: "
                  f"its {24 // bin_hours} slot averages add up to the same {daily['baseline'].iloc[0]:.1f} ships "
                  f"every day. Switch to one block to see it per slot.")
        else:
            span = pd.Timedelta(days=block_days - 1)
            first = st.selectbox("Test block", sorted(tested["block"].unique()),
                                 format_func=lambda d: f"{d:%b %d} to {d + span:%b %d, %Y}")
            st.altair_chart(test_block_chart(tested[tested["block"] == first], bin_hours, TZ, TOD), width="stretch")
            notes(f"Every {bin_hours}-hour bin of one block of {block_days} days, in New York time. The model's peaks "
                  "move with the tide from day to day; the time-of-day mean repeats the same day.")
        r1, r2, r3 = st.columns(3)
        r1.metric("Actual counts in the likely range", pct(cover["inside"]),
                  help=f"Share of test bins whose actual count fell inside the model's {LEVEL:.0%} likely range")
        r2.metric("Expected if Poisson", pct(cover["expected"]),
                  help="The share a Poisson count with the forecast mean would put inside, averaged over the test bins")
        r3.metric("Test bins", f"{cover['bins']:,}")
        how_to_read(f"""
- {ACTUAL}: ships that came in; {MODEL}: its forecast, made a day ahead; {TOD_MEAN}: the baseline. In the daily
  view the time-of-day mean is flat: the same average day, every day.
- {RANGE}: the counts a Poisson count with the forecast mean reaches with at least {LEVEL:.0%} probability (for a
  day, its bins treated as independent counts). Counts are whole, so the range holds more than {LEVEL:.0%}.
- The metrics are per bin, over every test bin: the check is whether the actual counts land in the range as often
  as a Poisson count would. Fewer would mean arrivals vary more than the model assumes.
""")
    else:
        st.info("This model was saved before test forecasts were stored. Run `make train` to see them.")

    rolling_section(bin_hours)

    st.subheader("What the model relies on")
    if "importance" in saved:
        importance = saved["importance"].assign(label=lambda d: d["feature"].map(FEATURES).fillna(d["feature"]))
        top = importance["label"].head(3).tolist()
        takeaway(f"{top[0]} matters most, then \"{top[1]}\" and \"{top[2]}\".")
        st.altair_chart(importance_chart(importance), width="stretch")
        how_to_read("""
- How much the model's error grows when one feature is shuffled (test days, 10 shuffles).
- Near zero: the feature adds nothing the others don't already give.
- When hour of day dominates, the model is close to a time-of-day profile, so the time-of-day mean is hard to beat.
""")
    else:
        st.info("This model was saved before feature importance was stored. Run `make train` to see it.")

    now = datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0)
    last_live = latest_report_time(cfg["paths"]["live_history"]) if cfg["simulation"]["enabled"] else None
    if last_live:  # AISStream closed: the feed's last days
        now = last_live.replace(minute=0, second=0, microsecond=0)
    st.subheader(f"On the live feed, last {LIVE_DAYS} days" + (" before it closed" if last_live else ""))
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
        versus = f", the time-of-day mean by {errors['tod']:.2f}" if "tod" in errors else ""
        takeaway(f"On the live feed (AISStream, never used for training), the model misses by {errors['model']:.2f} "
                 f"ships per bin{versus}; {pct(cover['inside'])} of live counts fell in the likely range.")
        m1, m2, m3, m4 = st.columns(4)
        m1.metric("Bins with live data", f"{len(past)}", help="Complete bins without a feed outage")
        m2.metric("Model MAE (live)", f"{errors['model']:.3f}")
        m3.metric("Time-of-day mean MAE (live)", f"{errors['tod']:.3f}" if "tod" in errors else "n/a")
        m4.metric("In the likely range (live)", pct(cover["inside"]),
                  help=f"Share of live bins whose actual count fell inside the model's {LEVEL:.0%} likely range; "
                  f"{pct(cover['expected'])} if counts were Poisson with the forecast mean")
    st.altair_chart(forecast_chart(window, TZ, now), width="stretch")
    notes(f"{known} of the last 8 days have live data.")
    how_to_read(f"""
- {tag("forecast", "Forecast", "━")} made a day before each bin, with its {RANGE}, against {tag("actual", "actual", "●")}
  live gate crossings, found from the live history with the same rule as the NOAA data.
- Live data come from AISStream, training from NOAA: this checks whether the model carries over to another source.
  The live feed is sparser, and live arrivals run below NOAA's levels.
""")

    st.subheader("Saved versions")
    versions = pd.DataFrame([{
        "Version": m["file"], "Model": MODEL_NAMES.get(m["kind"], m["kind"]), "Bin size": f"{m['bin_hours']} h",
        "Trained on": f"{m['trained_on'][0][:10]} to {m['trained_on'][1][:10]}", "Test from": m["test_start"],
        "Model MAE": scores(m, "all_test_bins").loc["model", "MAE"], "Time-of-day MAE": scores(m, "all_test_bins").loc[TOD, "MAE"],
        "Model RMSE": scores(m, "all_test_bins").loc["model", "RMSE"], "Time-of-day RMSE": scores(m, "all_test_bins").loc[TOD, "RMSE"],
    } for m in models]).round(3)
    st.dataframe(versions, hide_index=True, width="stretch")
    notes(f"Every model `make train` saved, newest first. The Live page uses the newest "
          f"{plain(MODEL_NAMES[cfg['forecast']['serving_model']])} for {dash['forecast_bin_hours']}-hour bins; versions "
          "with a different \"Test from\" were tested on different days.")


@st.cache_data(ttl=600)
def evaluation() -> dict | None:
    """The detector evaluation summary from `make evaluate`; None if it has not run."""
    path = cfg["paths"]["eval"] / "summary.json"
    return json.loads(path.read_text()) if path.exists() else None


def forest_table(detector: str, rule: list[dict], forest: list[dict] | None, setting: str, label: str,
                 budget: int | None, from_value: float, headline: str) -> None:
    """The rule's detection rate beside the isolation forest's, per injected setting (all vessel states together),
    when `make evaluate` has scored the forest. The takeaway compares them on the settings from `from_value` up,
    which `headline` names."""
    if not forest:
        return

    def rates(rows: list[dict]) -> pd.Series:
        t = pd.DataFrame(rows).groupby(setting)[["detected", "injected"]].sum()
        return t["detected"] / t["injected"]

    def overall(rows: list[dict]) -> float:
        picked = [r for r in rows if r[setting] >= from_value]
        return sum(r["detected"] for r in picked) / sum(r["injected"] for r in picked)

    table = pd.DataFrame({"Rule": rates(rule), "Isolation forest": rates(forest)}).rename_axis(label)
    st.subheader(f"{detector}: against an isolation forest")
    takeaway(f"Given the same number of alerts, a learned isolation forest caught {overall(forest):.0%} of {headline}, "
             f"against {overall(rule):.0%} for the rule.")
    st.dataframe((table * 100).round(0).astype(int).astype(str) + "%", width="stretch")
    how_to_read(f"""
- An isolation forest is a standard learned anomaly detector that needs no labels: random trees split the data at
  random, and points that are isolated in few splits score as unusual. This one learned normal reports from 14
  training days.
- Same alert budget as the rule: on the real test days it may flag {budget:,} reports, as many as the rule raised,
  so neither wins by alerting more.
- It finds what is rare, not the behavior asked about: its budget goes to the most extreme points of normal traffic
  (such as ships silent for hours at their berth), so the rule, built for the question, catches far more.
""")


def detectors_tab() -> None:
    card_row([
        ("Detectors", f"Two {tag('alert', 'rules')}: signal gaps (a vessel goes silent) and off-route (a cargo ship or "
                      "tanker leaves the usual lanes). Rules in the Data Dictionary."),
        ("No labels", "AIS has no record of real anomalies, so known ones are planted in in-memory copies of normal "
                      "test-day traffic and run through the unchanged rules."),
        ("Detection rate", "The share of planted anomalies a detector raises."),
        ("Alerts on normal traffic", "The rule on the real test days: an upper bound on false alerts, since some may "
                                     "be real."),
    ])
    e = evaluation()
    if e is None:
        st.info("No evaluation yet. Run `make evaluate` (after `make gaps` and `make offroute`).")
        return
    s = e["settings"]
    gap, route = e["gap"], e["offroute"]

    st.subheader("Signal gaps")

    def long_share(rows: list[dict]) -> float:
        """Share detected among the planted silences of 30 minutes or more."""
        long = [r for r in rows if r["minutes"] >= 30]
        return sum(r["detected"] for r in long) / sum(r["injected"] for r in long)

    caught, shown = long_share(gap["detection"]), long_share(gap["detection_outside_spots"])
    u = gap["unmodified"]
    g = cfg["signal_gap"]
    moving_short = next((r for r in gap["detection"] if r["state"] == "moving"
                         and r["minutes"] == g["min_moving_seconds"] // 60), None)
    short = (f", and {moving_short['rate']:.0%} of moving ships' {moving_short['minutes']}-minute silences"
             if moving_short else "")
    takeaway(f"The rule catches {caught:.0%} of silences of 30 minutes or more{short}. Counting only gaps outside "
             f"routine berths, the ones the Live page shows by default, it is {shown:.0%}. On normal traffic: about "
             f"{u['per_day']:.0f} alerts a day.")
    m1, m3, m2 = st.columns(3)
    m1.metric("Detected, silences of 30 min or more", f"{caught:.0%}",
              help="Planted silences the rule raised, moving and stopped vessels together")
    m3.metric("Detected outside routine berths", f"{shown:.0%}",
              help="Planted silences of 30 min or more detected outside shutdown spots (berths where vessels routinely "
              "switch AIS off): "
              "the ones the Live page shows by default. A gap at a shutdown spot is detected but labeled routine and "
              "hidden until its switch is turned on.")
    m2.metric("Alerts on unmodified traffic", f"{u['per_day']:.0f} a day",
              help=f"Gaps outside shutdown spots on the real test days, {u['gaps_outside_spots']:,} in all "
              f"({u['per_100_vessel_days']:.1f} per 100 Class A vessel-days): an upper bound on false alerts, since "
              "some silences are real.")
    shown_series = "Outside routine berths (shown on the Live page)"
    rates = pd.concat([
        pd.DataFrame(gap["detection"]).assign(series=lambda d: d["state"].str.capitalize()),
        pd.DataFrame(gap["detection_outside_spots"]).assign(series=shown_series),
    ], ignore_index=True)
    st.altair_chart(detection_chart(rates, "minutes", "Silence injected (minutes)"), width="stretch")
    notes(f"{s['injections']} planted silences per length. The rule waits {g['min_moving_seconds'] // 60} min for a "
          f"{tag('vessel', 'moving', '')} vessel and {g['min_stopped_seconds'] // 60} min for a "
          f"{tag('baseline', 'stopped', '')} one, so shorter silences are not meant to be caught.")
    how_to_read(f"""
- Planted by deleting {s['injections']} stretches of reports per length, each where a Class A vessel was reporting
  normally, at most one per vessel and day; detected if the unchanged rule raises a gap at the last report before it.
- Longer silences missed are the rule's own exclusions: near the edge of the tracked area, across a feed outage, or
  not yet reporting regularly.
- {tag("actual", shown_series, "●")}: moving and stopped vessels together, counting only gaps outside shutdown
  spots, the ones the Live page shows by default. Silences planted at a berth where vessels routinely switch AIS off
  are detected but labeled routine and hidden until "Show gaps at routine shutdown spots" is turned on.
- For this test the shutdown spots are learned from the training days only, so no test day decides which gaps count
  as routine; the Live page uses spots learned from every day.
""")
    forest_table("Signal gaps", gap["detection"], gap.get("forest_detection"), "minutes", "Silence (minutes)",
                 u.get("forest_budget"), 30, "the planted silences of 30 minutes or more")

    st.subheader("Off-route")
    by_shift = {r["meters"]: r for r in route["detection"]}
    shown_shifts = [m for m in (1000, 2000) if m in by_shift]
    o = cfg["offroute"]
    r = route["unmodified"]
    caught_shifts = " and ".join(f"{by_shift[m]['rate']:.0%} of {m / 1000:g} km detours" for m in shown_shifts)
    takeaway(f"The rule catches {caught_shifts}; smaller ones stay inside the lanes' buffer. On normal traffic: "
             f"{r['alerts']} alerts in the test days, {r['per_day']:.1f} a day.")
    m1, m2, m3 = st.columns(3)
    for col, meters in zip([m1, m2], shown_shifts):
        col.metric(f"Detected, {meters / 1000:g} km sideways", f"{by_shift[meters]['rate']:.0%}")
    m3.metric("Alerts on unmodified traffic", f"{r['alerts']}",
              help=f"Over {r['ship_days']:,} cargo ship and tanker days on the test days")
    shifts = pd.DataFrame(route["detection"]).assign(series="Off-route")
    st.altair_chart(detection_chart(shifts, "meters", "Sideways shift injected (meters)"), width="stretch")
    notes(f"{next(iter(by_shift.values()))['injected']} planted detours per distance: {s['route_minutes']} minutes of a "
          "cargo ship's or tanker's track shifted sideways, off its course.")
    how_to_read(f"""
- Each stretch is taken where the ship was on the usual lanes, at most one per ship and day, and shifted
  perpendicular to its course, to a random side; detected if the rule flags any shifted report.
- The lanes ({o['cell_deg']}° cells, about 500 m, plus their neighbours) tolerate about a kilometre of detour:
  smaller ones are not caught, and in exchange normal traffic raises few alerts.
""")
    forest_table("Off-route", route["detection"], route.get("forest_detection"), "meters", "Sideways shift (meters)",
                 r.get("forest_budget"), 2000, "the planted 2 km detours")
    st.caption(f"Test days from {e['test_start']}; seed {s['seed']}.")


forecast, detectors = st.tabs(["Arrival forecast", "Anomaly detectors"])
with forecast:
    forecast_tab()
with detectors:
    detectors_tab()
