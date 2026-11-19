"""Models page: the arrival forecast's test results against the baselines, what the model relies on, how its
forecasts compare with what came in on the live feed, and every saved version."""

from datetime import datetime, timezone

import pandas as pd
import streamlit as st

from app.charts import forecast_chart, importance_chart, test_block_chart
from app.forecasts import all_models, forecast_data, forecast_model
from pipeline.config import load_config

cfg = load_config()
dash = cfg["dashboard"]
TZ = dash["timezone"]
TOD = "time-of-day mean (train)"  # the baseline's name in the scores from `make train`
LIVE_DAYS = 7
FEATURES = {
    "hour_of_day": "Hour of day",
    "day_of_week": "Day of week",
    "same_time_last_day": "Same time, a day earlier",
    "same_time_last_week": "Same time, a week earlier",
    "same_time_mean_7d": "Same time, mean of the last 7 days",
    "mean_last_day": "Mean of the last day",
    "mean_last_week": "Mean of the last week",
}


def scores(saved: dict, which: str) -> pd.DataFrame:
    return pd.DataFrame(saved["test_scores"][which]).set_index("forecast")


def score_table(table: pd.DataFrame) -> pd.DataFrame:
    return table.rename_axis("Forecast").reset_index().rename(columns={"bins": "Bins"}).round(3)


st.title("Arrival Forecast Model")
models = all_models()
if not models:
    st.info("No saved model yet. Run `make gates`, then `make train`.")
    st.stop()

t = cfg["gates"]["target"]
st.markdown(
    "The model forecasts how many cargo ships and tankers will enter the harbor through the sea entrance gate "
    "(Sandy Hook to Rockaway Point), per time bin, a day ahead: every forecast uses only data at least 24 hours "
    "older than its bin. It is gradient-boosted trees with a Poisson loss (the target is a small count), trained "
    "offline (`make train`) on the NOAA history. It is tested on the days from "
    f"{cfg['split']['test_start']:%B %d, %Y} on, after training only on earlier days, and compared with simple "
    "baselines. The one to beat is the **time-of-day mean**, the average count at that time of day in the training "
    "days; same time last week (seasonal naive) is the usual forecasting baseline, but it scores worse here."
)
bins = sorted({m["bin_hours"] for m in models})
default = bins.index(dash["forecast_bin_hours"]) if dash["forecast_bin_hours"] in bins else 0
bin_hours = st.radio("Bin size", bins, index=default, horizontal=True, format_func=lambda b: f"{b} hour{'s' * (b > 1)}",
                     help="A model is trained for each bin size; the Live page shows the "
                     f"{dash['forecast_bin_hours']}-hour one")
saved = forecast_model(bin_hours)
wide = scores(saved, "all_test_bins")
model, tod = wide.loc["model"], wide.loc[TOD]

c1, c2, c3, c4 = st.columns(4)
c1.metric("Model MAE", f"{model['MAE']:.3f}", f"{model['MAE'] - tod['MAE']:+.3f} vs time-of-day mean",
          delta_color="inverse", help="Mean absolute error on every test bin, in ships per bin; lower is better")
c2.metric("Model RMSE", f"{model['RMSE']:.3f}", f"{model['RMSE'] - tod['RMSE']:+.3f} vs time-of-day mean",
          delta_color="inverse", help="Root mean squared error on every test bin; weighs big misses more")
c3.metric("Training bins", f"{saved.get('train_bins', 'n/a'):,}" if "train_bins" in saved else "n/a")
c4.metric("Test bins", f"{int(model['bins']):,}")
beats = model["MAE"] < tod["MAE"] and model["RMSE"] < tod["RMSE"]
if beats:
    st.success("On the test days the model beats the time-of-day mean on both MAE and RMSE.")
else:
    st.warning("On the test days the model does not beat the time-of-day mean yet. More history should help; "
               "this is reported as is.")
st.caption(
    f"Version {saved['file']}: trained on {saved['trained_on'][0][:10]} to {saved['trained_on'][1][:10]} (the saved "
    f"model is refitted on all days; the scores come from the fit on the days before {saved['test_start']}). "
    f"Settings: {', '.join(f'{k} {v}' for k, v in saved['params'].items())}."
)

st.subheader("Test days: forecast against actual")
if "test_forecasts" in saved:
    st.altair_chart(test_block_chart(saved["test_forecasts"], bin_hours, TZ, TOD), width="stretch")
    st.caption(
        f"Each {bin_hours}-hour bin of the test days: what came in (gray bars), the model's forecast (blue line), and "
        "the time-of-day mean (dashed orange). Bins with a feed outage are left out. The test days are a few "
        "blocks of consecutive days, so the chart jumps where one block ends and the next begins."
    )
else:
    st.info("This model was saved before test forecasts were stored. Run `make train` to see them.")

st.subheader("Scores on the test days")
left, right = st.columns(2)
with left:
    st.dataframe(score_table(wide), hide_index=True, width="stretch")
    st.caption("Every test bin. Ships per bin; lower is better.")
with right:
    st.dataframe(score_table(scores(saved, "shared")), hide_index=True, width="stretch")
    st.caption("Only the bins that have a value a week earlier, so every baseline can be scored, seasonal naive "
               "included. \"Always zero\" shows how much MAE rewards forecasting no ships in a sparse count.")

st.subheader("What the model relies on")
if "importance" in saved:
    importance = saved["importance"].assign(label=lambda d: d["feature"].map(FEATURES).fillna(d["feature"]))
    st.altair_chart(importance_chart(importance), width="stretch")
    st.caption(
        "Permutation importance on the test days: how much the model's MAE grows when one feature's values are "
        "shuffled (10 times). A feature near zero or below adds nothing the others don't already give. When the "
        "hour of day dominates, the model is close to a time-of-day profile, which is why the time-of-day mean is "
        "hard to beat."
    )
else:
    st.info("This model was saved before feature importance was stored. Run `make train` to see it.")

st.subheader(f"On the live feed, last {LIVE_DAYS} days")
now = datetime.now(timezone.utc).replace(tzinfo=None, minute=0, second=0, microsecond=0)
window, known = forecast_data("Live", now, bin_hours, LIVE_DAYS * 24)
past = window[~window["future"]].dropna(subset=["actual"])
if past.empty:
    st.info(f"No complete bins of live data in the last {LIVE_DAYS} days here. The live history is kept where the "
            "live pipeline runs (`data/live/history/`); on the server, this section fills in as it runs.")
else:
    errors = {"model": (past["forecast"] - past["actual"]).abs().mean()}
    if "time_of_day_means" in saved:
        tod_live = past["bin"].dt.strftime("%H:%M").map(saved["time_of_day_means"])
        errors["tod"] = (tod_live - past["actual"]).abs().mean()
    m1, m2, m3 = st.columns(3)
    m1.metric("Bins with live data", f"{len(past)}", help="Complete bins without a feed outage")
    m2.metric("Model MAE (live)", f"{errors['model']:.3f}")
    m3.metric("Time-of-day mean MAE (live)", f"{errors['tod']:.3f}" if "tod" in errors else "n/a")
st.altair_chart(forecast_chart(window, TZ, now), width="stretch")
st.caption(
    f"The live feed's gate crossings, found from the stored live reports with the same rule as the NOAA history, "
    f"against the forecasts the model made a day before each bin, and the forecast for the next "
    f"{saved['horizon_hours']} hours. {known} of the 8 days before now have live data. Live data come from a "
    "different source (AISStream) than training (NOAA), so this checks whether the model carries over."
)

st.subheader("Saved versions")
versions = pd.DataFrame([{
    "Version": m["file"], "Bin size": f"{m['bin_hours']} h",
    "Trained on": f"{m['trained_on'][0][:10]} to {m['trained_on'][1][:10]}", "Test from": m["test_start"],
    "Model MAE": scores(m, "all_test_bins").loc["model", "MAE"], "Time-of-day MAE": scores(m, "all_test_bins").loc[TOD, "MAE"],
    "Model RMSE": scores(m, "all_test_bins").loc["model", "RMSE"], "Time-of-day RMSE": scores(m, "all_test_bins").loc[TOD, "RMSE"],
} for m in models]).round(3)
st.dataframe(versions, hide_index=True, width="stretch")
st.caption("Every model `make train` saved, newest first, scored on every test bin. The newest of each bin size is "
           "the one in use. Versions with a different \"Test from\" were tested on different days, so compare them "
           "with care.")
