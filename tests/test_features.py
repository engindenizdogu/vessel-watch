from datetime import date, datetime

import numpy as np
import pytest
import pandas as pd

import joblib

from models.forecast import (
    MODEL_NAMES, baselines, feature_importance, fit_model, forecast_window, latest_model, model_kind, predict,
    TOD, poisson_range, prune_versions, range_coverage, rolling_origin, rolling_summary, saved_models, score,
    time_of_day_mean,
)
from pipeline.features import (
    forecast_features, lagged, model_features, target_series, tide_features, window_mean,
)

TARGET = {"gate": "sea_entrance", "direction": "in", "groups": ["cargo", "tanker"]}


def hourly_table(days: list[str], counts: dict[tuple[str, str], int], outage: dict[str, int] | None = None) -> pd.DataFrame:
    """The crossings_hourly layout for `days`: zeros except `counts` ({(hour, group): n}) at the target gate."""
    hours = pd.DatetimeIndex([h for d in days for h in pd.date_range(d, periods=24, freq="h")])
    grid = pd.MultiIndex.from_product(
        [hours, ["sea_entrance", "narrows"], ["in", "out"], ["cargo", "tanker", "passenger"]],
        names=["hour", "gate", "direction", "group"],
    )
    table = pd.Series(0, index=grid, name="crossings").reset_index()
    for (hour, group), n in counts.items():
        table.loc[(table.hour == hour) & (table.gate == "sea_entrance") & (table.direction == "in") & (table.group == group), "crossings"] = n
    table["outage_minutes"] = table["hour"].map(pd.Series(outage or {}, dtype=int).rename(pd.Timestamp)).fillna(0).astype(int)
    return table


def test_target_sums_the_groups_at_the_gate_and_direction():
    table = hourly_table(["2024-07-01"], {("2024-07-01 05:00", "cargo"): 2, ("2024-07-01 05:00", "tanker"): 1,
                                          ("2024-07-01 05:00", "passenger"): 7})
    y = target_series(table, TARGET, 1, 10)
    assert len(y) == 24 and y["2024-07-01 05:00"] == 3 and y.sum() == 3


def test_hour_with_a_long_outage_is_missing_and_so_is_its_bin():
    table = hourly_table(["2024-07-01"], {("2024-07-01 04:00", "cargo"): 1},
                         outage={"2024-07-01 05:00": 12, "2024-07-01 07:00": 3})
    hourly = target_series(table, TARGET, 1, 10)
    assert np.isnan(hourly["2024-07-01 05:00"]) and hourly["2024-07-01 07:00"] == 0  # 3 minutes: kept
    three = target_series(table, TARGET, 3, 10)
    assert len(three) == 8 and np.isnan(three["2024-07-01 03:00"]) and three["2024-07-01 06:00"] == 0


def test_lags_are_looked_up_by_time_and_never_cross_a_hole():
    # Two blocks months apart: a row shift would take July 1's values for September 1.
    y = pd.Series([1.0, 2.0, 3.0], index=pd.to_datetime(["2024-07-01 00:00", "2024-09-01 00:00", "2024-09-02 00:00"]))
    assert lagged(y, 24).isna().tolist() == [True, True, False]
    assert lagged(y, 24)["2024-09-02"] == 2.0


def test_baselines_are_scored_on_the_same_test_bins():
    index = pd.date_range("2024-08-01", periods=24 * 9, freq="h")  # 9 days: only the last 2 have last week's value
    y = pd.Series(np.arange(len(index)) % 3, index=index, dtype=float)
    table = score(y, baselines(y, date(2024, 8, 8)), date(2024, 8, 8))
    assert table["bins"].tolist() == [48] * 4
    assert table.loc[table.forecast == "same time last week", "MAE"].iloc[0] == 0  # the series repeats every 3 h


def test_time_of_day_mean_uses_training_bins_only():
    index = pd.to_datetime(["2024-08-01 06:00", "2024-08-02 06:00", "2024-08-03 06:00"])
    y = pd.Series([1.0, 3.0, 100.0], index=index)
    train = np.array([True, True, False])
    assert time_of_day_mean(y, train).tolist() == [2.0, 2.0, 2.0]


def test_window_mean_ends_before_the_bin_and_skips_holes():
    index = pd.date_range("2024-08-01", periods=24 * 3, freq="h")
    y = pd.Series(np.arange(len(index), dtype=float), index=index)
    m = window_mean(y, 1, 24, 24)
    assert m["2024-08-03 00:00"] == np.mean(np.arange(0, 24))  # Aug 1, ending 24 h before Aug 3
    assert np.isnan(m["2024-08-02 05:00"])  # the window would start before the data
    holes = y.drop(index[:20])  # only 4 of the 24 window bins known: under half
    assert np.isnan(window_mean(holes, 1, 24, 24)["2024-08-03 00:00"])


@pytest.mark.parametrize("bin_hours", [1, 3])
def test_features_only_use_data_from_before_the_horizon(bin_hours):
    index = pd.date_range("2024-08-01", periods=24 * 14 // bin_hours, freq=f"{bin_hours}h")
    rng = np.random.default_rng(0)
    y = pd.Series(rng.poisson(1.0, len(index)).astype(float), index=index)
    t = pd.Timestamp("2024-08-12 06:00")
    changed = y.copy()
    changed[changed.index > t - pd.Timedelta(hours=24)] = 99.0  # every bin starting less than 24 h before t
    before, after = forecast_features(y, bin_hours, 24).loc[t], forecast_features(changed, bin_hours, 24).loc[t]
    pd.testing.assert_series_equal(before, after)
    assert before.notna().all()  # 11 days of history: every feature is known


def test_horizon_longer_than_a_week_is_refused():
    y = pd.Series([1.0], index=pd.to_datetime(["2024-08-01"]))
    with pytest.raises(ValueError):
        forecast_features(y, 1, 169)


def test_model_learns_the_time_of_day_pattern_and_skips_missing_targets():
    index = pd.date_range("2024-07-01", periods=24 * 42, freq="h")
    rng = np.random.default_rng(1)
    rate = np.where(index.hour < 12, 0.2, 2.0)
    y = pd.Series(rng.poisson(rate).astype(float), index=index)
    y.iloc[::50] = np.nan
    X = forecast_features(y, 1, 24)
    model = fit_model(X, y, {"max_iter": 50})
    forecast = predict(model, X)
    assert forecast.notna().all() and (forecast > 0).all()  # Poisson: positive, even where features are missing
    assert forecast[index.hour < 12].mean() < 0.5 < 1.5 < forecast[index.hour >= 12].mean()


def saved_model(y: pd.Series, bin_hours: int) -> dict:
    X = forecast_features(y, bin_hours, 24)
    return {"model": fit_model(X, y, {"max_iter": 20}), "features": list(X.columns), "bin_hours": bin_hours,
            "horizon_hours": 24, "target": TARGET, "max_outage_minutes": 10}


def test_forecast_window_ignores_everything_from_its_bin_on():
    days = [f"2024-07-{d:02d}" for d in range(1, 16)]
    rng = np.random.default_rng(2)
    hours = pd.date_range("2024-07-01", periods=24 * 15, freq="h")
    counts = {(str(h), "cargo"): int(n) for h, n in zip(hours, rng.poisson(1.0, len(hours)))}
    table = hourly_table(days, counts)
    saved = saved_model(target_series(table, TARGET, 3, 10), 3)
    origin = datetime(2024, 7, 12, 13, 30)  # in the 12:00 bin
    window = forecast_window(saved, table, origin, 24)
    assert window["bin"].iloc[0] == pd.Timestamp("2024-07-11 12:00") and len(window) == 16
    assert window["future"].tolist() == [False] * 8 + [True] * 8
    assert window.loc[window["future"], "actual"].isna().all() and window.loc[~window["future"], "actual"].notna().all()
    later = table.assign(crossings=np.where(table["hour"] >= pd.Timestamp("2024-07-12 12:00"), 50, table["crossings"]))
    pd.testing.assert_frame_equal(window, forecast_window(saved, later, origin, 24))


def test_forecast_window_without_data_still_forecasts_from_the_calendar():
    index = pd.date_range("2024-07-01", periods=24 * 14, freq="h")
    saved = saved_model(pd.Series(np.random.default_rng(3).poisson(1.0, len(index)).astype(float), index=index), 1)
    window = forecast_window(saved, pd.DataFrame(), datetime(2026, 11, 19, 15), 24)
    assert len(window) == 48 and window["forecast"].notna().all() and window["actual"].isna().all()


def test_latest_model_takes_the_newest_version(tmp_path):
    for version in ["20261119T100000Z", "20261120T090000Z"]:
        joblib.dump({"version": version}, tmp_path / f"forecast_3h_{version}.joblib")
    joblib.dump({"version": "other bins"}, tmp_path / "forecast_1h_20261121T000000Z.joblib")
    assert latest_model(tmp_path, 3)["version"] == "20261120T090000Z"
    assert latest_model(tmp_path, 6) is None


def test_feature_importance_finds_the_feature_that_matters():
    index = pd.date_range("2024-07-01", periods=24 * 42, freq="h")
    y = pd.Series(np.random.default_rng(4).poisson(np.where(index.hour < 12, 0.2, 3.0)).astype(float), index=index)
    X = forecast_features(y, 1, 24)
    importance = feature_importance(fit_model(X, y, {"max_iter": 50}), X, y, repeats=3)
    assert importance["feature"].iloc[0] == "hour_of_day" and list(importance.columns) == ["feature", "mae_increase", "std"]


def test_saved_models_lists_every_version_newest_first(tmp_path):
    for name in ["forecast_3h_20261119T100000Z", "forecast_1h_20261120T090000Z", "forecast_3h_20261121T000000Z"]:
        joblib.dump({"name": name}, tmp_path / f"{name}.joblib")
    assert [m["file"] for m in saved_models(tmp_path)] == [
        "forecast_3h_20261121T000000Z.joblib", "forecast_1h_20261120T090000Z.joblib", "forecast_3h_20261119T100000Z.joblib"]


@pytest.mark.parametrize("kind", list(MODEL_NAMES))
def test_every_model_kind_learns_the_pattern_with_missing_lags(kind):
    index = pd.date_range("2024-07-01", periods=24 * 42, freq="h")
    y = pd.Series(np.random.default_rng(5).poisson(np.where(index.hour < 12, 0.2, 2.0)).astype(float), index=index)
    X = forecast_features(y, 1, 24)  # the first days have missing lags
    params = {"gbt": {"max_iter": 50}, "poisson_glm": {"alpha": 0.01}, "random_forest": {"n_estimators": 20}}[kind]
    forecast = predict(fit_model(X, y, params, kind), X)
    assert forecast.notna().all() and (forecast > 0).all()
    assert forecast[index.hour < 12].mean() < 0.6 < 1.4 < forecast[index.hour >= 12].mean()


def test_unknown_model_kind_is_refused():
    with pytest.raises(ValueError):
        fit_model(pd.DataFrame({"a": [1.0]}), pd.Series([1.0]), {}, "lstm")


def test_saved_files_are_told_apart_by_kind(tmp_path):
    from pathlib import Path
    assert model_kind(Path("forecast_3h_random_forest_20261119T224803Z.joblib")) == "random_forest"
    assert model_kind(Path("forecast_3h_20261119T193238Z.joblib")) == "gbt"  # saved before there were kinds
    for name in ["forecast_3h_20261119T100000Z", "forecast_3h_poisson_glm_20261120T000000Z", "forecast_3h_gbt_20261119T120000Z"]:
        joblib.dump({"name": name}, tmp_path / f"{name}.joblib")
    assert latest_model(tmp_path, 3)["name"] == "forecast_3h_gbt_20261119T120000Z"
    assert latest_model(tmp_path, 3, "poisson_glm")["kind"] == "poisson_glm"
    assert latest_model(tmp_path, 3, "random_forest") is None


def test_prune_versions_keeps_the_newest_of_each_model_and_bin_size(tmp_path):
    names = ["forecast_3h_20261118T000000Z", "forecast_3h_gbt_20261119T000000Z", "forecast_3h_gbt_20261120T000000Z",
             "forecast_3h_poisson_glm_20261118T000000Z", "forecast_1h_gbt_20261117T000000Z"]
    for name in names:
        joblib.dump({}, tmp_path / f"{name}.joblib")
    deleted = prune_versions(tmp_path, 2)
    assert [f.stem for f in deleted] == ["forecast_3h_20261118T000000Z"]  # the oldest of three 3-hour gbt files
    assert len(list(tmp_path.glob("*.joblib"))) == 4


def test_poisson_range_holds_at_least_the_level():
    low, high = poisson_range(pd.Series([0.5, 1.5, 2.5, np.nan]), 0.8)
    assert list(low[:3]) == [0, 0, 1] and list(high[:3]) == [1, 3, 5]  # P(0 <= Y <= 1 | 0.5) = 91%, and so on
    assert np.isnan(low[3]) and np.isnan(high[3])


def test_range_coverage_matches_poisson_counts_and_flags_wider_spread():
    rng = np.random.default_rng(0)
    mean = pd.Series(rng.uniform(0.3, 3.0, 20_000))
    cover = range_coverage(pd.Series(rng.poisson(mean)).astype(float), mean, 0.8)
    assert cover["expected"] >= 0.8 and abs(cover["inside"] - cover["expected"]) < 0.01
    # Same means, but counts that vary more than Poisson (negative binomial): fewer land inside.
    spread = pd.Series(rng.negative_binomial(1, 1 / (1 + mean))).astype(float)
    assert range_coverage(spread, mean, 0.8)["inside"] < cover["expected"] - 0.05


def test_range_coverage_skips_unknown_and_masked_bins():
    y, mean = pd.Series([0.0, 9.0, np.nan, 1.0]), pd.Series([1.0, 1.0, 1.0, np.nan])
    assert range_coverage(y, mean, 0.8) == range_coverage(y, mean, 0.8, np.array([True, True, True, True]))
    assert range_coverage(y, mean, 0.8)["bins"] == 2 and range_coverage(y, mean, 0.8)["inside"] == 0.5
    assert range_coverage(y, mean, 0.8, np.array([True, False, True, True]))["inside"] == 1.0


def test_rolling_origin_trains_each_block_only_on_the_days_before_it():
    days = [str(d.date()) for d in pd.date_range("2024-01-01", periods=42)]
    rng = np.random.default_rng(1)
    counts = {(h, "cargo"): int(rng.poisson(2 if h.hour in (8, 9) else 0.3)) for h in pd.date_range(days[0], periods=42 * 24, freq="h")}
    folds = [(date(2024, 1, 29), date(2024, 2, 4)), (date(2024, 2, 5), date(2024, 2, 11))]
    models = {"gbt": {"max_iter": 20}, "poisson_glm": {"alpha": 0.01}}

    def run(table):
        y = target_series(table, TARGET, 1, 10)
        return rolling_origin(y, forecast_features(y, 1, 24), folds, models)

    rows = run(hourly_table(days, counts))
    assert set(rows["fold"]) == {date(2024, 1, 29), date(2024, 2, 5)} and set(rows["scope"]) == {"every bin", "shared"}
    assert (rows[rows.scope == "every bin"].groupby("fold")["bins"].first() == 7 * 24).all()
    # Changing the last block changes its own scores but never the first block's, which trained before it.
    later = {k: (9 if k[0] >= pd.Timestamp("2024-02-05") else v) for k, v in counts.items()}
    changed = run(hourly_table(days, later))
    first = rows.fold == date(2024, 1, 29)
    pd.testing.assert_frame_equal(rows[first], changed[first])
    assert not rows[~first]["MAE"].equals(changed[~first]["MAE"])


def test_rolling_summary_counts_blocks_better_than_the_time_of_day_mean():
    rows = pd.DataFrame({
        "fold": [1, 1, 2, 2, 3, 3], "forecast": ["model", TOD] * 3,
        "MAE": [0.9, 1.0, 1.2, 1.0, 0.8, 1.0], "RMSE": [1.0] * 6, "bins": [10] * 6,
    })
    summary = rolling_summary(rows).set_index("forecast")
    assert summary.loc["model", "blocks better"] == 2 and summary.loc["model", "blocks"] == 3
    assert summary.loc["model", "MAE vs time-of-day"] == pytest.approx((-0.1 + 0.2 - 0.2) / 3)
    assert summary.loc[TOD, "blocks better"] == 0


def test_tide_features_give_the_bin_level_and_its_place_in_the_cycle():
    hourly = pd.DataFrame({"ts": pd.date_range("2024-01-01", periods=48, freq="h"), "height_m": np.arange(48.0)})
    high_low = pd.DataFrame({"ts": pd.to_datetime(["2024-01-01 01:30", "2024-01-01 07:30", "2024-01-01 13:30",
                                                    "2024-01-02 01:30"]), "type": ["H", "L", "H", "H"]})
    index = pd.date_range("2024-01-01", periods=6, freq="3h")
    tides = tide_features(index, 3, hourly, high_low)
    assert list(tides["tide_level"]) == [1, 4, 7, 10, 13, 16]  # mean of each bin's three hours
    # Bin middles 01:30, 04:30, 07:30, ..., 16:30; high water at 01:30 and 13:30, so a 12-hour cycle.
    phase = np.arctan2(tides["tide_sin"], tides["tide_cos"]) % (2 * np.pi) / (2 * np.pi)
    assert list(phase) == pytest.approx([0, 0.25, 0.5, 0.75, 0, 0.25])  # the low water between is not used


def test_tide_features_are_missing_outside_the_predictions():
    hourly = pd.DataFrame({"ts": pd.date_range("2024-01-01", periods=24, freq="h"), "height_m": 1.0})
    high_low = pd.DataFrame({"ts": pd.to_datetime(["2024-01-01 02:00", "2024-01-01 14:30"]), "type": ["H", "H"]})
    tides = tide_features(pd.DatetimeIndex(["2023-12-31 12:00", "2024-01-01 06:00", "2024-01-02 06:00"]), 1, hourly, high_low)
    assert tides["tide_sin"].isna().tolist() == [True, False, True]
    assert tides["tide_level"].isna().tolist() == [True, False, True]


def test_a_model_trained_with_tides_forecasts_only_with_the_predictions():
    index = pd.date_range("2024-07-01", periods=24 * 14, freq="h")
    hours = pd.date_range("2024-06-01", "2024-08-01", freq="h")
    tides = (pd.DataFrame({"ts": hours, "height_m": np.sin(np.arange(len(hours)) / 2)}),
             pd.DataFrame({"ts": pd.date_range("2024-06-01 03:00", "2024-08-01", freq="745min"), "type": "H"}))
    y = pd.Series(np.random.default_rng(4).poisson(1.0, len(index)).astype(float), index=index)
    X = model_features(y, 1, 24, tides)
    assert {"tide_level", "tide_sin", "tide_cos"} <= set(X.columns) and X["tide_sin"].notna().all()
    saved = saved_model(y, 1) | {"model": fit_model(X, y, {"max_iter": 20}), "features": list(X.columns)}
    with pytest.raises(ValueError, match="tide"):
        forecast_window(saved, pd.DataFrame(), datetime(2024, 7, 20, 15), 24)
    window = forecast_window(saved, pd.DataFrame(), datetime(2024, 7, 20, 15), 24, tides)
    assert window["forecast"].notna().all()
