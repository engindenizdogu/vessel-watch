"""Arrival forecast evaluation: the time-based split, the baselines, and the error metrics.

Every forecast is scored on the same bins: test bins (at or after the split) where the target and every
forecast have a value. The seasonal-naive forecasts need the bin a week or a day earlier, so the first week of
a block can never be scored for the weekly one.
"""

from datetime import date, datetime
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from scipy.stats import poisson
from sklearn.base import RegressorMixin
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingRegressor, RandomForestRegressor
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import PoissonRegressor
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from pipeline.features import Tides, lagged, model_features, target_series

WEEK_H, DAY_H = 168, 24
# The forecast models compared on the Models page (settings in `forecast.models`); "gbt" is the default.
MODEL_NAMES = {"gbt": "Gradient-boosted trees", "poisson_glm": "Poisson regression", "random_forest": "Random forest"}
CALENDAR = ["hour_of_day", "day_of_week"]
TOD, ZERO = "time-of-day mean (train)", "always zero"  # baseline names in the scores


def is_test(index: pd.DatetimeIndex, test_start: date) -> np.ndarray:
    """True for bins on or after `test_start` (train on earlier days, test on later ones; never shuffled)."""
    return index >= pd.Timestamp(test_start)


def time_of_day_mean(y: pd.Series, train: np.ndarray) -> pd.Series:
    """Forecast each bin with the mean of the training bins that start at the same time of day."""
    clock = y.index.time
    means = y[train].groupby(clock[train]).mean()
    return pd.Series(pd.Series(clock).map(means).to_numpy(), index=y.index)


def baselines(y: pd.Series, test_start: date) -> dict[str, pd.Series]:
    """The baselines: same bin last week (seasonal naive), same bin yesterday, the training time-of-day mean,
    and always zero. Zero is the median of a sparse count, so it shows when MAE rewards forecasting nothing."""
    return {
        "same time last week": lagged(y, WEEK_H),
        "same time yesterday": lagged(y, DAY_H),
        TOD: time_of_day_mean(y, ~is_test(y.index, test_start)),
        ZERO: pd.Series(0.0, index=y.index),
    }


def score(y: pd.Series, forecasts: dict[str, pd.Series], test_start: date) -> pd.DataFrame:
    """MAE and RMSE of each forecast on the shared test bins (test, target known, every forecast known)."""
    shared = is_test(y.index, test_start) & y.notna().to_numpy()
    for f in forecasts.values():
        shared &= f.notna().to_numpy()
    rows = []
    for name, f in forecasts.items():
        err = (f - y)[shared]
        rows.append({"forecast": name, "MAE": err.abs().mean(), "RMSE": np.sqrt((err**2).mean()), "bins": int(shared.sum())})
    return pd.DataFrame(rows)


def poisson_range(mean: pd.Series, level: float) -> tuple[pd.Series, pd.Series]:
    """The likely range of a count forecast: the central `level` range of a Poisson count with mean `mean` (every
    model predicts a Poisson mean), from the smallest count with at most (1 - level) / 2 of the probability below
    it to the largest with at most that much above. Counts are whole, so the range holds at least `level` of the
    probability, often more (mean 1.5, 80%: 0 to 3 ships, 93%)."""
    tail = (1 - level) / 2
    return (pd.Series(poisson.ppf(tail, mean), index=mean.index),
            pd.Series(poisson.ppf(1 - tail, mean), index=mean.index))


def range_coverage(y: pd.Series, mean: pd.Series, level: float, bins: np.ndarray | None = None) -> dict[str, float]:
    """On the bins (all, or the `bins` mask) where `y` and `mean` are known: the share of actual counts inside the
    forecast's `level` range (`poisson_range`), and the share expected if counts were Poisson with that mean (above
    `level`, since counts are whole). Fewer inside than expected means the counts vary more than a Poisson count."""
    known = y.notna().to_numpy() & mean.notna().to_numpy()
    if bins is not None:
        known &= bins
    y, mean = y[known], mean[known]
    low, high = poisson_range(mean, level)
    expected = poisson.cdf(high, mean) - poisson.cdf(low - 1, mean)
    return {"inside": float(((y >= low) & (y <= high)).mean()), "expected": float(expected.mean()), "bins": int(known.sum())}


def make_model(kind: str, params: dict[str, Any]) -> RegressorMixin:
    """An unfitted forecast model, all three suited to a small count:
    - "gbt": gradient-boosted trees with a Poisson loss; handles missing lag features natively. Early stopping is
      off so the fit does not depend on a random validation split.
    - "poisson_glm": Poisson regression (a log-linear model), with hour of day and day of week as categories and
      the other features standardized; a missing lag is filled with its training mean and flagged in its own column.
    - "random_forest": averaged trees with the Poisson split criterion; handles missing values natively.
    """
    if kind == "gbt":
        return HistGradientBoostingRegressor(loss="poisson", early_stopping=False, random_state=0, **params)
    if kind == "poisson_glm":
        columns = ColumnTransformer([
            ("calendar", OneHotEncoder(handle_unknown="ignore"), CALENDAR),
        ], remainder=make_pipeline(SimpleImputer(add_indicator=True), StandardScaler()))
        return make_pipeline(columns, PoissonRegressor(max_iter=1000, **params))
    if kind == "random_forest":
        return RandomForestRegressor(criterion="poisson", random_state=0, n_jobs=-1, **params)
    raise ValueError(f"unknown forecast model {kind!r}; known: {', '.join(MODEL_NAMES)}")


def fit_model(X: pd.DataFrame, y: pd.Series, params: dict[str, Any], kind: str = "gbt") -> RegressorMixin:
    """A `kind` model (see `make_model`) fitted on the bins where `y` is known."""
    known = y.notna().to_numpy()
    return make_model(kind, params).fit(X[known], y[known])


def predict(model: RegressorMixin, X: pd.DataFrame) -> pd.Series:
    """The model's forecast for every row of `X`."""
    return pd.Series(model.predict(X), index=X.index)


def model_kind(path: Path) -> str:
    """The model kind in a saved file's name (forecast_<bins>h_<kind>_<version>); files from before several kinds
    were trained have no kind and are "gbt"."""
    parts = path.stem.split("_")
    return "_".join(parts[2:-1]) or "gbt"


def prune_versions(folder: Path, keep: int) -> list[Path]:
    """Delete all but the newest `keep` saved files of each model kind and bin size; return the files deleted."""
    groups: dict[tuple[str, str], list[Path]] = {}
    for f in Path(folder).glob("forecast_*h_*.joblib"):
        groups.setdefault((f.stem.split("_")[1], model_kind(f)), []).append(f)
    deleted = []
    for files in groups.values():
        for f in sorted(files, key=lambda f: f.stem.rsplit("_", 1)[-1])[:-keep]:
            f.unlink()
            deleted.append(f)
    return deleted


def latest_model(folder: Path, bin_hours: int, kind: str = "gbt") -> dict[str, Any] | None:
    """The newest `kind` model saved by `make train` for `bin_hours` bins (the file name carries the UTC version);
    None if there is none."""
    files = sorted((f for f in Path(folder).glob(f"forecast_{bin_hours}h_*.joblib") if model_kind(f) == kind),
                   key=lambda f: f.stem.rsplit("_", 1)[-1])
    return joblib.load(files[-1]) | {"file": files[-1].name, "kind": kind} if files else None


def forecast_window(
    saved: dict[str, Any], hourly: pd.DataFrame, origin: datetime, past_hours: int, tides: Tides | None = None,
) -> pd.DataFrame:
    """Forecast and actual counts per bin, from `past_hours` before `origin` to the saved model's horizon after
    it, for the model's target, from an hourly table (`make gates` layout). Only bins before `origin`'s bin are
    known; each forecast uses only bins a horizon or more before it, so a past bin's forecast is the one that
    would have been made a day earlier. Columns: bin, forecast, actual (NaN if unknown), future."""
    b, horizon = saved["bin_hours"], saved["horizon_hours"]
    start = pd.Timestamp(origin).floor(f"{b}h")
    bins = pd.date_range(start - pd.Timedelta(hours=past_hours), start + pd.Timedelta(hours=horizon - b), freq=f"{b}h")
    if hourly.empty:
        y = pd.Series(dtype=float, index=pd.DatetimeIndex([]))
    else:
        y = target_series(hourly, saved["target"], b, saved["max_outage_minutes"])
    y = y[y.index < start]  # a replay's table also holds the hours after its clock
    full = y.reindex(y.index.union(bins))
    if tides is None and any(name.startswith("tide_") for name in saved["features"]):
        raise ValueError(f"{saved.get('file', 'this model')} uses tide inputs: pass the predictions (make tides)")
    X = model_features(full, b, horizon, tides)[saved["features"]]
    return pd.DataFrame({
        "bin": bins, "forecast": predict(saved["model"], X).reindex(bins).to_numpy(),
        "actual": full.reindex(bins).to_numpy(), "future": bins >= start,
    })


def rolling_origin(y: pd.Series, X: pd.DataFrame, folds: list[tuple[date, date]],
                   models: dict[str, dict[str, Any]]) -> pd.DataFrame:
    """Rolling-origin evaluation: for each fold (the first and last day of a test block), fit every model in
    `models` (kind: params) on the bins before the block only, and score it and the baselines on the block's bins,
    on every bin (models, time-of-day mean, always zero; scope "every bin") and on the bins every baseline can score
    (scope "shared"). One row per fold, scope, and forecast: fold (the block's first day), scope, forecast, MAE,
    RMSE, bins."""
    rows = []
    for first, last in folds:
        start = pd.Timestamp(first)
        train = y.index < start
        test = ~train & (y.index < pd.Timestamp(last) + pd.Timedelta(days=1))
        fitted = {MODEL_NAMES[kind]: predict(fit_model(X[train], y[train], params, kind), X[test])
                  for kind, params in models.items()}
        base = {name: fc[test] for name, fc in baselines(y, start).items()}
        for scope, forecasts in [("every bin", fitted | {TOD: base[TOD], ZERO: base[ZERO]}), ("shared", fitted | base)]:
            table = score(y[test], forecasts, start)
            rows += table.assign(fold=first, scope=scope).to_dict("records")
    return pd.DataFrame(rows)


def rolling_summary(rows: pd.DataFrame) -> pd.DataFrame:
    """Each forecast's scores across the folds of `rolling_origin` rows of one scope, best mean MAE first: mean and
    standard deviation of MAE and RMSE (each block counts once), and against the time-of-day mean, the mean and
    standard deviation of the MAE difference per block, and in how many blocks its MAE was lower. Blocks differ in
    how busy they are, so the paired difference shows a model's edge better than the spread of its own MAE."""
    mae = rows.pivot(index="fold", columns="forecast", values="MAE")
    rmse = rows.pivot(index="fold", columns="forecast", values="RMSE")
    diff = mae.sub(mae[TOD], axis=0)
    return pd.DataFrame({
        "MAE": mae.mean(), "MAE sd": mae.std(), "RMSE": rmse.mean(), "RMSE sd": rmse.std(),
        "MAE vs time-of-day": diff.mean(), "difference sd": diff.std(), "blocks better": (diff < 0).sum(),
        "blocks": mae.notna().sum(),
    }).sort_values("MAE").rename_axis("forecast").reset_index()


def tide_effect(rows: pd.DataFrame) -> pd.DataFrame:
    """Per model, from `rolling_origin` rows of both variants (column `tides`) on every bin: mean MAE without and
    with the tide inputs, the per-block difference (with minus without) as mean and standard deviation, and the
    blocks where tides lowered the MAE."""
    every = rows[rows["scope"] == "every bin"]
    mae = every.pivot_table(index="fold", columns=["forecast", "tides"], values="MAE")
    out = []
    for model in [m for m in MODEL_NAMES.values() if m in mae.columns.get_level_values(0)]:
        diff = mae[(model, True)] - mae[(model, False)]
        out.append({"forecast": model, "without": mae[(model, False)].mean(), "with tides": mae[(model, True)].mean(),
                    "difference": diff.mean(), "difference sd": diff.std(), "blocks better": int((diff < 0).sum()),
                    "blocks": int(diff.notna().sum())})
    return pd.DataFrame(out)


def feature_importance(model: RegressorMixin, X: pd.DataFrame, y: pd.Series, repeats: int = 10) -> pd.DataFrame:
    """How much the model's MAE grows when each feature is shuffled on the bins where `y` is known (permutation
    importance), most important first: feature, mae_increase, std."""
    known = y.notna().to_numpy()
    r = permutation_importance(model, X[known], y[known], scoring="neg_mean_absolute_error", n_repeats=repeats,
                               random_state=0)
    return (pd.DataFrame({"feature": X.columns, "mae_increase": r.importances_mean, "std": r.importances_std})
            .sort_values("mae_increase", ascending=False).reset_index(drop=True))


def saved_models(folder: Path) -> list[dict[str, Any]]:
    """Every model `make train` saved, newest first, with its file name (the version) added."""
    files = sorted(Path(folder).glob("forecast_*h_*.joblib"), key=lambda f: f.stem.rsplit("_", 1)[-1], reverse=True)
    return [joblib.load(f) | {"file": f.name, "kind": model_kind(f)} for f in files]
