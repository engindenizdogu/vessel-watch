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
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.inspection import permutation_importance

from pipeline.features import forecast_features, lagged, target_series

WEEK_H, DAY_H = 168, 24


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
        "time-of-day mean (train)": time_of_day_mean(y, ~is_test(y.index, test_start)),
        "always zero": pd.Series(0.0, index=y.index),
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


def fit_model(X: pd.DataFrame, y: pd.Series, params: dict[str, Any]) -> HistGradientBoostingRegressor:
    """Gradient-boosted trees with a Poisson loss (the target is a small count) on the bins where `y` is known.
    Missing features are allowed; early stopping is off so the fit does not depend on a random validation split."""
    known = y.notna().to_numpy()
    model = HistGradientBoostingRegressor(loss="poisson", early_stopping=False, random_state=0, **params)
    return model.fit(X[known], y[known])


def predict(model: HistGradientBoostingRegressor, X: pd.DataFrame) -> pd.Series:
    """The model's forecast for every row of `X`."""
    return pd.Series(model.predict(X), index=X.index)


def latest_model(folder: Path, bin_hours: int) -> dict[str, Any] | None:
    """The newest model saved by `make train` for `bin_hours` bins (the file name carries the UTC version);
    None if there is none."""
    files = sorted(Path(folder).glob(f"forecast_{bin_hours}h_*.joblib"))
    return joblib.load(files[-1]) | {"file": files[-1].name} if files else None


def forecast_window(saved: dict[str, Any], hourly: pd.DataFrame, origin: datetime, past_hours: int) -> pd.DataFrame:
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
    X = forecast_features(full, b, horizon)[saved["features"]]
    return pd.DataFrame({
        "bin": bins, "forecast": predict(saved["model"], X).reindex(bins).to_numpy(),
        "actual": full.reindex(bins).to_numpy(), "future": bins >= start,
    })


def feature_importance(model: HistGradientBoostingRegressor, X: pd.DataFrame, y: pd.Series, repeats: int = 10) -> pd.DataFrame:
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
    return [joblib.load(f) | {"file": f.name} for f in files]
