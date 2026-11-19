"""Train the arrival forecast offline from data/crossings_hourly.parquet (never Kafka), for each bin size.

The model is fitted on the training days only and scored against the baselines on the test block; then it is
refitted on all days and saved to a versioned file with its features, settings, test scores, the test-block
forecasts and permutation importance of the training-days fit (for the dashboard's Models page), and the training
days' time-of-day means (the baseline, for scoring on live data).
"""

from datetime import datetime, timezone
from pathlib import Path

import joblib
import pandas as pd

from models.forecast import baselines, feature_importance, fit_model, is_test, predict, score
from pipeline.config import load_config
from pipeline.features import forecast_features, target_series


def main() -> None:
    cfg = load_config()
    f = cfg["forecast"]
    t = cfg["gates"]["target"]
    test_start = cfg["split"]["test_start"]
    hourly = pd.read_parquet(cfg["paths"]["crossings_hourly"])
    out_dir = Path(cfg["paths"]["forecast_models"])
    out_dir.mkdir(parents=True, exist_ok=True)
    version = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    print(f"target: {t['gate']}, {t['direction']}, {'+'.join(t['groups'])}; test from {test_start}; "
          f"forecast {f['horizon_hours']} h ahead\n")
    for bin_hours in f["bin_hours"]:
        y = target_series(hourly, t, bin_hours, f["max_outage_minutes"])
        X = forecast_features(y, bin_hours, f["horizon_hours"])
        test = is_test(y.index, test_start)
        model = fit_model(X[~test], y[~test], f["model"])
        forecasts = {"model": predict(model, X), **baselines(y, test_start)}
        print(f"{bin_hours} h bins: {int(y[~test].notna().sum())} train bins, {int(y[test].notna().sum())} test bins")
        print("all forecasts on the bins every one of them can score:")
        shared = score(y, forecasts, test_start)
        print(shared.round(3).to_string(index=False))
        wide_names = ["model", "time-of-day mean (train)", "always zero"]
        print("on every test bin (no seasonal-naive lags needed):")
        wide = score(y, {k: forecasts[k] for k in wide_names}, test_start)
        print(wide.round(3).to_string(index=False) + "\n")
        tested = pd.DataFrame({"bin": y.index[test], "actual": y[test].to_numpy()} |
                              {name: fc[test].to_numpy() for name, fc in forecasts.items()})
        importance = feature_importance(model, X[test], y[test])
        print("permutation importance on the test bins (MAE increase when shuffled):")
        print(importance.round(4).to_string(index=False) + "\n")
        train_known = y[~test].dropna()
        tod = train_known.groupby(train_known.index.strftime("%H:%M")).mean()
        final = fit_model(X, y, f["model"])
        path = out_dir / f"forecast_{bin_hours}h_{version}.joblib"
        joblib.dump({
            "model": final, "features": list(X.columns), "bin_hours": bin_hours, "target": t,
            "horizon_hours": f["horizon_hours"], "max_outage_minutes": f["max_outage_minutes"], "params": f["model"],
            "trained_on": [str(y.index.min()), str(y.index.max())], "test_start": str(test_start),
            "test_scores": {"shared": shared.to_dict("records"), "all_test_bins": wide.to_dict("records")},
            "train_bins": int(y[~test].notna().sum()), "test_bins": int(y[test].notna().sum()),
            "test_forecasts": tested, "importance": importance, "time_of_day_means": tod.to_dict(),
        }, path)
        print(f"saved {path} (refitted on all {int(y.notna().sum())} known bins)\n")


if __name__ == "__main__":
    main()
