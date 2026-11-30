"""Train the arrival forecast offline from data/crossings_hourly.parquet (never Kafka): every model kind in
`forecast.models`, for each bin size, on the same features and split.

Each model is fitted on the training days only and scored against the baselines on the test block; then it is
refitted on all days and saved to a versioned file with its features, settings, test scores, the test-block
forecasts and permutation importance of the training-days fit (for the dashboard's Models page), and the training
days' time-of-day means (the baseline, for scoring on live data).
"""

from datetime import datetime, timezone
from pathlib import Path

import joblib
import pandas as pd

from models.forecast import (
    MODEL_NAMES, baselines, feature_importance, fit_model, is_test, predict, prune_versions, range_coverage, score,
)
from pipeline.config import load_config
from pipeline.features import load_tides, model_features, target_series


def main() -> None:
    cfg = load_config()
    f = cfg["forecast"]
    t = cfg["gates"]["target"]
    test_start = cfg["split"]["test_start"]
    hourly = pd.read_parquet(cfg["paths"]["crossings_hourly"])
    tides = load_tides(cfg)
    out_dir = Path(cfg["paths"]["forecast_models"])
    out_dir.mkdir(parents=True, exist_ok=True)
    version = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    print(f"target: {t['gate']}, {t['direction']}, {'+'.join(t['groups'])}; test from {test_start}; "
          f"forecast {f['horizon_hours']} h ahead{', with tide inputs' if tides else ''}\n")
    for bin_hours in f["bin_hours"]:
        y = target_series(hourly, t, bin_hours, f["max_outage_minutes"])
        X = model_features(y, bin_hours, f["horizon_hours"], tides)
        test = is_test(y.index, test_start)
        train_known = y[~test].dropna()
        tod = train_known.groupby(train_known.index.strftime("%H:%M")).mean()
        print(f"{bin_hours} h bins: {int(y[~test].notna().sum())} train bins, {int(y[test].notna().sum())} test bins")
        compared = []
        for kind, params in f["models"].items():
            model = fit_model(X[~test], y[~test], params, kind)
            forecasts = {"model": predict(model, X), **baselines(y, test_start)}
            shared = score(y, forecasts, test_start)
            wide = score(y, {k: forecasts[k] for k in ["model", "time-of-day mean (train)", "always zero"]}, test_start)
            tested = pd.DataFrame({"bin": y.index[test], "actual": y[test].to_numpy()} |
                                  {name: fc[test].to_numpy() for name, fc in forecasts.items()})
            importance = feature_importance(model, X[test], y[test])
            final = fit_model(X, y, params, kind)
            path = out_dir / f"forecast_{bin_hours}h_{kind}_{version}.joblib"
            joblib.dump({
                "model": final, "kind": kind, "features": list(X.columns), "bin_hours": bin_hours, "target": t,
                "horizon_hours": f["horizon_hours"], "max_outage_minutes": f["max_outage_minutes"], "params": params,
                "trained_on": [str(y.index.min()), str(y.index.max())], "test_start": str(test_start),
                "test_scores": {"shared": shared.to_dict("records"), "all_test_bins": wide.to_dict("records")},
                "train_bins": int(y[~test].notna().sum()), "test_bins": int(y[test].notna().sum()),
                "test_forecasts": tested, "importance": importance, "time_of_day_means": tod.to_dict(),
            }, path)
            row = wide.set_index("forecast").loc["model"]
            cover = range_coverage(y, forecasts["model"], f["range_level"], test)
            compared.append({"model": MODEL_NAMES[kind], "MAE": row["MAE"], "RMSE": row["RMSE"],
                             "in range": cover["inside"], "expected": cover["expected"],
                             "top feature": importance["feature"].iloc[0], "file": path.name})
        baseline = wide.set_index("forecast")
        for name in ["time-of-day mean (train)", "always zero"]:
            compared.append({"model": name, "MAE": baseline.loc[name, "MAE"], "RMSE": baseline.loc[name, "RMSE"]})
        print(f"every test bin (lower is better; in range: actual counts inside the {f['range_level']:.0%} likely "
              "range, expected: if counts were Poisson with the forecast mean):")
        print(pd.DataFrame(compared).round(3).fillna("").to_string(index=False) + "\n")
    print(f"saved to {out_dir} (each model refitted on all known bins)")
    deleted = prune_versions(out_dir, f["keep_versions"])
    if deleted:
        print(f"deleted {len(deleted)} older versions (keeping the newest {f['keep_versions']} of each model and bin size)")

if __name__ == "__main__":
    main()
