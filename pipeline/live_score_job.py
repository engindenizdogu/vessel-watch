"""Score the arrival forecast on the live feed: the newest saved model of each kind (trained on NOAA days only by
`make train`) and the baselines, on every live bin (data/live/crossings_hourly.parquet, from `make gates
SOURCE=live`).

The live weeks are a second test set from a different source (AISStream, not NOAA) and never reach training.
The NOAA and live tables are joined into one series: lags are looked up by timestamp and the live history starts
about two years after the NOAA days, so no live feature reaches into NOAA; the time-of-day mean is taken over
every NOAA bin, the days the saved models were refitted on.
"""

import pandas as pd

from models.forecast import MODEL_NAMES, TOD, ZERO, baselines, is_test, latest_model, predict, range_coverage, score
from pipeline.config import load_config
from pipeline.features import load_tides, model_features, target_series


def main() -> None:
    cfg = load_config()
    f = cfg["forecast"]
    t = cfg["gates"]["target"]
    noaa = pd.read_parquet(cfg["paths"]["crossings_hourly"])
    live = pd.read_parquet(cfg["paths"]["live_crossings_hourly"])
    live_start = live["hour"].min()
    tides = load_tides(cfg)
    print(f"target: {t['gate']}, {t['direction']}, {'+'.join(t['groups'])}; live history "
          f"{live_start:%Y-%m-%d} to {live['hour'].max():%Y-%m-%d %H:00} UTC; NOAA {noaa['hour'].min():%Y-%m-%d} to "
          f"{noaa['hour'].max():%Y-%m-%d}\n")
    for bin_hours in f["bin_hours"]:
        y = target_series(pd.concat([noaa, live], ignore_index=True), t, bin_hours, f["max_outage_minutes"])
        X = model_features(y, bin_hours, f["horizon_hours"], tides)
        on_live = is_test(y.index, live_start)
        models = {}
        for kind in f["models"]:
            saved = latest_model(cfg["paths"]["forecast_models"], bin_hours, kind)
            if saved is None:
                raise SystemExit(f"no saved {kind} model for {bin_hours} h bins; run make train")
            if (saved["target"], saved["horizon_hours"], saved["max_outage_minutes"]) != (
                    t, f["horizon_hours"], f["max_outage_minutes"]):
                raise SystemExit(f"{saved['file']} was trained with other forecast settings; run make train")
            models[MODEL_NAMES[kind]] = predict(saved["model"], X[saved["features"]])
            print(f"{MODEL_NAMES[kind]}: {saved['file']}")

        base = baselines(y, live_start)
        known = y[on_live].dropna()
        noaa_known = y[~on_live].dropna()
        print(f"\n{bin_hours} h bins: {len(known)} live bins known, {int(y[on_live].isna().sum())} missing (feed "
              f"outage or no history); actual mean {known.mean():.2f} per bin live, {noaa_known.mean():.2f} on NOAA; "
              f"{(known == 0).mean():.0%} zero live, {(noaa_known == 0).mean():.0%} on NOAA")
        for title, forecasts in [("bins every forecast can score", models | base),
                                 ("every live bin", models | {TOD: base[TOD], ZERO: base[ZERO]})]:
            table = score(y, forecasts, live_start)
            bins = on_live & y.notna().to_numpy()  # the bins `score` uses, for the means
            for fc in forecasts.values():
                bins &= fc.notna().to_numpy()
            table["mean forecast"] = [forecasts[name][bins].mean() for name in table["forecast"]]
            # The likely range only for forecasts of a Poisson mean (the models and the time-of-day mean).
            cover = {name: range_coverage(y, forecasts[name], f["range_level"], bins) for name in [*models, TOD]}
            table["in range"] = table["forecast"].map(lambda name: cover[name]["inside"] if name in cover else None)
            table["expected"] = table["forecast"].map(lambda name: cover[name]["expected"] if name in cover else None)
            print(f"{title} ({int(bins.sum())} bins, actual mean {y[bins].mean():.2f}), lower is better; in range: "
                  f"actual counts inside the {f['range_level']:.0%} likely range, expected: if counts were Poisson:")
            print(table.drop(columns="bins").round(3).fillna("").to_string(index=False) + "\n")


if __name__ == "__main__":
    main()
