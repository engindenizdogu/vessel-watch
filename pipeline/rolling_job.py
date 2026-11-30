"""Rolling-origin evaluation of the arrival forecast: each sampled history block in the test period (from
`split.test_start`) is tested in turn, after training every model in `forecast.models` only on the days before
it. One test block cannot separate models whose scores differ by thousandths; seven give a mean and a spread.

With `forecast.tides` on, every block is run twice, without and with the tide inputs, so their effect is measured
on the same blocks. Prints each forecast's mean and spread across the blocks (with the configured inputs) and the
tide comparison, and writes the per-block scores to data/eval/forecast_rolling.parquet for the Models page
(column `tides`). Saves no model: `make train` does that."""

import numpy as np
import pandas as pd

from ingest.noaa_history import sample_blocks
from models.forecast import TOD, rolling_origin, rolling_summary, tide_effect
from pipeline.config import load_config
from pipeline.features import load_tides, model_features, target_series


def main() -> None:
    cfg = load_config()
    f, h = cfg["forecast"], cfg["history"]
    t = cfg["gates"]["target"]
    hourly = pd.read_parquet(cfg["paths"]["crossings_hourly"])
    tides = load_tides(cfg)
    blocks = sample_blocks(h["ranges"], h["blocks"], h["block_days"], h["seed"])
    folds = [(b[0], b[-1]) for b in blocks if b[0] >= cfg["split"]["test_start"]]
    print(f"target: {t['gate']}, {t['direction']}, {'+'.join(t['groups'])}; {len(folds)} test blocks, each after "
          f"training on every day before it: {', '.join(f'{first:%b %d}' for first, _ in folds)}\n")
    results = []
    for bin_hours in f["bin_hours"]:
        y = target_series(hourly, t, bin_hours, f["max_outage_minutes"])
        variants = [False, True] if tides else [False]
        rows = pd.concat([
            rolling_origin(y, model_features(y, bin_hours, f["horizon_hours"], tides if use else None), folds,
                           f["models"]).assign(tides=use)
            for use in variants
        ], ignore_index=True)
        results.append(rows.assign(bin_hours=bin_hours))
        configured = rows[rows["tides"] == bool(tides)]
        for scope, title in [("every bin", "every bin of each block"), ("shared", "bins every baseline can score")]:
            print(f"{bin_hours} h bins{', with tide inputs' if tides else ''}, {title}: mean and standard deviation "
                  f"across blocks; against the {TOD}, the mean MAE difference, its sd, and the blocks with a lower MAE:")
            print(rolling_summary(configured[configured["scope"] == scope]).round(3).to_string(index=False) + "\n")
        if tides:
            effect = tide_effect(rows)
            effect["t"] = effect["difference"] / (effect["difference sd"] / np.sqrt(effect["blocks"]))
            print(f"{bin_hours} h bins, tide inputs: MAE without and with them (mean over blocks), the per-block "
                  "difference, its sd, the blocks where they helped, and the paired t:")
            print(effect.round(4).to_string(index=False) + "\n")
    out = cfg["paths"]["eval"] / "forecast_rolling.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    pd.concat(results, ignore_index=True).to_parquet(out, index=False)
    print(f"wrote the per-block scores to {out}")


if __name__ == "__main__":
    main()
