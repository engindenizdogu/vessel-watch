"""Download NOAA CO-OPS tide predictions for one station (`tides` in config.yaml): hourly predicted water levels
and the times of high and low water, year by year, to data/tides/ (`make tides`). Predictions are astronomical
and published years ahead, so a day-ahead forecast may use them without leakage."""

import pandas as pd
import requests

from pipeline.config import load_config


def fetch(t: dict, year: int, interval: str) -> pd.DataFrame:
    """One year of predictions (`interval` "h" for hourly levels, "hilo" for high and low water): ts (UTC),
    height_m above mean lower low water, and for "hilo" the type, H or L."""
    params = {
        "product": "predictions", "station": t["station"], "begin_date": f"{year}0101", "end_date": f"{year}1231",
        "datum": "MLLW", "time_zone": "gmt", "units": "metric", "interval": interval, "format": "json",
    }
    response = requests.get(t["url"], params=params, timeout=60)
    response.raise_for_status()
    body = response.json()
    if "predictions" not in body:
        raise RuntimeError(f"no {interval} predictions for {year}: {body}")
    df = pd.DataFrame(body["predictions"])
    return df.assign(ts=pd.to_datetime(df["t"]), height_m=df["v"].astype(float)).drop(columns=["t", "v"])


def main() -> None:
    cfg = load_config()
    t = cfg["tides"]
    out = cfg["paths"]["tides"]
    out.mkdir(parents=True, exist_ok=True)
    for interval, name in [("h", "hourly"), ("hilo", "high_low")]:
        df = pd.concat([fetch(t, year, interval) for year in t["years"]], ignore_index=True)
        df.to_parquet(out / f"{name}.parquet", index=False)
        print(f"{name}: {len(df):,} predictions for station {t['station']}, {df['ts'].min()} to {df['ts'].max()} UTC")


if __name__ == "__main__":
    main()
