"""Batch job: find gate crossings in the clean NOAA history (data/clean), write them (data/crossings,
Parquet by date) and crossings per hour, gate, direction, and vessel group (the forecast target table), with
each hour's feed-outage minutes so the forecast can treat a broken hour as missing rather than quiet.

With `--source live`, the same rule runs on the live history (data/live/history) and writes to the live
crossings paths instead, for scoring the forecast on the live feed; only the hours complete by the newest
report are kept. Live days never reach training, which reads only the NOAA table."""

import argparse

import pandas as pd
from pyspark.sql import functions as F

from pipeline.config import load_config
from pipeline.features import target_series
from pipeline.gates import CROSSING_SCHEMA, find_crossings, hourly_table
from pipeline.spark import get_spark, reports_per_minute

INPUT_COLUMNS = ["ts", "mmsi", "name", "vessel_type", "lat", "lon"]
# Input reports, crossings, and hourly table (keys in `paths`) for each source.
SOURCES = {
    "noaa": ("clean", "crossings", "crossings_hourly"),
    "live": ("live_history", "live_crossings", "live_crossings_hourly"),
}


def main(source: str) -> None:
    cfg = load_config()
    g = cfg["gates"]
    inputs, out, out_hourly = (cfg["paths"][key] for key in SOURCES[source])
    spark = get_spark(cfg, "vessel-watch-gates")
    reports = spark.read.parquet(str(inputs))
    days = [r.date for r in reports.select("date").distinct().collect()]
    print(f"read {reports.count():,} reports from {len(days)} days in {inputs}; {len(g['lines'])} gates")

    crossings = (
        reports.select(*INPUT_COLUMNS)
        .groupBy("mmsi")
        .applyInPandas(lambda vessel: find_crossings(vessel, g), schema=CROSSING_SCHEMA)
        .cache()
    )
    crossings.write.mode("overwrite").partitionBy("date").parquet(str(out))
    print(f"wrote {crossings.count():,} crossings to {out}")

    # Epoch seconds, not timestamps, cross to pandas: no time zone conversion on the way.
    events = crossings.select("gate", "direction", "vessel_type", F.unix_timestamp("ts").alias("epoch")).toPandas()
    events["ts"] = pd.to_datetime(events["epoch"], unit="s")
    # The live history's last day is still arriving: keep the hours complete by its newest report.
    until = None
    if source == "live":
        until = pd.to_datetime(reports.agg(F.max(F.unix_timestamp("ts"))).first()[0], unit="s")
    hourly = hourly_table(events, reports_per_minute(reports), days, cfg, until=until)
    outage = hourly.groupby("hour")["outage_minutes"].first()
    print(f"{(outage > 0).sum()} hours have feed-outage minutes, {(outage >= cfg['forecast']['max_outage_minutes']).sum()} "
          f"of them {cfg['forecast']['max_outage_minutes']} or more (missing in the forecast)")
    hourly.to_parquet(out_hourly, index=False)

    per_day = hourly.groupby(["gate", "group", "direction"])["crossings"].sum().unstack() / len(days)
    print("crossings per day:\n" + per_day.round(1).to_string())
    t = g["target"]
    per_hour = target_series(hourly, t, 1, cfg["forecast"]["max_outage_minutes"]).dropna()
    print(f"target ({t['gate']}, {t['direction']}, {'+'.join(t['groups'])}): {per_hour.mean():.2f} per hour, "
          f"{(per_hour == 0).mean():.0%} of hours zero ({len(per_hour):,} hours without a feed outage)")
    print(f"wrote {len(hourly):,} hourly counts to {out_hourly}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default="noaa", choices=list(SOURCES), help="NOAA history or live history")
    main(parser.parse_args().source)
