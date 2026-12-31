"""Structured Streaming job: read the raw topic, apply the stateless cleaning steps, and write to the run's
serving folder (`serving_dir`). Three queries, each with its own checkpoint:
- reports: reads Kafka and cleans each micro-batch once, then writes it to `positions` (every report, for the
  map), its off-route reports to `offroute` (`models.offroute.flag_offroute`, joined with the lanes
  `make offroute` learned; skipped until that file exists, and read once at start), and on the live feed every
  report to live history (the training sink; `make compact` later merges it per day and runs the duplicate and
  spike steps, which need each vessel's other reports). These writes are at least once: a micro-batch retried
  after a crash can repeat its reports, which every reader tolerates (latest report per vessel, duplicates
  dropped by compaction and by the alert feed).
- gap_events: signal gaps from per-vessel state (`models.gaps.track_gaps`, event-time timeout);
- minute_counts: reports per minute, which the feed-outage guard reads (`models.gaps.confirmed_gaps`).
The two stateful queries are separate because Spark cannot run stateful operators inside a micro-batch
function; they use `stream.shuffle_partitions` state partitions and keep their sink logs for
`stream.alert_serving_days`.

Live and replay share the topic, so each run keeps only its own era by event time: live keeps reports from
the last `stream.live_max_age_days`, replay keeps older ones. A replay run starts fresh each time and reads
only messages produced after it starts. A simulate run (the public site since AISStream closed, fed by
`make simulate`) is a replay run that never ends, so it also deletes its old serving days, like the live run's
compaction, counted back from the newest simulated day.
"""

import argparse
import shutil
import threading
import time
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery
from pyspark.sql.streaming.state import GroupStateTimeout
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

from models.gaps import GAP_SCHEMA, REPORT_COLUMNS, STATE_SCHEMA, track_gaps
from models.offroute import flag_offroute
from pipeline.clean import stateless_steps
from pipeline.compact_job import compact, partition_days, prune_outputs
from pipeline.config import load_config, serving_dir
from pipeline.spark import get_spark

QUERIES = ("reports", "gap_events", "minute_counts")  # one checkpoint each; "reports" writes positions, offroute, history

# Shared message schema emitted by both producers (see ingest/live_client.py).
RAW_SCHEMA = StructType([
    StructField("ts", StringType()),
    StructField("mmsi", LongType()),
    StructField("name", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("sog", DoubleType()),
    StructField("cog", DoubleType()),
    StructField("heading", IntegerType()),
    StructField("vessel_type", IntegerType()),
    StructField("status", IntegerType()),
])


def parse_raw(kafka_df: DataFrame) -> DataFrame:
    """Turn Kafka rows into typed position reports with a UTC event timestamp and a date column."""
    return (
        kafka_df
        .select(F.from_json(F.col("value").cast("string"), RAW_SCHEMA).alias("r"))
        .select("r.*")
        .withColumn("ts", F.to_timestamp("ts"))
        .withColumn("date", F.to_date("ts"))
    )


def keep_run(positions: DataFrame, run: str, live_max_age_days: int) -> DataFrame:
    """Keep the reports that belong to `run`: live keeps the last `live_max_age_days` days, replay and simulate
    older ones."""
    recent = F.col("ts") >= F.expr(f"current_timestamp() - INTERVAL {live_max_age_days} DAYS")
    return positions.where(recent if run == "live" else ~recent)


def gap_events(positions: DataFrame, cfg: dict[str, Any]) -> DataFrame:
    """Signal-gap events: the gap rule per vessel with state and an event-time timeout. Open gaps fire once the
    watermark passes their alert time; the watermark trails the newest report by `stream.watermark_seconds`,
    and later reports are dropped as late."""
    return (
        positions.withWatermark("ts", f"{cfg['stream']['watermark_seconds']} seconds")
        .select(*REPORT_COLUMNS)
        .groupBy("mmsi")
        .applyInPandasWithState(
            lambda key, batches, state: track_gaps(key, batches, state, cfg),
            outputStructType=GAP_SCHEMA,
            stateStructType=STATE_SCHEMA,
            outputMode="append",
            timeoutConf=GroupStateTimeout.EventTimeTimeout,
        )
        # Computing a column in Spark adds a projection: the Python state operator emits columnar rows, which the
        # file writer's sort by date cannot take (ClassCastException to UnsafeRow in Spark 3.5).
        .withColumn("date", F.to_date("last_ts"))
    )


def minute_counts(positions: DataFrame, cfg: dict[str, Any]) -> DataFrame:
    """Reports per minute, written once the watermark passes the minute (minutes without reports are absent)."""
    return (
        positions.withWatermark("ts", f"{cfg['stream']['watermark_seconds']} seconds")
        .groupBy(F.window("ts", "1 minute"))
        .count()
        .select(F.col("window.start").alias("minute"), F.col("count").alias("reports"),
                F.to_date("window.start").alias("date"))
    )


def write_parquet(df: DataFrame, path: Path, checkpoint: Path, trigger_seconds: int, retention_hours: int) -> StreamingQuery:
    """Append a stream to date-partitioned Parquet, one file per micro-batch and date; the query is named after
    the output folder. The sink's log of written files forgets entries older than `retention_hours`, so it does
    not grow forever (the files themselves are deleted by compaction's pruning)."""
    return (
        df.coalesce(1)  # instead of one file per Kafka or shuffle partition
        .writeStream.format("parquet")
        .queryName(path.name)
        .option("path", str(path))
        .option("checkpointLocation", str(checkpoint))
        .option("retention", f"{retention_hours}h")
        .partitionBy("date")
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )


def report_writer(out: Path, lanes: DataFrame | None, history: Path | None, cfg: dict[str, Any]) -> Callable:
    """The reports query's micro-batch function: one cleaned batch, read and cleaned once, written to `positions`,
    its off-route reports (when `lanes` exist) to `offroute`, and (live feed) to `history`, one file per date each."""
    def write(batch: DataFrame, _batch_id: int) -> None:
        batch = batch.persist()
        try:
            if batch.isEmpty():
                return
            targets = [(batch, out / "positions")]
            if lanes is not None:
                targets.append((flag_offroute(batch, lanes, cfg), out / "offroute"))
            if history is not None:
                targets.append((batch, history))
            for df, path in targets:
                df.coalesce(1).write.mode("append").partitionBy("date").parquet(str(path))
        finally:
            batch.unpersist()
    return write


def log_late_reports(queries: list[StreamingQuery], every_seconds: int) -> None:
    """Print how many reports each micro-batch dropped as too late for the watermark (otherwise silent)."""
    done: dict[str, int] = {}
    while True:
        time.sleep(every_seconds)
        for q in queries:
            for p in q.recentProgress:
                if p["batchId"] <= done.get(q.name, -1):
                    continue
                done[q.name] = p["batchId"]
                late = sum(op.get("numRowsDroppedByWatermark", 0) for op in p["stateOperators"])
                if late:
                    print(f"{q.name}: batch {p['batchId']} dropped {late:,} late reports (watermark {p['eventTime'].get('watermark')})")


def compact_every(spark: SparkSession, cfg: dict[str, Any], minutes: int) -> None:
    """Compact live history now and then every `minutes`; a failed run is logged and retried, not fatal."""
    while True:
        try:
            compact(spark, cfg, datetime.now(timezone.utc).date())
        except Exception as e:  # keep streaming; the files stay in incoming for the next run
            print(f"live history compaction failed, retrying in {minutes} min: {e}")
        time.sleep(minutes * 60)


def prune_every(cfg: dict[str, Any], serving: Path, minutes: int) -> None:
    """Simulation: every `minutes`, delete serving days before the kept window, counted back from the newest
    simulated day (the positions' newest date folder); a failed run is logged and retried."""
    while True:
        time.sleep(minutes * 60)
        try:
            if days := partition_days(serving / "positions"):
                prune_outputs(serving, max(days), cfg["stream"])
        except OSError as e:
            print(f"pruning serving days failed, retrying in {minutes} min: {e}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", default="live", choices=["live", "replay", "simulate"],
                        help="which producer is feeding the topic; each run gets its own checkpoint")
    args = parser.parse_args()

    cfg = load_config()
    paths, s = cfg["paths"], cfg["stream"]
    live = args.run == "live"
    out = serving_dir(cfg, args.run)
    checkpoints = {name: paths["checkpoints"] / f"{name}_{args.run}" for name in QUERIES}
    if not live:
        # A replay is a session, not a feed to resume. Outputs go with their checkpoints: a new checkpoint
        # restarts batch ids at 0, and Spark skips batches that an output's old _spark_metadata already lists.
        for folder in (out, *checkpoints.values()):
            shutil.rmtree(folder, ignore_errors=True)
        print(f"{args.run.capitalize()} run: cleared {out} and its checkpoints")

    spark = get_spark(
        cfg, "vessel-watch-stream", packages=[cfg["kafka"]["spark_package"]], driver_memory=s["driver_memory"],
        shuffle_partitions=s["shuffle_partitions"],
    )
    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg["kafka"]["bootstrap_servers"])
        .option("subscribe", cfg["kafka"]["topic_raw"])
        # Live resumes from the earliest message Kafka keeps; replay skips earlier replays still in the topic.
        .option("startingOffsets", "earliest" if live else "latest")
        # A checkpoint older than Kafka's retention (7 days, e.g. the stream was off for a week) points at deleted
        # messages: skip to the oldest one kept, with a warning, instead of stopping. Those messages are gone anyway.
        .option("failOnDataLoss", "false")
        .load()
    )
    positions = parse_raw(kafka_df)
    for _, step in stateless_steps(cfg):
        positions = step(positions)
    positions = keep_run(positions, args.run, s["live_max_age_days"])

    lanes = None
    if paths["ship_lanes"].exists():
        lanes = spark.read.parquet(str(paths["ship_lanes"])).cache()
    else:
        print(f"No {paths['ship_lanes']} yet (make offroute): off-route alerts are off")
    history = paths["live_incoming"] if live else None
    reports = (
        positions.writeStream.queryName("reports")
        .foreachBatch(report_writer(out, lanes, history, cfg))
        .option("checkpointLocation", str(checkpoints["reports"]))
        .trigger(processingTime=f"{s['trigger_seconds']} seconds")
        .start()
    )
    retention = s["alert_serving_days"] * 24
    stateful = [write_parquet(df, out / name, checkpoints[name], s["trigger_seconds"], retention)
                for name, df in [("gap_events", gap_events(positions, cfg)), ("minute_counts", minute_counts(positions, cfg))]]
    queries = [reports, *stateful]
    written = ["positions", *(["offroute"] if lanes is not None else []), "gap_events", "minute_counts"]
    print(f"Streaming {cfg['kafka']['topic_raw']} -> {', '.join(str(out / name) for name in written)}")
    threading.Thread(target=log_late_reports, args=(stateful, s["trigger_seconds"]), daemon=True).start()

    if live:
        print(f"Live history: {cfg['kafka']['topic_raw']} -> {paths['live_incoming']} (from the earliest message Kafka keeps)")
        threading.Thread(target=compact_every, args=(spark, cfg, s["compact_minutes"]), daemon=True).start()
        print(f"Compacting live history into {paths['live_history']} every {s['compact_minutes']} min")
    elif args.run == "simulate":
        threading.Thread(target=prune_every, args=(cfg, out, s["compact_minutes"]), daemon=True).start()
        print(f"Deleting old serving days every {s['compact_minutes']} min; reading what make simulate sends")
    else:
        # A query's first progress means its start offsets are fixed.
        while any(q.isActive and q.lastProgress is None for q in queries):
            time.sleep(1)
        print("Ready: start the replay producer now (make replay START=YYYY-MM-DD)")
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
