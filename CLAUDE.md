# NY Harbor Vessel Traffic Analytics

**Identity:** You are a pair-programming assistant helping Deniz build a big data analytics app for a course project (AAI 627, due December 3, 2026).
**Goal:** A Spark and Kafka pipeline that cleans historical NOAA AIS data and a live AIS feed, forecasts hourly vessel arrivals in New York Harbor, flags signal-gap and off-route anomalies, and shows results on a Streamlit dashboard.
**Plan:** See `docs/PROJECT_PLAN.md` for scope, definitions, architecture, schedule, and checkpoints. Treat it as the source of truth; ask before changing scope.

## Stack
- Python 3.11, Apache Spark 3.5.9 (PySpark, local mode), Java 17
- Apache Kafka 4.3 (single broker, KRaft, Docker Compose); topic `ais.raw` keyed by MMSI, 3 partitions; producers use `confluent-kafka`, the live feed is AISStream over `websockets`
- Parquet (partitioned by date), DuckDB (read-only serving queries over Parquet), rounded lat/lon grid (geospatial)
- pandas (forecast target, lags, tide inputs, baselines), scikit-learn (forecast models: gradient-boosted trees, Poisson regression, random forest; isolation forest comparison), Streamlit with pydeck and Altair (dashboard; no separate API)
- pytest, Makefile, `uv`
- Hosting: one Azure VM (Standard_B2s, Azure for Students credit) runs the live side for the public demo at https://vessel-watch.northcentralus.cloudapp.azure.com (setup in `docs/DEPLOY.md`); batch jobs and training stay on the laptop

Pin dependency versions. Spark, Java, Python, and the Kafka connector (`spark-sql-kafka-0-10_2.12:<spark version>`) must match.

## Repository Layout
`ingest/` (NOAA download, live producer, replay producer), `pipeline/` (shared cleaning and features, batch and stream jobs, live history), `models/` (forecast, anomalies, injection), `app/`, `tests/`, `data/` (git-ignored).

## Commands
Makefile targets. Keep these working and update this section as they are added or change.

Available now:
- `make env`: create `.venv` with uv, install pinned dependencies (`pyproject.toml`, `uv.lock`), create `data/` folders
- `make kafka-up` / `make kafka-down`: start or stop the broker (Docker Compose) and create the topic
- `make test`: run pytest
- `make live-probe [DURATION=120] [BOX="LAT_MIN LAT_MAX LON_MIN LON_MAX"]`: listen to the live feed over the harbor box (or `BOX`), print sample messages and a summary, save raw JSON lines to `data/live_sample/`
- `make live`: run the live producer (AISStream over the harbor box to `ais.raw`, keyed by MMSI) until Ctrl+C; needs `make kafka-up` and `AISSTREAM_API_KEY` in `.env`
- `make replay START=YYYY-MM-DD [END=...] [SPEED=10]`: the replay producer; sends `data/clean/` days to `ais.raw` in event-time order with original timestamps, keyed by MMSI, `SPEED` times faster than real time (`replay.speed`; 0 = as fast as possible); the range must be one block of consecutive clean days. Start `make stream RUN=replay` first and wait for its "Ready" line
- `make stream [RUN=live|replay]`: run the Structured Streaming job; applies the stateless cleaning steps and runs three queries (own checkpoint each) writing to the run's serving folder (`data/serving/`, or `data/serving/replay/`): `reports` reads Kafka and cleans each micro-batch once (`foreachBatch`, at least once; readers tolerate repeated reports) and writes `positions/`, `offroute/` (off-route reports, once `make offroute` has written the lanes), and on the live feed live history to `data/live/incoming/`; `gap_events` (streaming signal gaps, `models.gaps.track_gaps` with `applyInPandasWithState`; read them through `confirmed_gaps`, which applies the feed-outage guard) and `minute_counts` (reports per minute for that guard) are stateful file sinks with `stream.shuffle_partitions` state partitions and a sink log kept for `stream.alert_serving_days`. Each run keeps only its own reports by age (`stream.live_max_age_days`: live keeps the last 8 days, replay older ones). `RUN=replay` starts fresh every time: it clears `data/serving/replay/` and its checkpoints and reads only messages produced after it starts. With `RUN=live`, every hour (`stream.compact_minutes`) it compacts live history into `data/live/history/` (one file per day, today included; duplicate and spike steps applied) and deletes serving days older than `stream.serving_days` (positions) or `stream.alert_serving_days` (gap events, minute counts, off-route). Changing `stream.shuffle_partitions` needs the two stateful checkpoints reset (`docs/DEPLOY.md`)
- `make compact` (optional): run that compaction once, only when `make stream` is not running
- `make app`: start the Streamlit dashboard on port 8501 (theme in `.streamlit/config.toml`, masthead and page buttons in `app/dashboard.py`): an Overview page (`app/overview.py`: the project, a data-flow diagram, the cleaning steps, and how the gates, forecast, and detectors work, with values read from `config.yaml`), a Models page (`app/model_page.py`, two tabs: Arrival forecast, with the newest model's test scores against the baselines, the rolling-origin comparison across test blocks, test-days forecast against actual, permutation importance, scores on the live feed's last 7 days, and every saved version, from what `make train` stores; Anomaly detectors, with detection rates on injected anomalies and alert rates on unmodified traffic, from `make evaluate`), a Live page (latest positions from serving Parquet, and an alert feed of signal gaps and off-route alerts from the last `dashboard.alert_hours`, drawn as red rings on the map, built in `app/alerts.py` with the same guard, labels, and grouping as the batch jobs; an arrival forecast chart for the next 24 hours, with its likely range (`forecast.range_level`, `poisson_range` in `models/forecast.py`), beside the last day's actual counts, from the newest `make train` model, with gate crossings found from live history by the batch rule, or from the NOAA table on replay; a Feed switch shows the replay output instead; clicking a row in a table follows that vessel on the map with its recent track, `app/focus.py`, also on History) a History page (map at a chosen time on a cleaned NOAA day, vessels per hour, and port stays from `make stays`), both read through DuckDB, and a Data Dictionary page that renders `docs/DATA_DICTIONARY.md`, one collapsible section per `##` heading. The site opens on the Live page
- `make tunnel`: public demo link; a Cloudflare Quick Tunnel to the local dashboard (needs `cloudflared`; random URL per start, works only while the laptop runs the pipeline)
- `make history`: the main way to get NOAA history. Samples random blocks of consecutive days (config `history`), then downloads, cleans into `data/clean/` (Parquet by date, row counts per step), and deletes each raw day in turn; skips days already cleaned
- `make download START=YYYY-MM-DD END=YYYY-MM-DD` (optional): download specific NOAA days into `data/raw/` and keep the CSVs (about 1 GB per day unzipped; existing days skipped)
- `make clean-data` (optional): clean every `data/raw/AIS_*.csv` with Spark into `data/clean/`, e.g. to re-clean kept CSVs after a rule change
- `make gaps`: find signal gaps in `data/clean/` with Spark (rule in `models/gaps.py`), learn shutdown spots from them (`data/models/shutdown_spots.parquet`, drawn on the dashboard maps), and write the labeled gaps to `data/gaps/` (Parquet by date), printing counts by state
- `make gates [SOURCE=noaa|live]`: find gate crossings in `data/clean/` with Spark (rule in `pipeline/gates.py`), write them to `data/crossings/` (Parquet by date) and crossings per hour, gate, direction, and vessel group, zeros included, to `data/crossings_hourly.parquet` (the forecast target table, with each hour's feed-outage minutes). `SOURCE=live` reads the live history (`data/live/history/`, pulled from the server with rsync, `docs/DEPLOY.md`) and writes to `data/live/crossings/` and `data/live/crossings_hourly.parquet` instead, keeping the hours complete by the newest report; training never reads them
- `make rolling`: rolling-origin evaluation of the forecast (`pipeline/rolling_job.py`, `rolling_origin` in `models/forecast.py`): each sampled history block in the test period (from `split.test_start`) is tested in turn after training every model in `forecast.models` only on the days before it; prints each forecast's mean and spread across the blocks and its difference from the time-of-day mean, and writes the per-block scores to `data/eval/forecast_rolling.parquet` (shown on the Models page). Saves no model
- `make score-live`: score the newest saved model of each kind and the baselines on every live bin (`pipeline/live_score_job.py`), a second test set from another source; the time-of-day mean is taken over every NOAA bin. Needs `make train` and `make gates SOURCE=live`
- `make tides`: download NOAA CO-OPS tide predictions for Sandy Hook (`ingest/tides.py`, config `tides`: station, years) into `data/tides/` (`hourly.parquet`, `high_low.parquet`); with `forecast.tides` on, the forecast's inputs include the bin's mean predicted level and its place in the tidal cycle (`tide_features` in `pipeline/features.py`; `model_features` builds the inputs for training, evaluation, and serving)
- `make stays`: port stays of the forecast's vessel groups at its gate (`pipeline/stays.py`, `pipeline/stay_job.py`): pairs each inbound crossing in `data/crossings/` with the vessel's next outbound one in the same block of consecutive days, keeps stays cut off by the end of a block as lower bounds, and writes one row per arrival to `data/port_stays.parquet`; the History page shows the share still in port by day since arrival (Kaplan-Meier) and each group's median stay. Settings in `port_stays` in `config.yaml`
- `make baseline`: score the forecast baselines (same time last week and yesterday, training time-of-day mean, always zero) on the test block (`split.test_start`), hourly and in 3-hour bins, for the target's vessel groups and wider ones (`forecast` in `config.yaml`); target and lag code in `pipeline/features.py`, scoring in `models/forecast.py`
- `make train`: train the day-ahead forecast models in `forecast.models` (gradient-boosted trees, Poisson regression, random forest; `make_model` in `models/forecast.py`, features in `pipeline/features.py`) for each bin size on the training days, score them against the baselines on the test block (and how often the actual count fell inside each model's likely range), then refit on all days and save each to `data/models/forecast/` (`forecast_<bins>h_<kind>_<version>.joblib`, with features, settings, test scores, test-days forecasts, permutation importance, and the training time-of-day means). The Live page uses `forecast.serving_model`; the Models page compares all of them
- `make evaluate`: detection and false-alert rates of both detectors on the test days: anomalies injected into in-memory copies of normal traffic (`models/inject.py`: deleted report stretches for signal gaps, sideways-shifted track stretches for off-route; settings in `evaluation` in `config.yaml`), run through the unchanged rules, plus the alert rate on the unmodified traffic; writes `data/eval/` only
- `make offroute`: learn ship lanes from the training days (`split.test_start`) into `data/models/ship_lanes.parquet` (read by `make stream`, which then writes off-route reports to its serving folder) and flag off-route reports on the test days into `data/offroute/` (Parquet by date), printing the alert rate and the alerts
- `make profile`: profile `data/clean/` with DuckDB (traffic per hour, report intervals by status, implied speeds) and write `docs/DATA_PROFILE.md`

## Architecture Rules
1. **One code path.** Cleaning and feature logic live in `pipeline/clean.py` and `pipeline/features.py` and are imported by the batch job, the streaming job, and training. Never duplicate them (avoids training-serving skew).
2. **Live and replay share one topic and one consumer.** Both producers emit the same message schema (timestamp, MMSI, vessel name, lat, lon, speed over ground, course over ground, heading, vessel type, status).
3. **Key Kafka messages by MMSI** so each vessel stays on one partition. Spark does not preserve Kafka order through shuffles, so gap and arrival logic must sort by the report's event timestamp.
4. **Training reads Parquet, not Kafka.** Training uses features built from clean historical Parquet and saves the model to a versioned file. The stream's report query also stores live history (`foreachBatch`; a separate query until Nov 19), compacted hourly into one file per day; live days never reach training.
5. **Time-based splits only.** Train on earlier data, test on later data. Never shuffle time series.
6. **Injected anomalies are evaluation-only.** Keep them on a separate path (`models/inject.py`); never let them reach training data or the serving store.
7. **Avoid leakage.** Features at time t use only data available before t.
8. **Handle nulls explicitly.** In Spark, `when(null < x)` is not true and silently falls through to `otherwise`; check windows with too few rows before alerting.
9. **Pre-filter geospatially.** Apply the harbor bounding box before gate and grid checks and avoid row-wise Python UDFs on large data. Use a rounded lat/lon grid from native Spark expressions and map geofences to grid cells once, offline.
10. **Per-vessel streaming state uses `applyInPandasWithState`.** Streaming has no `lag` or row-based windows; gaps fire from an event-time timeout with a watermark. Run one source (replay or live) at a time, each with its own checkpoint.
11. **The streaming job writes Parquet, never DuckDB.** DuckDB allows one writer process; the dashboard reads the Parquet through DuckDB read-only.

## Data and Security
- Never commit raw data, Parquet outputs, Spark checkpoints, or `data/`.
- Never commit API keys or tokens (live AIS service key); read them from environment variables and keep an `.env.example` with placeholders.
- Verify NOAA column names and download format against the current archive before coding against them; do not assume.
- Confirm the live feed's New York Harbor coverage and terms before relying on it.

## Working Style
- Follow the weekly plan in `docs/PROJECT_PLAN.md`. Checkpoints: Oct 25 (data usable, with numbers), Oct 30 (Kafka reads into Spark; passed Oct 28), feature freeze in week 6 (Nov 23-29, date to be decided; moved from week 5 on Nov 19).
- If scope has to be cut, cut in this order: off-route alerts, then the live feed (demo from replay), then forecast tuning.
- Build vertical slices that run end to end, then improve. Prefer simple, explainable rules (signal gap) before learned models.
- Report forecast results honestly, including when the model does not beat the seasonal-naive baseline.
- Write small tests for cleaning rules and anomaly logic; use the replay producer as the integration test.
- Do not execute or claim results you have not run. State when code is untested.
- Keep replies short. Do not restate the request or recap diffs.
- Do not commit or push unless Deniz asks.

## Code Conventions
- Type hints and short docstrings on public functions; no dead code or speculative abstractions.
- Config (paths, thresholds, topic names, gate definitions) lives in `config.yaml`, loaded with `pipeline.config.load_config()`; no scattered constants.
- Thresholds from the plan (signal-gap seconds per status, density percentile) are parameters, finalized from the data profile.
- Log row counts at each cleaning step so data loss is visible.

## Definitions (draft, finalized in week 1)
- **Gate crossing (arrival):** a vessel's consecutive reports, at most 30 min apart, whose track crosses a gate line at a harbor entrance; "in" if it ends on the harbor side. Rule in `pipeline/gates.py`, gates and vessel groups in `config.yaml` (`gates`, `vessel_groups`). Forecast target: inbound cargo ships and tankers per hour at the sea entrance (`gates.target`).
- **Signal gap:** a Class A vessel that was reporting regularly goes silent longer than max(minimum for its state, 8 x its median recent interval); state is moving (>= 1 knot, 10 min minimum) or stopped (30 min, includes anchored and moored). Skip vessels last seen near the box edge; never alert past the end of the data or across a feed outage (a minute with under 25% of the day's median reports, or none). Gaps starting at a learned shutdown spot (a berth where vessels routinely switch AIS off) are labeled `known_spot`. Rule in `models/gaps.py`, parameters in `config.yaml` (`signal_gap`).
- **Off-route:** a cargo ship or tanker under way (2 knots or more) in a grid cell where no such ship moved, in the cell or its 8 neighbours, during the training days (before `split.test_start`); flagged reports of one ship at most 30 min apart are one alert. Rule in `models/offroute.py`, parameters in `config.yaml` (`offroute`).
