# NY Harbor Vessel Traffic Analytics: Project Plan

Course project for AAI 627 Big Data Analytics for Engineering Design (Fall 2026), Option 1: build a big data analytics app. Due December 3, 2026 (moved from Dec 11 on Nov 19; report format not decided yet).

## 1. Summary

A transportation analytics web app that tracks ship traffic in New York Harbor using public AIS data (the position reports vessels broadcast). A Spark pipeline cleans historical data from NOAA's open archive and a live AIS feed, then forecasts vessel arrivals and flags anomalies (signal gaps and off-route movement). Results appear on a dashboard with a live map, an arrival forecast, and an alert feed.

Analytics tasks covered: data cleaning, time-series forecasting, anomaly detection. Application area: transportation analytics.

## 2. Goals and Non-Goals

**Goals**
- A Spark batch pipeline that turns raw NOAA AIS data into clean, date-partitioned Parquet.
- A Kafka-based streaming path where live and replayed data share one topic and one consumer.
- An hourly arrival forecast evaluated against a seasonal-naive baseline on held-out data.
- Signal-gap and off-route alerts, with detection and false-alert rates measured on injected anomalies.
- A dashboard (live map, forecast chart, alert feed) working end to end.

**Non-goals**
- Collision avoidance, ETA prediction for individual vessels, or anything safety-critical.
- Production deployment, multi-node Spark clusters, or Kubernetes. (One small demo server for the public link is in scope since Nov 11; see week 4.)
- Online (continuous) model learning and model-registry tooling.
- A separate API service (FastAPI, dropped Nov 19: nothing but the dashboard reads the results, and it reads the Parquet through DuckDB directly) and an alerts topic in Kafka (`ais.alerts`, dropped Nov 19: no consumer; alerts go to Parquet and the dashboard polls every 30 s). Both are future work if another client appears.

## 3. Definitions (draft, finalize in week 1 from the data profile)

| Term                                    | Draft definition                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                            | To calibrate                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                 |
| :-------------------------------------- | :------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | :--------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Harbor area                             | Bounding box around New York Harbor and its approaches                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                      | Box coordinates from the data profile. Nov 19: an open-sea area (39-41° N, 74.5-71.5° W) was checked for a "possible distress at sea" focus and rejected, so the box stays. NOAA reception holds to about 150 km offshore (moving Class A: median 70 s between reports), but AISStream barely reaches past the harbor (5-minute probe: 177 reports from 118 vessels inside the box, 17 from 17 vessels outside it); at sea, moving ships go silent for more than 10 min more often (15-50% per 0.25° cell, against 2-16% around the harbor), so gaps there would mostly be fading reception; and on 2 NOAA days the only distress-related statuses (2 not under command, 6 aground; 6 vessels) were moored vessels with a wrong status, with no AIS-SART, man-overboard, or EPIRB beacons. `make live-probe BOX=...` repeats the live check for any area                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| Geofence (dropped)                      | Polygons around container terminals: Port Newark-Elizabeth and Port Jersey (Bayonne), chosen Nov 6                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          | Terminal arrivals were the first forecast target but too sparse (0.28 per hour at Newark), so the forecast moved to gates and the terminals were removed the same day (polygons in git history)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| **Gate crossing** (the forecast target) | A gate is a line across a harbor entrance (`gates` in `config.yaml`): the sea entrance (Sandy Hook to Rockaway Point), the Narrows, the East River at Throgs Neck, the Hudson at the George Washington Bridge. A crossing is two consecutive reports of a vessel, at most 30 min apart, whose straight track crosses the line; "in" if it ends on the harbor side. Rule in `pipeline/gates.py`. Forecast target: inbound cargo ships and tankers (AIS 70-89) at the sea entrance per hour; every gate, direction, and vessel group is counted, so week 4 can test other targets                                                                                                                                                                                                                                                                                                                                                             | Decided Nov 6 from 58 days. Sea entrance: cargo crossings balance (474 in, 474 out), and extending any line by 25% adds no cargo ships or tankers, so the lines seal their channels. Target: 11.9 inbound ships per day, 0.49 per hour, 63% of hours zero. Tankers count here (refinery traffic), unlike at the terminals (bunker barges). About 3% of crossings are a vessel re-crossing within 10 min (pilot boats), left in. Earlier draft: terminal arrivals (cargo ships entering a geofence after 2 h outside: 384 at Newark in 58 days)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| Forecast target                         | Inbound cargo ships and tankers per hour at the sea entrance gate                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                           | Hourly or 3-hour bins, and which vessel groups (week 4). Baseline Nov 11: hourly MAE rewards forecasting zero (0.49, against 0.59-0.68 for the baselines); with 3-hour bins (mean 1.48 ships, 27% zero) it does not. Nov 19: both bin sizes are trained and shown on the Models page; the Live page forecast uses 3-hour bins (`dashboard.forecast_bin_hours`)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                          |
| **Signal gap**                          | A Class A vessel (it reports a navigational status) that was reporting regularly (at least 5 reports in the 15 minutes before) goes silent longer than its threshold: the larger of a minimum for its state and 8 times the median of its last 10 report intervals. State comes from speed, not status: moving at 1 knot or more (minimum 10 min), otherwise stopped, which includes anchored and moored (minimum 30 min). Skip vessels last seen within 2 km of the harbor box edge (they probably left). Raise a gap only while the feed is alive: never past the end of the data, and never across a feed outage (a minute with under 25% of the day's median reports per minute). Each gap is labeled moving or stopped, keeps the declared status, and is labeled `known_spot` if it starts at a shutdown spot: a grid cell (0.002°, about 200 m) where at least 2 vessels went silent for an hour or more and reappeared within 200 m | Decided Nov 6 from 2 NOAA days: status is unreliable (most "under way" gaps were vessels doing under 1 knot); Class B reports never carry a status (checked on 1.3 M rows of a 2023 day); 69 of 78 gaps near the edge were vessels seen just outside the box. Recalibrated Nov 6 on 58 days (10,426 gaps from 839 vessels before the two additions): the NOAA archive has 1,134 outage minutes (worst 8 h on 2023-03-08; a short one most days just after 06:00 UTC), and 2,544 gaps (24%) overlapped one. 94% of the remaining stopped gaps ended within 200 m of where they started (ferries and tour boats switching AIS off at the berth, median about 10 h). Shutdown spots on a time split (learned from 2023, applied to the 16 days of 2024): 87% of berth shutdowns (1,631 of 1,877) labeled, 89% of moving gaps that ended elsewhere (314 of 351) left unlabeled; about 48 unlabeled gaps per day remain. The state minimums and the 8x multiplier were kept: NOAA intervals are about 70 s moving and 180 s moored, so the multiplier rarely raises a threshold there. The box edge check (Nov 6) found no reception drop near the edges, so the 2 km edge rule stays and the 10 km margin fallback is not needed |
| **Off-route** | A cargo ship or tanker under way (2 knots or more) in a grid cell (0.005°, about 560 by 420 m) where no cargo ship or tanker moved, in that cell or its 8 neighbours, during the training days (before the split). Consecutive flagged reports of one ship, at most 30 min apart, are one alert. Rule in `models/offroute.py`, parameters in `config.yaml` (`offroute`) | Decided Nov 11 on the test days (74,032 checked reports): 0.21% flagged, 14 alerts in 15 days (0.9 a day) from 7 ships. Pleasure boats, tugs, and ferries are not checked (they go anywhere or keep their own routes), nor are moored and anchored ships (a rarely used berth is not off-route). 0.002° cells flag 2-8 times as many reports; 0.01° cells would miss a track shifted by about 1 km. A density count threshold (ships per cell) replaced the planned percentile: it is easier to explain and the data had a clear choice. 9 of the 14 alerts are three city wastewater tankers on an East River run that the training days never show, a gap in history coverage rather than an anomaly. The "far from a learned lane" variant was not needed. Nov 19, lanes re-learned on 146 days (3,662 cells): no report on the test days is flagged; injected detours show the cost (see week 5) |

**Cleaning rules (draft, log row counts after each)**
1. Crop to the harbor bounding box first.
2. Drop rows with a missing or unparseable timestamp, MMSI, lat, or lon.
3. Drop invalid MMSIs (not 9 digits, or a non-vessel prefix such as base stations and aids to navigation).
4. Drop out-of-range positions (lat outside [-90, 90], lon outside [-180, 180]).
5. Set AIS "not available" codes to null: heading 511, speed over ground 102.3, course over ground 360.
6. Drop exact duplicates on (MMSI, timestamp).
7. Drop position spikes: a report whose implied speed from both the previous and the next report exceeds a threshold (calibrate from the profile). Checking both sides drops only the bad report, not the good one after it.

## 4. Architecture

```mermaid
flowchart TB
    subgraph hist["Historical (batch)"]
        noaa["NOAA AIS archive<br/>daily CSVs"] --> batch["Spark batch clean"]
        batch --> clean[("Clean Parquet<br/>by date")]
        clean --> train["Offline training<br/>features.py"] --> model[("Model file")]
    end

    subgraph ingest["Ingestion"]
        ais["AISStream<br/>live WebSocket"] --> live["Live producer"]
        replay["Replay producer"]
        live --> kafka{{"Kafka topic ais.raw<br/>key = MMSI"}}
        replay --> kafka
    end

    subgraph proc["Streaming"]
        stream["Spark Structured Streaming<br/>clean, signal gaps, off-route"]
        sink["Training sink<br/>own checkpoint"] --> history[("Live history Parquet")]
    end

    subgraph serve["Serving"]
        serving[("Serving Parquet<br/>positions, alerts")] --> duck["DuckDB<br/>read-only"]
        duck --> ui["Streamlit dashboard<br/>forecast with the saved model"]
    end

    clean --> replay
    kafka --> stream --> serving
    kafka --> sink
    history --> ui
    model -. loaded by .-> ui
```

Three paths share one cleaning and feature module (`pipeline/clean.py`, `pipeline/features.py`):
1. **Historical:** NOAA files are cleaned in batch into Parquet, which feeds offline training and the replay producer.
2. **Streaming:** the live and replay producers write the same message schema to `ais.raw`; one Spark streaming job cleans it, runs both detectors, and writes positions and alerts to serving Parquet.
3. **Serving:** the Streamlit dashboard reads the serving Parquet through DuckDB (read-only), and once an hour forecasts the next 24 hours with the saved model from the gate crossings in live history. Training never runs on the server; the model files are copied there.

| Component | Role |
| :-- | :-- |
| Live producer | Connects to the AIS WebSocket and publishes each message to `ais.raw` |
| Replay producer | Reads clean Parquet and publishes at accelerated speed; makes demos and anomaly tests reproducible |
| Kafka | Single broker, one topic `ais.raw` (3 partitions, key = MMSI) |
| Spark Structured Streaming | Consumes `ais.raw`, applies the **same cleaning code** as the batch job and the same detector rules, writes positions and alerts to serving Parquet |
| Training sink | A second streaming query with its own checkpoint (Spark tracks Kafka offsets in checkpoints, not consumer groups) that stores live history as Parquet for later retraining |
| Offline training | Reads features built from clean historical Parquet with the shared `features.py`; never reads Kafka |
| DuckDB | Queries the serving Parquet read-only. DuckDB allows one writer process, so the streaming job never writes to it directly |
| Streamlit | Dashboard: live map and alerts, the forecast (the saved model applied to live history with the shared `features.py`), model and detector results, history |

**Streaming design notes**
- Structured Streaming does not support row-based window functions such as `lag`. Signal gaps and arrivals need per-vessel state: use `applyInPandasWithState` grouped by MMSI, with an event-time timeout and a watermark. A gap is the absence of messages, so the timeout is what fires the alert.
- Feed-alive guard: the watermark only moves when reports arrive, so after a feed outage every vessel's timeout fires at once. The streaming detector writes reports per minute (a windowed count) next to its gap events and drops gaps that span an outage minute when the events are read (`confirmed_gaps`), with the batch rule's per-day median taken over the minutes counted so far. The watermark also means no open gap fires past the end of the data.
- Kafka's data lives in the `kafka-data` volume (`KAFKA_LOG_DIRS`, fixed Nov 11). Before that the image wrote to `/tmp` in the container, so `make kafka-down` emptied the topic and the 7-day retention never held across restarts.
- Spark 3.5 bug: `applyInPandasWithState` emits columnar rows that the Parquet sink's sort by date cannot take (`ClassCastException` to `UnsafeRow`); computing `date` in Spark after it adds the projection that fixes this.
- Feed outages also hit the forecast: an hour with an outage minute has too few arrivals, so treat it as missing, not as a low count.
- Keying by MMSI keeps a vessel on one partition, but Spark does not preserve Kafka order through shuffles. Sort by the report's event timestamp inside the state function; never rely on arrival order.
- Run one source at a time (replay or live). Replay event times are months older than live ones and would break the watermark. Give each run its own checkpoint directory.
- The dashboard forecast reads the hourly gate counts from live history (crossings found with the batch rule in pandas) or, on replay, from the NOAA table. Lag features need up to 8 days of live history; where it has holes, the features are missing and the model falls back on time of day and day of week.
- Kafka runs in Docker and Spark on the host: set `advertised.listeners` to `localhost` so the host can connect.
- Each micro-batch writes one Parquet file per date (`coalesce(1)`, 60-second trigger). Without it, every 30-second batch wrote one small file per Kafka partition (about 530 files for 4,000 reports), which slows the dashboard queries.
- Resource review (Nov 19, for the 4 GB burstable server): one query reads Kafka and cleans each micro-batch once, then writes positions, off-route reports, and live history from it (`foreachBatch`; before, three queries each read and cleaned every message). The two stateful queries stay separate (Spark cannot run stateful operators in a micro-batch function) and use 2 state partitions instead of 8 (each had written 2,298 checkpoint files in a few hours, against 408 for a stateless query, for about one report a second). Their sink logs keep 3 days (`retention`); the logs no longer list every file ever written (positions' had reached 5.9 MB). Compaction now prunes every serving output, not only positions. The dashboard shares its position and alert reads across viewers for one 30-second refresh, and the History page caches its hourly chart per day. Check: a 2-day replay (612,261 reports) wrote every report and reproduced the batch signal gaps exactly (383 of 383)
- When the stream restarts after a break, every vessel seen before the break would look silent at once. The streaming gap detector must only alert while the feed is delivering reports from other vessels.

## 5. Tech Stack

| Layer | Choice | Notes |
| :-- | :-- | :-- |
| Language | Python 3.11 | Pin early |
| Processing | Apache Spark 3.5.9 (PySpark), local mode, Java 17 | Pinned in `pyproject.toml`; Java, Python, and PySpark mismatches are the most common time sink |
| Ingestion | AISStream over a WebSocket (`websockets`) for the live feed; NOAA daily files over HTTPS (`requests`); producers write to Kafka with `confluent-kafka` | Live and replay producers emit the same message schema |
| Messaging | Apache Kafka 4.3 (`apache/kafka` image), single broker, KRaft mode, Docker | Spark connector must match the Spark and Scala build (`spark-sql-kafka-0-10_2.12:3.5.9`) |
| Storage | Parquet partitioned by date; DuckDB for serving | |
| Geospatial | Rounded lat/lon grid built with native Spark expressions; no polygon library (Shapely was removed Nov 12: no polygons since the terminals were dropped) | Pre-filter by bounding box. Open-source Spark has no built-in H3, so `h3` would run as a row-wise Python UDF |
| Forecasting | Spark aggregation, then pandas for the target, lags, and baselines; scikit-learn models compared (Nov 19): `HistGradientBoostingRegressor` with a Poisson loss (served), `PoissonRegressor`, `RandomForestRegressor` | After aggregation the data is a few thousand bins, so Spark MLlib adds nothing; the trees handle missing lag features natively. Classical alternatives: SARIMAX, autoregressive Poisson |
| Anomaly detection | Signal-gap rule as plain pandas in `models/gaps.py`, run per vessel with `groupBy(...).applyInPandas` in batch and `applyInPandasWithState` in streaming, so both use the same code. Off-route: grid of cells where ships moved on the training days (ship lanes), joined in Spark; optional isolation forest | See streaming design notes in section 4 |
| API and UI | Streamlit with pydeck maps and Altair charts, reading Parquet through DuckDB; pages Live, Models, History, Data Dictionary; no separate API (FastAPI dropped Nov 19) | |
| Orchestration | Scripts and a Makefile | No Airflow |
| Tooling | `uv`, Git, pytest, Docker Compose | |
| Hosting | One Azure VM (Standard_B2s, Ubuntu 24.04) for the live side, paid from the Azure for Students credit; HTTPS through Caddy in front of Streamlit (Let's Encrypt certificate) | Added Nov 11; see week 4. Batch jobs and training stay on the laptop |

**Data sources** (links and verified details in `SOURCES.md`)
- Historical: NOAA / BOEM MarineCadastre AIS archive (large daily files; start with a limited date range). Verify current download format and column names.
- Live: a free AIS WebSocket service such as AISStream.io (needs an API key, has usage terms). Confirm New York Harbor coverage and terms before relying on it. Keep the key out of the repo.

## 6. Schedule

| Week | Dates | Focus | Status |
| :-- | :-- | :-- | :-- |
| 1 | Oct 19-25 | Data access, definitions, first preprocessing | Done; arrival and off-route definitions moved to weeks 3 and 4 |
| 2 | Oct 26-Nov 1 | Kafka setup, live ingestion, dashboard skeleton, historical pipeline | Done |
| 3 | Nov 2-8 | More history, signal gap, gates, live history | Done Nov 6; replay feed, streaming gap detector, baseline, and AISStream terms moved to week 4 |
| 4 | Nov 9-15 | Replay feed, streaming gaps, baseline, off-route | Anomaly evaluation moved to week 5; forecast model training moved to week 5 (Nov 11) |
| 5 | Nov 16-22 | Forecast model, dashboard, integration, anomaly evaluation | Mostly done Nov 19; open: final retrain on the full download, demo server update; feature freeze moved to week 6 (Nov 19) |
| 6 | Nov 23-29 | Final checks and writeup | |
| 7 | Nov 30-Dec 3 | Buffer and submission (due Dec 3) | |

**Week 1 (Oct 19-25): Data access, definitions, first preprocessing**
- OK Project repo and environment setup
- OK Test the data source: get a sample set and produce the first cleaned Parquet
- OK Define "arrival" and "anomaly" (signal gap drafted from the data profile; arrival moved to week 3, off-route to week 4)

**Week 2 (Oct 26-Nov 1): Kafka setup, live ingestion, dashboard skeleton, historical pipeline**
Moved live ingestion and the dashboard skeleton here from weeks 3 and 5: the week 2 course deliverable is a screenshot of the app.
- OK Kafka broker and Spark pipeline
- OK Live Kafka producer on the live AIS feed
- OK Dashboard skeleton: live map of latest vessel positions, reading serving Parquet through DuckDB (a FastAPI layer was planned, dropped Nov 19)
- OK Shared cleaning module and batch cleaning job on the historical sample

**Week 3 (Nov 2-8): More history, signal gap, gates, live history**
The heaviest week; listed in dependency order. The baseline and the AISStream terms moved to week 4 (Nov 6).
- OK Download and clean NOAA history as random blocks of consecutive days from 2023 and July-December 2024 (`make history`; sample size, block length, and seed in `config.yaml`, default 4 blocks of 14 days); arrivals and the baseline need consecutive days. Done Nov 6: 58 days (the 4 sampled blocks plus 2024-07-01 and 2024-12-15), 15.6 M reports, 247 MB
- OK Rule-based signal-gap detector, batch (Nov 6); this is the main gap detector, not only a baseline. `make gaps`, rule in `models/gaps.py`. On 58 days: 7,882 gaps from 525 vessels after the feed-outage guard, 6,368 of them at one of 119 learned shutdown spots (written to `data/models/shutdown_spots.parquet`, drawn as gray rings on the dashboard maps); 1,514 elsewhere (823 moving, 691 stopped). The streaming version moved to week 4
- OK Choose geofences and the arrival window N, then count arrivals per hour (moved from week 1). Done Nov 6, starting small (`geofences` in `config.yaml`, drawn on the dashboard maps and described on the Live page): Port Newark-Elizabeth (91% of vessels entering stop inside) and Port Jersey in Bayonne. Left out: the Stapleton and Gowanus anchorages (passing traffic outnumbers anchored ships about 20 to 1 in every cell) and Howland Hook (on the Arthur Kill channel; 41% stop). `make arrivals` writes arrivals to `data/arrivals/` and the hourly target, zeros included, to `data/arrivals_hourly.parquet`; see the Arrival definition. Bayonne's top edge first cut through a berth, so moored ships flickered in and out; the fence was widened Superseded the same day by gates (below)
- OK Check the harbor bounding box against the data: is traffic cut off at the edges? (moved from week 1). Done Nov 6 on 58 days, box kept as is: 28% of vessel visits (no report for 30 min before or after) start or end within 2 km of an edge, along a few routes. Ships use the offshore lanes at the south-east corner (south edge at 73.8-73.7° W, east edge at 40.4-40.5° N; about 1,400 ship visits), 8-15 km before the sea entrance gate, so gate counts are complete. The other edge routes carry no forecast-target traffic: Long Island Sound (east edge, 40.8-40.9° N), the Hudson north of the box, the New Jersey shore rivers (south edge near 74.0° W), and the Raritan (west edge): small craft and tugs. Reception does not drop near the edges: moving Class A vessels report every 70 s (median) within 2 km of an edge and every 67 s inside; the slower reports near the edges come from small boats at marinas. The gates are 7-11 km from the nearest edge, and the 2 km edge rule in the gap detector stays. The 10 km margin fallback is not needed
- OK Public demo link for the professor (requested Nov 5, priority): `make tunnel` exposes the local dashboard through a Cloudflare Quick Tunnel. Not a production deployment: the link works only while the laptop runs the pipeline
- OK Dashboard pages (added Nov 6): Live, History (map at a chosen time on a NOAA day, Play, vessels per hour), and Data Dictionary; button navigation, vessel names on hover, an outline of the tracked area on every map, and page descriptions with source links
- OK Vessel name added to the shared schema for both sources (Nov 6), for display
- OK Streaming small-file fix (Nov 6): one Parquet file per micro-batch, 60-second trigger
- OK Live history (training sink, added Nov 6 at Deniz's request: NOAA history stops at 2024, and serving cannot keep every report). On the live feed, `make stream` runs a second query with its own checkpoint that writes every cleaned report to `data/live/incoming/` (5-minute trigger), starting from the earliest message Kafka keeps (7 days; only reports younger than 8 days are kept, so replayed NOAA data never lands there). Every hour the stream job also compacts incoming into `data/live/history/` (one file per day, today included, so history lags at most an hour), running the duplicate and spike steps the stream skips on the whole day, and deletes serving days older than 2; `make compact` does it once when the stream is off. The Oct 29 live day, older than Kafka's retention, was copied from serving into incoming before the first compaction
- OK Gates instead of terminal geofences for the forecast (Nov 6): `make gates` writes crossings to `data/crossings/` and crossings per hour, gate, direction, and vessel group (zeros included) to `data/crossings_hourly.parquet`; gates are drawn on both maps with per-day counts on hover, and the Live page explains them. See the Gate crossing definition. The arrivals job was removed. The terminal geofences were then removed from the map and config (Nov 6)

**Week 4 (Nov 9-15): Replay feed, streaming gaps, baseline and forecast model, off-route**
- OK Replay producer (moved from week 2, then week 3). Done Nov 11: `make replay` sends `data/clean/` days to `ais.raw` in event-time order with their original timestamps, `SPEED` times faster than real time (default 10, so a day takes 2.4 h; 0 = as fast as possible). `make stream RUN=replay` writes to its own serving folder (`data/serving/replay/`), starts fresh each time, and reads only messages produced after it starts; the Live page has a Feed switch (Live or Replay; replay's clock is the newest replayed report). Live and replay share the topic, so each run keeps only its own reports by age (live the last 8 days, replay older), and the live stream skips replayed messages still in Kafka. Check: 2023-02-24 replayed at full speed (237,808 reports in 3 s) came out of the stream identical to `data/clean/` in all 10 columns; at 3600x a day took 24 s
- OK Streaming signal-gap detector (moved from week 3). Done Nov 11: `make stream` runs the batch rule per vessel with `applyInPandasWithState` (`models.gaps.track_gaps`; both paths share the per-report rule in `report_thresholds`). State keeps each vessel's last report and the report times the rule still needs; an event-time timeout at the alert time raises an open gap once the watermark (2 minutes behind the newest report) passes it, and the next report raises it again, resumed. One vessel's state cannot see the rest of the feed, so a second query writes reports per minute and the feed-outage guard runs when the events are read (`confirmed_gaps`, same outage rule as batch, using the minutes counted so far), followed by the shutdown-spot labels. Gap events go to `data/serving/gap_events/` (replay: `data/serving/replay/gap_events/`). Check: on synthetic tracks the stream matches the batch rule exactly with micro-batches of 1 minute to 1 day; replaying 2023-02-24 to 2023-03-09 through Kafka at 3600x (3.0 M reports) reproduced 1,405 of the 1,407 batch gaps with identical alert, resume, threshold, state, and spot labels, and no extra gaps. The 2 missing ones had alert times after the data ended (the watermark never passed them). The alert feed on the dashboard is week 5
- OK Seasonal-naive baseline (moved from week 3). Done Nov 11: `make baseline` scores the baselines on the test block (2024-08-19 on; train on earlier days), using the shared target and lag code in `pipeline/features.py` (lags by timestamp). An hour with 10 or more feed-outage minutes is missing (25 of 1,392 hours; `make gates` now stores `outage_minutes` per hour); shorter dips, mostly 1-2 minutes and often just after 06:00 UTC, cannot break a crossing, which joins reports up to 30 min apart. Only the block's second week has a value a week earlier, so the shared test set is small: 165 hourly or 54 three-hour bins. Inbound cargo ships and tankers at the sea entrance, MAE / RMSE: hourly, same time last week 0.648 / 0.982, yesterday 0.679 / 1.015, training time-of-day mean 0.585 / 0.713, always zero 0.491 / 0.891; 3-hour bins, 1.222 / 1.774, 1.370 / 1.689, 0.947 / 1.197, 1.481 / 2.055. On the hourly target MAE rewards forecasting no arrivals (zero is the median hour), so hourly MAE is misleading; with 3-hour bins it is not. The training time-of-day mean beats seasonal naive for every bin size and group set (also commercial: cargo, tanker, passenger, tug and tow; and all vessels), so it is the real bar for the week 5 model
- OK Off-route alerts (moved from week 1). Done Nov 11: `make offroute` learns ship lanes from the training days (`data/models/ship_lanes.parquet`, 3,368 cells from 476 ships) and flags off-route reports on the test days (`data/offroute/`); see the Off-route definition for the rule and the numbers. `make stream` flags the same reports live or on replay by joining the static lanes table (`data/serving/offroute/`; restart the stream after `make offroute`). Check: replaying 2024-08-19 to 2024-09-01 at 3600x flagged the same 150 reports as the batch job, row for row. The same replay reproduced 2,544 of the 2,545 batch signal gaps on that block (the last one would have fired after the data ended). The alert feed on the dashboard is week 5
- OK AISStream terms and rate limits (moved from week 3). Done Nov 11: nothing blocks our use. Deniz read the privacy policy; AISStream publishes no terms of service or data licence (`/terms` is a 404, written-permission requests go unanswered), so nothing explicitly allows or forbids showing the data on the demo link. Maintainers state a per-second update limit (number unpublished), a cap of about 3 concurrent connections per account (we use 1), and that receiving stations may downsample; details and links in `docs/SOURCES.md`. Keep the attribution on the Live page, keep live history local, and keep replay as the fallback if access changes
- OK Hosted demo with a stable URL (decided Nov 11, replaces the `make tunnel` link, whose URL changed on every start and needed the laptop). The live side (Kafka, live producer, `make stream`, `make app`) runs on one Azure VM paid from the Azure for Students credit ($100, no card): Standard_B2s (2 vCPU, 4 GB, about $30 a month), resized to B2ms (8 GB, about $61) if 4 GB is not enough. The URL is the DNS label on the VM's public IP, with HTTPS from a web server in front of Streamlit; only ports 22, 80, and 443 are open. Batch jobs and training stay on the laptop. Measured on the laptop, Nov 11, before the caps: about 3.5 GB in total (Spark 1.9 GB with 0.5 GB of heap in use, Kafka 1.1 GB, dashboard 0.2 GB). Caps added to fit 4 GB: Kafka heap 512 MB, `stream.driver_memory` 1536m. Done Nov 12: live at https://vessel-watch.northcentralus.cloudapp.azure.com (North Central US, one of the regions the student subscription allows; Let's Encrypt certificate through Caddy; four systemd services; steps in `docs/DEPLOY.md`). With the caps and the week 3 code, shortly after a restart on Nov 12: 2.7 GB of 3.8 GB used, 1.1 GB available, 0.3 GB of swap in use (Spark 1.0 GB, Kafka 0.4 GB). Still to do: read it again after a day of running; resize to B2ms if available memory falls under about 0.3 GB or the server swaps steadily. Rejected: Netlify, Vercel, and Cloudflare Pages (static files and short functions only; no long-running Python server, disk, or pipeline), Cloudflare Containers (paid, disk not kept, instances sleep), Hetzner cloud (no 8 GB servers in stock), Hetzner web hosting (PHP shared hosting), Bluehost VPS (24 months prepaid), Oracle Always Free (may reclaim idle VMs, capacity), Heroku (small containers, no pipeline)

**Week 5 (Nov 16-22): Forecast model, dashboard, integration, anomaly evaluation**
- OK Offline training (moved from week 4, Nov 11). Done Nov 19 in code: `make train`, a day-ahead forecast (every feature of a bin uses only bins starting 24 h or more before it, so a forecast made now covers the next 24 h): gradient-boosted trees with a Poisson loss on hour of day, day of week, the same time a day and a week earlier, the 7-day mean at that time, and the means of the last day and week, all looked up by timestamp (`pipeline/features.py`). Scored on the test block after training only on earlier days, then refitted on all days and saved to a versioned file with its test scores, test-days forecasts, permutation importance, and the training time-of-day means. Result on 146 days (download stopped at 146 of 420; the new days are all before the test block, which is unchanged): the model does **not** beat the training time-of-day mean. 3-hour bins, every test bin (118), MAE / RMSE: model 1.043 / 1.348, time-of-day mean 0.998 / 1.287; on the 54 bins every baseline can score: model 0.970 / 1.282, time-of-day mean 0.939 / 1.199, same time last week 1.222 / 1.774. Hourly (357 bins): model 0.582 / 0.725, time-of-day mean 0.585 / 0.709. Permutation importance: hour of day dominates (MAE +0.15 when shuffled, 3-hour bins; every other feature +0.03 or less), so the model is close to a time-of-day profile. Two more model types added Nov 19 for comparison, same features and split (`forecast.models`; the Live page keeps the boosted trees, `forecast.serving_model`): Poisson regression (hour and day as categories, standardized lags with missing flags; L2 penalty 0.01 set a priori, since scikit-learn's default 1.0 shrank the hour-of-day pattern away in a unit test) and a random forest (Poisson split criterion). Every test bin, MAE / RMSE, 3-hour bins: boosted trees 1.043 / 1.348, Poisson regression 1.020 / 1.315, random forest 1.037 / 1.316, time-of-day mean 0.998 / 1.287; hourly: 0.582 / 0.725, 0.593 / 0.716, 0.579 / 0.706, and 0.585 / 0.709. No model beats the time-of-day mean on 3-hour bins; hourly, the random forest is ahead by under 1%, within noise. In all three, hour of day is the most important feature. Still to do: finish the download (`make history`, 30 blocks of 14 days chosen Nov 19), move the test start to the late-2024 blocks (about 2024-10-09, the last four blocks), and retrain
- Feature freeze: moved to week 6 on Nov 19 (date to be decided), after the download and the final retrain
- OK Live map, forecast chart, and alert feed, working end to end (Nov 19, on the laptop; the demo server is stopped and needs a deploy: pull, copy `data/models/` and `data/eval/`, restart, memory check). Live page: alert feed of signal gaps and off-route alerts from the stream's serving Parquet with the batch jobs' outage guard, spot labels, and grouping (`app/alerts.py`), red rings on the map for the alerts still active; the arrival forecast chart for the next 24 hours beside the last day's actual counts (crossings found from live history with the batch rule; the NOAA table on replay). Map: light base map, moving vessels as triangles along their course, stopped ones as dots; the forecast gate highlighted; a shutdown spot switch. Clicking a table row, a vessel, or a red ring follows that vessel with its recent track (`app/focus.py`). New Models page: the forecast's scores against the baselines with a plain verdict, test-days forecast against actual, feature importance, scores on the live feed's last 7 days, every saved version, and the detector evaluation. Layout (reworked Nov 19): one column with the map full width, content capped at 1000 px, short bullets instead of paragraphs, and a one-line map legend; map elements named in the text are written in their map color and symbol. Stream fix: a checkpoint older than Kafka's 7-day retention no longer stops the stream (`failOnDataLoss` off; it skips to the oldest message kept)
- OK Detection and false-alert rates on injected test anomalies (moved from week 4). Done Nov 19: `make evaluate` plants known anomalies in in-memory copies of the test days (`models/inject.py`, one per vessel and day, seeded) and runs the unchanged rules; results in `data/eval/` and on the Models page. Signal gaps (200 per length; report stretches deleted where the vessel had reported at least every 6 min for the 15 min before): moving vessels 0% at 5 min, 98-100% from 10 min; stopped vessels 0% below 30 min, 95-97% from 30 min. The longer silences missed (21 of 600) are the rule's own exclusions: 14 within 2 km of the box edge, 3 across a feed outage, 3 not reporting regularly, 1 slow reporter whose threshold was 36 min. About a third of the detected gaps start at a shutdown spot, so the dashboard hides them by default (detected and shown: 63-65% from 30 min). Unmodified traffic: 540 gaps outside shutdown spots over 5,880 Class A vessel-days (9.2 per 100 vessel-days, 36 a day), an upper bound on false alerts. Off-route (113 stretches of 10 min, shifted sideways to a random side): 0% at 100 and 250 m, 1% at 500 m, 43% at 1 km, 80% at 2 km; no alerts on the unmodified traffic over 529 ship-days. The 0.005° cells with their neighbours tolerate about a kilometre of detour, which buys zero false alerts
- OK Optional: isolation forest compared on the same injected set (moved from week 4). Done Nov 19 in `make evaluate` (`models/isoforest.py`): one forest per detector, fitted on 14 random training days (signal gaps: silence after each report, the vessel's median recent interval, their ratio, speed; off-route: position, course, speed) and given the rule's alert budget, so it flags as many unmodified test reports as the rule raised (2,664 gaps; 0 off-route reports). It catches far less: signal gaps 0% at 5-10 min, 2% at 20-30 min, 4% at 60 min, 10% at 120 min (rule: 26-32%, then 96-98%, all states); off-route 0% at every shift (rule: 43% at 1 km, 80% at 2 km). Its budget goes to unusual combinations rather than the behavior asked about: most of its top-scored reports are slow-reporting stopped vessels quiet for 8-24 min. The silence-to-usual ratio was added to give it a fair chance (a 60-min silence of a moving 1-min reporter rose from about the 12,000th to the 3,700th most anomalous test report), still outside the budget. Shown on the Models page
- OK Open-sea focus checked and rejected (Nov 19, see the Harbor area definition): AISStream does not cover the open sea, so the box stays as it is

**Additions (Nov 20-22, before week 6)**
Agreed Nov 19, to be done before the feature freeze. Not started.
- Rolling-origin evaluation of the forecast (listed as "if time allows" in the evaluation plan): test on each late block in turn, training only on the days before it, and report the mean and spread of each model's error against the baselines. One test block cannot separate models whose scores differ by thousandths
- Forecast ranges: every model predicts a Poisson mean, which implies a range (for example 80%: 0 to 3 ships); show it as a band on the forecast chart and check its coverage on the test days (about 80% of actual counts should fall inside)
- Tides as a forecast feature: the largest ships often time their passage through Ambrose Channel with the tide. NOAA tide predictions for Sandy Hook (CO-OPS) are known in advance, so a day-ahead forecast may use them without leakage. Test whether tide phase or height improves on the time-of-day profile; report it either way
- Port stay times: pair each cargo ship's and tanker's inbound and outbound crossings at the sea entrance to measure how long they stay in port, and show the distribution by vessel group on the dashboard

**Week 6 (Nov 23-29): Final checks and writeup**
- Feature freeze (moved from week 5 on Nov 19), after the download finishes and the final retrain: move the test start to the late-2024 blocks, re-run gates, gaps, offroute, baseline, train, and evaluate, record the results, then push and deploy
- Results, architecture diagram, rehearsed demo
- Optional (added Nov 19), before the feature freeze: the stream writes each hour's forecast to serving Parquet and keeps them, so the dashboard only displays them and the live-weeks test scores the forecasts as they were made rather than recomputed. Not for resources: the forecast is hourly, cached, and small (13 MB of model files), so moving it saves almost nothing; the gain is the record of forecasts and the architecture matching the plan. Replay and the Models page's live comparison would still compute in the dashboard
- Forecast scored on live weeks (added Nov 19): the model trained on NOAA and the baselines scored on live history from the VM (`data/live/history/`, copied to the laptop with rsync), to check whether the forecast holds on the AISStream feed the demo shows. `make gates` gets the live history as an alternative input (same crossing and outage code). Live days stay out of training: a different source (receiving stations may downsample), a few weeks against 2023-2024, and holes from feed or server downtime break the 7-day lags

**Week 7 (Nov 30-Dec 3): Buffer and submission**
- Final fixes
- Submit by Dec 3

Notes:
- Thanksgiving is Nov 26, so week 6 is a light week. Aim to be demo-ready by about Nov 25.
- Due Dec 3 (moved from Dec 11 on Nov 19): week 7 has only Nov 30 to Dec 3 for final fixes and submission, so aim to be done by the end of week 6.
- The dashboard skeleton (week 2) runs on live data; extend it during weeks 3 and 4 so week 5 is integration, not construction.

## 7. Checkpoints (go/no-go gates)

| Date | Gate | If missed |
| :-- | :-- | :-- |
| Oct 25 | Data is usable, with numbers: enough reports per hour in the harbor box for hourly arrival counts, and regular enough report intervals for gap detection (**passed Oct 28** on 2 NOAA days, `docs/DATA_PROFILE.md`: median 278-412 vessels per hour in the box; p99 report interval about 90 s under way and 540 s at anchor or moored. Arrival counts per geofence not yet checked) | Change geofence, vessel filter, or date range now |
| Oct 30 | Kafka reads into Spark (**passed Oct 28**: live producer to `ais.raw` to Structured Streaming to Parquet; the file-stream fallback was never built and is dropped) | Fall back to a folder-based file stream and retry Kafka in week 3 |
| Week 6 (date to be decided; moved from Nov 15 on Nov 11, then from week 5 on Nov 19) | Feature freeze | Cut scope; only fixes and polish after this date |

## 8. Evaluation Plan

**Arrival forecast**
- Target: inbound cargo ships and tankers per hour at the sea entrance gate (see the Gate crossing definition).
- Baseline: seasonal-naive (same hour last week; also test same hour yesterday).
- Split: time-based (train on earlier weeks, test on later weeks). Rolling-origin evaluation if time allows.
- Metric: MAE and RMSE on the same hours as the baseline. Reporting "model does not beat the baseline" is an acceptable, honest result.
- Second test set (week 6): live weeks from the AISStream feed, never used for training, scored the same way, to measure the change from NOAA to live data.

**Anomaly detection**
- No ground-truth labels exist, so evaluate on **injected anomalies**: delete a stretch of one vessel's reports (gap) or shift a track sideways (off-route), on a separate evaluation path never used for training.
- Metrics: detection rate (recall) on injected anomalies and false-alert rate on unmodified traffic.
- Compare the rule-based detector with an optional isolation forest on the same injected set.

## 9. Risks and Mitigations

| Risk | Mitigation |
| :-- | :-- |
| Live feed unavailable, restricted, or quiet during the demo | Replay producer shares the same topic and consumer; demo from replay if needed |
| Historical files too heavy | Start with one to two months or a few days per season; Parquet with date partitioning |
| "Off-route" has no ground truth | Define it as deviation from learned density, state that choice, and evaluate on injected anomalies |
| Forecast barely beats the baseline | Choose a target with enough signal (hourly counts per zone); report honestly |
| Spark feels oversized for the data | Process enough history that Spark does real work; use Structured Streaming for the live path |
| Kafka and Spark version mismatch | Pin versions in week 1; match the connector package to the Spark and Scala build |
| Geospatial joins are slow | Pre-filter by bounding box; use a rounded lat/lon grid (shutdown spots, off-route) and vectorized line tests (gates) |
| Signal gaps dominated by expected behavior (ferries and tour boats switching AIS off at the dock; ships at berth going quiet for hours) | Done Nov 6: gaps that start at a learned shutdown spot are labeled `known_spot` (87% of berth shutdowns on the time split) and the spots are drawn on the dashboard maps; show unlabeled gaps by default. Spots seen in only one vessel's history are not learned yet; more history adds them |
| Stateful streaming (gaps, arrivals) is harder than batch | Get the batch version right first with tests, then port the same rule to `applyInPandasWithState` |
| DuckDB lock errors between writer and readers | Streaming writes Parquet only; the dashboard reads it through DuckDB read-only |
| Dashboard consumes the schedule | Use Streamlit; build the skeleton on mock data early |
| Training-serving skew | One shared feature module imported by batch, streaming, and training |

**If time runs short, cut in this order:** off-route alerts (keep the signal-gap rule), then the live feed (demo from replay), then forecast tuning (keep the baseline plus one model).

## 10. Repository Layout

```
vessel-watch/
  CLAUDE.md
  docs/PROJECT_PLAN.md
  README.md
  docs/SOURCES.md           # data source links
  Makefile
  docker-compose.yml        # Kafka broker
  pyproject.toml            # pinned dependencies (uv.lock alongside)
  config.yaml               # paths, topics, bounding box, thresholds
  data/                     # git-ignored: raw, clean, checkpoints, serving, models
  ingest/
    noaa_download.py
    noaa_history.py         # random blocks of NOAA days: download, clean, delete raw
    live_client.py          # live producer
    replay.py               # replay producer (week 4)
  pipeline/
    config.py               # loads config.yaml
    clean.py                # shared cleaning logic
    features.py             # shared feature logic
    batch_job.py
    stream_job.py           # serving positions and, on the live feed, the live history sink
    compact_job.py          # live history: finished days to one file each, stateful cleaning; trims serving
    gap_job.py              # batch signal gaps: data/clean to data/gaps
    gates.py                # gate crossing rule and vessel groups, shared by batch and streaming
    gate_job.py             # batch crossings: data/clean to data/crossings and the hourly target
    baseline_job.py         # forecast baselines on the test block
    train_job.py            # forecast model: train, score, save a versioned file
    offroute_job.py         # ship lanes from the training days, off-route reports on the test days
    eval_job.py             # detector rates on injected anomalies (data/eval)
  models/
    forecast.py             # split, baselines, model fit, scores, forecast window, saved models
    gaps.py                 # signal-gap rule shared by batch and streaming
    offroute.py
    inject.py               # synthetic anomaly injection (evaluation only)
  app/
    dashboard.py            # entry point and navigation
    live.py, model_page.py, history.py, dictionary.py   # pages (model_page, not models: app/ is on the import path)
    queries.py, charts.py   # shared DuckDB queries and map/chart components
    alerts.py, focus.py, forecasts.py   # alert feed, following a vessel, cached forecast data
  tests/
    test_clean.py, test_gaps.py, test_gap_stream.py, test_gates.py, test_features.py, test_offroute.py,
    test_inject.py, test_alerts.py, test_queries.py, ...
```

## 11. Open Questions

1. Exact due date and any earlier checkpoints (proposal, midterm demo). Answered Nov 19: due Dec 3; the week 2 screenshot deliverable is done.
2. Is a written report or presentation a separate deliverable, and what format? Not decided yet (Nov 19).
3. Does the chosen live feed cover New York Harbor, and what are its rate limits and terms? Coverage confirmed. Measured Nov 6 (14:00-16:00 UTC, 273 Class A vessels): a vessel reports about every 3 minutes (median 180 s, slowest 10% over 742 s), against about once a minute in NOAA's archive. On Nov 11 the maintainers confirmed that both a per-second update limit and station downsampling exist. A side-by-side test (Nov 12, night, 10 min: whole box against a 6-vessel filter) gave identical reports, so our subscription is not throttled at that load; the sparse rate is upstream. A daytime rerun would check busy hours. No published terms of service (see `docs/SOURCES.md`).
4. Which geofences have enough traffic to forecast hourly arrivals? Answered Nov 6: none really (0.28 per hour at the busiest terminal); the forecast moved to gate crossings at the sea entrance.
5. Spark MLlib or scikit-learn/LightGBM for the forecast (state the reason in the report)? Answered Nov 19: scikit-learn (see the tech stack).
6. Does the course require the Kafka-to-Parquet training branch? Built anyway on Nov 6 (live history, see week 3), since the NOAA history stops at 2024.

## 12. Report Outline (week 6)

1. Problem and goals
2. Data and definitions (arrival, anomaly)
3. Architecture (Kafka topics, keys, partitions, Spark jobs, training branch)
4. Methods (cleaning, features, baselines, models)
5. Evaluation (forecast vs. baseline, anomaly rates on injected data)
6. Dashboard and demo
7. Limitations and future work (nonlinear models, richer off-route detection, multi-broker Kafka)
