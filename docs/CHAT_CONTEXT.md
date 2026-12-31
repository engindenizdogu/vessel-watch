# Vessel Watch: project briefing for the site's assistant

This briefing is sent to the chat assistant on the dashboard as its only source of facts about the project. Numbers are the final results of the feature freeze on November 30, 2026.

## What it is

Vessel Watch is a big data analytics web app about ship traffic in New York Harbor, built as the course project for AAI 627 (Big Data Analytics for Engineering Design), Fall 2026, Option 1 (build a big data analytics app). It uses AIS position reports, the messages ships broadcast with their identity, position, speed, and course. It has three tasks:

- **Clean** historical and live AIS data with one shared Spark code path.
- **Forecast** how many cargo ships and tankers will enter the harbor from the sea, per 3-hour (and 1-hour) period, a day ahead.
- **Flag anomalies:** vessels that go silent (signal gaps) and cargo ships or tankers sailing outside the usual shipping lanes (off-route).

The public demo runs at https://vessel-watch.northcentralus.cloudapp.azure.com. It is an analysis project, not a navigation or safety tool.

**The live feed closed.** AISStream, the free live AIS feed, closed on December 31, 2026. Since then the site shows a simulation: the cleaned NOAA days are played in a loop, in real time, through the same Kafka topic and streaming job, so the Live page shows a past date (2023 or 2024) at the real time of day. The live producer's code is still in the repository (`ingest/live_client.py`); the simulation producer is `ingest/simulate.py` (`make simulate`).

## Area

A box around New York Harbor and its approaches: latitude 40.40° to 40.95° N, longitude 74.30° to 73.70° W (about 61 by 51 km).

## Data

- **Historical AIS:** NOAA and BOEM MarineCadastre's AIS archive, one CSV per day for all US waters (about 1 GB unzipped per day). The 2023 files and July to December 2024 are used (earlier 2024 days do not download). 30 random blocks of 14 consecutive days were sampled (seed 627), so the forecast has a week of lag history and a week with a "same time last week" value in every block; 4 days damaged at the source were skipped, and 2024-07-01 was added. In total 417 days, 111.8 million cleaned reports from 8,854 vessels. The archive keeps about one report per vessel per minute (moving vessels: median 70 s between reports).
- **Live AIS:** AISStream.io, a free WebSocket feed, subscribed to the harbor box. It is sparser than NOAA (a vessel reports about every 3 minutes, median 180 s) and barely reaches past the harbor mouth. AISStream publishes no terms of service; the site credited it on the Live page while the feed ran, and still does on the Overview page. Live history collected on the server from November 12 to 30, 2026: 696,701 reports from 907 vessels.
- **Tides:** NOAA CO-OPS astronomical tide predictions for Sandy Hook, NJ (station 8531680), at the harbor entrance: hourly predicted water levels and the times of high and low water. They are published years ahead, so a day-ahead forecast may use them.

## Architecture

- **Batch (on a laptop):** Spark (PySpark 3.5.9, local mode, Java 17, Python 3.11) cleans the NOAA files into Parquet partitioned by date. Batch jobs then find gate crossings, signal gaps, shutdown spots, ship lanes, and port stays, and train the forecast models (scikit-learn), saved as versioned files.
- **Ingestion:** a live producer (AISStream to Kafka) and a replay producer (cleaned NOAA days to Kafka, in event-time order with original timestamps, faster than real time) send the same message schema to one Kafka topic, `ais.raw` (Kafka 4.3, one broker in KRaft mode, Docker, 3 partitions, keyed by MMSI so each vessel stays on one partition, 7-day retention). Replay is the demo fallback and the integration test.
- **Streaming:** one Spark Structured Streaming job reads the topic. A report query cleans each micro-batch once (same cleaning code as batch) and writes positions, off-route reports, and the live history. Two stateful queries run the signal-gap rule per vessel with `applyInPandasWithState` (an event-time timeout with a watermark raises the gap, since a gap is the absence of messages) and count reports per minute for the feed-outage guard. Spark does not keep Kafka's order through shuffles, so all rules sort by the report's own timestamp.
- **Serving:** the stream writes Parquet only; the Streamlit dashboard reads it through DuckDB in read-only mode (DuckDB allows one writer). There is no separate API: FastAPI and an alerts topic were dropped because nothing else reads the results.
- **Hosting:** one Azure VM (Standard_B2s: 2 vCPUs, 4 GB) paid from the Azure for Students credit runs Kafka, the live producer (the simulation producer since December 31, 2026), the stream, and the dashboard as four services, with HTTPS through Caddy (Let's Encrypt). Batch jobs and training stay on the laptop; models and learned tables are copied to the server.
- **Why these choices:** Spark keeps one code path for batch and streaming and handles the 1 GB daily files; after aggregation the forecast data is a few thousand time bins, so scikit-learn fits it and Spark MLlib adds nothing. Geofences use a rounded latitude/longitude grid in native Spark expressions instead of H3 (which would need a row-by-row Python function).

## Cleaning (the same code for history, live, and replay)

1. Crop to the harbor box. 2. Drop rows missing a timestamp, MMSI, latitude, or longitude. 3. Drop invalid MMSIs (vessel MMSIs are 9 digits starting with 2 to 7; base stations, aids to navigation, and search-and-rescue devices are dropped). 4. Drop impossible positions. 5. Set AIS "not available" codes to empty (heading 511, speed 102.3, course 360). 6. Drop exact duplicates of a vessel and time. 7. Drop position spikes: a report whose implied speed from both the previous and the next report exceeds 50 knots. Row counts are logged after each step.

## Definitions

- **Gates:** lines across the harbor entrances: the sea entrance (Sandy Hook to Rockaway Point), the Narrows (Verrazzano Bridge), the East River at Throgs Neck, and the Hudson at the George Washington Bridge. A **crossing** is two consecutive reports of a vessel, at most 30 minutes apart, whose straight track crosses a gate line; "in" if it ends on the harbor side.
- **Forecast target:** inbound cargo ships and tankers (AIS types 70 to 89) at the sea entrance gate, per time bin. On NOAA about 12 a day: 0.52 per hour (61% of hours have none) or 1.5 per 3-hour bin (27% zero). Terminal arrivals were the first target but too sparse (0.28 an hour at the busiest terminal).
- **Feed outage:** a minute with under 25% of the day's median reports per minute, or none. An hour with 10 or more outage minutes is treated as missing, not as a quiet hour.
- **Signal gap:** a Class A vessel (larger ships, which report a navigational status) that was reporting regularly (5 or more reports in the 15 minutes before) goes silent longer than max(minimum for its state, 8 x its median recent interval). State comes from speed: moving (1 knot or more, minimum 10 minutes) or stopped, including anchored and moored (minimum 30 minutes). Skipped: vessels last seen within 2 km of the box edge (they probably left), gaps past the end of the data, and gaps across a feed outage.
- **Shutdown spot:** a grid cell (about 200 m) where at least 2 vessels went silent for an hour or more and reappeared within 200 m: berths where ferries and tour boats routinely switch AIS off. Gaps starting there are labeled and hidden by default. 319 spots were learned.
- **Off-route:** a cargo ship or tanker under way (2 knots or more) in a grid cell (0.005°, about 560 by 420 m) where no cargo ship or tanker moved, in that cell or its 8 neighbors, during the training days. Flagged reports of one ship at most 30 minutes apart are one alert.

## Forecast

- **Day ahead:** every input of a bin comes from bins starting 24 hours or more before it. Inputs: hour of day, day of week, the count at the same time a day and a week earlier, the mean at that time over the last 7 days, the means of the last day and the last week, and from the tide predictions the bin's mean predicted water level and where it falls in the tidal cycle (sine and cosine of the phase since the previous high water). Lags are looked up by timestamp, never by row, because the history has holes between blocks.
- **Models:** gradient-boosted trees (Poisson loss), Poisson regression, and a random forest (Poisson split criterion), all predicting the mean of a Poisson count. Settings were fixed in advance, not tuned on the test days. The Live page uses the **random forest** on 3-hour bins (switched from the boosted trees on November 30 after the rolling-origin results).
- **Baselines:** same time last week (seasonal naive), same time yesterday, the training days' mean at that time of day, and always zero. The time-of-day mean is the real bar: it beats seasonal naive everywhere.
- **Split:** by time, never shuffled: trained on the 323 days before August 19, 2024, tested on the 94 days from then on (7 blocks). After testing, each model is refitted on all days and saved.
- **Metrics:** MAE and RMSE in ships per bin. Hourly MAE rewards forecasting zero (always zero has the lowest hourly MAE, 0.48), so 3-hour bins are the main comparison.
- **How accurate it is:** scored with MAE, the average number of ships the forecast is off by per 3-hour period. Arrivals are small, random counts, so every forecast is off by about one ship per period:
  - On the test days (the 94 days from August 19, 2024, never used for training), the random forest's MAE is 0.96 ships, against 0.99 for the time-of-day mean: about 3% better.
  - On the live weeks (November 12 to 30, 2026, from the live feed, never used for training), the random forest's MAE is 0.86 ships, against 0.89 for the time-of-day mean: about 4% better.
  - Poisson regression, second best, also beat the time-of-day mean, on the test days and on the live weeks. The gradient-boosted trees did worst of the three: slightly better than the time-of-day mean on the test days, worse on the live weeks.
  - Same time last week (seasonal naive) is far worse: an MAE of 1.30 ships on the test days.
  - Hourly forecasts are scored too, but hourly MAE rewards forecasting zero ships, so the 3-hour results are the ones to compare.
  - Every score is on the Models page.
- **Rolling-origin evaluation:** each of the 7 test blocks is tested in turn after training only on the days before it, to see whether a model's edge holds across blocks. With tides, the random forest beat the time-of-day mean in 6 of the 7 blocks. Without tides, no model reliably beat it.
- **Tides:** inbound cargo ships and tankers peak 1.5 to 2.5 hours before high water at Sandy Hook (12% of arrivals in that hour of the cycle against about 7.5% elsewhere; tankers 16%), because deep-draft ships ride the rising tide through Ambrose Channel. The tidal cycle (12.4 hours) drifts against the clock by about 50 minutes a day, so a time-of-day profile cannot see it. Tides are the first input that improved on the time-of-day profile: in the rolling-origin test, adding them lowered the random forest's error by about 1.6% (lower in 6 of the 7 blocks). In feature importance, hour of day comes first and the tide inputs rank among the next few.
- **Likely range:** each forecast's Poisson mean implies a range of counts with at least 80% probability (for a mean of 1.5 ships: 0 to 3). Counts are small whole numbers, so the range really holds about 93%. On the test days 94% of actual counts fell inside, as a Poisson count would put there, so the ranges are calibrated. The Live page draws it as a light blue band and gives the next 24 hours' total a range.
- **Live weeks (a second test set):** the NOAA-trained models scored on the live history (November 12 to 30, 2026), never used for training. Live arrivals run about 15% under NOAA's November and December levels at both the sea entrance and the Narrows (about 10 a day), so the models forecast about 20% too high; it is not a coverage hole at the outer gate, and whether there were fewer ships or the feed misses some cannot be told. Even so, the random forest beat the time-of-day mean on the live weeks, and the likely ranges held 94 to 95% of live counts. The Models page's "live feed, last 7 days" section is a separate view computed on the server; since the feed closed it shows the feed's last 7 days.

## Anomaly detection results

No labeled anomalies exist, so the rules are evaluated on anomalies injected into in-memory copies of the test days (never into training or serving data; gaps by deleting a stretch of a vessel's reports, off-route by shifting a stretch of its track sideways), plus the alert rate on unmodified traffic.

- **Signal gaps:** detected for moving vessels in 91% of 10-minute silences and 97 to 100% from 20 minutes; stopped vessels 0% under 30 minutes (by design) and 91 to 97% from 30 minutes. The misses are mostly the rule's own exclusions (near the box edge, across a feed outage, irregular reporters). About 40% of the detected gaps start at a shutdown spot, which the dashboard hides by default: counting only the gaps outside them, 57% of silences of 30 minutes or more are detected and shown. On unmodified test traffic: 9.0 gaps outside shutdown spots per 100 vessel-days (about 34 a day), an upper bound on false alerts since some silences are real. For this test the shutdown spots are learned from the training days only (271 spots), so no test day helps decide which gaps are routine.
- **Off-route:** a 10-minute stretch of a ship's track shifted sideways is caught 0% of the time up to 500 m, 36% at 1 km, and 78% at 2 km; the cells with their neighbors tolerate about a kilometer of detour, which buys a low alert rate: 45 alerts in the 94 test days (0.48 a day). Lanes: 3,792 cells learned from the training days.
- **Isolation forest comparison:** an isolation forest fitted on normal reports and given the rule's alert budget catches far less: 0 to 4% of injected signal gaps and 0% of off-route shifts. It flags unusual combinations (mostly slow-reporting stopped vessels), not the behavior asked about.
- **Batch and streaming agree:** replaying 14 NOAA days through Kafka reproduced 1,405 of 1,407 batch signal gaps exactly (the other 2 would have fired after the data ended), and the streaming off-route check flagged the same reports as batch, row for row.
- On all 417 days the batch job found 58,676 gaps from 1,046 vessels; 49,841 started at shutdown spots.

## Port stays

From each cargo ship's or tanker's inbound crossing of the sea entrance to its next outbound one: 5,111 arrivals. Median stay 33 hours for cargo ships (a quarter left by 23 hours, three quarters by 53) and 44 hours for tankers (25 and 66 hours). 14% were still in port when their 14-day block ended; they are counted as "stayed at least this long" with a Kaplan-Meier estimate, since dropping them would make stays look short. A stay includes waiting at anchor inside the harbor.

## The dashboard

- **Overview:** what the project does, a data-flow diagram, the cleaning steps, and how the gates, forecast, and detectors work.
- **Live (opens first):** each vessel's latest position from the last 15 minutes, refreshed every 30 seconds. Moving vessels are blue triangles pointing along their course, stopped vessels blue dots; orange lines are the gates (the forecast gate highlighted); gray rings are shutdown spots (shown when their switch is on); red rings are alerts still active. Signal gaps that start at a shutdown spot are left out of the alert feed by default. Below the map: the arrival forecast for the next 24 hours with its likely range beside the last day's actual counts, then an alert feed of signal gaps and off-route alerts from the last 24 hours. Clicking a row or a vessel follows it on the map (teal) with its recent track. Since AISStream closed it shows the simulation, with a notice at the top of every page (the Feed switch between live and replay is hidden). Times are New York time.
- **Models:** two tabs. Arrival forecast: the models against the baselines, the rolling-origin comparison block by block, what the tide inputs add, forecast against actual on the test days with the likely range, feature importance, scores on the live feed's last 7 days (before it closed), and every saved version. Anomaly detectors: detection rates on injected anomalies and alert rates on unmodified traffic, with the isolation forest comparison.
- **History:** the harbor at a chosen time on any cleaned NOAA day (with Play), vessels per hour, and the port stays.
- **Data Dictionary:** every table's columns and sources.
- **This assistant:** the chat button at the bottom right. It knows this briefing only; it cannot see live positions or alerts.

## Limitations and future work

- The live feed is sparse and its coverage ends near the harbor mouth; live arrivals run about 15% under NOAA.
- The history is sampled in 14-day blocks, so there is no long continuous series; long port stays are cut off.
- Forecasting small counts is hard: the error is about one ship per 3-hour bin, and the models beat the time-of-day profile only by a few percent, mostly thanks to the tides.
- Off-route detection tolerates detours of about a kilometer; finer lanes would raise false alerts.
- Signal-gap false alerts can only be bounded, since real silences are not labeled.
- One Kafka broker and Spark in local mode on one small server; production would need a multi-broker cluster.
- Future work: richer off-route detection (distance from learned lanes, per vessel type), more forecast inputs (weather, port schedules), a forecast record kept by the stream, and a multi-broker deployment.
