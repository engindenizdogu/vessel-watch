# Vessel Watch: New York Harbor ship traffic analytics

Large ships broadcast their position, speed, course, and identity every few seconds over AIS (the Automatic Identification System). Vessel Watch is a big data pipeline and web dashboard built on those reports for New York Harbor. It cleans NOAA's AIS archive and a live AIS feed with Apache Spark, streams the live feed through Kafka, and answers three questions:

- **Where is every vessel now?** A live map of the harbor.
- **How many cargo ships and tankers will arrive from the sea in the next 24 hours?** A day-ahead forecast.
- **Which vessels went silent or left the shipping lanes?** An alert feed.

I built it as my course project for AAI 627 Big Data Analytics for Engineering Design (Fall 2026).

**Live demo:** https://vessel-watch.northcentralus.cloudapp.azure.com. It runs on a small Azure VM that may be switched off; the screenshots below show the site in December 2026.

**The live feed has closed.** [AISStream](https://aisstream.io/), the free live AIS feed, closed on December 31, 2026. Since then the site runs a simulation: the cleaned NOAA days play in a loop, in real time, through the same Kafka topic and streaming job (see [Simulation](#simulation)). The live producer's code is unchanged in `ingest/live_client.py`.

![The Live page: vessels in the harbor now, with alerts as red rings](docs/screenshots/live-map.png)

## Highlights

- **Scale:** 417 days of NOAA's AIS archive (about 400 GB of CSV) cleaned to 112 million reports from about 8,900 vessels. Spark cleans one day at a time on a laptop and deletes each raw file afterwards, so only about 1.4 GB is ever on disk; all 417 days took about five hours.
- **One code path for batch and streaming:** the archive and the live Kafka stream go through the same Spark cleaning code. Replaying two archived weeks through Kafka and the streaming job reproduced 1,405 of the batch job's 1,407 signal gaps.
- **Forecast:** a random forest with NOAA tide predictions as an input forecasts arrivals per 3-hour period with an average error of 0.96 ships, 3% below the time-of-day average. That is at the noise floor: arrivals are random, so even if the forecasts were exactly right on average, chance alone would leave an error of about 0.97. It beat the time-of-day average in 6 of 7 held-out test blocks, and also on weeks of the live feed it never trained on.
- **Anomaly detection without labels:** nobody records real anomalies, so the detectors are explainable rules, tested by planting anomalies in held-out days. They caught 95% of silences of 30 minutes or more and 78% of 2 km detours from the lanes. An isolation forest given the same number of alerts caught 0-4%.
- **Deployed:** Kafka, the live producer (the simulation since AISStream closed), Spark Structured Streaming, and the dashboard run as four self-restarting services on one 2-CPU, 4 GB Azure VM, behind HTTPS.

## How it works

![Data flow: the offline half on a laptop, the live half on the server](docs/screenshots/overview-dataflow.png)

- **Offline, on a laptop:** Spark cleans NOAA's daily CSV files into Parquet partitioned by date. Batch jobs then find arrivals and signal gaps, learn the shipping lanes and the berths where vessels routinely switch AIS off, and train the forecast models with scikit-learn.
- **Live, on the server:** a producer sends the [AISStream](https://aisstream.io/) feed into a Kafka topic keyed by vessel ID, so each vessel's reports stay in order. Spark Structured Streaming cleans each micro-batch with the same code as the batch job, keeps a state per vessel to detect signal gaps, and writes Parquet. The dashboard reads the Parquet through DuckDB.
- **Replay:** a second producer sends archived days through the same topic and streaming job, faster than real time. It is the integration test and the demo fallback when the live feed is quiet.

What the pipeline counts and flags:

- **Arrival:** a vessel's track crosses a line drawn across the harbor's sea entrance (Sandy Hook to Rockaway Point) and ends on the harbor side. The forecast is for cargo ships and tankers, about 12 a day.
- **Signal gap:** a vessel that was reporting regularly goes silent for longer than usual: at least 10 minutes when moving, 30 when stopped, or longer if it normally reports slowly.
- **Off-route:** a cargo ship or tanker under way where no such ship sailed during the training period.

## Screenshots

**Live page:** the arrival forecast for the next 24 hours, with its likely range, and the alert feed. Clicking an alert follows that vessel on the map.

![Arrival forecast on the Live page](docs/screenshots/live-forecast.png)

![Alert feed on the Live page](docs/screenshots/live-alerts.png)

**Models page, Arrival forecast tab:** the three models against the baselines on the held-out test days, and the forecast against actual arrivals. Below, each test block scored on its own after training on every day before it (rolling origin), and what the tide inputs add.

![Model scores against the baselines](docs/screenshots/models-forecast.png)

![Each test block scored separately (rolling origin), and what the tide inputs add](docs/screenshots/models-rolling.png)

**Models page, Anomaly detectors tab:** detection rates on planted anomalies, and alert rates on normal traffic.

![Anomaly detector results](docs/screenshots/models-anomaly.png)

**History page:** the harbor at any time on an archived day, with a Play button to step through it, and how long cargo ships and tankers stay in port.

![The History page](docs/screenshots/history.png)

The site also has an Overview page that explains the project, a Data Dictionary page with every table and column, and a chat assistant (a free model on OpenRouter) that answers questions about the project.

## Limitations

- The forecast is only about 3% better than a time-of-day average per 3-hour period, and no better per day: arrival timing is mostly random. Doing better would need information about individual ships, such as their reported ETA or pilot bookings.
- The history is a sample: 30 random two-week blocks, 417 of the 549 days the archive offers.
- Detection rates come from planted anomalies, not real labeled incidents, and the signal-gap rule still raises about 34 alerts a day on normal traffic.
- The live feed reports about 15% fewer arrivals than NOAA's archive, and it is unclear whether that is the traffic or the feed.

## Built with

| Part | Tools |
| :-- | :-- |
| Processing | Apache Spark 3.5 (PySpark), batch and Structured Streaming |
| Messaging | Apache Kafka 4.3, one broker in Docker |
| Storage and queries | Parquet partitioned by date, DuckDB |
| Models | pandas, scikit-learn (gradient-boosted trees, Poisson regression, random forest; isolation forest for comparison) |
| Dashboard | Streamlit, pydeck (map), Altair (charts) |
| Hosting | One Azure VM; batch jobs and training run on a laptop |

Code layout: `ingest/` (NOAA download, live and replay producers, tides), `pipeline/` (shared cleaning and features, batch and streaming jobs), `models/` (forecast, signal gaps, off-route, anomaly injection), `app/` (dashboard), `tests/`.

## Documentation

- Plan, scope, definitions, and schedule: [docs/PROJECT_PLAN.md](docs/PROJECT_PLAN.md)
- Data source links: [docs/SOURCES.md](docs/SOURCES.md)
- Tables and columns: [docs/DATA_DICTIONARY.md](docs/DATA_DICTIONARY.md)
- Demo server setup and upkeep: [docs/DEPLOY.md](docs/DEPLOY.md)
- The site assistant's project briefing, with every result: [docs/CHAT_CONTEXT.md](docs/CHAT_CONTEXT.md)
- Data profile (generated): [docs/DATA_PROFILE.md](docs/DATA_PROFILE.md)

## Running it yourself

### Prerequisites

- [uv](https://docs.astral.sh/uv/) (installs Python 3.11 and the pinned dependencies)
- Java 17 (for Spark), e.g. `brew install openjdk@17`
- Docker with Compose (for Kafka), e.g. Docker Desktop
- A free [AISStream](https://aisstream.io/) API key (for the live feed)
- An [OpenRouter](https://openrouter.ai/) API key (optional, for the site's assistant, which uses a free model)

### Setup

```
cp .env.example .env      # then add your AISStream and OpenRouter API keys
make env                  # create .venv and data/ folders
make test
```

### Historical data

```
make history    # sample NOAA days, download, clean into data/clean/ (Parquet by date), delete the raw files
make profile    # summarize data/clean/ into docs/DATA_PROFILE.md
make gaps       # find signal gaps in data/clean/, learn shutdown spots, write both (data/gaps/, data/models/)
make gates      # vessels crossing the harbor entrances, in and out, and crossings per hour (the forecast target)
make tides      # NOAA tide predictions for Sandy Hook, an input of the forecast (forecast.tides in config.yaml)
make stays      # how long cargo ships and tankers stay in port, from their sea entrance crossings (needs make gates)
make baseline   # score the forecast baselines on the test block (needs make gates)
make train      # train the forecast models (gradient-boosted trees, Poisson regression, random forest), score them against the baselines, save each (needs make gates)
make rolling    # rolling-origin evaluation: each test block in turn, after training on the days before it (needs make gates)
make gates SOURCE=live   # the same crossings from the live history (data/live/history/), into data/live/
make score-live # score the saved models and the baselines on the live history (needs make train and make gates SOURCE=live)
make evaluate   # detection and false-alert rates of both detectors on injected anomalies (needs make gaps and make offroute)
make offroute   # learn ship lanes from the training days, flag off-route ships on the test days
```

`make history` draws random blocks of consecutive days; the `history` section of `config.yaml` sets the date ranges, the number of blocks, the days per block, and the seed. It downloads, cleans, and deletes one raw day at a time (NOAA daily CSVs are about 1 GB unzipped), so only about 1.4 GB of raw data is on disk at once. It prints the row count after each cleaning step. Days already in `data/clean/` are skipped, so it can be stopped with Ctrl+C and rerun. Four blocks of 14 days took about 35-45 minutes; the configured 30 blocks (417 days after skipping 4 damaged ones) take about five hours at that rate.

Optional, for specific days or to keep the raw CSVs (for example, to re-clean after changing a cleaning rule without downloading again):

```
make download START=2024-07-01 END=2024-07-07   # download days into data/raw/ and keep them (existing days are skipped)
make clean-data                                  # clean every CSV in data/raw/ into data/clean/
```

### Live dashboard

AISStream closed on December 31, 2026, so `make live` no longer receives anything; run the [simulation](#simulation) instead. With the live feed, start the broker once, then run the other three in their own terminals and leave them running:

```
make kafka-up      # start the Kafka broker (Docker) and create the ais.raw topic; returns when ready
make live          # live producer: AISStream over the harbor box to the ais.raw topic
make stream        # Spark Structured Streaming: ais.raw to data/serving/ (positions, signal gaps, reports per minute, off-route reports), and live history to data/live/
make app           # Streamlit dashboard at http://localhost:8501
```

The site opens on the Live page (pages are described under [Screenshots](#screenshots)):

- The Live page shows each vessel's latest position from the last 15 minutes and alerts from the last 24 hours, and refreshes every 30 seconds. Its forecast uses the newest `make train` model.
- The Models page reads what `make train`, `make rolling`, and `make evaluate` saved.
- The History page shows any day in `data/clean/` and needs only `make app`, not Kafka; its port stays need `make stays`.
- The chat button (a free model on OpenRouter, answering only from `docs/CHAT_CONTEXT.md`) needs `OPENROUTER_API_KEY` in `.env` (see `.env.example`).
- Times are New York time. NOAA files are UTC days, so the last 4-5 hours of a day are empty unless the next day is also downloaded.
- The first `make stream` downloads the Spark Kafka connector, so it takes a minute to start. Stop each command with Ctrl+C, and the broker with `make kafka-down`.

Live history: `make stream` also stores every live report and, every hour, merges them into one file per day in `data/live/history/`, cleaned like the NOAA history; it also deletes serving positions older than 2 days and alerts older than 3 (`stream` in `config.yaml`). Off-route reports appear once `make offroute` has written the ship lanes. `make compact` does the same once, for when the stream is not running.

### Replay

Replay sends days from `data/clean/` through the same Kafka topic and Spark job as the live feed, with their original timestamps, at an accelerated speed. It is the demo fallback when the live feed is quiet, and the test bed for the streaming detectors. Run one source at a time:

```
make kafka-up
make stream RUN=replay                         # wait for "Ready"; each replay run clears data/serving/replay/
make replay START=2023-02-24 [END=...] [SPEED=10]   # SPEED: times faster than real time (default 10); 0 = as fast as possible
make app                                       # Live page, Feed: Replay
```

On the Live page, **Replay** shows the latest 15 minutes before the newest replayed report. A replay run reads only messages produced after it starts, so start it before `make replay`. The range must lie inside one block of consecutive clean days (`make replay` lists them otherwise), since pacing follows event time and would wait out the months between blocks. The stream keeps live and replayed reports apart by age (live keeps the last 8 days, replay anything older), so a later `make stream` on the live feed skips replayed messages still in the topic. Replaying 2023-02-24 at `SPEED=0` (237,808 reports, sent in about 3 s) gave serving rows identical to `data/clean/`. For the gap detector use `SPEED=3600` or slower: at full speed the three Kafka partitions can drift more than the 2-minute watermark apart in event time, and late reports are dropped (the stream prints how many). Replaying 2023-02-24 to 2023-03-09 at 3600x (3.0 M reports, 6 minutes) reproduced 1,405 of the 1,407 batch gaps exactly; the other 2 would have fired after the data ended.

### Simulation

Since AISStream closed, the public site plays the cleaned history through the pipeline without end, in place of the live feed:

```
make kafka-up
make stream RUN=simulate   # a replay run that never ends: clears data/serving/replay/, and every hour deletes serving days older than the kept window
make simulate              # every day in data/clean/, in date order, in a loop (config `simulation`)
make app                   # the Live page shows the simulation, with a notice on every page
```

`make simulate` follows a wall-clock schedule: from 00:00 UTC on `simulation.start`, it plays every clean day back to back at `simulation.speed` (1: real time), skipping the months between sampled blocks, so the Live page's clock shows the real time of day on a past date. A restarted producer picks up where the schedule is, so the stream never sees event time go back, except when the cycle starts over (417 days at real time): restart the stream then. Set `simulation.enabled: false` to show the live feed and its Feed switch again. Checked on the laptop on December 30, 2026: positions reached the Live page about two minutes after starting the stream and the producer, with the forecast for the simulated day.

`make live-probe [DURATION=120] [BOX="LAT_MIN LAT_MAX LON_MIN LON_MAX"]` listens to the live feed without Kafka and saves the raw messages to `data/live_sample/`, which is useful for checking the feed and the API key.

### Public demo link

The live dashboard is hosted at https://vessel-watch.northcentralus.cloudapp.azure.com on one Azure VM that runs Kafka, the live producer, the streaming job, and the dashboard (when the VM is on). Setup and upkeep are in [docs/DEPLOY.md](docs/DEPLOY.md).

For a temporary link from the laptop instead: with the live dashboard running, `make tunnel` (needs `brew install cloudflared`) opens a [Cloudflare Quick Tunnel](https://developers.cloudflare.com/cloudflare-one/networks/connectors/cloudflare-tunnel/do-more-with-tunnels/trycloudflare/) to `localhost:8501` and prints a public `https://<random>.trycloudflare.com` URL. No Cloudflare account is needed.

- The link works only while the laptop is awake and running all four commands above.
- The URL changes every time the tunnel restarts, so share the new one each time.
- Anyone with the URL can view the dashboard. Only the dashboard is exposed, not Kafka.

### Configuration

Paths, topic names, the harbor bounding box, cleaning and gap thresholds, and dashboard settings live in `config.yaml`. The thresholds were calibrated from the data profile and the sampled history; the definitions, and how each value was chosen, are in section 3 of the plan.
