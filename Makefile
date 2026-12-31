# Targets are added as their scripts land; see the Commands section in CLAUDE.md.
KAFKA_TOPICS = docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092
APP_PORT = 8501

.PHONY: env kafka-up kafka-down test live-probe live replay simulate stream app tunnel clean-data profile download history gaps gates stays tides baseline train rolling score-live evaluate offroute compact

env:
	uv sync
	mkdir -p data/raw data/clean data/checkpoints data/serving data/models

kafka-up:
	docker compose up -d
	@until $(KAFKA_TOPICS) --list >/dev/null 2>&1; do echo "waiting for Kafka..."; sleep 2; done
	$(KAFKA_TOPICS) --create --if-not-exists --topic ais.raw --partitions 3 --replication-factor 1

kafka-down:
	docker compose down

test:
	uv run pytest

live-probe:
	uv run python -m ingest.live_probe --seconds $(or $(DURATION),120) $(if $(BOX),--box $(BOX))

live:
	uv run python -m ingest.live_client

# Replay clean NOAA days to ais.raw; start `make stream RUN=replay` first.
replay:
	uv run python -m ingest.replay --start $(START) $(if $(END),--end $(END)) $(if $(SPEED),--speed $(SPEED))

# The public site since AISStream closed (Dec 31, 2026): every clean day to ais.raw in a loop, on a wall-clock
# schedule (config `simulation`); read by `make stream RUN=simulate`.
simulate:
	uv run python -m ingest.simulate

# RUN=live (default), replay, or simulate.
stream:
	uv run python -m pipeline.stream_job --run $(or $(RUN),live)

# Live history: merge finished days into data/live/history and trim old serving data (safe while streaming).
compact:
	uv run python -m pipeline.compact_job

# python -m keeps the repo root on sys.path so the app can import pipeline/.
# The port is pinned so Streamlit fails instead of moving to another port the tunnel doesn't point at.
app:
	uv run python -m streamlit run app/dashboard.py --server.port $(APP_PORT)

# Public demo link: Cloudflare Quick Tunnel to the local dashboard (new random URL on each start).
tunnel:
	cloudflared tunnel --url http://localhost:$(APP_PORT)

clean-data:
	uv run python -m pipeline.batch_job

profile:
	uv run python -m pipeline.data_profile

download:
	uv run python -m ingest.noaa_download --start $(START) --end $(END)

history:
	uv run python -m ingest.noaa_history

gaps:
	uv run python -m pipeline.gap_job

gates:
	uv run python -m pipeline.gate_job $(if $(SOURCE),--source $(SOURCE))

# NOAA tide predictions for Sandy Hook (config `tides`) into data/tides/.
tides:
	uv run python -m ingest.tides

# How long cargo ships and tankers stay inside the sea entrance (needs make gates).
stays:
	uv run python -m pipeline.stay_job

# Score the forecast baselines on the test block (needs make gates).
baseline:
	uv run python -m pipeline.baseline_job

# Train the forecast model, score it against the baselines on the test block, and save it (needs make gates).
train:
	uv run python -m pipeline.train_job

# Rolling-origin evaluation: each test-period block in turn, after training on the days before it (needs make gates).
rolling:
	uv run python -m pipeline.rolling_job

# Score the saved forecast models and the baselines on the live history (needs make train and make gates SOURCE=live).
score-live:
	uv run python -m pipeline.live_score_job

# Detection and false-alert rates of both detectors on injected anomalies (needs make gaps and make offroute).
evaluate:
	uv run python -m pipeline.eval_job

# Learn ship lanes from the training days and flag off-route reports on the test days.
offroute:
	uv run python -m pipeline.offroute_job
