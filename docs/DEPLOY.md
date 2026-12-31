# Hosting the Live Demo on Azure

How to run the live side of the project (Kafka, the live producer, the streaming job, and the dashboard) on one Azure VM with a stable HTTPS address. Batch jobs and training stay on the laptop. AISStream closed on December 31, 2026: since then the server runs the simulation producer in place of the live producer (step 8).

The demo runs at https://vessel-watch.northcentralus.cloudapp.azure.com (first deployed Nov 12, 2026, on a Standard_B2s VM in North Central US). Steps 1 to 6 were run once for that deployment and corrected from what happened; step 7 (memory check) read 2.7 GB used, 1.1 GB available, and 0.3 GB of swap shortly after a restart on Nov 12, and is to be repeated after a day of running.

Throughout, replace `HOST` with the VM's DNS name, `LABEL.REGION.cloudapp.azure.com`, and `USER` in `ssh` and `rsync` commands with your login name on the VM.

## 1. Create the VM (Azure portal)

Virtual machines, then Create, with:

| Setting | Value |
| :-- | :-- |
| Region | One of the regions your subscription allows (see below) |
| Image | Ubuntu Server 24.04 LTS, x64 |
| Size | Standard_B2s (2 vCPU, 4 GB). If it is unavailable, B2als_v2 or B2s_v2 |
| Authentication | SSH public key |
| Inbound ports | 22, 80, 443 |
| OS disk | Default 30 GB |

Do not open ports 8501 (Streamlit) or 9092 (Kafka). The dashboard is reached through the web server on 443, and Kafka is only used on the machine itself.

**Regions.** An Azure for Students subscription can only create resources in a few regions. A wrong region fails with `RequestDisallowedByAzure`, whatever the image or size. To see your list: Policy, then Assignments, open the assignment about allowed regions, and look at its Parameters tab.

**Stable address.** After the VM is created, open its Public IP resource, then Configuration. Set the assignment to Static and enter a DNS name label. The address is then `LABEL.REGION.cloudapp.azure.com`.

## 2. Install the tools (on the server)

```bash
ssh USER@HOST

# 2 GB swap as a safety net on the 4 GB machine; skip if `swapon --show` already lists a swap file
swapon --show
sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile
sudo mkswap /swapfile && sudo swapon /swapfile
echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab

sudo apt update
sudo apt install -y git make openjdk-17-jre-headless caddy
curl -fsSL https://get.docker.com | sudo sh
sudo usermod -aG docker "$USER"
curl -LsSf https://astral.sh/uv/install.sh | sh
exit
```

Log out and back in so the Docker group and `uv` take effect.

## 3. Get the code (on the server)

```bash
ssh USER@HOST
git clone https://github.com/engindenizdogu/vessel-watch.git
cd vessel-watch
make env
echo 'AISSTREAM_API_KEY=your-key-here' > .env && chmod 600 .env
```

To deploy a branch that is not merged yet, add `-b BRANCH` to the clone. `make env` downloads Python 3.11 through `uv` if the server does not have it.

## 4. Copy the data (from the laptop)

The History page and the map layers read the cleaned NOAA days and the learned tables, which are not in git (about 1.8 GB for the 417 cleaned days of Nov 19, almost all of it `data/clean/`). Cloud Shell cannot see the laptop's files, so the laptop needs its own SSH access first.

**a. Give the laptop access (once).** On the laptop, print the public key (create one with `ssh-keygen -t ed25519` if the file is missing):

```bash
cat ~/.ssh/id_ed25519.pub
```

On the server, add that one line to your user's allowed keys:

```bash
mkdir -p ~/.ssh && chmod 700 ~/.ssh
echo 'PASTE_KEY_HERE' >> ~/.ssh/authorized_keys
chmod 600 ~/.ssh/authorized_keys
```

Back on the laptop, test it. Use `-l` for the login name, because a school login such as `name@school.edu` contains an `@`:

```bash
ssh -l 'USER' HOST
```

Not confirmed yet: an account that signs in with a school login may ignore added keys. If the test is refused, use the admin user and key set when the VM was created instead (`ssh -i KEY.pem ADMIN@HOST`).

**b. Copy the data.** In the repo folder on the laptop:

```bash
rsync -av -e "ssh -l 'USER'" \
  --exclude raw --exclude checkpoints --exclude serving --exclude live --exclude live_sample \
  data/ HOST:vessel-watch/data/
```

The laptop's live history (`data/live/`) is left out; the server collects its own from the day it starts.

## 5. Run everything as services (on the server)

Four systemd services start on boot and restart after a crash: Kafka, the streaming job, the live producer, and the dashboard. Run this as the user who owns `~/vessel-watch`; the services run as that user (by numeric id, since a login name like `name@school.edu` may not be accepted by systemd).

```bash
unit() {  # name, make target, units to start after, extra [Service] lines
sudo tee /etc/systemd/system/vessel-$1.service >/dev/null <<EOF
[Unit]
Description=vessel-watch $1
After=docker.service network-online.target $3
[Service]
User=$(id -u)
WorkingDirectory=$HOME/vessel-watch
Environment=HOME=$HOME
Environment=PATH=$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin
Environment=PYTHONUNBUFFERED=1
ExecStart=/usr/bin/make $2
$4
[Install]
WantedBy=multi-user.target
EOF
}
unit kafka  kafka-up "" "Type=oneshot
RemainAfterExit=yes
SupplementaryGroups=docker"
unit stream stream "vessel-kafka.service" "Restart=always
RestartSec=15"
unit live   live   "vessel-kafka.service" "Restart=always
RestartSec=15"
unit app    app    "" "Restart=always
RestartSec=5"

sudo systemctl daemon-reload
sudo systemctl enable --now vessel-kafka vessel-stream vessel-live vessel-app
```

Check them:

```bash
systemctl status 'vessel-*' --no-pager
```

Stream, live, and app should be `active (running)`; kafka shows `active (exited)`, because it only starts the container and creates the topics. On the first start, stream and live retry every 15 seconds until Kafka is up.

After about two minutes, check that the stream is writing (it writes one file per minute; a live run prints no "Ready" line):

```bash
find ~/vessel-watch/data/serving/positions -name '*.parquet' -mmin -5 | wc -l
sudo journalctl -u vessel-live -n 5 --no-pager
```

The Kafka service gets Docker access through `SupplementaryGroups=docker`, because adding a school-login account to the `docker` group in step 2 does not always take effect. To run `docker` commands by hand in that case, use `sudo docker ...`.

The first start of the streaming job is slower because Spark downloads the Kafka connector.

## 6. HTTPS and the public address (on the server)

```bash
sudo tee /etc/caddy/Caddyfile >/dev/null <<'EOF'
HOST {
    reverse_proxy localhost:8501
}
EOF
sudo systemctl restart caddy
```

Replace `HOST` with the real DNS name before running this; a wrong name makes the certificate request fail (see `sudo journalctl -u caddy -n 20`). Caddy requests the Let's Encrypt certificate and renews it by itself, and redirects HTTP to HTTPS. The dashboard is then at `https://HOST`.

## 7. Confirm it fits in 4 GB

After about 15 minutes, and again after the first hourly compaction:

```bash
free -h
sudo docker stats --no-stream
ps -eo rss,comm --sort=-rss | head -5      # memory in KB per process
ps -eo args | grep -o -- '-Xmx[0-9a-zA-Z]*'  # heap limits in effect: expect 1536m (Spark) and 512m (Kafka)
```

B2s is enough if "available" in `free -h` stays above about 500 MB and the server is not actively swapping (`vmstat 5 3`: the `si` and `so` columns at or near 0; some swap in use is normal). If not, resize to B2ms (8 GB) in the portal under the VM's Size page; it only needs a restart.

For reference, the laptop measurement on Nov 11, before the memory caps, was about 3.5 GB in total: Spark 1.9 GB, Kafka 1.1 GB, the dashboard 0.2 GB. The caps are Kafka's 512 MB heap in `docker-compose.yml` and `stream.driver_memory` in `config.yaml`.

## 8. Switch to the simulation (AISStream closed on Dec 31, 2026)

AISStream closed on December 31, 2026, so the live producer has nothing to read. The site keeps running on a simulation instead: a producer (`make simulate`) plays the clean NOAA days in a loop, in real time, and the stream reads them as a replay run that never ends (`make stream RUN=simulate`). With `simulation.enabled: true` in `config.yaml` (the default since the switch), the dashboard shows the simulation and a notice on every page. Switched on the server on Dec 31, 2026, at 03:52 UTC.

On the server, in `~/vessel-watch`:

```bash
git pull
sudo systemctl disable --now vessel-live vessel-stream
make compact   # merges the live feed's last reports into live history (the simulate run does not compact)
```

Paste the `unit()` function from step 5, then replace the stream service and add the simulation producer:

```bash
unit stream "stream RUN=simulate" "vessel-kafka.service" "Restart=always
RestartSec=15"
unit simulate simulate "vessel-kafka.service" "Restart=always
RestartSec=15"
sudo systemctl daemon-reload
sudo systemctl enable --now vessel-stream vessel-simulate
sudo systemctl restart vessel-app
```

After two or three minutes the Live page shows vessels again, with the simulated date beside the real time of day. Check with `sudo journalctl -u vessel-simulate -n 5` (one line per simulated day) and `find data/serving/replay/positions -name '*.parquet' -mmin -5 | wc -l`. On the first start, positions arrived within two minutes, and `free -h` read 778 MB available with 439 MB of swap in use (the simulation producer takes about 190 MB, more than the live producer did).

**Daily reset.** The Live page's clock is the newest simulated report, so if the pipeline stops, the map stays frozen with no warning: Kafka's container has no restart policy, and the stream can stall under memory pressure. Since the site is a demo, a timer restarts the pipeline every day at 4 AM New York time instead of watching for that:

```bash
sudo tee /etc/systemd/system/vessel-reset.service >/dev/null <<'EOF'
[Unit]
Description=vessel-watch daily reset of the simulation
[Service]
Type=oneshot
ExecStart=/usr/bin/systemctl restart vessel-kafka vessel-stream vessel-simulate
EOF
sudo tee /etc/systemd/system/vessel-reset.timer >/dev/null <<'EOF'
[Unit]
Description=vessel-watch daily reset at 4 AM New York time
[Timer]
OnCalendar=*-*-* 04:00:00 America/New_York
[Install]
WantedBy=timers.target
EOF
sudo systemctl daemon-reload
sudo systemctl enable --now vessel-reset.timer
systemctl list-timers vessel-reset.timer --no-pager   # NEXT: the coming 4 AM New York time
```

Restarting `vessel-kafka` reruns `make kafka-up`, which starts the container only if it is down and leaves a running broker alone; the stream and the producer start after it, since their units are ordered after `vessel-kafka`. Each reset empties the map for a minute or two and starts the alert feed over. To reset by hand: `sudo systemctl start vessel-reset`.

- **Restarts:** a restarted `vessel-simulate` picks up where its wall-clock schedule is, so nothing needs doing. A restarted `vessel-stream` (also at each daily reset) clears `data/serving/replay/` and starts over from the next message, so the map is empty for a minute or two and the alert feed fills up again over the next hours.
- **The cycle starts over** after all 417 clean days, on Feb 20, 2028 (from `simulation.start`, Dec 30, 2026, at real time). Event time then goes back to the oldest day, and the stream would drop every report as late, so the map freezes at Dec 23, 2024 until the next daily reset restarts the stream (or `sudo systemctl restart vessel-stream`). Adding clean days (rsync) changes the schedule too: restart `vessel-simulate` and then `vessel-stream`.
- **Old outputs:** the simulate run deletes its serving days older than `stream.serving_days` and `stream.alert_serving_days`, counted back from the newest simulated day. The live run's last outputs in `data/serving/` and its checkpoints are left as they are, for switching back.
- **Switching back** (if a live feed returns): set `simulation.enabled: false`, then `sudo systemctl disable --now vessel-simulate vessel-stream`, recreate the stream unit with `unit stream stream ...` as in step 5, and `sudo systemctl enable --now vessel-live vessel-stream` and `restart vessel-app`.

## Day to day

- **Update the code:** the server runs `main` (until Nov 30 it ran `week3-replay-forecast-offroute`; switch once with `git checkout main`): `git pull` in `~/vessel-watch`, then `sudo systemctl restart vessel-stream vessel-app`. Restart `vessel-live` too if the producer changed, and run `make env` first if dependencies changed.
- **Project assistant** (added Nov 30): put `OPENROUTER_API_KEY=...` in the server's `~/vessel-watch/.env` (never in git), then `sudo systemctl restart vessel-app`. Without it the chat window says it is not set up; the rest of the site works.
- **New batch outputs** (lanes, shutdown spots, more NOAA days, models, tide predictions, port stays): rerun the `rsync` from step 4, then restart `vessel-stream` so it reads the new lanes, and `vessel-app` so it loads the tide predictions (read once per start).
- **Live history to the laptop** (for `make gates SOURCE=live` and `make score-live`): `rsync -av -e "ssh -l 'USER'" HOST:vessel-watch/data/live/history/ data/live/history/` in the repo folder on the laptop. The server's day files have their own names, so first move any live history the laptop collected itself out of `data/live/history/` (it was moved to `data/live/history_laptop/` on Nov 30); otherwise a day both have is read twice.
- **Stream keeps restarting with "offset was changed ... some data may have been missed":** Kafka's stored messages are gone (the volume was removed, or an old compose file kept them in the container), so the stream's checkpoints point at offsets that no longer exist. Stop `vessel-stream`, run `rm -rf data/checkpoints data/serving data/live/incoming/_spark_metadata` in `~/vessel-watch`, and start it again. Serving goes with the checkpoints because Spark skips batches an output's old `_spark_metadata` already lists; the live history files in `data/live/incoming/` and `data/live/history/` are kept. Happened once, on Nov 12, when the server moved from the week 2 code to week 3.
- **Stream stopped for more than a week** (Kafka keeps 7 days): since Nov 19 the stream no longer stops on checkpoint offsets that Kafka has deleted (`failOnDataLoss` is off); it logs "Some data may be lost. Recovering from the earliest offset" and carries on from the oldest message kept. The case above (offsets reset by a lost volume) has not been tested with this setting; clear the checkpoints as described if it recurs.
- **One-time update to the Nov 19 stream** (merged report query, 2 state partitions): after `git pull`, stop the stream, update the environment (FastAPI was removed), clear the old checkpoints and the outputs tied to them, and start again:

  ```bash
  sudo systemctl stop vessel-stream vessel-app
  make env
  rm -rf data/checkpoints/positions_live data/checkpoints/offroute_live data/checkpoints/live_history \
         data/checkpoints/gap_events_live data/checkpoints/minute_counts_live \
         data/serving/gap_events data/serving/minute_counts \
         data/serving/positions/_spark_metadata data/serving/offroute/_spark_metadata data/live/incoming/_spark_metadata
  sudo systemctl start vessel-stream vessel-app
  ```

  The new queries start from the oldest message Kafka keeps (7 days): positions are rewritten (pruned at the next compaction), a week of reports goes to live history again (compaction drops the duplicates), and signal gaps are found again from that week. Live history in `data/live/history/` is kept. The same steps apply on the laptop (`make stream` instead of the services)
- **Never run `docker compose down -v`** on the server: `-v` deletes the Kafka volume and causes the case above.
- **Stop and start:** `sudo systemctl stop vessel-stream` (or `vessel-live`, `vessel-app`), and `start` or `restart` the same way. Kafka's service only launches the container, and always shows `active (exited)`: stop Kafka with `sudo docker compose stop` in `~/vessel-watch`, bring it back with `sudo systemctl restart vessel-kafka` (`start` does nothing on a unit that is already active), and check it with `sudo docker ps`. `systemctl status 'vessel-*'` lists only active units, so a stopped service is simply missing from it. Stopped services start again on boot; `sudo systemctl disable --now vessel-NAME` keeps one off.
- **Logs:** `sudo journalctl -u vessel-stream -n 100` (or `vessel-live`, `vessel-app`, `caddy`).
- **One live producer at a time.** Stop `make live` on the laptop while the server runs it; AISStream allows about three connections per account.
- **Credit.** B2s costs about $30 a month from the $100 student credit, plus a few dollars for the disk and the public IP. Stopping the VM in the portal (status "deallocated") pauses the compute charge.
