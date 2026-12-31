"""Simulation producer: AISStream closed on December 31, 2026, so the public site plays the clean NOAA days to the
raw topic instead, in a loop, with the replay producer's messages (original timestamps, keyed by MMSI). The stream
reads them with `make stream RUN=simulate`.

The schedule follows the wall clock: from 00:00 UTC on `simulation.start`, every clean day plays in date order,
`simulation.speed` times faster than real time, and then the cycle starts over. A restarted producer picks up where
the schedule is, so event time only moves forward (jumping over the months between sampled blocks), except when a
cycle starts over: event time then goes back to the oldest day, and the stream has to be restarted. Days are read
one at a time.
"""

import time
from datetime import date, datetime, timedelta, timezone

from confluent_kafka import Producer

from ingest.replay import read_reports, send, to_message
from pipeline.compact_job import partition_days
from pipeline.config import load_config


def midnight(day: date) -> datetime:
    return datetime.combine(day, datetime.min.time())


def utc_now() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def position(days: list[date], start: datetime, speed: float, now: datetime) -> tuple[int, int, datetime]:
    """Where the schedule is at wall time `now` (naive UTC): the cycle (0 from `start`), the index of the day in
    `days`, and the event time."""
    cycle, offset = divmod((now - start) * speed, timedelta(days=len(days)))
    index = offset.days
    return cycle, index, midnight(days[index]) + (offset - timedelta(days=index))


def due(days: list[date], start: datetime, speed: float, cycle: int, index: int, ts: datetime) -> datetime:
    """Wall time (naive UTC) at which the schedule reaches event time `ts` on day `index` of cycle `cycle`."""
    return start + (timedelta(days=cycle * len(days) + index) + (ts - midnight(days[index]))) / speed


def main() -> None:
    cfg = load_config()
    sim, clean, topic = cfg["simulation"], cfg["paths"]["clean"], cfg["kafka"]["topic_raw"]
    days = sorted(partition_days(clean))
    if not days:
        raise SystemExit(f"No clean days in {clean}: run make history first")
    start, speed = midnight(sim["start"]), sim["speed"]
    print(f"Simulating {len(days)} clean days ({days[0]} to {days[-1]}) to {topic} at {speed:g}x real time; "
          f"a cycle takes {len(days) / speed:.0f} days")

    producer = Producer({"bootstrap.servers": cfg["kafka"]["bootstrap_servers"]})
    cycle, index, since = position(days, start, speed, utc_now())
    try:
        while True:
            day = days[index]
            print(f"Cycle {cycle}, day {index + 1} of {len(days)}: {day}, from {since:%H:%M:%S} UTC")
            sent = 0
            for report in read_reports(clean, day, day, since):
                wait = (due(days, start, speed, cycle, index, report["ts"]) - utc_now()).total_seconds()
                if wait > 0:
                    time.sleep(wait)
                send(producer, topic, to_message(report))
                producer.poll(0)
                sent += 1
            print(f"{day}: sent {sent:,} reports")
            index += 1
            if index == len(days):
                cycle, index = cycle + 1, 0
                print("The cycle starts over at the oldest day and event time goes back: restart the stream "
                      "(make stream RUN=simulate) so it does not drop the reports as late")
            since = midnight(days[index])
    except KeyboardInterrupt:
        pass
    finally:
        if remaining := producer.flush(30):
            print(f"{remaining} messages were not delivered")


if __name__ == "__main__":
    main()
