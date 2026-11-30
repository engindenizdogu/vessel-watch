from datetime import datetime

import pandas as pd

from app.alerts import alert_rings, duration, gap_alerts, offroute_alerts
from app.queries import read_window
from models.gaps import GAP_COLUMNS
from pipeline.config import load_config

CFG = load_config()
AS_OF = datetime(2024, 7, 1, 12)


def gap_event(mmsi: int, last: str, resumed: str | None = None, lat: float = 40.6) -> dict:
    """One gap_events row: a stopped vessel silent from `last`, alerted 30 min later, resumed at `resumed`."""
    last_ts = pd.Timestamp(last)
    resumed_ts = pd.Timestamp(resumed) if resumed else pd.NaT
    return {
        "mmsi": mmsi, "name": "EXAMPLE", "vessel_type": 70, "status": 0, "state": "stopped", "last_ts": last_ts,
        "lat": lat, "lon": -74.0, "sog": 0.0, "threshold_s": 1800.0, "alert_ts": last_ts + pd.Timedelta(minutes=30),
        "resumed_ts": resumed_ts, "gap_s": (resumed_ts - last_ts).total_seconds() if resumed else None,
        "moved_km": 0.0 if resumed else None, "date": last_ts.normalize(),
    }


def steady_minutes(start: str, end: str, reports: int = 100) -> pd.DataFrame:
    return pd.DataFrame({"minute": pd.date_range(start, end, freq="min"), "reports": reports})


def test_gap_alerts_keep_one_row_per_gap_and_mark_open_ones():
    events = pd.DataFrame([
        gap_event(1, "2024-07-01 09:00"),                       # raised open ...
        gap_event(1, "2024-07-01 09:00", "2024-07-01 10:00"),   # ... then resumed: one gap, ended
        gap_event(2, "2024-07-01 10:00"),                       # still silent
    ])[GAP_COLUMNS]
    gaps = gap_alerts(events, steady_minutes("2024-07-01 00:00", "2024-07-01 11:59"), pd.DataFrame(), CFG, AS_OF)
    assert gaps["mmsi"].tolist() == [2, 1]  # newest alert first
    assert gaps["open"].tolist() == [True, False]
    assert gaps["silent_s"].tolist() == [7200.0, 3600.0]
    assert not gaps["known_spot"].any()


def test_gap_alerts_drop_gaps_across_a_feed_outage_and_label_spots():
    minutes = steady_minutes("2024-07-01 00:00", "2024-07-01 11:59")
    minutes.loc[minutes["minute"] == "2024-07-01 09:10", "reports"] = 0  # the whole feed went quiet
    events = pd.DataFrame([gap_event(1, "2024-07-01 09:00"), gap_event(2, "2024-07-01 10:00", lat=40.7)])[GAP_COLUMNS]
    spots = pd.DataFrame({"lat": [40.7], "lon": [-74.0], "vessels": [3], "silences": [5], "median_silence_h": [4.0]})
    gaps = gap_alerts(events, minutes, spots, CFG, AS_OF)
    assert gaps["mmsi"].tolist() == [2] and gaps["known_spot"].tolist() == [True]


def test_offroute_alerts_group_reports_and_mark_ongoing():
    ts = pd.to_datetime(["2024-07-01 08:00", "2024-07-01 08:05", "2024-07-01 11:50"])
    reports = pd.DataFrame({"ts": ts, "mmsi": 7, "name": "SHIP", "vessel_type": 80, "lat": 40.6, "lon": -74.0,
                            "lane_ships": 0})
    alerts = offroute_alerts(reports, CFG, AS_OF)
    assert alerts["reports"].tolist() == [1, 2]  # newest first: a new alert after a 3.75 h break
    assert alerts["ongoing"].tolist() == [True, False]


def test_alerts_are_empty_without_data():
    assert gap_alerts(pd.DataFrame(), pd.DataFrame(), pd.DataFrame(), CFG, AS_OF).empty
    assert offroute_alerts(pd.DataFrame(), CFG, AS_OF).empty


def test_read_window_reads_earlier_partitions_only_when_asked(tmp_path):
    for day, alert in [("2024-06-30", "2024-07-01 00:20"), ("2024-07-01", "2024-07-01 11:00"),
                       ("2024-07-01", "2024-07-01 12:30")]:  # the last one is after as_of
        folder = tmp_path / f"date={day}"
        folder.mkdir(exist_ok=True)
        pd.DataFrame({"mmsi": [1], "alert_ts": [pd.Timestamp(alert)]}).to_parquet(folder / f"{alert[-5:-3]}.parquet")
    start = datetime(2024, 7, 1)
    assert read_window(tmp_path, "alert_ts", start, AS_OF)["alert_ts"].astype(str).tolist() == ["2024-07-01 11:00:00"]
    assert len(read_window(tmp_path, "alert_ts", start, AS_OF, days_before=1)) == 2
    assert read_window(tmp_path / "missing", "alert_ts", start, AS_OF).empty



def test_alert_rings_only_for_alerts_still_active():
    events = pd.DataFrame([gap_event(1, "2024-07-01 09:00", "2024-07-01 10:00")])[GAP_COLUMNS]  # ended
    gaps = gap_alerts(events, steady_minutes("2024-07-01 00:00", "2024-07-01 11:59"), pd.DataFrame(), CFG, AS_OF)
    reports = pd.DataFrame({"ts": pd.to_datetime(["2024-07-01 08:00"]), "mmsi": 7, "name": "SHIP", "vessel_type": 80,
                            "lat": 40.6, "lon": -74.0, "lane_ships": 0})
    over = offroute_alerts(reports, CFG, AS_OF)
    assert alert_rings(gaps, over).empty  # nothing open or ongoing: no rings, and no error
    open_gap = gap_alerts(pd.DataFrame([gap_event(2, "2024-07-01 10:00")])[GAP_COLUMNS],
                          steady_minutes("2024-07-01 00:00", "2024-07-01 11:59"), pd.DataFrame(), CFG, AS_OF)
    rings = alert_rings(open_gap, over)
    assert rings["mmsi"].tolist() == [2]  # a click on the ring follows this vessel
    assert rings["tip"].tolist() == ["Alert: silent for 2 h 00 min\nEXAMPLE\nMMSI 2\nClick to see its last track"]


def test_duration_text():
    assert [duration(s) for s in [300, 3 * 3600 + 300, 2 * 86400 + 4 * 3600]] == ["5 min", "3 h 05 min", "2 d 4 h"]
