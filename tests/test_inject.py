from datetime import date

import numpy as np
import pandas as pd

from models.gaps import KM_PER_DEG_LAT, coverage_ends, distance_km
from models.inject import (
    delete_stretches, detection_table, gap_detections, pick_gap_anchors, pick_route_stretches, shift_sideways,
)
from pipeline.config import load_config

CFG = load_config()
ENDS = coverage_ends([date(2024, 7, 1)])
NO_SPOTS = pd.DataFrame(columns=["lat", "lon", "vessels", "silences", "median_silence_h"])


def vessel(mmsi: int, every_s: int = 60, hours: float = 6, sog: float = 8.0, start: str = "2024-07-01 06:00") -> pd.DataFrame:
    """A Class A vessel in mid-harbor reporting every `every_s` seconds."""
    ts = pd.date_range(start, periods=int(hours * 3600 / every_s), freq=f"{every_s}s")
    return pd.DataFrame({"ts": ts, "mmsi": mmsi, "name": "EXAMPLE", "lat": 40.6, "lon": -74.0, "sog": sog,
                         "vessel_type": 70.0, "status": 0.0})


def test_injected_silence_is_detected_when_longer_than_the_threshold():
    reports = pd.concat([vessel(1), vessel(2, sog=0.0)], ignore_index=True)  # moving (10 min) and stopped (30 min)
    rng = np.random.default_rng(0)
    for minutes, expected in [(5, {"moving": False, "stopped": False}), (20, {"moving": True, "stopped": False}),
                              (45, {"moving": True, "stopped": True})]:
        anchors = pick_gap_anchors(reports, minutes, 10, ENDS, 360, rng, CFG["signal_gap"]["moving_knots"], 900)
        assert sorted(anchors["mmsi"]) == [1, 2]  # one per vessel and day
        modified = delete_stretches(reports, anchors, minutes)
        assert len(reports) - len(modified) == 2 * minutes  # one report a minute deleted per vessel
        found = gap_detections(modified, anchors, CFG, ENDS, pd.DatetimeIndex([]), NO_SPOTS)
        assert dict(zip(found["state"], found["detected"])) == expected, minutes


def test_no_anchor_where_the_vessel_was_not_reporting_normally():
    sparse = vessel(1, every_s=600)  # every 10 minutes: above the 6-minute "normal" limit
    anchors = pick_gap_anchors(sparse, 30, 10, ENDS, 360, np.random.default_rng(0), 1.0, 900)
    assert anchors.empty


def test_shift_is_sideways_by_the_given_distance():
    north = pd.DataFrame({"stretch": 0, "lat": [40.60, 40.61, 40.62], "lon": -74.0})  # heading north
    shifted = shift_sideways(north, 1000, np.random.default_rng(0))
    assert np.allclose(shifted["lat"], north["lat"])  # perpendicular to the course: no change along it
    assert np.allclose(distance_km(north["lat"], north["lon"], shifted["lat"], shifted["lon"]), 1.0, atol=1e-6)


def test_route_stretches_skip_flagged_reports_and_take_one_per_ship_day():
    ts = pd.date_range("2024-07-01 06:00", periods=60, freq="60s")
    ship = pd.DataFrame({"ts": ts, "mmsi": 5, "name": "SHIP", "vessel_type": 80.0, "sog": 10.0,
                         "lat": 40.5 + np.arange(60) * 1e-3, "lon": -74.0, "flagged": False})
    stretches = pick_route_stretches(ship, 10, 5, 10, np.random.default_rng(0))
    assert stretches["stretch"].nunique() == 1 and len(stretches) >= 5
    assert pick_route_stretches(ship.assign(flagged=True), 10, 5, 10, np.random.default_rng(0)).empty


def test_detection_table_rates():
    results = pd.DataFrame({"minutes": [10, 10, 30], "state": ["moving"] * 3, "detected": [True, False, True]})
    table = detection_table(results, "minutes")
    assert table["rate"].tolist() == [0.5, 1.0] and table["injected"].tolist() == [2, 1]


def test_no_anchor_before_the_vessel_has_been_seen_reporting_for_the_window():
    short = vessel(1, hours=0.5)  # 30 minutes of reports: a 20-minute silence fits only after the first 15
    anchors = pick_gap_anchors(short, 10, 50, ENDS, 360, np.random.default_rng(1), 1.0, 900)
    assert (anchors["anchor_ts"] >= pd.Timestamp("2024-07-01 06:15")).all()


def test_isolation_forest_points_and_budget():
    from models.isoforest import GAP_FEATURES, budget_threshold, gap_points
    reports = vessel(1, every_s=60, hours=1)
    reports = reports[reports["ts"] != pd.Timestamp("2024-07-01 06:30")]  # one 2-minute interval
    points = gap_points(reports, 10)
    assert len(points) == len(reports) - 2  # the first has no earlier interval, the last no next report
    at = points[points["ts"] == pd.Timestamp("2024-07-01 06:29")].iloc[0]
    assert np.isclose(np.expm1(at["log_silence_s"]), 120) and np.isclose(np.expm1(at["log_median_s"]), 60)
    assert np.isclose(at["log_ratio"], at["log_silence_s"] - at["log_median_s"]) and list(points.columns[2:]) == ["log_silence_s", "log_median_s", "sog", "log_ratio"]
    assert set(GAP_FEATURES) <= set(points.columns)
    scores = np.array([0.1, 0.5, 0.3, 0.9])
    assert budget_threshold(scores, 2) == 0.5 and (scores >= budget_threshold(scores, 0)).sum() == 0
