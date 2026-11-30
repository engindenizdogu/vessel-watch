from datetime import date

import numpy as np
import pandas as pd
import pytest

from models.gaps import coverage_ends
from pipeline.stays import hours_until_left, port_stays, still_in_port

# Two blocks of history: Jan 1-3 and Jan 10-11.
ENDS = coverage_ends([date(2024, 1, d) for d in (1, 2, 3, 10, 11)])


def crossings(rows: list[tuple[int, str, str]]) -> pd.DataFrame:
    """(mmsi, direction, ts) at the sea entrance, plus one crossing at another gate."""
    df = pd.DataFrame(rows, columns=["mmsi", "direction", "ts"]).assign(gate="sea_entrance", name="X", vessel_type=70)
    other = pd.DataFrame([{"mmsi": 1, "direction": "out", "ts": "2024-01-01 12:00", "gate": "narrows", "name": "X",
                           "vessel_type": 70}])
    out = pd.concat([df, other], ignore_index=True)
    out["ts"] = pd.to_datetime(out["ts"])
    return out


def test_stays_pair_arrivals_with_the_next_departure_inside_one_block():
    stays = port_stays(crossings([
        (1, "in", "2024-01-01 10:00"), (1, "out", "2024-01-02 10:00"),  # 24 h; its narrows crossing is ignored
        (2, "in", "2024-01-01 08:00"), (2, "in", "2024-01-02 08:00"),  # departure missed: first arrival dropped
        (3, "in", "2024-01-03 20:00"),                                  # still inside when the block ends: 4 h
        (4, "in", "2024-01-02 00:00"), (4, "out", "2024-01-10 06:00"),  # leaves in a later block: cut off, 48 h
        (5, "in", "2024-01-01 06:00"), (5, "out", "2024-01-01 06:30"),  # turned at the line: dropped
        (6, "out", "2024-01-01 06:00"),                                 # a departure alone is no stay
    ]), "sea_entrance", ENDS, min_hours=1).set_index("mmsi")
    assert sorted(stays.index) == [1, 2, 3, 4]
    assert stays.loc[1, "left"] and stays.loc[1, "hours"] == 24
    assert not stays.loc[2, "left"] and stays.loc[2, "hours"] == 40  # the second arrival, cut off on Jan 4
    assert not stays.loc[3, "left"] and stays.loc[3, "hours"] == 4 and pd.isna(stays.loc[3, "out_ts"])
    assert not stays.loc[4, "left"] and stays.loc[4, "hours"] == 48


def test_still_in_port_counts_cut_off_stays_only_while_they_are_seen():
    hours, left = pd.Series([1.0, 2.0, 3.0]), pd.Series([True, False, True])
    curve = still_in_port(hours, left, np.array([0, 1, 2.5, 3]))
    # One of 3 leaves at 1 h; the one cut off at 2 h leaves the count, so the last ship is 1 of 1 at 3 h.
    assert list(curve) == pytest.approx([1, 2 / 3, 2 / 3, 0])
    assert hours_until_left(curve, 0.25) == 1 and hours_until_left(curve, 0.5) == 3


def test_without_cut_off_stays_the_curve_is_the_share_not_yet_gone():
    hours = pd.Series([5.0, 10.0, 10.0, 20.0])
    curve = still_in_port(hours, pd.Series([True] * 4), np.array([0, 5, 9, 10, 20]))
    assert list(curve) == pytest.approx([1, 0.75, 0.75, 0.25, 0])
    assert np.isnan(hours_until_left(still_in_port(hours, pd.Series([False] * 4), np.array([0, 30])), 0.5))
