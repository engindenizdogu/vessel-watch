"""The detector evaluation learns its shutdown spots from the training days only."""

import pandas as pd

from pipeline.config import load_config
from pipeline.eval_job import training_spots

CFG = load_config()  # split.test_start: 2024-08-19; a spot needs 2 vessels silent an hour or more, back within 200 m


def write_gaps(root, day: str, rows: list[dict]) -> None:
    """Gap rows as one Parquet file in a `date=` partition, like `make gaps`."""
    folder = root / f"date={day}"
    folder.mkdir(parents=True)
    pd.DataFrame(rows).to_parquet(folder / "part-0.parquet", index=False)


def silence(mmsi: int, lat: float, resumed: str) -> dict:
    """A two-hour silence at a berth, ending within 50 m of where it started."""
    return {"mmsi": mmsi, "lat": lat, "lon": -74.01, "gap_s": 7200.0, "moved_km": 0.05,
            "resumed_ts": pd.Timestamp(resumed)}


def test_spots_come_only_from_gaps_that_ended_before_the_test_days(tmp_path):
    cfg = {**CFG, "paths": {**CFG["paths"], "gaps": tmp_path}}
    write_gaps(tmp_path, "2024-08-10", [silence(1, 40.70, "2024-08-10 14:00"), silence(2, 40.70, "2024-08-10 15:00")])
    # The second silence starts on the last training day but ends on the first test day.
    write_gaps(tmp_path, "2024-08-18", [silence(3, 40.60, "2024-08-18 23:00"), silence(4, 40.60, "2024-08-19 01:00")])
    write_gaps(tmp_path, "2024-08-20", [silence(5, 40.80, "2024-08-20 10:00"), silence(6, 40.80, "2024-08-20 11:00")])
    spots = training_spots(cfg)
    assert spots["lat"].round(3).tolist() == [40.70]
    assert spots["vessels"].tolist() == [2]
