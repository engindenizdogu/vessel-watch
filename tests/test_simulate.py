from datetime import date, datetime, timedelta

from ingest.replay import read_reports
from ingest.simulate import due, position
from tests.test_replay import write_clean_day

DAYS = [date(2023, 3, 8), date(2023, 3, 9), date(2024, 7, 1)]  # two blocks: the cycle skips the months between
START = datetime(2026, 12, 30)


def test_schedule_plays_clean_days_back_to_back_at_the_real_time_of_day():
    assert position(DAYS, START, 1, datetime(2026, 12, 30, 14, 5)) == (0, 0, datetime(2023, 3, 8, 14, 5))
    assert position(DAYS, START, 1, datetime(2026, 12, 31, 0, 0)) == (0, 1, datetime(2023, 3, 9))
    assert position(DAYS, START, 1, datetime(2027, 1, 1, 9, 30)) == (0, 2, datetime(2024, 7, 1, 9, 30))


def test_schedule_starts_over_after_the_last_day():
    assert position(DAYS, START, 1, datetime(2027, 1, 2, 6)) == (1, 0, datetime(2023, 3, 8, 6))
    assert position(DAYS, START, 2, datetime(2026, 12, 31, 18)) == (1, 0, datetime(2023, 3, 8, 12))  # 2x: a cycle in 36 h


def test_a_report_is_due_when_the_schedule_reaches_it():
    for speed, now in [(1, datetime(2027, 1, 1, 9, 30)), (10, datetime(2027, 3, 1, 7, 12, 30))]:
        cycle, index, ts = position(DAYS, START, speed, now)
        assert abs(due(DAYS, START, speed, cycle, index, ts) - now) < timedelta(milliseconds=1)
    assert due(DAYS, START, 1, 0, 2, datetime(2024, 7, 1, 0, 1)) == datetime(2027, 1, 1, 0, 1)


def test_resuming_mid_day_reads_from_the_scheduled_time(tmp_path):
    write_clean_day(tmp_path, "2024-07-01", [("2024-07-01 09:59:59", 1), ("2024-07-01 10:00:00", 2),
                                             ("2024-07-01 23:59:00", 3)])
    since = datetime(2024, 7, 1, 10)
    assert [r["mmsi"] for r in read_reports(tmp_path, date(2024, 7, 1), date(2024, 7, 1), since)] == [2, 3]
