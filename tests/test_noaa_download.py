from datetime import date

from ingest.noaa_download import file_url
from pipeline.config import load_config


def test_file_url_matches_published_name():
    pattern = load_config()["noaa"]["file_url"]
    assert file_url(pattern, date(2024, 7, 1)) == (
        "https://coast.noaa.gov/htdata/CMSP/AISDataHandler/2024/AIS_2024_07_01.zip"
    )


def test_damaged_zip_raises_corrupt_archive_and_leaves_no_files(tmp_path, monkeypatch):
    import zipfile

    import pytest

    from ingest import noaa_download

    good = tmp_path / "good.zip"
    with zipfile.ZipFile(good, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("AIS_2024_10_18.csv", "MMSI,BaseDateTime\n" * 5000)
    data = bytearray(good.read_bytes())
    data[60:200] = b"\xff" * 140  # overwrite part of the compressed stream

    def fake_fetch(url, path, offset, min_bps, window):
        path.write_bytes(data)
        return len(data)

    monkeypatch.setattr(noaa_download, "_fetch", fake_fetch)
    csv_path = tmp_path / "out" / "AIS_2024_10_18.csv"
    csv_path.parent.mkdir()
    cfg = {"max_reconnects": 0, "min_mb_per_s": 1.0, "speed_window_s": 30}
    with pytest.raises(noaa_download.CorruptArchive):
        noaa_download.download_day("http://x/AIS_2024_10_18.zip", csv_path, cfg)
    assert list(csv_path.parent.iterdir()) == []
