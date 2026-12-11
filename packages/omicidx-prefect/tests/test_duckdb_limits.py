"""DuckDB connections from config.py carry a memory cap and a spill dir."""

import duckdb
from omicidx.prefect import config


def test_limit_resources(monkeypatch, tmp_path):
    monkeypatch.setenv("PUBLISH_ROOT", "s3://test-bucket")
    monkeypatch.setenv("S3_ACCESS_KEY_ID", "x")
    monkeypatch.setenv("S3_SECRET_ACCESS_KEY", "x")
    monkeypatch.setenv("S3_ENDPOINT", "https://example.r2.cloudflarestorage.com")
    monkeypatch.setenv("DUCKDB_MEMORY_LIMIT", "2GB")
    monkeypatch.setenv("TMPDIR", str(tmp_path))
    config.settings.cache_clear()
    monkeypatch.setattr(config.tempfile, "tempdir", None)  # re-read TMPDIR
    try:
        con = config.limit_resources(duckdb.connect())
        limit = con.sql("SELECT current_setting('memory_limit')").fetchone()[0]
        temp = con.sql("SELECT current_setting('temp_directory')").fetchone()[0]
        assert limit.startswith("1.8 GiB") or limit.startswith("2.0 GB"), limit
        assert temp == str(tmp_path)
    finally:
        config.settings.cache_clear()
