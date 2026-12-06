"""Tests for config.py: env parsing, defaults, validation."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel.config import load_config  # noqa: E402

# All env vars config.py reads; tests clear these and set what they need.
_ALL_VARS = (
    "INFINO_URL", "INFINO_KEY", "INFINO_DATABASE", "INFINO_TIMEOUT",
    "INFINO_WEDGE_TIMEOUT", "INFINO_FAILURE_BACKOFF",
    "LOGS_TABLE", "METRICS_TABLE", "TRACES_TABLE",
    "NATS_URL", "FETCH_BATCH_SIZE",
    "BATCH_MAX_ROWS", "BATCH_MAX_BYTES", "BATCH_IDLE_TIMEOUT_S", "ACK_CHUNK_ROWS",
    "SINK_MAX_BATCH_BYTES", "SINK_MAX_BATCH_ROWS",
    "PROMETHEUS_PORT", "POLL_INTERVAL_S", "BACKLOG_REFRESH_S",
    "TRANSCODE_WORKERS", "MAX_DECODE_BYTES",
)


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch):
    for var in _ALL_VARS:
        monkeypatch.delenv(var, raising=False)
    yield


def test_missing_infino_url_raises():
    with pytest.raises(ValueError, match="INFINO_URL"):
        load_config()


def test_defaults():
    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    try:
        cfg = load_config()
    finally:
        monkeypatch.undo()
    assert cfg.infino_url == "https://host/db"
    assert cfg.infino_key is None
    assert cfg.infino_database is None
    assert cfg.infino_timeout == 30.0
    assert cfg.logs_table == "otel_logs"
    assert cfg.metrics_table == "otel_metrics"
    assert cfg.traces_table == "otel_traces"
    assert cfg.nats_url == "nats://localhost"
    assert cfg.fetch_batch_size == 1024
    assert cfg.fetch_max_bytes == 32 * 1024**2
    assert cfg.batch_max_rows == 300_000
    assert cfg.batch_max_bytes == 128 * 1024**2
    assert cfg.ack_chunk_rows == 500_000
    assert cfg.sink_max_batch_bytes == 64 * 1024**2
    assert cfg.sink_max_batch_rows == 300_000
    assert cfg.batch_idle_timeout_s == 1.0
    assert cfg.prometheus_port == 8080
    assert cfg.poll_interval_s == 0.1
    assert cfg.backlog_refresh_s == 1.0
    assert cfg.transcode_workers == 4
    assert cfg.max_decode_bytes == 32 * 1024**2


def test_byte_suffix_parsing(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("BATCH_MAX_BYTES", "1GiB")
    cfg = load_config()
    assert cfg.batch_max_bytes == 1024**3


def test_byte_suffix_plain_int(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("BATCH_MAX_BYTES", "1048576")
    cfg = load_config()
    assert cfg.batch_max_bytes == 1048576


def test_bad_int_raises(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("BATCH_MAX_ROWS", "not-a-number")
    with pytest.raises(ValueError, match="BATCH_MAX_ROWS"):
        load_config()


def test_bad_bytes_raises(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("BATCH_MAX_BYTES", "abc")
    with pytest.raises(ValueError, match="BATCH_MAX_BYTES"):
        load_config()


def test_infino_connect_uri_appends_database(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host")
    monkeypatch.setenv("INFINO_DATABASE", "mydb")
    cfg = load_config()
    assert cfg.infino_connect_uri() == "https://host/mydb"


def test_infino_connect_uri_no_database(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/mydb")
    cfg = load_config()
    assert cfg.infino_connect_uri() == "https://host/mydb"


def test_infino_connect_uri_url_already_has_path(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/mydb")
    monkeypatch.setenv("INFINO_DATABASE", "otherdb")
    cfg = load_config()
    # URL already has a path → INFINO_DATABASE is ignored.
    assert cfg.infino_connect_uri() == "https://host/mydb"


def test_infino_connect_uri_trailing_slash(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/")
    monkeypatch.setenv("INFINO_DATABASE", "mydb")
    cfg = load_config()
    assert cfg.infino_connect_uri() == "https://host/mydb"


def test_infino_timeout_parsing(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("INFINO_TIMEOUT", "30.5")
    cfg = load_config()
    assert cfg.infino_timeout == 30.5


@pytest.mark.parametrize("raw", ["0", "0.0", "-1"])
def test_infino_timeout_zero_disables_watchdog(monkeypatch, raw):
    """<= 0 means "no watchdog" (None), not "timeout of zero"."""
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("INFINO_TIMEOUT", raw)
    cfg = load_config()
    assert cfg.infino_timeout is None


def test_infino_timeout_empty_uses_default(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("INFINO_TIMEOUT", "")
    cfg = load_config()
    assert cfg.infino_timeout == 30.0


def test_infino_wedge_timeout_default_and_parsing(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    assert load_config().infino_wedge_timeout == 300.0
    monkeypatch.setenv("INFINO_WEDGE_TIMEOUT", "120")
    assert load_config().infino_wedge_timeout == 120.0


@pytest.mark.parametrize("raw", ["0", "-1"])
def test_infino_wedge_timeout_zero_disables(monkeypatch, raw):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("INFINO_WEDGE_TIMEOUT", raw)
    assert load_config().infino_wedge_timeout is None


def test_empty_string_treated_as_unset(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("LOGS_TABLE", "")
    cfg = load_config()
    assert cfg.logs_table == "otel_logs"


def test_infino_failure_backoff_default_and_parsing(monkeypatch):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    assert load_config().infino_failure_backoff == 60.0
    monkeypatch.setenv("INFINO_FAILURE_BACKOFF", "15")
    assert load_config().infino_failure_backoff == 15.0


@pytest.mark.parametrize("raw", ["0", "-1"])
def test_infino_failure_backoff_zero_disables(monkeypatch, raw):
    monkeypatch.setenv("INFINO_URL", "https://host/db")
    monkeypatch.setenv("INFINO_FAILURE_BACKOFF", raw)
    assert load_config().infino_failure_backoff is None
