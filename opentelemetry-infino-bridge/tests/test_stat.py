"""Tests for tools/infino-otel-stat: /metrics parsing, rate computation,
formatting, CLI."""

from __future__ import annotations

import importlib.util
from importlib.machinery import SourceFileLoader
from pathlib import Path

import pytest

# The stat tool is a standalone script (hyphenated filename and no .py suffix,
# so it cannot be imported as a module) — load it explicitly from its file path.
_STAT_PATH = Path(__file__).resolve().parent.parent / "tools" / "infino-otel-stat"
_loader = SourceFileLoader("infino_otel_stat", str(_STAT_PATH))
_spec = importlib.util.spec_from_loader("infino_otel_stat", _loader)
stat = importlib.util.module_from_spec(_spec)
_loader.exec_module(stat)

# A realistic /metrics body with the metrics the stat tool reads.
SAMPLE = """# HELP infino_otel_messages_received_total NATS messages received
# TYPE infino_otel_messages_received_total counter
infino_otel_messages_received_total{signal="logs"} 50
infino_otel_messages_received_total{signal="metrics"} 10
infino_otel_messages_received_total{signal="traces"} 40
# TYPE infino_otel_rows_received_total counter
infino_otel_rows_received_total{signal="logs"} 120
infino_otel_rows_received_total{signal="metrics"} 20
infino_otel_rows_received_total{signal="traces"} 60
# TYPE infino_otel_bytes_received_total counter
infino_otel_bytes_received_total{signal="logs"} 4096
infino_otel_bytes_received_total{signal="metrics"} 1024
infino_otel_bytes_received_total{signal="traces"} 2048
# HELP infino_otel_infino_rows_appended_total Rows appended to Infino
# TYPE infino_otel_infino_rows_appended_total counter
infino_otel_infino_rows_appended_total{signal="logs"} 100
infino_otel_infino_rows_appended_total{signal="metrics"} 30
infino_otel_infino_rows_appended_total{signal="traces"} 70
# TYPE infino_otel_infino_bytes_appended_total counter
infino_otel_infino_bytes_appended_total{signal="logs"} 2048
infino_otel_infino_bytes_appended_total{signal="metrics"} 512
infino_otel_infino_bytes_appended_total{signal="traces"} 3072
# TYPE infino_otel_infino_errors_total counter
infino_otel_infino_errors_total{signal="logs",type="503"} 2
infino_otel_infino_errors_total{signal="logs",type="other"} 1
infino_otel_infino_errors_total{signal="metrics",type="413"} 0
infino_otel_infino_errors_total{signal="traces",type="conflict"} 0
# TYPE infino_otel_pending_messages gauge
infino_otel_pending_messages{signal="logs"} 5
infino_otel_pending_messages{signal="metrics"} 3
infino_otel_pending_messages{signal="traces"} 2
# TYPE infino_otel_nats_backlog gauge
infino_otel_nats_backlog{signal="logs"} 100
infino_otel_nats_backlog{signal="metrics"} 0
infino_otel_nats_backlog{signal="traces"} 50
"""


def test_read_sums_all_label_sets(monkeypatch):
    monkeypatch.setattr(stat, "_fetch", lambda url: SAMPLE)
    vals = stat._read("http://x/metrics")
    assert vals["received"] == 100    # 50 + 10 + 40
    assert vals["rows_received"] == 200   # 120 + 20 + 60
    assert vals["bytes_received"] == 7168  # 4096 + 1024 + 2048
    assert vals["rows"] == 200        # 100 + 30 + 70
    assert vals["bytes"] == 5632      # 2048 + 512 + 3072
    assert vals["errors"] == 3        # 2 + 1 + 0 + 0
    assert vals["pending"] == 10      # 5 + 3 + 2
    assert vals["backlog"] == 150     # 100 + 0 + 50


def test_read_does_not_confuse_prefix_names(monkeypatch):
    # A metric whose name is a prefix of our target must not be summed in.
    body = (
        "infino_otel_infino_rows_appended_total{signal=\"logs\"} 100\n"
        "infino_otel_infino_rows_appended_total_foo{signal=\"logs\"} 999\n"
    )
    monkeypatch.setattr(stat, "_fetch", lambda url: body)
    vals = stat._read("http://x/metrics")
    assert vals["rows"] == 100


def test_read_missing_backlog_is_zero(monkeypatch):
    # The backlog gauge is absent until the consumer's first consumer_info()
    # refresh succeeds; _read must treat a missing metric as 0, not fail.
    body = "infino_otel_pending_messages{signal=\"logs\"} 5\n"
    monkeypatch.setattr(stat, "_fetch", lambda url: body)
    vals = stat._read("http://x/metrics")
    assert vals["backlog"] == 0


def test_rate_computation(monkeypatch):
    # Two samples 2s apart: rows 100 -> 250 => 75 rows/s.
    bodies = iter([
        "infino_otel_infino_rows_appended_total{signal=\"logs\"} 100\n",
        "infino_otel_infino_rows_appended_total{signal=\"logs\"} 250\n",
    ])
    monkeypatch.setattr(stat, "_fetch", lambda url: next(bodies))

    t0 = 1000.0
    c0 = stat._read("http://x")
    c1 = stat._read("http://x")
    dt = 2.0
    rows_s = (c1["rows"] - c0["rows"]) / dt
    assert rows_s == pytest.approx(75.0)


def test_fmt_rate():
    assert stat._fmt_rate(None) == "-"
    assert stat._fmt_rate(5.0) == "5.0"
    assert stat._fmt_rate(1500.0) == "1.50k"
    assert stat._fmt_rate(2_500_000.0) == "2.50M"


def test_fmt_bytes():
    assert stat._fmt_bytes(None) == "-"
    assert stat._fmt_bytes(512) == "512B"
    assert stat._fmt_bytes(2048) == "2.00KiB"
    assert stat._fmt_bytes(3 * 1024**2) == "3.00MiB"


def test_print_row_first_sample_shows_dash(capsys):
    # First sample (no prior) shows "-" for the rate columns.
    cur = {
        "received": 100, "rows_received": 100, "bytes_received": 5632,
        "rows": 100, "bytes": 5632, "errors": 3, "pending": 10, "backlog": 0,
    }
    stat._print_row(1000.0, cur, None, None)
    out = capsys.readouterr().out
    assert "-" in out
    assert "10" in out  # pending


def test_print_row_second_sample_shows_rate(capsys):
    prev = {
        "received": 100, "rows_received": 100, "bytes_received": 5632,
        "rows": 100, "bytes": 5632, "errors": 3, "pending": 10, "backlog": 120,
    }
    cur = {
        "received": 300, "rows_received": 250, "bytes_received": 5632 + 4096,
        "rows": 250, "bytes": 5632 + 2048, "errors": 3, "pending": 4, "backlog": 40,
    }
    stat._print_row(1002.0, cur, prev, 1000.0)
    out = capsys.readouterr().out
    # rcvd (nats): 200 msgs / 2s = 100; 150 rows / 2s = 75; 4096 B / 2s = 2.00KiB.
    # append (infino): 150 rows / 2s = 75; 2048 B / 2s = 1.00KiB.
    assert "100.0" in out
    assert "75.0" in out
    assert "2.00KiB" in out   # rcvd bytes
    assert "1.00KiB" in out   # append bytes
    assert "4" in out  # pending
    assert "40" in out  # backlog (current gauge value)


def test_print_row_rcvd_and_append_rows_distinguishable(capsys):
    # The rcvd (nats) line and the append (infino) line must each carry their
    # own row/byte rates so they can be compared 1:1. Here rcvd is 100 rows/s
    # and append is 50 rows/s.
    prev = {
        "received": 0, "rows_received": 0, "bytes_received": 0,
        "rows": 0, "bytes": 0, "errors": 0, "pending": 0, "backlog": 0,
    }
    cur = {
        "received": 100, "rows_received": 200, "bytes_received": 2048,
        "rows": 100, "bytes": 1024, "errors": 0, "pending": 5, "backlog": 0,
    }
    stat._print_row(1002.0, cur, prev, 1000.0)
    out = capsys.readouterr().out
    lines = [l for l in out.splitlines() if l.strip()]
    # Two sample lines (rcvd + append), following the two header lines.
    rcvd_line = [l for l in lines if "rcvd" in l][0]
    append_line = [l for l in lines if "append" in l][0]
    # rcvd: 200 rows/2s = 100.0; append: 100 rows/2s = 50.0
    assert "100.0" in rcvd_line
    assert "50.0" in append_line
    # rcvd: 2048/2s = 1.00KiB; append: 1024/2s = 512B
    assert "1.00KiB" in rcvd_line
    assert "512B" in append_line


def test_cli_interval_clamped_to_minimum(monkeypatch, capsys):
    # A sub-minimum interval is clamped up to MIN_INTERVAL.
    monkeypatch.setattr(stat, "run", lambda url, interval, count: (
        capsys.readouterr() or print(f"interval={interval}")
    ) or 0)
    # run is replaced; just assert the clamping in main() by calling it with a
    # fake run that records the interval.
    recorded = {}

    def fake_run(url, interval, count):
        recorded["interval"] = interval
        return 0

    monkeypatch.setattr(stat, "run", fake_run)
    stat.main(["--interval", "0.2"])
    assert recorded["interval"] == stat.MIN_INTERVAL


def test_cli_count_validation(monkeypatch):
    monkeypatch.setattr(stat, "run", lambda *a, **k: 0)
    with pytest.raises(SystemExit):
        stat.main(["--count", "0"])
