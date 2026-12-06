"""Tests for metrics.py: poller sync, counter deltas, gauges, batch histograms.

Uses a private ``CollectorRegistry`` (passed into ``Metrics``) so the default
registry is never polluted, and fake consumer objects exposing the same
attribute surface as :class:`SignalConsumer`.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest
from prometheus_client import CollectorRegistry

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel.batcher import BatcherStats  # noqa: E402
from infino_otel.metrics import Metrics  # noqa: E402
from infino_otel.sink import SinkStats  # noqa: E402


@pytest.fixture
def metrics():
    """A fresh Metrics (and private registry) per test.

    Each ``Metrics`` creates a fixed set of instruments, so a fresh
    ``CollectorRegistry`` is required per instance (a registry holds only one
    parent instrument per name). Per-test isolation also keeps the poller's
    counter-delta bookkeeping independent across tests.
    """
    return Metrics(registry=CollectorRegistry())


class FakeConsumer:
    """Mimics the stats surface Metrics reads from a SignalConsumer."""

    def __init__(self):
        self.messages_received = 0
        self.messages_acked = 0
        self.decode_errors = 0
        self.append_timeouts = 0
        self.append_backoff_seconds = 0.0
        self.rows_received = 0
        self.bytes_received = 0
        self._pending = 0
        self._num_pending: int | None = None
        self._num_ack_pending: int | None = None
        self.batcher_stats = BatcherStats()
        self.sink_stats = SinkStats()

    @property
    def pending_messages(self) -> int:
        return self._pending

    @property
    def num_pending(self) -> int | None:
        return self._num_pending

    @property
    def num_ack_pending(self) -> int | None:
        return self._num_ack_pending


def _text(metrics: Metrics) -> str:
    return metrics.generate_latest().decode()


def _counter_value(text: str, name: str, labels: dict[str, str]) -> float:
    """Extract a counter/gauge value for the exact label set."""
    label_str = ",".join(f'{k}="{v}"' for k, v in sorted(labels.items()))
    prefix = f"{name}{{{label_str}}} "
    for line in text.splitlines():
        if line.startswith(prefix):
            return float(line[len(prefix):].split()[0])
    raise AssertionError(f"metric line not found: {prefix!r}")


def test_counter_delta_no_double_count(metrics):
    consumer = FakeConsumer()
    metrics.register_consumer("logs", consumer)

    # Simulate one flush + one append.
    consumer.batcher_stats.flushes_by_idle = 1
    consumer.sink_stats.rows_appended = 10
    consumer.sink_stats.batches_appended = 1
    consumer.sink_stats.bytes_appended = 1234
    consumer.messages_received = 5
    consumer.messages_acked = 5
    consumer.rows_received = 25
    consumer.bytes_received = 999

    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_flushes_total",
                          {"signal": "logs", "trigger": "idle"}) == 1
    assert _counter_value(text, "infino_otel_infino_rows_appended_total",
                          {"signal": "logs"}) == 10
    assert _counter_value(text, "infino_otel_infino_bytes_appended_total",
                          {"signal": "logs"}) == 1234
    assert _counter_value(text, "infino_otel_infino_appends_total",
                          {"signal": "logs"}) == 1
    assert _counter_value(text, "infino_otel_messages_received_total",
                          {"signal": "logs"}) == 5
    assert _counter_value(text, "infino_otel_messages_acked_total",
                          {"signal": "logs"}) == 5
    assert _counter_value(text, "infino_otel_rows_received_total",
                          {"signal": "logs"}) == 25
    assert _counter_value(text, "infino_otel_bytes_received_total",
                          {"signal": "logs"}) == 999

    # Sync again with no change: counters must not double-count.
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_flushes_total",
                          {"signal": "logs", "trigger": "idle"}) == 1
    assert _counter_value(text, "infino_otel_infino_rows_appended_total",
                          {"signal": "logs"}) == 10
    assert _counter_value(text, "infino_otel_rows_received_total",
                          {"signal": "logs"}) == 25

    # Advance by one: exactly +1.
    consumer.sink_stats.rows_appended = 15
    consumer.rows_received = 30
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_infino_rows_appended_total",
                          {"signal": "logs"}) == 15
    assert _counter_value(text, "infino_otel_rows_received_total",
                          {"signal": "logs"}) == 30


def test_gauge_set_behavior(metrics):
    consumer = FakeConsumer()
    metrics.register_consumer("traces", consumer)

    consumer._pending = 7
    metrics._sync_all()
    assert _counter_value(_text(metrics), "infino_otel_pending_messages",
                          {"signal": "traces"}) == 7

    # Gauges are set, not incremented.
    consumer._pending = 2
    metrics._sync_all()
    assert _counter_value(_text(metrics), "infino_otel_pending_messages",
                          {"signal": "traces"}) == 2


def test_record_batch_histograms(metrics):
    consumer = FakeConsumer()
    metrics.register_consumer("metrics", consumer)

    metrics.record_batch("metrics", rows=42, bytes_=2048)
    metrics.record_batch("metrics", rows=7, bytes_=512)
    metrics._sync_all()

    text = _text(metrics)
    # 42 falls in the (10, 50] bucket; 7 in (1, 10].
    assert _counter_value(text, "infino_otel_batch_rows_bucket",
                          {"signal": "metrics", "le": "50.0"}) == 2
    assert _counter_value(text, "infino_otel_batch_rows_bucket",
                          {"signal": "metrics", "le": "10.0"}) == 1
    assert _counter_value(text, "infino_otel_batch_rows_count",
                          {"signal": "metrics"}) == 2
    assert _counter_value(text, "infino_otel_batch_rows_sum",
                          {"signal": "metrics"}) == 49
    assert _counter_value(text, "infino_otel_batch_bytes_sum",
                          {"signal": "metrics"}) == 2560

    # Queue is drained: a second sync observes nothing new.
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_batch_rows_count",
                          {"signal": "metrics"}) == 2


def test_error_classification(metrics):
    consumer = FakeConsumer()
    metrics.register_consumer("logs", consumer)

    consumer.sink_stats.errors = 2
    consumer.sink_stats.last_error = "server returned 503"
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_infino_errors_total",
                          {"signal": "logs", "type": "503"}) == 2
    assert _counter_value(text, "infino_otel_infino_errors_total",
                          {"signal": "logs", "type": "other"}) == 0

    # A later conflict error lands in its own bucket (delta of 1).
    consumer.sink_stats.errors = 3
    consumer.sink_stats.last_error = "conflict: concurrent write"
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_infino_errors_total",
                          {"signal": "logs", "type": "conflict"}) == 1


def test_append_timeouts_counted_as_errors(metrics):
    """The watchdog's counter reaches errors_total{type="timeout"}.

    The consumer (not the sink) counts these: a hung append never returns, so
    the sink's error counter stays flat exactly when this is happening.
    """
    consumer = FakeConsumer()
    metrics.register_consumer("metrics", consumer)

    consumer.append_timeouts = 1
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_infino_errors_total",
                          {"signal": "metrics", "type": "timeout"}) == 1

    # Delta accounting: a sync with no new timeout must not re-increment.
    metrics._sync_all()
    assert _counter_value(_text(metrics), "infino_otel_infino_errors_total",
                          {"signal": "metrics", "type": "timeout"}) == 1

    consumer.append_timeouts = 3
    metrics._sync_all()
    assert _counter_value(_text(metrics), "infino_otel_infino_errors_total",
                          {"signal": "metrics", "type": "timeout"}) == 3


def test_retries_and_decode_errors(metrics):
    # Uses "logs" (disjoint from the other logs-signal tests, each of which
    # gets its own fresh Metrics via the fixture).
    consumer = FakeConsumer()
    metrics.register_consumer("logs", consumer)

    consumer.sink_stats.retries = 4
    consumer.decode_errors = 2
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_infino_retries_total",
                          {"signal": "logs"}) == 4
    assert _counter_value(text, "infino_otel_decode_errors_total",
                          {"signal": "logs"}) == 2


def test_append_duration_observed(metrics):
    consumer = FakeConsumer()
    metrics.register_consumer("logs", consumer)

    consumer.sink_stats.batches_appended = 1
    consumer.sink_stats.last_append_duration_s = 1.5
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_infino_append_duration_seconds_count",
                          {"signal": "logs"}) == 1
    # 1.5s falls in the (1.0, 2.5] bucket.
    assert _counter_value(text, "infino_otel_infino_append_duration_seconds_bucket",
                          {"signal": "logs", "le": "2.5"}) == 1

    # Regression: a further sync with no new append must not re-observe the
    # same duration (the histogram used to grow on every sync tick).
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_infino_append_duration_seconds_count",
                          {"signal": "logs"}) == 1

    # A new append with a fresh duration is observed once more.
    consumer.sink_stats.batches_appended = 2
    consumer.sink_stats.last_append_duration_s = 0.2
    metrics._sync_all()
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_infino_append_duration_seconds_count",
                          {"signal": "logs"}) == 2


def test_all_signals_present_in_output(metrics):
    # No consumers registered; instruments still exist for all signals.
    text = _text(metrics)
    for sig in ("logs", "metrics", "traces"):
        assert f'signal="{sig}"' in text


def test_message_age_observed(metrics):
    # Observed directly from the sink's append thread (no poller round-trip).
    metrics.record_message_age("logs", 1.5)
    text = _text(metrics)
    assert _counter_value(text, "infino_otel_message_age_seconds_count",
                          {"signal": "logs"}) == 1
    # 1.5s falls in the (1.0, 2.5] bucket.
    assert _counter_value(text, "infino_otel_message_age_seconds_bucket",
                          {"signal": "logs", "le": "2.5"}) == 1
    # Other signals are present but unobserved (metrics/traces rows carry no
    # observed-time field, so only logs populate the histogram).
    assert _counter_value(text, "infino_otel_message_age_seconds_count",
                          {"signal": "traces"}) == 0
    # No consumers registered; instruments still exist for all signals.
    text = _text(metrics)
    for sig in ("logs", "metrics", "traces"):
        assert f'signal="{sig}"' in text


def test_created_timestamps_are_integer_seconds(metrics):
    # prometheus_client renders *_created timestamps with float.__repr__,
    # which for epoch-second values (~1.7e9) produces scientific notation
    # with a long fractional tail. We re-render them as integer seconds.
    text = _text(metrics)
    created = [
        line for line in text.splitlines()
        if "_created{" in line and not line.startswith("#")
    ]
    assert created, "expected *_created sample lines in output"
    for line in created:
        value = line.rsplit(" ", 1)[1]
        # Integer seconds: no decimal point, no scientific notation.
        assert "." not in value and "e" not in value.lower(), (
            f"*_created value not an integer second: {line!r}"
        )
        assert 1_000_000_000 < int(value) < 4_000_000_000
