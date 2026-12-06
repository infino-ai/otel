"""Prometheus metrics for the daemon.

Creates per-signal Prometheus instruments (all carrying a ``signal`` label)
and a :class:`Metrics` object that periodically copies the runtime stats
objects (from the consumer, batcher, and sink) into the instruments.

The poller pattern is used instead of instrumenting at every call site
because the stats objects are plain Python attributes updated from multiple
threads (the sink append runs in a worker thread). A periodic snapshot is
simple, cheap, and avoids cross-thread instrumentation complexity.

Metrics exposed (see DESIGN.md "Metrics endpoint"):

- ``infino_otel_flushes_total{signal, trigger}`` — counter, trigger ∈ {rows, bytes, idle}
- ``infino_otel_batch_rows{signal}`` — histogram, rows per flushed batch
- ``infino_otel_batch_bytes{signal}`` — histogram, exact Arrow bytes per flushed batch
- ``infino_otel_infino_append_duration_seconds{signal}`` — histogram
- ``infino_otel_message_age_seconds{signal}`` — histogram, end-to-end age (collector ingest to durable append; logs only — the metrics/traces schemas carry no observed-time field)
- ``infino_otel_infino_rows_appended_total{signal}`` — counter
- ``infino_otel_infino_bytes_appended_total{signal}`` — counter
- ``infino_otel_infino_appends_total{signal}`` — counter
- ``infino_otel_infino_retries_total{signal}`` — counter
- ``infino_otel_infino_errors_total{signal, type}`` — counter, type ∈ {503, 413, conflict, timeout, other}
- ``infino_otel_append_backoff_seconds_total{signal}`` — counter, seconds the signal held after failed appends (``INFINO_FAILURE_BACKOFF``); rising = Infino appends are failing and the bridge is backing off
- ``infino_otel_messages_received_total{signal}`` — counter
- ``infino_otel_messages_acked_total{signal}`` — counter
- ``infino_otel_rows_received_total{signal}`` — counter
- ``infino_otel_bytes_received_total{signal}`` — counter
- ``infino_otel_pending_messages{signal}`` — gauge
- ``infino_otel_nats_backlog{signal}`` — gauge, messages still in the stream awaiting delivery to this consumer (upstream backlog; the daemon can only see it by asking the server)
- ``infino_otel_nats_ack_pending{signal}`` — gauge, fetched but not yet acked (in-flight window; bounded by ``FETCH_BATCH_SIZE``)
- ``infino_otel_decode_errors_total{signal}`` — counter
"""

from __future__ import annotations

import asyncio
import logging
import re

from prometheus_client import (
    Counter,
    Gauge,
    Histogram,
    CollectorRegistry,
    generate_latest,
    CONTENT_TYPE_LATEST,
)

logger = logging.getLogger(__name__)

# Sentinel default for the ``registry`` parameter. A module-level
# ``CollectorRegistry`` instance (rather than ``None``) so the
# ``registry or CollectorRegistry()`` idiom below is both type-safe and
# behaves correctly: a passed-in registry is always truthy, and the default
# is replaced with a fresh registry per instance.
_DEFAULT_REGISTRY = CollectorRegistry()

SIGNALS = ("logs", "metrics", "traces")
TRIGGERS = ("rows", "bytes", "idle")
ERROR_TYPES = ("503", "413", "conflict", "timeout", "other")

# Histogram buckets.
BATCH_ROWS_BUCKETS = (1, 10, 50, 100, 500, 1_000, 5_000, 10_000, 50_000)
BATCH_BYTES_BUCKETS = (
    1_024, 10_240, 102_400, 1_024_000, 10_240_000,
    102_400_000, 314_572_800,
)
APPEND_DURATION_BUCKETS = (
    0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
)
# End-to-end message age spans sub-second (healthy) to the better part of an
# hour when a backlog drains (redelivered old messages), so the tail is long.
# The tail is deliberately fine-grained from 600 s to 3600 s: a watchdog
# timeout abandons the messages to JetStream redelivery after ACK_WAIT_S
# (600 s), so real ages cluster just past 600 s — a single 600→1800 bucket
# would make any quantile interpolation over it (p90/p99 on the dashboard)
# read ~1200 s for a true ~650 s age. Keep bands ≤ 300 s wide there.
MESSAGE_AGE_BUCKETS = (
    0.1, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0,
    600.0, 900.0, 1200.0, 1500.0, 1800.0, 2400.0, 3000.0, 3600.0,
)

# Matches a ``*_created`` sample line and captures its numeric value.
# prometheus_client renders the creation timestamp with ``float.__repr__``,
# which for epoch-second values (~1.7e9) switches to scientific notation with
# a long fractional tail (e.g. ``1.790043978265541e+09``). The fractional part
# is float-precision noise — these are timestamps, so we re-render them as
# integer seconds (``1790043978``) in the exposition text.
_CREATED_VALUE_RE = re.compile(
    r"^(infino_otel_[a-z0-9_]+_created\{[^}]*\} )([0-9]+(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?)",
    re.MULTILINE,
)


class Metrics:
    """Holds all Prometheus instruments and a background poller task.

    One instance per daemon, shared across all three signal consumers.
    """

    def __init__(self, registry: CollectorRegistry = _DEFAULT_REGISTRY) -> None:
        # ``registry or ...``: a CollectorRegistry is always truthy, so a
        # caller-supplied registry is used as-is; the shared default is
        # replaced with a fresh registry so each Metrics owns its instruments.
        self._registry = registry or CollectorRegistry()
        self._consumers: dict[str, object] = {}

        # One parent instrument per metric *name*; a registry may hold only a
        # single parent per name, so every label combination is a child of the
        # same parent via ``.labels(...)``.

        # Flush-trigger counters.
        _flushes = Counter(
            "infino_otel_flushes_total",
            "Batch flushes by trigger",
            ["signal", "trigger"],
            registry=self._registry,
        )
        self._flushes = {
            sig: {trig: _flushes.labels(signal=sig, trigger=trig) for trig in TRIGGERS}
            for sig in SIGNALS
        }

        # Batch-size histograms.
        _batch_rows = Histogram(
            "infino_otel_batch_rows",
            "Rows per flushed batch",
            ["signal"],
            buckets=BATCH_ROWS_BUCKETS,
            registry=self._registry,
        )
        self._batch_rows = {sig: _batch_rows.labels(signal=sig) for sig in SIGNALS}
        _batch_bytes = Histogram(
            "infino_otel_batch_bytes",
            "Arrow bytes per flushed batch",
            ["signal"],
            buckets=BATCH_BYTES_BUCKETS,
            registry=self._registry,
        )
        self._batch_bytes = {sig: _batch_bytes.labels(signal=sig) for sig in SIGNALS}

        # End-to-end message age (see sink._note_message_age): observed
        # directly from the sink's append thread — prometheus_client
        # instruments are thread-safe, so no poller round-trip is needed.
        _message_age = Histogram(
            "infino_otel_message_age_seconds",
            "End-to-end message age: collector ingest (observed_timestamp) "
            "to durable Infino append; logs only",
            ["signal"],
            buckets=MESSAGE_AGE_BUCKETS,
            registry=self._registry,
        )
        self._message_age = {sig: _message_age.labels(signal=sig) for sig in SIGNALS}

        # Infino append latency + volume.
        _append_duration = Histogram(
            "infino_otel_infino_append_duration_seconds",
            "Infino append duration",
            ["signal"],
            buckets=APPEND_DURATION_BUCKETS,
            registry=self._registry,
        )
        self._append_duration = {
            sig: _append_duration.labels(signal=sig) for sig in SIGNALS
        }
        _rows_appended = Counter(
            "infino_otel_infino_rows_appended_total",
            "Rows appended to Infino",
            ["signal"],
            registry=self._registry,
        )
        self._rows_appended = {
            sig: _rows_appended.labels(signal=sig) for sig in SIGNALS
        }
        _bytes_appended = Counter(
            "infino_otel_infino_bytes_appended_total",
            "Bytes appended to Infino",
            ["signal"],
            registry=self._registry,
        )
        self._bytes_appended = {
            sig: _bytes_appended.labels(signal=sig) for sig in SIGNALS
        }
        _appends = Counter(
            "infino_otel_infino_appends_total",
            "Successful Infino append calls",
            ["signal"],
            registry=self._registry,
        )
        self._appends = {sig: _appends.labels(signal=sig) for sig in SIGNALS}
        _retries = Counter(
            "infino_otel_infino_retries_total",
            "Transient 503 retries",
            ["signal"],
            registry=self._registry,
        )
        self._retries = {sig: _retries.labels(signal=sig) for sig in SIGNALS}
        _backoff = Counter(
            "infino_otel_append_backoff_seconds_total",
            "Seconds the signal held (no fetch, no append) after failed appends",
            ["signal"],
            registry=self._registry,
        )
        self._append_backoff = {sig: _backoff.labels(signal=sig) for sig in SIGNALS}
        _errors = Counter(
            "infino_otel_infino_errors_total",
            "Infino append errors by type",
            ["signal", "type"],
            registry=self._registry,
        )
        self._errors = {
            sig: {etype: _errors.labels(signal=sig, type=etype) for etype in ERROR_TYPES}
            for sig in SIGNALS
        }

        # Ingest / queue depth.
        _messages_received = Counter(
            "infino_otel_messages_received_total",
            "NATS messages received",
            ["signal"],
            registry=self._registry,
        )
        self._messages_received = {
            sig: _messages_received.labels(signal=sig) for sig in SIGNALS
        }
        _messages_acked = Counter(
            "infino_otel_messages_acked_total",
            "NATS messages acked",
            ["signal"],
            registry=self._registry,
        )
        self._messages_acked = {
            sig: _messages_acked.labels(signal=sig) for sig in SIGNALS
        }
        _rows_received = Counter(
            "infino_otel_rows_received_total",
            "Rows decoded off the wire (NATS → daemon)",
            ["signal"],
            registry=self._registry,
        )
        self._rows_received = {
            sig: _rows_received.labels(signal=sig) for sig in SIGNALS
        }
        _bytes_received = Counter(
            "infino_otel_bytes_received_total",
            "Exact Arrow bytes decoded off the wire (NATS → daemon)",
            ["signal"],
            registry=self._registry,
        )
        self._bytes_received = {
            sig: _bytes_received.labels(signal=sig) for sig in SIGNALS
        }
        _pending_messages = Gauge(
            "infino_otel_pending_messages",
            "Un-acked messages in flight",
            ["signal"],
            registry=self._registry,
        )
        self._pending_messages = {
            sig: _pending_messages.labels(signal=sig) for sig in SIGNALS
        }
        _decode_errors = Counter(
            "infino_otel_decode_errors_total",
            "Decode errors (bad proto / unknown signal)",
            ["signal"],
            registry=self._registry,
        )
        self._decode_errors = {
            sig: _decode_errors.labels(signal=sig) for sig in SIGNALS
        }
        # Server-side backlog gauges (refreshed from consumer_info by the
        # consumer's poll loop). With pull consumption the daemon only sees
        # what it fetches, so the upstream backlog is only visible here.
        _nats_backlog = Gauge(
            "infino_otel_nats_backlog",
            "Messages still in the stream awaiting delivery to this consumer",
            ["signal"],
            registry=self._registry,
        )
        self._nats_backlog = {
            sig: _nats_backlog.labels(signal=sig) for sig in SIGNALS
        }
        _nats_ack_pending = Gauge(
            "infino_otel_nats_ack_pending",
            "Messages fetched but not yet acked (in-flight window)",
            ["signal"],
            registry=self._registry,
        )
        self._nats_ack_pending = {
            sig: _nats_ack_pending.labels(signal=sig) for sig in SIGNALS
        }
        _consecutive_failures = Gauge(
            "infino_otel_sink_consecutive_append_failures",
            "Consecutive failed Infino appends (sustained-failure signal)",
            ["signal"],
            registry=self._registry,
        )
        self._consecutive_failures = {
            sig: _consecutive_failures.labels(signal=sig) for sig in SIGNALS
        }

        # Per-signal "last seen" values, used to compute deltas for counters.
        self._last: dict[str, dict[str, float]] = {
            sig: {
                "flushes_by_rows": 0, "flushes_by_bytes": 0, "flushes_by_idle": 0,
                "rows_appended": 0, "bytes_appended": 0, "batches_appended": 0,
                "retries": 0, "errors": 0,
                "messages_received": 0, "messages_acked": 0, "decode_errors": 0,
                "append_timeouts": 0, "append_backoff_seconds": 0.0,
                "rows_received": 0, "bytes_received": 0,
            }
            for sig in SIGNALS
        }

        # Per-batch (rows, bytes) records, queued by record_batch() and
        # drained into the histograms on the next sync.
        self._pending_batch_records: dict[str, list[tuple[int, int]]] = {
            sig: [] for sig in SIGNALS
        }

        self._task: asyncio.Task | None = None
        self._stopped = asyncio.Event()

    # ------------------------------------------------------------------
    # Registration
    # ------------------------------------------------------------------

    def register_consumer(self, signal: str, consumer) -> None:
        """Register a signal consumer so the poller can read its stats."""
        self._consumers[signal] = consumer

    def record_batch(self, signal: str, rows: int, bytes_: int) -> None:
        """Queue a per-batch (rows, bytes) record for the size histograms.

        Called by the consumer at each batch flush so the histogram captures
        per-batch values (the batcher only keeps cumulative totals).
        """
        self._pending_batch_records[signal].append((rows, bytes_))

    def record_message_age(self, signal: str, age_s: float) -> None:
        """Observe one appended batch's end-to-end message age.

        Called from the sink's append executor thread; prometheus_client
        instruments are thread-safe, so this observes directly rather than
        queuing for the poller.
        """
        self._message_age[signal].observe(age_s)

    # ------------------------------------------------------------------
    # Polling
    # ------------------------------------------------------------------

    async def start(self, interval_s: float = 1.0) -> None:
        """Start the background poller task."""
        self._stopped.clear()
        self._task = asyncio.create_task(
            self._poll_loop(interval_s), name="metrics-poller"
        )

    async def stop(self) -> None:
        """Stop the poller and do a final sync."""
        self._stopped.set()
        if self._task is not None:
            try:
                await asyncio.wait_for(self._task, timeout=5.0)
            except asyncio.TimeoutError:
                self._task.cancel()
        self._sync_all()

    async def _poll_loop(self, interval_s: float) -> None:
        while not self._stopped.is_set():
            try:
                await asyncio.wait_for(self._stopped.wait(), timeout=interval_s)
            except asyncio.TimeoutError:
                pass
            if self._stopped.is_set():
                break
            self._sync_all()

    def _sync_all(self) -> None:
        for sig, consumer in self._consumers.items():
            self._sync_signal(sig, consumer)

    def _sync_signal(self, sig: str, consumer) -> None:
        last = self._last[sig]
        bs = consumer.batcher_stats
        ss = consumer.sink_stats

        # Flush-trigger counters (delta).
        self._flushes[sig]["rows"].inc(bs.flushes_by_rows - last["flushes_by_rows"])
        self._flushes[sig]["bytes"].inc(bs.flushes_by_bytes - last["flushes_by_bytes"])
        self._flushes[sig]["idle"].inc(bs.flushes_by_idle - last["flushes_by_idle"])
        last["flushes_by_rows"] = bs.flushes_by_rows
        last["flushes_by_bytes"] = bs.flushes_by_bytes
        last["flushes_by_idle"] = bs.flushes_by_idle

        # Batch-size histograms: drain the per-batch queue.
        for rows, byts in self._pending_batch_records[sig]:
            self._batch_rows[sig].observe(rows)
            self._batch_bytes[sig].observe(byts)
        self._pending_batch_records[sig].clear()

        # Infino append volume (delta).
        self._rows_appended[sig].inc(ss.rows_appended - last["rows_appended"])
        self._bytes_appended[sig].inc(ss.bytes_appended - last["bytes_appended"])
        self._appends[sig].inc(ss.batches_appended - last["batches_appended"])
        self._retries[sig].inc(ss.retries - last["retries"])
        # The sink tracks a single error counter; classify by last_error.
        err_delta = ss.errors - last["errors"]
        if err_delta > 0:
            self._errors[sig][self._classify_error(ss.last_error)].inc(err_delta)
        # Append watchdog firings are counted by the consumer, not the sink:
        # a hung append never returns, so the sink's own error counter stays
        # flat exactly when this error is happening.
        timeout_delta = consumer.append_timeouts - last["append_timeouts"]
        if timeout_delta > 0:
            self._errors[sig]["timeout"].inc(timeout_delta)
        # Append latency: observe the sink's most recent duration once per
        # newly completed append. The sink retains only the last duration, so
        # a sync that spans several appends observes the newest of them;
        # re-observing on every sync tick (the old behavior) inflated the
        # histogram with duplicates of the same value.
        if ss.batches_appended > last["batches_appended"] and ss.last_append_duration_s > 0:
            self._append_duration[sig].observe(ss.last_append_duration_s)
        last["rows_appended"] = ss.rows_appended
        last["bytes_appended"] = ss.bytes_appended
        last["batches_appended"] = ss.batches_appended
        last["retries"] = ss.retries
        last["errors"] = ss.errors

        # Ingest / queue depth.
        self._messages_received[sig].inc(
            consumer.messages_received - last["messages_received"]
        )
        self._messages_acked[sig].inc(consumer.messages_acked - last["messages_acked"])
        self._decode_errors[sig].inc(consumer.decode_errors - last["decode_errors"])
        self._rows_received[sig].inc(consumer.rows_received - last["rows_received"])
        self._bytes_received[sig].inc(consumer.bytes_received - last["bytes_received"])
        last["messages_received"] = consumer.messages_received
        last["messages_acked"] = consumer.messages_acked
        last["decode_errors"] = consumer.decode_errors
        last["append_timeouts"] = consumer.append_timeouts
        self._append_backoff[sig].inc(
            consumer.append_backoff_seconds - last["append_backoff_seconds"]
        )
        last["append_backoff_seconds"] = consumer.append_backoff_seconds
        last["rows_received"] = consumer.rows_received
        last["bytes_received"] = consumer.bytes_received

        # Gauges (set, not delta). The backlog gauges are None until the
        # consumer's first consumer_info() refresh succeeds; skip them then
        # (a Gauge never set simply does not appear in the exposition).
        self._pending_messages[sig].set(consumer.pending_messages)
        if consumer.num_pending is not None:
            self._nats_backlog[sig].set(consumer.num_pending)
        if consumer.num_ack_pending is not None:
            self._nats_ack_pending[sig].set(consumer.num_ack_pending)
        self._consecutive_failures[sig].set(ss.consecutive_append_failures)

    @staticmethod
    def _classify_error(last_error: str | None) -> str:
        """Map the sink's last_error string to an error-type label."""
        if not last_error:
            return "other"
        low = last_error.lower()
        if "503" in low:
            return "503"
        if "413" in low or "too large" in low:
            return "413"
        if "conflict" in low:
            return "conflict"
        return "other"

    # ------------------------------------------------------------------
    # HTTP exposition
    # ------------------------------------------------------------------

    def generate_latest(self) -> bytes:
        """Render the current metrics in Prometheus text format.

        The ``*_created`` timestamp series are re-rendered as integer seconds
        (see ``_CREATED_VALUE_RE``) instead of the scientific-notation floats
        that ``prometheus_client``'s default text format produces.
        """
        text = generate_latest(self._registry).decode("utf-8")
        text = _CREATED_VALUE_RE.sub(
            lambda m: m.group(1) + str(int(float(m.group(2)))), text
        )
        return text.encode("utf-8")

    @property
    def content_type(self) -> str:
        return CONTENT_TYPE_LATEST
