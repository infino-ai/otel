"""Tests for the append watchdog (``INFINO_TIMEOUT`` / ``append_timeout_s``).

The Infino SDK exposes no request timeout, so an append whose connection goes
silent never raises — it would block the signal's single-thread append
executor forever with nothing logged. The consumer therefore caps each append
*wait* with ``asyncio.wait_for`` (see the consumer module docstring, "Append
watchdog") and treats expiry exactly like a failed append. Contract under
test:

* the messages are **not** acked (JetStream redelivers them);
* the xmit chain advances instead of wedging;
* the operator sees one WARNING line, no traceback;
* the append executor stays serial: the abandoned append keeps running in its
  thread, so the next batch queues behind it (one writer per table holds);
* a disabled watchdog (``append_timeout_s=None``) lets a slow append finish.

No NATS and no Infino here: a fake sink blocks on a ``threading.Event`` to
stand in for a hung connection, and the consumer's own InProcessBackend
supplies the same single-thread append executor the daemon uses.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import threading
import time
from pathlib import Path

import pyarrow as pa
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel.batcher import Batch, Trigger  # noqa: E402
from infino_otel.consumer import SignalConsumer  # noqa: E402

# One-row batches: the watchdog is about append *waiting*, not row content,
# and the fake sink ignores the schema.
_SCHEMA = pa.schema([pa.field("a", pa.int64())])


class EventLog:
    """Thread-safe ordering log, so tests can assert append start order."""

    def __init__(self) -> None:
        self._entries: list[str] = []
        self._lock = threading.Lock()

    def record(self, event: str) -> None:
        with self._lock:
            self._entries.append(event)

    @property
    def entries(self) -> list[str]:
        with self._lock:
            return list(self._entries)


class FakeMsg:
    """Duck-typed NATS message: an async ack() that records into the log."""

    def __init__(self, log: EventLog, seq: int) -> None:
        self._log = log
        self.seq = seq
        self.acked = False

    async def ack(self) -> None:
        self.acked = True
        self._log.record(f"ack{self.seq}")


class HangingSink:
    """Sink stand-in for a hung Infino connection.

    Appends listed in ``hang_on`` block on ``release`` instead of returning —
    they never raise, which is the whole problem the watchdog exists for.
    Every append records ``startN`` / ``endN`` so serialization is observable.
    Tests must release the sink (finally/teardown) or its executor thread
    stays parked until the 30 s guard fires.
    """

    def __init__(self, log: EventLog, hang_on: frozenset[int] = frozenset()) -> None:
        self._log = log
        self._hang_on = hang_on
        self.release = threading.Event()
        self.n_appends = 0

    def append(self, table) -> None:
        self.n_appends += 1
        n = self.n_appends
        self._log.record(f"start{n}")
        if n in self._hang_on:
            assert self.release.wait(timeout=30), "sink never released"
        self._log.record(f"end{n}")


def _make_consumer(sink, *, append_timeout_s: float | None = 1.0) -> SignalConsumer:
    """Consumer with no NATS (never started) and no batcher pressure.

    The batch limits and idle/poll timeouts are set so nothing flushes or
    polls on its own: only the explicit ``_dispatch_flush`` calls drive it.
    """
    return SignalConsumer(
        signal="logs",
        nc=object(),
        sink=sink,
        batch_max_rows=10_000,
        batch_max_bytes=32 * 1024 * 1024,
        ack_chunk_rows=100,
        batch_idle_timeout_s=60.0,
        poll_interval_s=60.0,
        append_timeout_s=append_timeout_s,
    )


def _batch(log: EventLog, n_msgs: int, start_seq: int) -> Batch:
    msgs = [FakeMsg(log, start_seq + i) for i in range(n_msgs)]
    return Batch(
        batches=[
            pa.RecordBatch.from_pydict({"a": [1]}, schema=_SCHEMA) for _ in msgs
        ],
        messages=msgs,
        trigger=Trigger.ROWS,
        rows_by_message=[1] * n_msgs,
    )


async def _wait_until(pred, timeout: float = 10.0, interval: float = 0.01) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError("condition not met within timeout")


async def _wait_chain_empty(consumer: SignalConsumer, timeout: float = 10.0) -> None:
    """The chain must drain even though the append never completed."""
    await _wait_until(
        lambda: consumer._xmit_inflight is None and consumer._xmit_queued is None,
        timeout,
    )


@pytest.fixture
def sinks():
    """Release every hanging sink at teardown so no thread stays parked."""
    created: list[HangingSink] = []
    yield created
    for s in created:
        s.release.set()


def _sink(log: EventLog, sinks: list[HangingSink], **kw) -> HangingSink:
    s = HangingSink(log, **kw)
    sinks.append(s)
    return s


async def test_append_timeout_not_acked_and_warns_without_traceback(sinks, caplog):
    """Watchdog expiry = failed append: no ack, one warning, chain survives."""
    log = EventLog()
    sink = _sink(log, sinks, hang_on=frozenset({1}))
    c = _make_consumer(sink, append_timeout_s=0.05)
    b = _batch(log, 3, 1)

    with caplog.at_level(logging.INFO, logger="infino_otel.consumer"):
        c._dispatch_flush(b)
        await _wait_until(lambda: c.append_timeouts == 1)
        await _wait_chain_empty(c)
    sink.release.set()

    assert all(not m.acked for m in b.messages), "timed-out rows must not be acked"
    assert c.messages_acked == 0

    warnings = [r for r in caplog.records if "timed out" in r.getMessage()]
    assert len(warnings) == 1
    assert warnings[0].levelno == logging.WARNING
    # The whole point of warning-not-error: no backtrace in the log.
    assert warnings[0].exc_info is None
    assert "Traceback" not in caplog.text
    # Detail the operator needs: which signal, the bound, what stays un-acked.
    msg = warnings[0].getMessage()
    assert "logs" in msg and "0.05s" in msg and "3 msgs" in msg


async def test_executor_survives_a_timeout_and_acks_the_next_batch(sinks):
    """The abandoned append must not poison the executor."""
    log = EventLog()
    sink = _sink(log, sinks, hang_on=frozenset({1}))
    c = _make_consumer(sink, append_timeout_s=0.05)
    c._dispatch_flush(_batch(log, 1, 1))
    await _wait_until(lambda: c.append_timeouts == 1)
    sink.release.set()

    b2 = _batch(log, 2, 2)
    c._dispatch_flush(b2)
    await _wait_until(lambda: c.messages_acked == 2)
    assert c.append_timeouts == 1
    assert all(m.acked for m in b2.messages)


async def test_timed_out_append_still_serializes_the_next_one(sinks):
    """Invariant 3 survives a timeout: the next append queues behind it.

    ``wait_for`` cancels our *wait*, not the worker thread, so the hung append
    keeps the single-thread executor busy. Batch 2's append must not start
    until batch 1's finishes — then it must land and ack normally.
    """
    log = EventLog()
    sink = _sink(log, sinks, hang_on=frozenset({1}))
    # The watchdog bounds the wait *including* queue time behind a hung
    # append, so this timeout must be generous enough for batch 2 to fit
    # after batch 1 is released (0.3 s vs a ~0.06 s observed queue wait).
    c = _make_consumer(sink, append_timeout_s=0.3)

    b1 = _batch(log, 1, 1)
    b2 = _batch(log, 1, 2)
    c._dispatch_flush(b1)
    c._dispatch_flush(b2)

    await _wait_until(lambda: c.append_timeouts == 1)
    # The chain advanced (b2 promoted out of the queue into in-flight), but
    # b2's append cannot start: it is queued behind b1 on the serial executor.
    await _wait_until(lambda: c._xmit_queued is None and c._xmit_inflight is not None)
    await asyncio.sleep(0.05)  # settle: give a racing start2 the chance to log
    assert log.entries == ["start1"], f"append overlapped a hung append: {log.entries}"
    assert all(not m.acked for m in b1.messages)

    sink.release.set()
    await _wait_until(lambda: c.messages_acked == 1)
    # Strict serialization, and b2's ack lands only after its commit.
    assert log.entries == ["start1", "end1", "start2", "end2", "ack2"]
    assert all(m.acked for m in b2.messages)
    assert c.append_timeouts == 1


async def test_disabled_watchdog_lets_a_slow_append_finish(sinks):
    """``append_timeout_s=None`` (INFINO_TIMEOUT<=0): no watchdog at all."""
    log = EventLog()
    sink = _sink(log, sinks, hang_on=frozenset({1}))
    c = _make_consumer(sink, append_timeout_s=None)
    b = _batch(log, 2, 1)

    c._dispatch_flush(b)
    await _wait_until(lambda: "start1" in log.entries)
    # Nothing has timed out or been acked yet: the append is simply slow.
    assert c.append_timeouts == 0
    assert all(not m.acked for m in b.messages)

    sink.release.set()
    await _wait_until(lambda: c.messages_acked == 2)
    assert c.append_timeouts == 0
    await _wait_chain_empty(c)
