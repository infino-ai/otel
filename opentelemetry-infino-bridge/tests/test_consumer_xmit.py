"""Unit tests for the consumer's serial xmit chain (double buffer).

The double-buffer design (see the consumer module docstring, "Processing
model"): flushed batches flow through a strictly serial chain — at most one
batch in-flight (appending) plus a 1-deep FIFO slot for the next. These
tests drive the consumer's real internal methods (``_dispatch_flush``,
``_wait_xmit_slot``, ``_drain_xmit``, ``stop``) without NATS: a fake sink
with a commit log stands in for Infino, and a ``threading.Event`` gates the
(synchronous) append to pin the chain in "1 in-flight + 1 queued".

Covered:
(a) cross-batch commit ordering,
(b) the feed gate blocks at 1 in-flight + 1 queued (WIP bound),
(c) ack-after-commit per sub-batch,
(d) mid-batch append failure → no ack + the chain survives,
(e) stop() drains a queued batch,
(f) ack failure on a dead connection during shutdown → one line + abort.

Plus one integration test (real NATS) that the *actual consume loop* honours
the WIP bound end to end.
"""

from __future__ import annotations

import asyncio
import logging
import os
import shutil
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel import decode, transform  # noqa: E402
from infino_otel.batcher import Batch, Trigger  # noqa: E402
from infino_otel.consumer import SignalConsumer  # noqa: E402

# Integration-test plumbing (real NATS server); skipped when unavailable.
from test_consumer import (  # noqa: E402
    NATS_SERVER,
    EXTERNAL_NATS_URL,
    _build_fixture,
    _count_rows,
    _make_sink,
    _wait_until,
    nats_stream,
)
import infino  # noqa: E402

NATS_AVAILABLE = NATS_SERVER is not None or EXTERNAL_NATS_URL is not None


# ---------------------------------------------------------------------------
# Fakes
# ---------------------------------------------------------------------------


class EventLog:
    """Thread-ordered log of commit/ack events.

    ``append`` runs on the backend's append executor thread while acks run on
    the event loop, so appends are serialized through a lock; the resulting
    list is the true interleaving order of commits and acks.
    """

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


class FakeSink:
    """Synchronous stand-in for InfinoSink (the backend runs it in a thread).

    ``gate``: set of 1-based append call numbers that must wait for
    ``gate_event`` first — pins an append in-flight so the test can observe
    the chain's WIP bound. ``fail_on``: set of append call numbers that raise.
    """

    def __init__(
        self,
        log: EventLog,
        gate: frozenset[int] = frozenset(),
        fail_on: frozenset[int] = frozenset(),
        gate_event: threading.Event | None = None,
    ) -> None:
        self._log = log
        self._gate = gate
        self._fail_on = fail_on
        self._gate_event = gate_event
        self.n_appends = 0

    def append(self, table) -> None:
        self.n_appends += 1
        if self.n_appends in self._gate:
            assert self._gate_event is not None
            if not self._gate_event.wait(timeout=30):
                raise RuntimeError("append gate never opened")
        if self.n_appends in self._fail_on:
            raise RuntimeError(f"simulated append failure #{self.n_appends}")
        self._log.record(f"c{self.n_appends}")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _log_record_batch() -> "object":
    """One-row RecordBatch for the logs signal (via the real decode+transform)."""
    return transform.transform("logs", decode.decode("logs", _build_fixture("logs")))


def _batch_with_log(log: EventLog, n_msgs: int, start_seq: int) -> tuple[Batch, list[FakeMsg]]:
    msgs = [FakeMsg(log, start_seq + i) for i in range(n_msgs)]
    b = Batch(
        batches=[_log_record_batch() for _ in msgs],
        messages=msgs,
        trigger=Trigger.ROWS,
        rows_by_message=[1] * n_msgs,
    )
    return b, msgs


def _make_consumer(sink: FakeSink, **overrides) -> SignalConsumer:
    """A consumer with no NATS (never started): big batch limits so only the
    explicit flushes under test fire, and a slow poll so poll_idle never
    interferes."""
    params = dict(
        batch_max_rows=10_000,
        batch_max_bytes=32 * 1024 * 1024,
        ack_chunk_rows=100,
        batch_idle_timeout_s=60.0,
        poll_interval_s=60.0,
    )
    params.update(overrides)
    return SignalConsumer(signal="logs", nc=object(), sink=sink, **params)


async def _wait_chain_empty(consumer: SignalConsumer, timeout: float = 10.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if consumer._xmit_inflight is None and consumer._xmit_queued is None:
            return
        await asyncio.sleep(0.01)
    raise AssertionError("xmit chain did not drain in time")


async def _wait_until(pred, timeout: float = 10.0, interval: float = 0.01) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError("condition not met within timeout")


# ---------------------------------------------------------------------------
# (a) Cross-batch commit ordering
# ---------------------------------------------------------------------------


async def test_commit_ordering_across_batches():
    log = EventLog()
    # Gate append #3 = b2's first sub-batch: b1 completes fast, b2 is
    # promoted to in-flight and pinned there, giving a stable state in
    # which b3 is dispatched and must queue behind b2.
    release = threading.Event()
    sink = FakeSink(log, gate=frozenset({3}), gate_event=release)
    c = _make_consumer(sink, ack_chunk_rows=2)  # 3-row batch → 2 sub-batches

    b1, _ = _batch_with_log(log, 3, 1)  # msgs 1..3, appends #1..#2
    b2, _ = _batch_with_log(log, 3, 4)  # msgs 4..6, appends #3..#4
    b3, _ = _batch_with_log(log, 3, 7)  # msgs 7..9, appends #5..#6
    # Dispatch in lockstep with the chain (the feed gate does this in the
    # real consume loop). b2 is queued deterministically: b1's task has
    # not run yet (no await since create_task).
    c._dispatch_flush(b1)
    c._dispatch_flush(b2)
    assert c._xmit_queued is b2
    # b1 (ungated) completes; b2 is promoted to in-flight and pinned.
    await _wait_until(
        lambda: c._xmit_inflight is not None and c._xmit_queued is None
    )
    c._dispatch_flush(b3)  # must queue behind the pinned b2
    assert c._xmit_queued is b3
    release.set()
    await _wait_chain_empty(c)

    # Serial chain: batches commit in dispatch order, each batch's
    # sub-batches in order (commit, then its acks, before the next commit).
    assert log.entries == [
        "c1", "ack1", "ack2", "c2", "ack3",
        "c3", "ack4", "ack5", "c4", "ack6",
        "c5", "ack7", "ack8", "c6", "ack9",
    ]


# ---------------------------------------------------------------------------
# (b) Feed gate blocks at 1 in-flight + 1 queued (the WIP bound)
# ---------------------------------------------------------------------------


async def test_feed_gate_blocks_at_one_queued_one_inflight():
    log = EventLog()
    release = threading.Event()
    sink = FakeSink(log, gate=frozenset({1}), gate_event=release)
    c = _make_consumer(sink)  # ack_chunk_rows=100 → one append per batch

    b1, _ = _batch_with_log(log, 1, 1)
    b2, _ = _batch_with_log(log, 1, 2)
    b3, _ = _batch_with_log(log, 1, 3)

    c._dispatch_flush(b1)  # in-flight (its append is gated → pinned)
    assert c._xmit_inflight is not None
    c._dispatch_flush(b2)  # fills the 1-deep FIFO slot → chain full
    assert c._xmit_queued is b2

    # The feed gate (what the consume loop calls after each batcher.add)
    # must block while the chain is full...
    with pytest.raises(asyncio.TimeoutError):
        await asyncio.wait_for(c._wait_xmit_slot(), timeout=0.2)
    # ...and the 1-deep FIFO is a hard invariant: a 3rd concurrent dispatch
    # is a bug and must trip the assert, not silently queue a 3rd batch.
    with pytest.raises(AssertionError):
        c._dispatch_flush(b3)

    # Release the pinned append: B1 completes, B2 starts, chain drains.
    release.set()
    await _wait_chain_empty(c)
    assert log.entries == ["c1", "ack1", "c2", "ack2"]

    # With the chain drained the slot is open again: no blocking.
    await asyncio.wait_for(c._wait_xmit_slot(), timeout=0.2)


# ---------------------------------------------------------------------------
# (c) Ack-after-commit per sub-batch
# ---------------------------------------------------------------------------


async def test_ack_after_commit_per_subbatch():
    log = EventLog()
    sink = FakeSink(log)
    c = _make_consumer(sink, ack_chunk_rows=2)  # 6 rows → 3 sub-batches of 2

    b, msgs = _batch_with_log(log, 6, 1)
    c._dispatch_flush(b)
    await _wait_chain_empty(c)

    # Each sub-batch's acks land only after that sub-batch's commit, and
    # sub-batches run strictly one after another — never interleaved.
    assert log.entries == [
        "c1", "ack1", "ack2",
        "c2", "ack3", "ack4",
        "c3", "ack5", "ack6",
    ]
    assert all(m.acked for m in msgs)


# ---------------------------------------------------------------------------
# (d) Mid-batch append failure: no ack for the rest, chain survives
# ---------------------------------------------------------------------------


async def test_mid_batch_append_failure_no_ack_chain_survives():
    log = EventLog()
    # Append #1 = B1 sub-batch 1 (ok); #2 = B1 sub-batch 2 (fails);
    # #3..#5 = B2's sub-batches (must still run).
    sink = FakeSink(log, fail_on=frozenset({2}))
    c = _make_consumer(sink, ack_chunk_rows=2)

    b1, m1 = _batch_with_log(log, 6, 1)  # sub-batches: (1,2) (3,4) (5,6)
    b2, m2 = _batch_with_log(log, 6, 7)
    c._dispatch_flush(b1)
    c._dispatch_flush(b2)
    await _wait_chain_empty(c)

    # B1: sub-batch 1 committed+acked; sub-batch 2's failure stopped the
    # batch mid-way — its messages (3..6) stay un-acked (redeliverable).
    # B2 then ran to completion: the chain survived the failure.
    assert log.entries == [
        "c1", "ack1", "ack2",
        "c3", "ack7", "ack8",
        "c4", "ack9", "ack10",
        "c5", "ack11", "ack12",
    ]
    assert [m.seq for m in m1 if m.acked] == [1, 2]
    assert not any(m.acked for m in m1[2:])
    assert all(m.acked for m in m2)


# ---------------------------------------------------------------------------
# (e) stop() drains an in-flight + queued batch (and the shutdown flush)
# ---------------------------------------------------------------------------


async def test_stop_drains_queued_batch():
    log = EventLog()
    release = threading.Event()
    sink = FakeSink(log, gate=frozenset({1}), gate_event=release)
    c = _make_consumer(sink)  # one append per batch

    b1, _ = _batch_with_log(log, 1, 1)
    b2, _ = _batch_with_log(log, 1, 2)
    c._dispatch_flush(b1)  # in-flight, gated
    c._dispatch_flush(b2)  # queued
    assert c._xmit_queued is b2
    # Rows still sitting in the batcher: a 3rd batch, flushed by stop().
    c._batcher.add(FakeMsg(log, 3), _log_record_batch())
    assert c._batcher.pending_rows == 1

    # Open the gate after a beat so stop() must actually wait on the chain.
    async def _release() -> None:
        await asyncio.sleep(0.2)
        release.set()

    releaser = asyncio.create_task(_release())
    await asyncio.wait_for(c.stop(), timeout=10.0)
    await releaser

    # stop() returned only after all three batches were durably committed,
    # in chain order: in-flight B1, queued B2, shutdown-flush B3.
    assert log.entries == ["c1", "ack1", "c2", "ack2", "c3", "ack3"]
    assert c._xmit_inflight is None
    assert c._xmit_queued is None


# ---------------------------------------------------------------------------
# (f) Ack failure on a dead connection during shutdown: one line + abort
# ---------------------------------------------------------------------------


class _DeadLinkMsg(FakeMsg):
    """A message whose ack() always raises (NATS connection already gone)."""

    def __init__(self, log: EventLog, seq: int) -> None:
        super().__init__(log, seq)
        self.ack_attempts = 0

    async def ack(self) -> None:
        self.ack_attempts += 1
        raise ConnectionResetError("Connection lost")


async def test_ack_failure_during_shutdown_aborts_quietly(caplog):
    # Stack restart: NATS stops first, so the final drain's acks hit a dead
    # connection. The contract stays at-least-once (nothing counted acked,
    # the rest of the chunk is not even tried), and the operator sees one
    # INFO line — not one ERROR backtrace per remaining message.
    log = EventLog()
    sink = FakeSink(log)
    c = _make_consumer(sink)
    c._stopped.set()
    msgs = [_DeadLinkMsg(log, 10 + i) for i in range(3)]
    with caplog.at_level(logging.INFO, logger="infino_otel.consumer"):
        await c._ack_messages(msgs)  # must not raise
    assert [m.ack_attempts for m in msgs] == [1, 0, 0]  # aborted after first
    assert c.messages_acked == 0  # nothing counted; all stay un-acked
    recs = [
        r for r in caplog.records if "ack failed during shutdown" in r.getMessage()
    ]
    assert len(recs) == 1
    assert recs[0].levelno == logging.INFO
    assert recs[0].exc_info is None


# ---------------------------------------------------------------------------
# Integration: the real consume loop honours the WIP bound end to end
# ---------------------------------------------------------------------------


@pytest.mark.skipif(
    not NATS_AVAILABLE,
    reason="nats-server binary not found on PATH and NATS_SERVER_URL not set",
)
async def test_wip_cap_under_real_consume_loop(nats_stream):
    # Burst of 30 single-row messages (30 rows); batch_max_rows=10 → three
    # batches. The first append is gated, so the chain pins at 1 in-flight +
    # 1 queued. The consume loop must stop feeding the moment the chain is
    # full: exactly 20 of the 30 messages may reach the batcher while
    # gated — a 3rd batch may never be dispatched.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_wip")
    nc = nats_stream

    release = threading.Event()
    state = {"gated": False}
    orig_append = sink.append

    def _gated_append(rows):
        if not state["gated"]:
            state["gated"] = True
            release.wait(timeout=30)
        orig_append(rows)

    sink.append = _gated_append
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_max_rows=10,
        batch_max_bytes=32 * 1024 * 1024,
        ack_chunk_rows=100,  # one sub-batch (one append) per batch
        batch_idle_timeout_s=60.0,
        poll_interval_s=0.05,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("logs")
        for _ in range(30):
            await js.publish("otel_logs", payload)

        # The chain pins full (in-flight + queued) and the feed gate holds:
        # no 3rd batch may be dispatched while gated. `messages_received`
        # reaches 20 or 21 -- the 21st message of the burst is fetched and
        # counted as received, but the per-message feed gate holds its add()
        # before it can fill a 3rd batch. The WIP bound is "2 batches in the
        # chain + empty batcher", not "exactly 20 received" (the consume loop
        # counts the fetched 21st message before gating it).
        await _wait_until(
            lambda: (
                consumer._xmit_inflight is not None
                and consumer._xmit_queued is not None
                and consumer.messages_received >= 20
            ),
            timeout=10.0,
        )
        assert 20 <= consumer.messages_received <= 21
        assert consumer._batcher.pending_rows == 0

        # Release: everything drains, acked exactly once, losslessly.
        release.set()
        await _wait_until(lambda: consumer.messages_acked == 30, timeout=30.0)
        assert consumer.messages_received == 30
        assert consumer.pending_messages == 0
        assert _count_rows(db, "it_logs_wip") == 30
    finally:
        await consumer.stop()
