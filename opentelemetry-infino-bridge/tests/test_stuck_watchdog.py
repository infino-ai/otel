"""Unit tests for the consumer's wedged-xmit-chain watchdog + bounded backlog
refresh (NATS-free, so they run in the fast suite).

Covers the 2026-10-01 "xmit chain stuck" delayed-append fix:
  * the watchdog self-heals a wedged chain by force-flushing the batcher,
  * it latches so it logs once (not every 0.1 s poll tick) while still wedged,
  * it stays quiet in healthy states (idle / a batch appending / fresh progress),
  * the poll loop's ``consumer_info`` round-trip is bounded so a stuck server
    request can't starve the batcher idle-flush.
"""

from __future__ import annotations

import asyncio
import logging
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel import consumer as consumer_mod  # noqa: E402
from infino_otel.batcher import Trigger  # noqa: E402
from infino_otel.consumer import BACKLOG_INFO_TIMEOUT_S, SignalConsumer  # noqa: E402

LOG = "infino_otel.consumer"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _make_consumer() -> SignalConsumer:
    """Build a consumer without NATS or a real Infino sink.

    A dummy backend is stored but never driven: each test stubs the batcher's
    flush callback, so the xmit chain (and any event-loop task) is untouched.
    Row/byte triggers are set high so ``add()`` only accumulates.
    """
    return SignalConsumer(
        signal="logs",
        nc=object(),
        backend=SimpleNamespace(),
        batch_max_rows=10_000,
        batch_max_bytes=1 << 30,
    )


def _add_pending_rows(c: SignalConsumer, n: int = 5) -> None:
    rb = pa.record_batch({"v": pa.array([1] * n, type=pa.int64())})
    c._batcher.add(object(), rb)
    assert c._batcher.pending_rows == n


def _stub_flush(c: SignalConsumer) -> list:
    """Record flushes instead of dispatching them into the (absent) chain."""
    flushed = []
    c._batcher._on_flush = lambda b: flushed.append(b)
    return flushed


def _wedge(c: SignalConsumer) -> None:
    """Wedged state: nothing appending, un-acked data, stale progress."""
    c._xmit_inflight = None
    c._xmit_queued = None
    c._fatal = None
    c._xmit_last_progress = time.monotonic() - 3600.0


def _stuck_logs(caplog) -> list:
    return [r for r in caplog.records if "xmit chain stuck" in r.getMessage()]


# ---------------------------------------------------------------------------
# Watchdog decision + self-heal
# ---------------------------------------------------------------------------


class TestStuckWatchdog:
    def test_wedged_chain_is_force_flushed(self):
        c = _make_consumer()
        _add_pending_rows(c, 5)
        flushed = _stub_flush(c)
        _wedge(c)

        c._stuck_watchdog()

        # The pending rows were dispatched (idle-triggered) and the buffer
        # drained -- the wedged chain is re-armed with a batch.
        assert len(flushed) == 1
        assert flushed[0].row_count == 5
        assert flushed[0].trigger is Trigger.IDLE
        assert c._batcher.pending_rows == 0

    def test_wedged_no_rows_only_logs_once(self, caplog):
        # Un-acked messages but an empty batcher: nothing to flush. The
        # watchdog must latch (exactly one log across repeated ticks) and not
        # dispatch.
        c = _make_consumer()
        flushed = _stub_flush(c)
        _wedge(c)
        c._unacked = {1: 3, 2: 3}

        with caplog.at_level(logging.ERROR, logger=LOG):
            c._stuck_watchdog()
            assert c._stuck_warned is True
            c._stuck_watchdog()  # still wedged; must not re-log

        assert len(_stuck_logs(caplog)) == 1
        assert flushed == []

    def test_idle_is_quiet(self, caplog):
        c = _make_consumer()
        flushed = _stub_flush(c)
        # Nothing un-acked; even stale progress is idle, not wedged.
        c._xmit_last_progress = time.monotonic() - 3600.0

        with caplog.at_level(logging.ERROR, logger=LOG):
            c._stuck_watchdog()

        assert flushed == []
        assert c._stuck_warned is False
        assert _stuck_logs(caplog) == []

    def test_inflight_is_not_wedged(self):
        c = _make_consumer()
        _add_pending_rows(c, 5)
        flushed = _stub_flush(c)
        _wedge(c)
        c._xmit_inflight = object()  # a batch is appending; not stuck

        c._stuck_watchdog()

        assert flushed == []
        assert c._stuck_warned is False

    def test_fresh_progress_is_not_wedged(self):
        c = _make_consumer()
        _add_pending_rows(c, 5)
        flushed = _stub_flush(c)
        c._xmit_inflight = None
        c._xmit_queued = None
        c._xmit_last_progress = time.monotonic()  # within the 60 s threshold

        c._stuck_watchdog()

        assert flushed == []
        assert c._stuck_warned is False


# ---------------------------------------------------------------------------
# Bounded backlog refresh
# ---------------------------------------------------------------------------


class _StallingJsm:
    def __init__(self) -> None:
        self.calls = 0

    async def consumer_info(self, *a, **k):
        self.calls += 1
        # Stall far past the bound; must be abandoned, never awaited out.
        await asyncio.sleep(30)
        raise AssertionError("consumer_info should have been abandoned")


class _StallingNc:
    def __init__(self) -> None:
        self._jsm = _StallingJsm()

    def jsm(self, **opts):
        return self._jsm


class TestXmitChainWipBound:
    """The 1-deep FIFO must never be exceeded (the "xmit chain exceeded
    1-deep FIFO" crash). The poll loop's idle-flush is an independent dispatch
    source from the consume loop's add-triggered flushes, so it must only fire
    when the chain has room. (The consume loop's feed gate, moved before
    add(), keeps the batcher empty while the chain is full -- see consumer.py.)
    """

    def _make_idle(self, c) -> None:
        # Age the batcher's rows past the idle timeout so poll_idle() WOULD
        # flush them if not gated.
        c._batcher._last_add = time.monotonic() - (c._batcher._idle_timeout_s + 1.0)

    def test_poll_idle_gated_when_chain_full(self):
        # The overfill race: the batcher holds rows (added while the chain
        # filled) and the chain is full (in-flight + queued). The idle-flush
        # must NOT dispatch a third batch; it holds the rows for later.
        c = _make_consumer()
        _add_pending_rows(c, 5)
        self._make_idle(c)
        flushed = _stub_flush(c)
        c._xmit_inflight = object()  # a batch is appending
        c._xmit_queued = object()    # one already queued -> chain FULL

        c._idle_flush_gated()

        assert flushed == []                 # no third batch dispatched
        assert c._batcher.pending_rows == 5  # rows held for a later flush

    def test_poll_idle_flushes_when_chain_empty(self):
        c = _make_consumer()
        _add_pending_rows(c, 5)
        self._make_idle(c)
        flushed = _stub_flush(c)
        c._xmit_inflight = None
        c._xmit_queued = None  # chain empty -> room

        c._idle_flush_gated()

        assert len(flushed) == 1
        assert flushed[0].row_count == 5
        assert c._batcher.pending_rows == 0

    def test_poll_idle_flushes_with_only_inflight(self):
        # An in-flight batch but no queued one -> still room for one queued
        # batch, so the idle-flush is allowed (it fills the queue slot).
        c = _make_consumer()
        _add_pending_rows(c, 5)
        self._make_idle(c)
        flushed = _stub_flush(c)
        c._xmit_inflight = object()
        c._xmit_queued = None  # not full

        c._idle_flush_gated()

        assert len(flushed) == 1
        assert c._batcher.pending_rows == 0


class TestBacklogBound:
    async def test_update_backlog_is_bounded(self, monkeypatch):
        # Shorten the production bound so the test stays fast; the module
        # global is read at call time, so patching it here is effective.
        bound = 0.3
        monkeypatch.setattr(consumer_mod, "BACKLOG_INFO_TIMEOUT_S", bound)
        assert BACKLOG_INFO_TIMEOUT_S > bound  # production bound is larger

        c = _make_consumer()
        c._nc = _StallingNc()
        c._backlog_refresh_s = 0.0  # never throttle a refresh in this test

        t0 = time.monotonic()
        await c._update_backlog()
        elapsed = time.monotonic() - t0

        # The stalled round-trip is abandoned at the bound (plus scheduling
        # slack), not awaited for 30 s.
        assert bound <= elapsed < bound + 1.0
