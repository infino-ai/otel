"""Tests for the failed-append backoff (``INFINO_FAILURE_BACKOFF`` /
``append_failure_backoff_s``).

Without it, a failed append (left un-acked) is followed immediately by the
next flushed batch's append: against a fast-failing Infino that is a
perpetual retry loop at the flush rate. Contract under test:

* after a failed append the signal holds — the xmit chain keeps its
  in-flight slot, so the queued batch is not appended and the feed/fetch
  gates stay closed — for 1 s, 2 s, 4 s, ... (±20% jitter) up to the cap;
* the first successful append resets the schedule;
* failed messages are never acked (the ack contract is unchanged);
* a watchdog timeout counts as a failure too;
* stop() is not delayed by a backoff in progress;
* ``None`` disables it (the pre-backoff behaviour).

Uses the append-timeout harness (no NATS, no Infino; the consumer's own
InProcessBackend). The backoff time base is shrunk so tests stay fast.
"""

from __future__ import annotations

import asyncio
import logging
import time

import pytest

from infino_otel import consumer as consumer_mod
from infino_otel.consumer import SignalConsumer
from tests.test_append_timeout import (
    EventLog,
    HangingSink,
    _batch,
    _wait_chain_empty,
    _wait_until,
    sinks,  # noqa: F401  (fixture)
)

BASE = 0.05  # test time scale for the 1 s first step


@pytest.fixture(autouse=True)
def _fast_backoff(monkeypatch):
    monkeypatch.setattr(consumer_mod, "_FAILURE_BACKOFF_BASE_S", BASE)


class FlakySink:
    """Fails the appends numbered in ``fail_on`` (1-based), else succeeds."""

    def __init__(self, log: EventLog, fail_on=frozenset()):
        self._log = log
        self._fail_on = fail_on
        self.n_appends = 0
        self.started: list[float] = []

    def append(self, table) -> None:
        self.n_appends += 1
        n = self.n_appends
        self.started.append(time.monotonic())
        self._log.record(f"start{n}")
        if n in self._fail_on:
            raise RuntimeError(f"append {n}: server returned 500: cloud down")
        self._log.record(f"end{n}")


def _consumer(sink, *, backoff_s=60.0, append_timeout_s=None) -> SignalConsumer:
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
        append_failure_backoff_s=backoff_s,
    )


def test_delay_schedule_doubles_with_jitter_and_caps():
    c = _consumer(FlakySink(EventLog()), backoff_s=8 * BASE)
    assert c._failure_delay() is None  # no failures yet
    for n, step in [(1, 1), (2, 2), (3, 4), (4, 8)]:
        c._append_failures = n
        for _ in range(50):
            d = c._failure_delay()
            assert 0.8 * step * BASE <= d <= min(1.2 * step * BASE, 8 * BASE)
    for n in (40, 1025, 10**6):  # a days-long outage: no OverflowError
        c._append_failures = n
        assert 0.8 * 8 * BASE <= c._failure_delay() <= 8 * BASE


def test_disabled_backoff_never_holds():
    c = _consumer(FlakySink(EventLog()), backoff_s=None)
    c._append_failures = 5
    assert c._failure_delay() is None


async def test_failed_append_holds_the_signal_then_retries_next_batch(caplog):
    log = EventLog()
    sink = FlakySink(log, fail_on=frozenset({1}))
    c = _consumer(sink)
    b1, b2 = _batch(log, 1, 1), _batch(log, 1, 2)
    caplog.set_level(logging.WARNING, logger="infino_otel.consumer")

    c._dispatch_flush(b1)
    c._dispatch_flush(b2)
    await _wait_until(lambda: sink.n_appends == 1)
    await asyncio.sleep(BASE * 0.5)  # inside the first (≥ 0.8 × BASE) hold
    assert sink.n_appends == 1, "next append went out with no backoff"
    assert c._xmit_queued is b2 and c._xmit_full(), "gates must stay closed"

    await _wait_until(lambda: c.messages_acked == 1)
    gap = sink.started[1] - sink.started[0]
    assert gap >= 0.8 * BASE, f"retried after {gap:.3f}s"
    assert not b1.messages[0].acked and b2.messages[0].acked
    assert c._append_failures == 0  # success resets the schedule
    assert c.append_backoffs == 1 and c.append_backoff_seconds >= 0.8 * BASE
    held = [r for r in caplog.records if "holding the signal" in r.getMessage()]
    assert len(held) == 1 and held[0].exc_info is None


async def test_consecutive_failures_back_off_exponentially():
    log = EventLog()
    sink = FlakySink(log, fail_on=frozenset({1, 2, 3}))
    c = _consumer(sink)
    batches = [_batch(log, 1, i) for i in range(1, 5)]

    async def feed():
        for b in batches:
            await _wait_until(lambda: not c._xmit_full())
            c._dispatch_flush(b)

    await feed()
    await _wait_until(lambda: c.messages_acked == 1, timeout=10)
    gaps = [b - a for a, b in zip(sink.started, sink.started[1:])]
    # Holds of ~1, 2, 4 steps (±20%) between attempts.
    for gap, step in zip(gaps, (1, 2, 4)):
        assert gap >= 0.8 * step * BASE, gaps
    assert gaps[2] > gaps[0], gaps
    assert [b.messages[0].acked for b in batches] == [False, False, False, True]
    assert c._append_failures == 0


async def test_watchdog_timeout_also_backs_off(sinks):  # noqa: F811
    log = EventLog()
    sink = HangingSink(log, hang_on=frozenset({1}))
    sinks.append(sink)
    c = _consumer(sink, append_timeout_s=0.05)
    c._dispatch_flush(_batch(log, 1, 1))
    await _wait_until(lambda: c.append_timeouts == 1)
    assert c._append_failures == 1
    sink.release.set()  # the abandoned append returns; then the backoff
    await _wait_until(lambda: c.append_backoffs == 1)
    await _wait_chain_empty(c)


async def test_stop_is_not_delayed_by_a_backoff():
    log = EventLog()
    sink = FlakySink(log, fail_on=frozenset({1}))
    c = _consumer(sink, backoff_s=60.0)
    c._append_failures = 10  # next hold would be the full 60 s cap
    c._dispatch_flush(_batch(log, 1, 1))
    await _wait_until(lambda: c.append_backoffs == 1)
    t0 = time.monotonic()
    c._stopped.set()
    await _wait_chain_empty(c, timeout=5)
    assert time.monotonic() - t0 < 2


async def test_disabled_backoff_appends_next_batch_immediately():
    log = EventLog()
    sink = FlakySink(log, fail_on=frozenset({1}))
    c = _consumer(sink, backoff_s=None)
    c._dispatch_flush(_batch(log, 1, 1))
    c._dispatch_flush(_batch(log, 1, 2))
    await _wait_until(lambda: c.messages_acked == 1)
    assert c.append_backoffs == 0
