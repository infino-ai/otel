"""Unit tests for seq-keyed un-acked tracking (NATS-free, fast suite).

Covers the 2026-10-02 redelivery leak: un-acked tracking was keyed by
``id(msg)``, so when the server redelivered an un-acked message the new msg
object got a fresh entry while the first delivery's entry lingered forever —
the ``pending`` gauge stuck at 1 (server said 0), and ``stop()`` emitted a
false "un-acked for redelivery" warning on every shutdown. Tracking is now
keyed by the JetStream stream sequence, which is stable across
redeliveries, so a redelivery overwrites its first delivery's entry.
"""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel.consumer import SignalConsumer  # noqa: E402


def _make_consumer() -> SignalConsumer:
    return SignalConsumer(
        signal="logs",
        nc=object(),
        backend=SimpleNamespace(),
        batch_max_rows=10_000,
        batch_max_bytes=1 << 30,
    )


def _js_msg(seq: int) -> SimpleNamespace:
    """Duck-typed JetStream Msg: stream sequence + a no-op ack()."""

    async def _ack() -> None:
        pass

    return SimpleNamespace(
        metadata=SimpleNamespace(sequence=SimpleNamespace(stream=seq)),
        ack=_ack,
    )


class TestRedeliveryTracking:
    def test_redelivery_counts_pending_once(self):
        c = _make_consumer()
        assert c._note_fetch(_js_msg(7)) == 7
        assert c._note_fetch(_js_msg(7)) == 7  # redelivery of the same seq
        assert c._pending_messages == 1

    def test_distinct_seqs_count_distinctly(self):
        c = _make_consumer()
        c._note_fetch(_js_msg(7))
        c._note_fetch(_js_msg(8))
        assert c._pending_messages == 2

    def test_redelivery_overwrites_unacked_entry(self):
        c = _make_consumer()
        seq = c._note_fetch(_js_msg(7))
        c._unacked[seq] = 13_000  # first delivery's rows
        # Redelivery while the first is still pending: same seq, overwrite.
        c._unacked[c._note_fetch(_js_msg(7))] = 13_000
        assert len(c._unacked) == 1
        assert sum(c._unacked.values()) == 13_000

    async def test_delivered_twice_acked_twice_counted_once(self):
        # Both deliveries append (at-least-once) and both ack, but the
        # pending gauge must end at zero (not negative) and the rows must
        # be counted exactly once in _acked_rows_total.
        c = _make_consumer()
        m1 = _js_msg(7)
        m2 = _js_msg(7)
        seq = c._note_fetch(m1)
        c._unacked[seq] = 13_000
        c._note_fetch(m2)
        await c._ack_messages([m1])
        await c._ack_messages([m2])
        assert c._pending_messages == 0
        assert c.messages_acked == 2
        assert c._acked_rows_total == 13_000
        assert c._unacked == {}

    async def test_drop_pending_on_immediate_ack_paths(self):
        # Decode-error / empty-row messages ack inline: their seq must be
        # un-counted, including when the inline ack is the redelivery's.
        c = _make_consumer()
        seq = c._note_fetch(_js_msg(9))
        c._drop_pending(seq)
        c._drop_pending(seq)  # idempotent
        assert c._pending_messages == 0
