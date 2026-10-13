"""Tests for batcher.py: row/byte/idle triggers, stats, and flush semantics.

The Batcher is synchronous and pure (no NATS, no Infino), so these tests
drive it directly with a recording ``on_flush`` callback.

The batcher accumulates one RecordBatch per message and measures bytes
exactly (``RecordBatch.nbytes``), so the tests build real (tiny) Arrow
batches and derive byte budgets from the measured ``nbytes`` instead of a
heuristic estimate.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path

import pyarrow as pa

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel.batcher import Batcher, Batch, Trigger  # noqa: E402


# A minimal two-column schema standing in for a signal schema.
_SCHEMA = pa.schema([
    pa.field("body", pa.large_utf8(), nullable=False),
    pa.field("n", pa.int64(), nullable=False),
])


class _Recorder:
    """Records every batch handed to on_flush."""

    def __init__(self):
        self.batches: list[Batch] = []

    def __call__(self, batch: Batch) -> None:
        self.batches.append(batch)

    @property
    def total_rows(self) -> int:
        return sum(b.row_count for b in self.batches)


def _rb(*rows: tuple[int, int]) -> pa.RecordBatch:
    """Build a RecordBatch for ``(index, body_size)`` row specs.

    Zero row specs yield a valid zero-row batch (the "this message produced
    no rows" case the batcher must ignore).
    """
    return pa.RecordBatch.from_arrays(
        [
            pa.array(
                [f"row-{i}-" + "x" * body_size for i, body_size in rows],
                type=pa.large_utf8(),
            ),
            pa.array([i for i, _ in rows], type=pa.int64()),
        ],
        schema=_SCHEMA,
    )


def _make_batcher(recorder: _Recorder, **kwargs) -> Batcher:
    kwargs.setdefault("max_rows", 100)
    kwargs.setdefault("max_bytes", 10_000_000)
    kwargs.setdefault("idle_timeout_s", 10.0)  # large: idle won't fire in tests
    return Batcher(on_flush=recorder, **kwargs)


# ---------------------------------------------------------------------------
# Row trigger
# ---------------------------------------------------------------------------


class TestRowTrigger:
    def test_flushes_at_max_rows(self):
        rec = _Recorder()
        b = _make_batcher(rec, max_rows=5)
        for i in range(4):
            b.add(f"msg-{i}", _rb((i, 10)))
        assert rec.batches == []  # 4 < 5, no flush
        b.add("msg-4", _rb((4, 10)))
        assert len(rec.batches) == 1
        assert rec.batches[0].trigger is Trigger.ROWS
        assert rec.batches[0].row_count == 5
        assert rec.batches[0].messages == [f"msg-{i}" for i in range(5)]

    def test_flushes_immediately_at_exact_max_rows(self):
        rec = _Recorder()
        b = _make_batcher(rec, max_rows=1)
        b.add("m0", _rb((0, 10)))
        assert len(rec.batches) == 1
        assert rec.batches[0].row_count == 1

    def test_multiple_row_flushes(self):
        rec = _Recorder()
        b = _make_batcher(rec, max_rows=2)
        for i in range(5):
            b.add(f"msg-{i}", _rb((i, 10)))
        # 5 rows at max 2 → two row-triggered flushes of 2; the 5th row stays
        # buffered until an idle/shutdown flush.
        assert [x.row_count for x in rec.batches] == [2, 2]
        assert all(x.trigger is Trigger.ROWS for x in rec.batches)
        assert b.pending_rows == 1
        b.flush_if_nonempty()
        assert [x.row_count for x in rec.batches] == [2, 2, 1]

    def test_multi_row_message_counts_all_rows(self):
        rec = _Recorder()
        b = _make_batcher(rec, max_rows=3)
        # One message producing 3 rows triggers on its own.
        b.add("big-msg", _rb((0, 10), (1, 10), (2, 10)))
        assert len(rec.batches) == 1
        assert rec.batches[0].row_count == 3
        assert rec.batches[0].messages == ["big-msg"]


# ---------------------------------------------------------------------------
# Byte trigger (exact Arrow bytes)
# ---------------------------------------------------------------------------


class TestByteTrigger:
    def test_flushes_at_max_bytes(self):
        rec = _Recorder()
        n0 = _rb((0, 100)).nbytes  # exact Arrow size of one such row
        # Budget fits one row but not two: flushes on the 2nd add.
        b = _make_batcher(rec, max_rows=1000, max_bytes=2 * n0 - 1)
        b.add("m0", _rb((0, 100)))
        assert rec.batches == []
        b.add("m1", _rb((1, 100)))
        assert len(rec.batches) == 1
        assert rec.batches[0].trigger is Trigger.BYTES
        assert rec.batches[0].row_count == 2

    def test_single_huge_row_flushes_alone(self):
        rec = _Recorder()
        b = _make_batcher(rec, max_rows=1000, max_bytes=1)
        b.add("big", _rb((0, 1000)))
        assert len(rec.batches) == 1
        assert rec.batches[0].trigger is Trigger.BYTES
        assert rec.batches[0].row_count == 1

    def test_rows_trigger_wins_when_both_fire(self):
        rec = _Recorder()
        n0 = _rb((0, 100)).nbytes
        # Budget below two rows so the byte trigger would also fire; the row
        # trigger (checked first) must win on the 2nd row.
        b = _make_batcher(rec, max_rows=2, max_bytes=2 * n0 - 1)
        b.add("m0", _rb((0, 100)))
        b.add("m1", _rb((1, 100)))
        assert len(rec.batches) == 1
        assert rec.batches[0].trigger is Trigger.ROWS


# ---------------------------------------------------------------------------
# Idle trigger
# ---------------------------------------------------------------------------


class TestIdleTrigger:
    def test_poll_idle_flushes_after_timeout(self):
        rec = _Recorder()
        b = _make_batcher(rec, idle_timeout_s=0.05)
        b.add("m0", _rb((0, 10)))
        assert rec.batches == []
        time.sleep(0.06)
        b.poll_idle()
        assert len(rec.batches) == 1
        assert rec.batches[0].trigger is Trigger.IDLE
        assert rec.batches[0].row_count == 1

    def test_poll_idle_no_flush_before_timeout(self):
        rec = _Recorder()
        b = _make_batcher(rec, idle_timeout_s=5.0)
        b.add("m0", _rb((0, 10)))
        b.poll_idle()
        assert rec.batches == []

    def test_poll_idle_no_flush_when_empty(self):
        rec = _Recorder()
        b = _make_batcher(rec, idle_timeout_s=0.01)
        time.sleep(0.02)
        b.poll_idle()
        assert rec.batches == []

    def test_add_resets_idle_clock(self):
        rec = _Recorder()
        b = _make_batcher(rec, idle_timeout_s=0.1)
        b.add("m0", _rb((0, 10)))
        time.sleep(0.06)
        b.add("m1", _rb((1, 10)))  # resets the clock
        time.sleep(0.06)
        b.poll_idle()  # only 0.06s since last add → no flush
        assert rec.batches == []
        time.sleep(0.05)
        b.poll_idle()  # now > 0.1s since last add
        assert len(rec.batches) == 1
        assert rec.batches[0].row_count == 2


# ---------------------------------------------------------------------------
# Empty / no-row messages
# ---------------------------------------------------------------------------


class TestEmptyMessages:
    def test_empty_rows_are_ignored(self):
        rec = _Recorder()
        b = _make_batcher(rec)
        b.add("m0", _rb())  # zero-row batch
        assert b.pending_rows == 0
        assert rec.batches == []
        # Even a flush_if_nonempty does nothing.
        b.flush_if_nonempty()
        assert rec.batches == []

    def test_pending_rows_tracks_buffer(self):
        rec = _Recorder()
        b = _make_batcher(rec, max_rows=10)
        assert b.pending_rows == 0
        b.add("m0", _rb((0, 10), (1, 10)))
        assert b.pending_rows == 2
        b.add("m1", _rb((2, 10)))
        assert b.pending_rows == 3
        b.flush_if_nonempty()
        assert b.pending_rows == 0


# ---------------------------------------------------------------------------
# flush_if_nonempty (shutdown path)
# ---------------------------------------------------------------------------


class TestFlushIfNonempty:
    def test_flushes_pending_as_idle(self):
        rec = _Recorder()
        b = _make_batcher(rec)
        b.add("m0", _rb((0, 10)))
        b.add("m1", _rb((1, 10)))
        b.flush_if_nonempty()
        assert len(rec.batches) == 1
        assert rec.batches[0].trigger is Trigger.IDLE
        assert rec.batches[0].row_count == 2
        assert rec.batches[0].messages == ["m0", "m1"]

    def test_noop_when_empty(self):
        rec = _Recorder()
        b = _make_batcher(rec)
        b.flush_if_nonempty()
        assert rec.batches == []


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------


class TestStats:
    def test_stats_by_trigger(self):
        rec = _Recorder()
        b = _make_batcher(rec, max_rows=2, max_bytes=10**9, idle_timeout_s=0.02)
        # Two row-triggered flushes (2 rows each).
        for i in range(4):
            b.add(f"m-{i}", _rb((i, 10)))
        # One idle-triggered flush (1 row).
        b.add("m-idle", _rb((99, 10)))
        time.sleep(0.03)
        b.poll_idle()

        s = b.stats
        assert s.flushes_by_rows == 2
        assert s.flushes_by_idle == 1
        assert s.flushes_by_bytes == 0
        assert s.total_rows_flushed == 5

    def test_total_bytes_flushed_is_positive(self):
        rec = _Recorder()
        b = _make_batcher(rec)
        b.add("m0", _rb((0, 500)))
        b.flush_if_nonempty()
        assert b.stats.total_bytes_flushed > 500

    def test_stats_reset_between_flushes(self):
        rec = _Recorder()
        b = _make_batcher(rec, max_rows=1)
        b.add("m0", _rb((0, 10)))
        b.add("m1", _rb((1, 10)))
        assert b.stats.total_rows_flushed == 2
        assert len(rec.batches) == 2
