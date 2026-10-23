"""Tests for sink.py: Infino table management and batched, retried Arrow appends.

Happy-path tests run against a real ``memory://`` Infino connection. Retry,
413-split, and conflict paths are tested by monkeypatching ``Table.append``
with a fake that simulates the relevant error, since those HTTP-level errors
only occur on Infino Cloud.
"""

from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import Any

import infino
import pyarrow as pa
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel.sink import InfinoSink, SinkStats  # noqa: E402
from infino_otel.schemas import SCHEMAS  # noqa: E402


def _make_db() -> infino.Connection:
    return infino.connect("memory://")


def _make_sink(db, signal: str = "logs", **kwargs) -> InfinoSink:
    schema, index_spec = SCHEMAS[signal]
    return InfinoSink(
        db,
        f"test_{signal}",
        schema,
        index_spec,
        **kwargs,
    )


def _log_row(i: int = 0) -> dict[str, Any]:
    """A minimal valid row for the logs schema."""
    return {
        "timestamp": 1_700_000_000_000_000_000 + i,
        "observed_timestamp": None,
        "severity_number": None,
        "severity_text": None,
        "body": f"log line {i}",
        "trace_id": None,
        "span_id": None,
        "event_name": None,
        "attributes": None,
        "resource": None,
        "scope": None,
    }


def _table(rows: list[dict], signal: str = "logs") -> pa.Table:
    """Rows as an Arrow Table typed to the signal's schema."""
    return pa.Table.from_pylist(rows, schema=SCHEMAS[signal][0])


# ---------------------------------------------------------------------------
# Table bootstrap
# ---------------------------------------------------------------------------


class TestEnsureTable:
    def test_creates_table_when_missing(self):
        db = _make_db()
        sink = _make_sink(db)
        table = sink.ensure_table()
        assert table is not None
        assert "test_logs" in db.list_tables()

    def test_opens_table_when_exists(self):
        db = _make_db()
        sink = _make_sink(db)
        # Create via first sink.
        sink.ensure_table()
        # A second sink for the same table should open, not recreate.
        sink2 = _make_sink(db)
        table2 = sink2.ensure_table()
        assert table2 is not None
        # Only one table should exist.
        assert db.list_tables().count("test_logs") == 1

    def test_idempotent(self):
        db = _make_db()
        sink = _make_sink(db)
        t1 = sink.ensure_table()
        t2 = sink.ensure_table()
        assert t1 is t2  # cached handle


# ---------------------------------------------------------------------------
# Append happy path
# ---------------------------------------------------------------------------


class TestAppend:
    def test_append_rows(self):
        db = _make_db()
        sink = _make_sink(db)
        rows = [_log_row(i) for i in range(5)]
        sink.append(_table(rows))
        result = db.query_sql("SELECT count(*) as c FROM test_logs")
        assert result.column("c")[0].as_py() == 5

    def test_append_empty(self):
        db = _make_db()
        sink = _make_sink(db)
        sink.append(_table([]))  # no-op, should not raise
        assert "test_logs" not in db.list_tables()  # table not created

    def test_stats_updated(self):
        db = _make_db()
        sink = _make_sink(db)
        rows = [_log_row(i) for i in range(3)]
        sink.append(_table(rows))
        assert sink.stats.rows_appended == 3
        assert sink.stats.batches_appended >= 1
        assert sink.stats.errors == 0
        assert sink.stats.retries == 0
        assert sink.stats.bytes_appended > 0

    def test_append_multiple_signals(self):
        """One sink per signal, each to its own table."""
        db = _make_db()
        logs_sink = _make_sink(db, "logs")
        traces_sink = _make_sink(db, "traces")

        logs_sink.append(_table([_log_row(0)], "logs"))
        # Minimal trace row.
        trace_row = {
            "timestamp": 1, "end_timestamp": 2, "name": "op", "kind": None,
            "trace_id": None, "span_id": None, "parent_span_id": None,
            "status_code": None, "status_message": None, "body": "op",
            "attributes": None, "events": None, "links": None,
            "resource": None, "scope": None,
        }
        traces_sink.append(_table([trace_row], "traces"))

        assert db.query_sql("SELECT count(*) as c FROM test_logs").column("c")[0].as_py() == 1
        assert db.query_sql("SELECT count(*) as c FROM test_traces").column("c")[0].as_py() == 1


# ---------------------------------------------------------------------------
# Batch splitting
# ---------------------------------------------------------------------------


class TestMessageAge:
    """The end-to-end age hook: durable-append time − observed_timestamp.

    Logs only — the metrics/traces schemas carry no observed-time field.
    """

    def _sink_with_hook(self, signal: str = "logs") -> tuple[Any, list[float]]:
        ages: list[float] = []
        db = _make_db()
        sink = _make_sink(db, signal=signal, message_age_hook=ages.append)
        return sink, ages

    def test_hook_called_with_expected_age(self):
        now_ns = time.time_ns()
        past = now_ns - 30_000_000_000  # 30s ago
        sink, ages = self._sink_with_hook()
        rows = [_log_row(0), _log_row(1)]
        rows[0]["observed_timestamp"] = past - 1_000_000_000  # 31s ago: oldest
        rows[1]["observed_timestamp"] = past
        sink.append(_table(rows))
        assert len(ages) == 1
        # The oldest row drives the value; tolerate execution jitter.
        assert 29.0 <= ages[0] <= 35.0

    def test_hook_skipped_when_column_all_null(self):
        # _log_row leaves observed_timestamp unset.
        sink, ages = self._sink_with_hook()
        sink.append(_table([_log_row(i) for i in range(3)]))
        assert ages == []

    def test_hook_skipped_when_no_observed_time_column(self):
        # The metrics/traces schemas carry no observed-time field.
        sink, ages = self._sink_with_hook(signal="metrics")
        batch = pa.Table.from_pydict(
            {"x": [1, 2]},
            schema=pa.schema([("x", pa.int64())]),
        )
        sink._note_message_age(batch)
        assert ages == []

    def test_negative_age_clamped_to_zero(self):
        # A collector host with a clock ahead of ours yields a negative age;
        # clamp rather than emit nonsense percentiles.
        now_ns = time.time_ns()
        sink, ages = self._sink_with_hook()
        rows = [_log_row(0)]
        rows[0]["observed_timestamp"] = now_ns + 3_600_000_000_000  # 1h ahead
        sink.append(_table(rows))
        assert ages == [0.0]

    def test_no_hook_is_fine(self):
        db = _make_db()
        sink = _make_sink(db)  # no hook wired
        sink.append(_table([_log_row(0)]))
        assert (
            db.query_sql("SELECT count(*) as c FROM test_logs").column("c")[0].as_py()
            == 1
        )


# ---------------------------------------------------------------------------
# Batch splitting
# ---------------------------------------------------------------------------


class TestBatchSplitting:
    def test_split_by_row_count(self):
        db = _make_db()
        sink = _make_sink(db, max_batch_rows=3)
        # 7 rows, max 3 per batch → 3 batches (3+3+1).
        table = _table([_log_row(i) for i in range(7)])
        batches = sink._split_batches(table)
        assert [b.num_rows for b in batches] == [3, 3, 1]

    def test_split_by_byte_size(self):
        db = _make_db()
        # Tiny byte budget forces splitting.
        sink = _make_sink(db, max_batch_bytes=50, max_batch_rows=1000)
        table = _table([_log_row(i) for i in range(4)])
        batches = sink._split_batches(table)
        assert len(batches) > 1

    def test_single_huge_row_is_own_batch(self):
        db = _make_db()
        sink = _make_sink(db, max_batch_bytes=10, max_batch_rows=1000)
        big = _log_row(0)
        big["body"] = "x" * 1000  # exceeds the 10-byte budget
        table = _table([big, _log_row(1)])
        batches = sink._split_batches(table)
        # The big row is alone; the small row is in the next batch.
        assert len(batches) == 2
        assert batches[0].num_rows == 1
        assert batches[0].column("body")[0].as_py() == "x" * 1000


# ---------------------------------------------------------------------------
# Retry / 413 / conflict (monkeypatched Table.append)
# ---------------------------------------------------------------------------


class _FakeTable:
    """Stand-in for infino.Table whose append() we control."""

    def __init__(self, behavior):
        self._behavior = behavior  # callable(table) -> None or raises
        self.appended: list[pa.Table] = []

    def append(self, table: pa.Table) -> None:
        self.appended.append(table)
        self._behavior(table)


def _sink_with_fake_table(behavior, **kwargs) -> tuple[InfinoSink, _FakeTable]:
    db = _make_db()
    sink = _make_sink(db, **kwargs)
    fake = _FakeTable(behavior)
    sink._table = fake  # bypass ensure_table
    return sink, fake


class TestRetry:
    def test_transient_503_retried_then_succeeds(self):
        calls = {"n": 0}

        def behavior(table):
            calls["n"] += 1
            if calls["n"] < 3:
                raise RuntimeError("server returned 503")
            # succeeds on 3rd call

        sink, fake = _sink_with_fake_table(behavior, base_delay=0.01)
        sink.append(_table([_log_row(0)]))
        assert calls["n"] == 3
        assert sink.stats.retries == 2
        assert sink.stats.errors == 0
        assert len(fake.appended) == 3  # same batch retried 3x

    def test_503_exhausts_retries(self):
        def behavior(table):
            raise RuntimeError("server returned 503")

        sink, _ = _sink_with_fake_table(behavior, max_retries=2, base_delay=0.01)
        with pytest.raises(RuntimeError, match="503"):
            sink.append(_table([_log_row(0)]))
        assert sink.stats.retries == 2
        assert sink.stats.errors == 1

    def test_non_503_error_not_retried(self):
        calls = {"n": 0}

        def behavior(table):
            calls["n"] += 1
            raise ValueError("bad schema")

        sink, _ = _sink_with_fake_table(behavior)
        with pytest.raises(ValueError, match="bad schema"):
            sink.append(_table([_log_row(0)]))
        assert calls["n"] == 1  # no retry
        assert sink.stats.errors == 1


class Test413Split:
    def test_413_splits_batch(self):
        calls = {"n": 0}

        def behavior(table):
            calls["n"] += 1
            if table.num_rows > 2:
                raise RuntimeError("413 request entity too large")
            # batches of ≤2 succeed

        sink, fake = _sink_with_fake_table(behavior)
        rows = [_log_row(i) for i in range(5)]
        sink.append(_table(rows))
        # 5 rows → attempt(5) 413s → split 2+3 → attempt(2) ok, attempt(3) 413s
        # → split 1+2 → both ok. So 5 successful appends covering 5 unique rows,
        # but 7 total append *attempts* (2 of which 413'd and were re-split).
        # Verify every row was appended at least once and the successful
        # (non-413) batches cover exactly the 5 rows.
        successful = [b for b in fake.appended if b.num_rows <= 2]
        all_bodies = [
            b.column("body")[i].as_py()
            for b in successful
            for i in range(b.num_rows)
        ]
        assert sorted(all_bodies) == sorted(r["body"] for r in rows)

    def test_413_single_row_raises(self):
        def behavior(table):
            raise RuntimeError("413 request entity too large")

        sink, _ = _sink_with_fake_table(behavior)
        with pytest.raises(RuntimeError, match="413"):
            sink.append(_table([_log_row(0)]))
        assert sink.stats.errors == 1


class TestConflict:
    def test_conflict_not_retried(self):
        calls = {"n": 0}

        def behavior(table):
            calls["n"] += 1
            raise infino.ConflictError("concurrent write")

        sink, _ = _sink_with_fake_table(behavior)
        with pytest.raises(infino.ConflictError):
            sink.append(_table([_log_row(0)]))
        assert calls["n"] == 1  # not retried
        assert sink.stats.errors == 1
        assert "conflict" in sink.stats.last_error
