"""Tests for schema_migrate: reconcile existing Infino tables with the
generated schemas (lossless in-place migrations only).

Uses real local-path Infino databases (tmp_path), so the schema documents,
patches and type conversions are the engine's own behaviour.
"""

from __future__ import annotations

import sys
from pathlib import Path

import infino
import pyarrow as pa
import pyarrow.compute as pc
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel import schema_migrate  # noqa: E402
from infino_otel.schema_migrate import SchemaMismatchError, reconcile  # noqa: E402
from infino_otel.schemas import SCHEMAS  # noqa: E402

TS = pa.timestamp("ns", tz="UTC")
NS = 1_700_000_000_000_000_123  # sub-µs digits: must survive exactly


def _legacy(schema: pa.Schema) -> pa.Schema:
    """The pre-timestamp schema: every timestamp column as plain int64."""
    return pa.schema([
        pa.field(f.name, pa.int64(), nullable=f.nullable)
        if pa.types.is_timestamp(f.type) else f
        for f in schema
    ])


def _rows(schema: pa.Schema, n: int, base: int = NS) -> pa.Table:
    """n rows for ``schema``: timestamps base+i, strings, other cols null."""
    cols = {}
    for f in schema:
        if pa.types.is_timestamp(f.type) or f.type == pa.int64() and "timestamp" in f.name:
            cols[f.name] = pa.array([base + i for i in range(n)], f.type)
        elif f.type == pa.large_utf8():
            cols[f.name] = pa.array([f"{f.name}-{i}" for i in range(n)], f.type)
        else:
            cols[f.name] = pa.nulls(n, f.type)
    return pa.table(cols, schema=schema)


def _db(tmp_path) -> infino.Connection:
    db = infino.connect(str(tmp_path / "db"))
    db.create_database()
    return db


def _create(db, name, schema, index_spec, rows=2):
    t = db.create_table(name, schema, index_spec)
    if rows:
        t.append(_rows(schema, rows))
    return t


def _ts_as_int(db, table, column) -> list:
    q = db.query_sql(f"select {column} from {table} order by {column}")
    return pc.cast(q[column], pa.int64()).to_pylist()


def _all_tables():
    return {f"otel_{s}": SCHEMAS[s] for s in ("logs", "metrics", "traces")}


# ---------------------------------------------------------------------------
# The real migration: int64 time columns → timestamp('ns', tz='UTC')
# ---------------------------------------------------------------------------


def test_migrates_legacy_int64_tables_losslessly(tmp_path):
    db = _db(tmp_path)
    for name, (schema, spec) in _all_tables().items():
        _create(db, name, _legacy(schema), spec)

    diffs = reconcile(db, _all_tables(), apply=True)

    # logs: timestamp + observed_timestamp; metrics: timestamp;
    # traces: timestamp + end_timestamp.
    changed = {d.table: sorted(c.column for c in d.changes) for d in diffs}
    assert changed == {
        "otel_logs": ["observed_timestamp", "timestamp"],
        "otel_metrics": ["timestamp"],
        "otel_traces": ["end_timestamp", "timestamp"],
    }
    assert all(c.detail == "i64 -> timestamp_ns(UTC)" for d in diffs for c in d.changes)
    for name, (schema, _) in _all_tables().items():
        arrow = db.open_table(name).schema()
        for f in schema:
            if pa.types.is_timestamp(f.type):
                assert arrow.field(f.name).type == TS
                # Existing values unchanged, to the nanosecond.
                assert _ts_as_int(db, name, f.name) == [NS, NS + 1]
        # The bridge's batches append after the migration.
        db.open_table(name).append(_rows(schema, 1, base=NS + 10))
        assert db.query_sql(f"select count(*) as n from {name}")["n"][0].as_py() == 3


def test_migrated_tables_then_match(tmp_path):
    """After migrating, a column still `converting_from` i64 and now nullable
    (a side effect of the conversion) counts as matching: a restart is a
    no-op, not a refusal."""
    db = _db(tmp_path)
    schema, spec = SCHEMAS["logs"]
    _create(db, "otel_logs", _legacy(schema), spec)
    reconcile(db, {"otel_logs": (schema, spec)}, apply=True)
    ts_field = next(f for f in db.schema("otel_logs")["fields"] if f["name"] == "timestamp")
    assert ts_field["nullable"] is True  # was non-nullable before

    diffs = reconcile(db, {"otel_logs": (schema, spec)}, apply=True)
    assert [d.changes for d in diffs] == [[]]


def test_fresh_tables_match(tmp_path):
    db = _db(tmp_path)
    for name, (schema, spec) in _all_tables().items():
        _create(db, name, schema, spec)
    diffs = reconcile(db, _all_tables(), apply=True)
    assert all(d.changes == [] for d in diffs)


def test_missing_tables_are_skipped(tmp_path):
    db = _db(tmp_path)
    assert reconcile(db, _all_tables(), apply=True) == []


def test_check_mode_changes_nothing(tmp_path):
    db = _db(tmp_path)
    schema, spec = SCHEMAS["traces"]
    _create(db, "otel_traces", _legacy(schema), spec)
    before = db.schema("otel_traces")

    diffs = reconcile(db, {"otel_traces": (schema, spec)}, apply=False)

    assert len(diffs[0].safe) == 2
    assert db.schema("otel_traces") == before


# ---------------------------------------------------------------------------
# The allow-list, column by column
# ---------------------------------------------------------------------------

L = pa.large_utf8()


def _one(db, table_schema, expected_schema, table_spec=None, expected_spec=None, apply=True):
    _create(db, "t", table_schema, table_spec or infino.IndexSpec())
    return reconcile(
        db, {"t": (expected_schema, expected_spec or infino.IndexSpec())}, apply=apply
    )


def test_missing_column_added_as_nullable_with_index(tmp_path):
    db = _db(tmp_path)
    table = pa.schema([pa.field("a", L, nullable=False)])
    expected = pa.schema([pa.field("a", L, nullable=False), pa.field("b", L, nullable=False)])
    diffs = _one(db, table, expected, expected_spec=infino.IndexSpec().fts("b"))
    assert [c.column for c in diffs[0].safe] == ["b"]
    b = next(f for f in db.schema("t")["fields"] if f["name"] == "b")
    assert b["nullable"] is True and b["index"]["kind"] == "fts"
    assert db.query_sql("select b from t")["b"].to_pylist() == [None, None]


def test_non_nullable_relaxed_to_nullable(tmp_path):
    db = _db(tmp_path)
    diffs = _one(
        db,
        pa.schema([pa.field("a", L, nullable=False)]),
        pa.schema([pa.field("a", L, nullable=True)]),
    )
    assert diffs[0].safe[0].detail == "non-nullable -> nullable"
    assert db.schema("t")["fields"][0]["nullable"] is True


def test_extra_nullable_table_column_tolerated(tmp_path):
    db = _db(tmp_path)
    diffs = _one(
        db,
        pa.schema([pa.field("a", L), pa.field("extra", L)]),
        pa.schema([pa.field("a", L)]),
    )
    assert diffs[0].changes == []


@pytest.mark.parametrize("table_type,expected_type", [
    (pa.int64(), pa.int32()),          # narrowing: Infino would null overflow
    (L, pa.int64()),                   # re-typing: Infino would null every value
    (pa.float64(), pa.int64()),        # truncation
    (pa.int64(), pa.float32()),        # precision loss
    (pa.int64(), pa.timestamp("ns")),  # timestamp without tz: not allow-listed
    (pa.int64(), pa.timestamp("ms", tz="UTC")),  # unit change: not ns values
])
def test_lossy_type_changes_refused(tmp_path, table_type, expected_type):
    db = _db(tmp_path)
    before = None
    with pytest.raises(SchemaMismatchError, match="UNSAFE"):
        _create(db, "t", pa.schema([pa.field("a", table_type)]), infino.IndexSpec())
        before = db.schema("t")
        reconcile(db, {"t": (pa.schema([pa.field("a", expected_type)]), infino.IndexSpec())},
                  apply=True)
    assert db.schema("t") == before


def test_index_change_refused(tmp_path):
    db = _db(tmp_path)
    with pytest.raises(SchemaMismatchError, match="index none -> fts"):
        _one(db, pa.schema([pa.field("a", L)]), pa.schema([pa.field("a", L)]),
             expected_spec=infino.IndexSpec().fts("a"))


def test_extra_non_nullable_table_column_refused(tmp_path):
    db = _db(tmp_path)
    with pytest.raises(SchemaMismatchError, match="does not write"):
        _one(db, pa.schema([pa.field("a", L), pa.field("extra", L, nullable=False)]),
             pa.schema([pa.field("a", L)]))


def test_unsafe_in_one_table_changes_no_table(tmp_path):
    """All-or-nothing: a safe migration pending on one table is not applied
    when another table has an unsafe difference."""
    db = _db(tmp_path)
    schema, spec = SCHEMAS["logs"]
    _create(db, "otel_logs", _legacy(schema), spec)  # safe change pending
    _create(db, "other", pa.schema([pa.field("a", L)]), infino.IndexSpec())
    logs_before = db.schema("otel_logs")

    with pytest.raises(SchemaMismatchError) as exc:
        reconcile(db, {
            "otel_logs": (schema, spec),
            "other": (pa.schema([pa.field("a", pa.int64())]), infino.IndexSpec()),
        }, apply=True)

    assert "'other'" in str(exc.value) and "nothing was changed" in str(exc.value)
    assert db.schema("otel_logs") == logs_before


# ---------------------------------------------------------------------------
# CLI and daemon startup
# ---------------------------------------------------------------------------


@pytest.fixture
def env(tmp_path, monkeypatch):
    url = str(tmp_path / "db")
    monkeypatch.setenv("INFINO_URL", url)
    for var in ("INFINO_KEY", "INFINO_DATABASE", "LOGS_TABLE", "METRICS_TABLE", "TRACES_TABLE"):
        monkeypatch.delenv(var, raising=False)
    db = infino.connect(url)
    db.create_database()
    return db


def test_cli_exit_codes(env):
    db = env
    assert schema_migrate.cli(["check"]) == schema_migrate.EXIT_OK  # no tables yet
    schema, spec = SCHEMAS["metrics"]
    _create(db, "otel_metrics", _legacy(schema), spec)
    assert schema_migrate.cli(["check"]) == schema_migrate.EXIT_PENDING
    assert schema_migrate.cli(["migrate"]) == schema_migrate.EXIT_OK
    assert schema_migrate.cli(["check"]) == schema_migrate.EXIT_OK


def test_cli_unsafe_exit_code(env):
    db = env
    bad = pa.schema([pa.field("name", pa.int64())])  # expected large_utf8
    _create(db, "otel_metrics", bad, infino.IndexSpec())
    assert schema_migrate.cli(["migrate"]) == schema_migrate.EXIT_UNSAFE


def test_cli_missing_database_is_ok(tmp_path, monkeypatch):
    monkeypatch.setenv("INFINO_URL", str(tmp_path / "nope"))
    assert schema_migrate.cli(["check"]) == schema_migrate.EXIT_OK


def test_daemon_refuses_to_start_on_unsafe_schema(env, monkeypatch):
    """main() stops before the backend/NATS with exit 3, table untouched."""
    from infino_otel import main as main_mod

    db = env
    _create(db, "otel_logs", pa.schema([pa.field("body", pa.int64())]), infino.IndexSpec())
    before = db.schema("otel_logs")
    monkeypatch.setattr(main_mod, "ForkBackend", None)  # must not be reached
    monkeypatch.setattr(main_mod, "InProcessBackend", None)
    assert main_mod.main() == schema_migrate.EXIT_UNSAFE
    assert db.schema("otel_logs") == before


def test_foreign_table_not_grafted(tmp_path):
    """A table that is mostly missing the expected columns is not a bridge
    table (e.g. a mistyped LOGS_TABLE): refuse instead of adding columns."""
    db = _db(tmp_path)
    schema, spec = SCHEMAS["logs"]
    _create(db, "foreign", pa.schema([pa.field("x", L), pa.field("body", L, nullable=False)]),
            infino.IndexSpec().fts("body"))
    before = db.schema("foreign")
    with pytest.raises(SchemaMismatchError, match="not a table this bridge wrote"):
        reconcile(db, {"foreign": (schema, spec)}, apply=True)
    assert db.schema("foreign") == before


def test_one_new_column_on_a_bridge_table_is_added(tmp_path):
    """The opposite case: a bridge table one release behind (one column
    missing) gets the column added."""
    db = _db(tmp_path)
    schema, spec = SCHEMAS["logs"]
    older = pa.schema([f for f in schema if f.name != "event_name"])
    _create(db, "otel_logs", older, spec)
    diffs = reconcile(db, {"otel_logs": (schema, spec)}, apply=True)
    assert [c.column for c in diffs[0].safe] == ["event_name"]


def test_migration_verified_from_patch_result_not_a_stale_reread(tmp_path):
    """Infino Cloud can serve the previous schema version on a read right
    after a patch (seen live: a successful migration reported as 'did not
    take effect'). Verification must use the document the patch returns."""
    real = _db(tmp_path)
    schema, spec = SCHEMAS["logs"]
    _create(real, "otel_logs", _legacy(schema), spec)

    class StaleReadDb:
        """Plain reads keep returning the pre-patch document."""

        def __init__(self, db):
            self._db = db
            self._stale = {}

        def list_tables(self):
            return self._db.list_tables()

        def schema(self, name, patch=None, expected_schema_id=None):
            if patch is None:
                return self._stale.setdefault(name, self._db.schema(name))
            return self._db.schema(name, patch=patch, expected_schema_id=expected_schema_id)

    diffs = reconcile(StaleReadDb(real), {"otel_logs": (schema, spec)}, apply=True)
    assert len(diffs[0].safe) == 2
    assert real.open_table("otel_logs").schema().field("timestamp").type == TS


def test_stale_schema_version_conflict_rereads_and_retries(tmp_path, monkeypatch):
    """A patch refused with ConflictError (the patch carried a stale
    schema_id, e.g. right after the one-shot migrated the table) is
    're-read and resubmit': the re-read shows the table already migrated,
    so the daemon starts instead of failing."""
    monkeypatch.setattr(schema_migrate, "_BACKOFF_S", (0.0,) * 6)
    real = _db(tmp_path)
    schema, spec = SCHEMAS["logs"]
    _create(real, "otel_logs", _legacy(schema), spec)
    stale_doc = real.schema("otel_logs")
    reconcile(real, {"otel_logs": (schema, spec)}, apply=True)  # "the one-shot"

    class LaggingDb:
        """First read serves the pre-migration document (stale); a patch
        with its old schema_id is refused, as Infino Cloud does."""

        def __init__(self, db):
            self._db = db
            self.reads = 0
            self.patches = 0

        def list_tables(self):
            return self._db.list_tables()

        def schema(self, name, patch=None, expected_schema_id=None):
            if patch is None:
                self.reads += 1
                return stale_doc if self.reads == 1 else self._db.schema(name)
            self.patches += 1
            return self._db.schema(name, patch=patch, expected_schema_id=expected_schema_id)

    lagging = LaggingDb(real)
    with pytest.raises(Exception):  # sanity: the stale CAS really is refused
        real.schema("otel_logs", patch={"fields": [{"name": "x", "type": "i64"}]},
                    expected_schema_id=stale_doc["schema_id"])
    diffs = reconcile(lagging, {"otel_logs": (schema, spec)}, apply=True)
    assert lagging.patches == 1 and lagging.reads == 2
    assert diffs[0].changes == []  # already migrated: nothing left to do


# ---------------------------------------------------------------------------
# Retry schedule: exponential, jittered, bounded
# ---------------------------------------------------------------------------


def test_backoff_schedule_is_exponential_jittered_and_capped():
    for attempt, base in enumerate(schema_migrate._BACKOFF_S):
        for _ in range(50):
            assert 0.8 * base <= schema_migrate._backoff_delay(attempt) <= 1.2 * base
    # Past the schedule it stays at the cap, never shrinks to a tight loop.
    assert schema_migrate._backoff_delay(99) >= 0.8 * 60
    assert sum(schema_migrate._BACKOFF_S) < 180  # bounded: ~2 min, then fail


class _Flaky:
    """Wrap a real db; ``fail`` maps a call kind to exceptions to raise first."""

    def __init__(self, db, **fail):
        self._db = db
        self.fail = {k: list(v) for k, v in fail.items()}
        self.calls = {"list": 0, "read": 0, "patch": 0}

    def _maybe_fail(self, kind):
        self.calls[kind] += 1
        if self.fail.get(kind):
            raise self.fail[kind].pop(0)

    def list_tables(self):
        self._maybe_fail("list")
        return self._db.list_tables()

    def schema(self, name, patch=None, expected_schema_id=None):
        if patch is None:
            self._maybe_fail("read")
            return self._db.schema(name)
        self._maybe_fail("patch")
        return self._db.schema(name, patch=patch, expected_schema_id=expected_schema_id)


def _sleeps(monkeypatch) -> list:
    slept: list = []
    monkeypatch.setattr(schema_migrate.time, "sleep", slept.append)
    return slept


def test_transient_503s_on_reads_are_retried_with_backoff(tmp_path, monkeypatch):
    slept = _sleeps(monkeypatch)
    real = _db(tmp_path)
    schema, spec = SCHEMAS["logs"]
    _create(real, "otel_logs", _legacy(schema), spec)
    e503 = RuntimeError("list_tables: server returned 503: busy")
    db = _Flaky(real, list=[e503, e503], read=[e503])

    diffs = reconcile(db, {"otel_logs": (schema, spec)}, apply=True)

    assert len(diffs[0].safe) == 2
    assert db.calls["list"] == 3 and db.calls["read"] == 2
    assert len(slept) == 3
    assert 1.6 <= slept[0] <= 2.4 and 3.2 <= slept[1] <= 4.8  # doubling


def test_503_on_patch_rereads_before_retrying(tmp_path, monkeypatch):
    """A 503 on the patch may have been applied: the retry re-reads, sees
    the table migrated, and does not patch again."""
    _sleeps(monkeypatch)
    real = _db(tmp_path)
    schema, spec = SCHEMAS["logs"]
    _create(real, "otel_logs", _legacy(schema), spec)

    class AppliedThen503(_Flaky):
        def schema(self, name, patch=None, expected_schema_id=None):
            if patch is not None and self.calls["patch"] == 0:
                self.calls["patch"] += 1
                self._db.schema(name, patch=patch, expected_schema_id=expected_schema_id)
                raise RuntimeError("apply_schema: server returned 503: lost response")
            return super().schema(name, patch, expected_schema_id)

    db = AppliedThen503(real)
    diffs = reconcile(db, {"otel_logs": (schema, spec)}, apply=True)
    assert db.calls["patch"] == 1
    assert diffs[0].changes == []
    assert real.open_table("otel_logs").schema().field("timestamp").type == TS


def test_retries_are_bounded_then_the_error_propagates(tmp_path, monkeypatch):
    slept = _sleeps(monkeypatch)
    real = _db(tmp_path)
    e503 = RuntimeError("server returned 503")
    db = _Flaky(real, list=[e503] * 100)
    with pytest.raises(RuntimeError, match="503"):
        reconcile(db, _all_tables(), apply=True)
    assert db.calls["list"] == len(schema_migrate._BACKOFF_S) + 1
    assert len(slept) == len(schema_migrate._BACKOFF_S)


def test_non_transient_errors_are_not_retried(tmp_path, monkeypatch):
    slept = _sleeps(monkeypatch)
    db = _Flaky(_db(tmp_path), list=[RuntimeError("server returned 401: bad key")])
    with pytest.raises(RuntimeError, match="401"):
        reconcile(db, _all_tables(), apply=True)
    assert slept == [] and db.calls["list"] == 1
