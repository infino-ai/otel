"""Tests for the schema generator (tools/generate_schemas.py)."""

import subprocess
import sys
from pathlib import Path

import pyarrow as pa
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
GENERATOR = REPO_ROOT / "tools" / "generate_schemas.py"
SCHEMAS_DIR = REPO_ROOT / "src" / "infino_otel" / "schemas"


def test_generator_runs_cleanly():
    """The generator should run without errors and write all four files."""
    result = subprocess.run(
        [sys.executable, str(GENERATOR)],
        capture_output=True,
        text=True,
        cwd=REPO_ROOT,
    )
    assert result.returncode == 0, f"generator failed:\n{result.stderr}"
    for name in ("logs.py", "metrics.py", "traces.py", "__init__.py"):
        assert (SCHEMAS_DIR / name).exists(), f"missing {name}"


def test_generated_schemas_are_valid_pyarrow():
    """Each generated schema must be a valid pyarrow schema with the
    expected column count and non-nullable fields."""
    sys.path.insert(0, str(REPO_ROOT / "src"))
    from infino_otel.schemas import SCHEMAS

    expected_columns = {
        "logs": 11,
        "metrics": 16,
        "traces": 15,
    }
    expected_non_nullable = {
        "logs": {"timestamp", "body"},
        "metrics": {"name", "metric_type"},
        "traces": {"timestamp", "end_timestamp", "name", "body"},
    }

    for signal, (schema, index_spec) in SCHEMAS.items():
        assert isinstance(schema, pa.Schema), f"{signal}: not a pa.Schema"
        assert len(schema) == expected_columns[signal], (
            f"{signal}: expected {expected_columns[signal]} columns, "
            f"got {len(schema)}"
        )
        non_nullable = {f.name for f in schema if not f.nullable}
        assert non_nullable == expected_non_nullable[signal], (
            f"{signal}: non-nullable mismatch: "
            f"{non_nullable} != {expected_non_nullable[signal]}"
        )
        # All field names must be non-empty and unique.
        names = [f.name for f in schema]
        assert len(names) == len(set(names)), f"{signal}: duplicate column names"
        assert all(n for n in names), f"{signal}: empty column name"


def test_column_sources_reference_known_columns():
    """Every key in COLUMN_SOURCES must be a column in the schema."""
    sys.path.insert(0, str(REPO_ROOT / "src"))
    from infino_otel.schemas.logs import SCHEMA, COLUMN_SOURCES as LOGS_SOURCES
    from infino_otel.schemas.metrics import SCHEMA as M_SCHEMA, COLUMN_SOURCES as METRICS_SOURCES
    from infino_otel.schemas.traces import SCHEMA as T_SCHEMA, COLUMN_SOURCES as TRACES_SOURCES

    for schema, sources in [
        (SCHEMA, LOGS_SOURCES),
        (M_SCHEMA, METRICS_SOURCES),
        (T_SCHEMA, TRACES_SOURCES),
    ]:
        col_names = {f.name for f in schema}
        for key in sources:
            assert key in col_names, f"COLUMN_SOURCES key {key!r} not in schema"


def test_validator_catches_bad_field_reference():
    """The validator should flag a proto_field that doesn't exist on the
    record message. We test this by calling validate_against_proto with a
    mutated schema."""
    sys.path.insert(0, str(REPO_ROOT))
    from tools.generate_schemas import (
        LOGS_SCHEMA,
        Column,
        validate_against_proto,
    )

    # Make a copy of the logs schema with a bogus field reference.
    import copy
    bad_schema = copy.deepcopy(LOGS_SCHEMA)
    # Replace the first column's proto_field with something that doesn't exist.
    bad_schema.columns[0] = Column(
        name="timestamp",
        pa_type="int64",
        nullable=False,
        proto_field="nonexistent_field",
        transform="identity",
    )
    errors = validate_against_proto("logs", bad_schema)
    assert any("nonexistent_field" in e for e in errors), (
        f"validator should flag nonexistent_field, got: {errors}"
    )


def test_validator_passes_on_real_schemas():
    """The validator should produce no errors for the actual mapping tables."""
    sys.path.insert(0, str(REPO_ROOT))
    from tools.generate_schemas import (
        ALL_SCHEMAS,
        validate_against_proto,
    )

    for schema in ALL_SCHEMAS:
        errors = validate_against_proto(schema.signal, schema)
        assert errors == [], f"{schema.signal}: unexpected validation errors: {errors}"


# ---------------------------------------------------------------------------
# Timestamp typing (OTLP *_unix_nano → timestamp('ns', tz='UTC'))
# ---------------------------------------------------------------------------


def test_generated_timestamp_columns_are_utc_ns():
    """A generated column is a UTC ns timestamp iff its source is *_unix_nano."""
    sys.path.insert(0, str(REPO_ROOT / "src"))
    import importlib

    ts = pa.timestamp("ns", tz="UTC")
    seen = 0
    for signal in ("logs", "metrics", "traces"):
        mod = importlib.import_module(f"infino_otel.schemas.{signal}")
        for field in mod.SCHEMA:
            source = mod.COLUMN_SOURCES[field.name]
            if source.endswith("_unix_nano"):
                seen += 1
                assert field.type == ts, f"{signal}.{field.name}: {field.type}"
            else:
                assert not pa.types.is_timestamp(field.type), (
                    f"{signal}.{field.name}: timestamp without *_unix_nano source"
                )
    assert seen == 5  # logs ×2, traces ×2, metrics ×1


def _mutated_logs_column(index: int, **changes):
    import copy

    sys.path.insert(0, str(REPO_ROOT))
    from tools.generate_schemas import LOGS_SCHEMA

    schema = copy.deepcopy(LOGS_SCHEMA)
    for k, v in changes.items():
        setattr(schema.columns[index], k, v)
    return schema


def test_validator_rejects_unix_nano_column_not_typed_timestamp():
    sys.path.insert(0, str(REPO_ROOT))
    from tools.generate_schemas import validate_against_proto

    # Column 0 is timestamp ← time_unix_nano.
    errors = validate_against_proto("logs", _mutated_logs_column(0, pa_type="int64()"))
    assert any("time_unix_nano" in e and "must" in e for e in errors), errors


def test_validator_rejects_timestamp_type_without_unix_nano_source():
    sys.path.insert(0, str(REPO_ROOT))
    from tools.generate_schemas import TIMESTAMP, validate_against_proto

    # Column 2 is severity_number (int32).
    errors = validate_against_proto("logs", _mutated_logs_column(2, pa_type=TIMESTAMP))
    assert any("severity_number" in e for e in errors), errors


def test_time_guard_passes_on_real_protos():
    sys.path.insert(0, str(REPO_ROOT))
    from tools.generate_schemas import check_time_fields

    assert check_time_fields() == []


def test_time_guard_flags_fields_outside_the_convention(monkeypatch):
    """A future proto with a milli/second/Timestamp field must fail the
    generator instead of landing as a plain integer column."""
    import types

    from google.protobuf import descriptor_pb2, descriptor_pool, timestamp_pb2

    sys.path.insert(0, str(REPO_ROOT))
    from tools.generate_schemas import check_time_fields

    F = descriptor_pb2.FieldDescriptorProto
    fdp = descriptor_pb2.FileDescriptorProto(
        name="fake_time.proto", package="fake",
        dependency=["google/protobuf/timestamp.proto"],
    )
    msg = fdp.message_type.add(name="Rec")
    for i, (name, ftype, type_name) in enumerate([
        ("time_unix_nano", F.TYPE_FIXED64, None),        # ok
        ("aggregation_temporality", F.TYPE_INT32, None),  # not time-like
        ("time_unix_milli", F.TYPE_FIXED64, None),        # wrong unit
        ("start_seconds", F.TYPE_INT64, None),            # wrong unit
        ("end_time_unix_nano", F.TYPE_INT64, None),       # wrong proto type
        ("created", F.TYPE_MESSAGE, ".google.protobuf.Timestamp"),
    ], start=1):
        f = msg.field.add(name=name, number=i, type=ftype, label=F.LABEL_OPTIONAL)
        if type_name:
            f.type_name = type_name
    pool = descriptor_pool.DescriptorPool()
    pool.AddSerializedFile(timestamp_pb2.DESCRIPTOR.serialized_pb)
    fake = types.ModuleType("fake_time_pb2")
    fake.DESCRIPTOR = pool.Add(fdp) or pool.FindFileByName("fake_time.proto")
    monkeypatch.setitem(sys.modules, "fake_time_pb2", fake)

    errors = check_time_fields(["fake_time_pb2"])
    flagged = {e.split(":")[0] for e in errors}
    assert flagged == {
        "fake.Rec.time_unix_milli",
        "fake.Rec.start_seconds",
        "fake.Rec.end_time_unix_nano",
        "fake.Rec.created",
    }, errors
