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
