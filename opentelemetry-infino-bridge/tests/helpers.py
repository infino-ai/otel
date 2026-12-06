"""Shared test helpers for decode/transform tests."""

from __future__ import annotations

import json
from pathlib import Path

FIXTURES_DIR = Path(__file__).resolve().parent / "fixtures"


def load_fixture(signal: str) -> bytes:
    """Load a synthetic OTLP/Protobuf fixture for the given signal."""
    return (FIXTURES_DIR / f"{signal}.bin").read_bytes()


def j(obj) -> str:
    """Compact, key-sorted JSON (matches the transform's output format)."""
    return json.dumps(obj, separators=(",", ":"), sort_keys=True)


def j_none() -> None:
    return None


def rows_ns(batch) -> list[dict]:
    """``batch.to_pylist()`` with timestamp columns as int64 ns since epoch.

    The OTLP timestamp columns are ``timestamp('ns', tz='UTC')``; pyarrow's
    ``to_pylist`` would turn them into ``datetime`` (and refuses values with
    sub-microsecond digits), so tests compare the exact ns integers instead.
    """
    import pyarrow as pa

    cols = [
        c.cast(pa.int64()) if pa.types.is_timestamp(c.type) else c
        for c in batch.columns
    ]
    return pa.Table.from_arrays(cols, names=batch.schema.names).to_pylist()
