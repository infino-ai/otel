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
