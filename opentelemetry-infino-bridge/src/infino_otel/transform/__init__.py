"""Per-signal transform functions: decoded OTLP records → Arrow RecordBatch."""

from __future__ import annotations

import pyarrow as pa

from ..decode import OtlpRecord
from .logs import transform_logs
from .metrics import transform_metrics
from .traces import transform_traces

__all__ = [
    "transform_logs",
    "transform_metrics",
    "transform_traces",
    "transform",
]

_TRANSFORM_BY_SIGNAL = {
    "logs": transform_logs,
    "traces": transform_traces,
    "metrics": transform_metrics,
}


def transform(signal: str, records: list[OtlpRecord]) -> pa.RecordBatch:
    """Dispatch to the per-signal transform.

    Returns a RecordBatch typed to the signal's schema (a zero-row batch when
    the payload carries no records). Raises ``ValueError`` for an unknown
    signal.
    """
    fn = _TRANSFORM_BY_SIGNAL.get(signal)
    if fn is None:
        raise ValueError(f"unknown signal: {signal!r}")
    return fn(records)
