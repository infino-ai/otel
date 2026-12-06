"""Transform decoded ``LogRecord`` protos into Infino rows.

Each ``LogRecord`` becomes exactly one row matching ``schemas/logs.py``. The
result is a ``pyarrow.RecordBatch`` typed to that schema (see
``transform/_util.py`` for the Arrow end-to-end rationale).
"""

from __future__ import annotations

import pyarrow as pa

from .. import otlp
from ..decode import OtlpRecord
from ..schemas.logs import SCHEMA
from ._util import to_record_batch


def transform_logs(records: list[OtlpRecord]) -> pa.RecordBatch:
    """Transform a list of decoded log records into a RecordBatch."""
    cols: dict[str, list] = {f.name: [] for f in SCHEMA}
    for r in records:
        _append_log(cols, r)
    return to_record_batch(cols, SCHEMA)


def _append_log(cols: dict[str, list], r: OtlpRecord) -> None:
    lr = r.record
    # OTLP uses 0 for "event time unknown"; the OTel logs data model says to
    # fall back to the observed time then (stored as-is, ns since epoch —
    # the column is timestamp('ns', tz='UTC')). Both unset stays 0 (epoch).
    cols["timestamp"].append(lr.time_unix_nano or lr.observed_time_unix_nano)
    cols["observed_timestamp"].append(lr.observed_time_unix_nano or None)
    cols["severity_number"].append(lr.severity_number or None)
    cols["severity_text"].append(lr.severity_text or None)
    cols["body"].append(otlp.anyvalue_to_text(lr.body))
    cols["trace_id"].append(otlp.bytes_to_hex(lr.trace_id))
    cols["span_id"].append(otlp.bytes_to_hex(lr.span_id))
    cols["event_name"].append(lr.event_name or None)
    cols["attributes"].append(otlp.kvlist_to_json(lr.attributes))
    cols["resource"].append(otlp.resource_to_json(r.resource))
    cols["scope"].append(otlp.scope_to_json(r.scope))
