"""Transform decoded ``Span`` protos into Infino rows.

Each ``Span`` becomes exactly one row matching ``schemas/traces.py``. The
result is a ``pyarrow.RecordBatch`` typed to that schema (see
``transform/_util.py`` for the Arrow end-to-end rationale).
"""

from __future__ import annotations

import json
from typing import Any

import pyarrow as pa

from .. import otlp
from ..decode import OtlpRecord
from ..schemas.traces import SCHEMA
from ._util import to_record_batch

# Attributes promoted into the FTS ``body`` so spans are searchable by their
# most queryable properties. Extend as needed.
_BODY_ATTR_KEYS = (
    "http.method",
    "http.url",
    "http.status_code",
    "db.system",
    "db.operation",
    "error.type",
    "rpc.method",
)


def transform_traces(records: list[OtlpRecord]) -> pa.RecordBatch:
    """Transform a list of decoded spans into a RecordBatch."""
    cols: dict[str, list] = {f.name: [] for f in SCHEMA}
    for r in records:
        _append_span(cols, r)
    return to_record_batch(cols, SCHEMA)


def _append_span(cols: dict[str, list], r: OtlpRecord) -> None:
    span = r.record
    attrs = otlp.kvlist_to_dict(span.attributes)
    cols["timestamp"].append(span.start_time_unix_nano)
    cols["end_timestamp"].append(span.end_time_unix_nano)
    cols["name"].append(span.name)
    cols["kind"].append(span.kind or None)
    cols["trace_id"].append(otlp.bytes_to_hex(span.trace_id))
    cols["span_id"].append(otlp.bytes_to_hex(span.span_id))
    cols["parent_span_id"].append(otlp.bytes_to_hex(span.parent_span_id))
    cols["status_code"].append(span.status.code or None)
    cols["status_message"].append(span.status.message or None)
    cols["body"].append(_span_body(span.name, attrs))
    cols["attributes"].append(otlp.kvlist_to_json(span.attributes))
    cols["events"].append(_events_to_json(span.events))
    cols["links"].append(_links_to_json(span.links))
    cols["resource"].append(otlp.resource_to_json(r.resource))
    cols["scope"].append(otlp.scope_to_json(r.scope))


def _span_body(name: str, attrs: dict[str, Any]) -> str:
    """Build the FTS-friendly body: the span name plus key attributes."""
    key_attrs = {k: attrs[k] for k in _BODY_ATTR_KEYS if k in attrs}
    if key_attrs:
        return f"{name} | " + json.dumps(key_attrs, separators=(",", ":"), sort_keys=True)
    return name


def _events_to_json(events) -> str | None:
    """Serialize ``SpanEvent`` protos to a compact JSON array."""
    if not events:
        return None
    out = []
    for ev in events:
        item: dict[str, Any] = {"name": ev.name, "time_unix_nano": ev.time_unix_nano}
        attrs = otlp.kvlist_to_dict(ev.attributes)
        if attrs:
            item["attributes"] = attrs
        out.append(item)
    return json.dumps(out, separators=(",", ":"), sort_keys=True)


def _links_to_json(links) -> str | None:
    """Serialize ``SpanLink`` protos to a compact JSON array."""
    if not links:
        return None
    out = []
    for link in links:
        item: dict[str, Any] = {
            "trace_id": otlp.bytes_to_hex(link.trace_id),
            "span_id": otlp.bytes_to_hex(link.span_id),
            "trace_state": link.trace_state or None,
        }
        attrs = otlp.kvlist_to_dict(link.attributes)
        if attrs:
            item["attributes"] = attrs
        out.append(item)
    return json.dumps(out, separators=(",", ":"), sort_keys=True)
