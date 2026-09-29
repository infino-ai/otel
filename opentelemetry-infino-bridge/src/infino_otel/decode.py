"""Decode OTLP/Protobuf bytes into typed proto record lists.

The OTel NATS exporter publishes one message per signal, marshalled as an
``Export*ServiceRequest`` (the OTLP/Protobuf wire format). This module parses
those bytes and flattens the nested ``Resource* → Scope* → record`` envelope
into a flat list of ``(record, resource, scope)`` tuples, which the transform
layer consumes.

The exporter's default marshaler is ``otlp_proto``. If a message is not valid
OTLP/Protobuf, :func:`decode` raises ``DecodeError`` (the caller treats this
as a poison message: ack + skip + decode-error metric).

Payloads larger than ``max_decode_bytes`` (config, default 8 MiB, matching
NATS ``max_payload``) are rejected before parsing to prevent unbounded memory
allocation from a malformed or maliciously oversized message.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2


@dataclass(frozen=True)
class OtlpRecord:
    """One decoded OTLP record with its resource and scope context.

    ``record`` is the signal-specific proto message (``LogRecord``, ``Metric``,
    or ``Span``). ``resource`` and ``scope`` may be ``None`` if absent.
    """

    record: Any
    resource: Any | None
    scope: Any | None


def decode_logs(data: bytes, max_bytes: int = 8 * 1024**2) -> list[OtlpRecord]:
    """Decode an ``ExportLogsServiceRequest`` into ``LogRecord`` records.

    Raises ``ValueError`` if the payload exceeds ``max_bytes``.
    Raises ``DecodeError`` if the bytes are not valid OTLP/Protobuf.
    """
    if len(data) > max_bytes:
        raise ValueError(f"payload too large: {len(data)} bytes (max {max_bytes})")
    req = logs_service_pb2.ExportLogsServiceRequest()
    req.ParseFromString(data)
    records: list[OtlpRecord] = []
    for rl in req.resource_logs:
        for sl in rl.scope_logs:
            for lr in sl.log_records:
                records.append(OtlpRecord(lr, rl.resource, sl.scope))
    return records


def decode_traces(data: bytes, max_bytes: int = 8 * 1024**2) -> list[OtlpRecord]:
    """Decode an ``ExportTraceServiceRequest`` into ``Span`` records.

    Raises ``ValueError`` if the payload exceeds ``max_bytes``.
    Raises ``DecodeError`` if the bytes are not valid OTLP/Protobuf.
    """
    if len(data) > max_bytes:
        raise ValueError(f"payload too large: {len(data)} bytes (max {max_bytes})")
    req = trace_service_pb2.ExportTraceServiceRequest()
    req.ParseFromString(data)
    records: list[OtlpRecord] = []
    for rs in req.resource_spans:
        for ss in rs.scope_spans:
            for span in ss.spans:
                records.append(OtlpRecord(span, rs.resource, ss.scope))
    return records


def decode_metrics(data: bytes, max_bytes: int = 8 * 1024**2) -> list[OtlpRecord]:
    """Decode an ``ExportMetricsServiceRequest`` into ``Metric`` records.

    One ``OtlpRecord`` per ``Metric`` (the transform layer fans each metric out
    to one row per data point).

    Raises ``ValueError`` if the payload exceeds ``max_bytes``.
    Raises ``DecodeError`` if the bytes are not valid OTLP/Protobuf.
    """
    if len(data) > max_bytes:
        raise ValueError(f"payload too large: {len(data)} bytes (max {max_bytes})")
    req = metrics_service_pb2.ExportMetricsServiceRequest()
    req.ParseFromString(data)
    records: list[OtlpRecord] = []
    for rm in req.resource_metrics:
        for sm in rm.scope_metrics:
            for metric in sm.metrics:
                records.append(OtlpRecord(metric, rm.resource, sm.scope))
    return records


# Signal name → decode function. The consumer uses the NATS subject to pick
# the right decoder.
DECODE_BY_SIGNAL = {
    "logs": decode_logs,
    "traces": decode_traces,
    "metrics": decode_metrics,
}


def decode(
    signal: str,
    data: bytes,
    max_bytes: int = 8 * 1024**2,
) -> list[OtlpRecord]:
    """Decode ``data`` for the given signal.

    Raises ``ValueError`` if the signal is unknown or the payload exceeds
    ``max_bytes``. Raises ``DecodeError`` if the bytes are not valid
    OTLP/Protobuf for that signal.
    """
    fn = DECODE_BY_SIGNAL.get(signal)
    if fn is None:
        raise ValueError(f"unknown signal: {signal!r}")
    return fn(data, max_bytes)
