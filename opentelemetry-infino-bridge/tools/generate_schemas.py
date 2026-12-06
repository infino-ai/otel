#!/usr/bin/env python3
"""Generate Infino pyarrow schema files from OTel proto definitions.

The ``opentelemetry-proto`` package ships compiled proto descriptors with full
reflection, so no .proto files need to be fetched or compiled. This script
walks the descriptors for each signal's record type and applies a hand-written
mapping table that decides which proto fields become top-level Infino columns,
which are flattened, and which are JSON-serialized.

Timestamps: every OTLP timestamp is a ``fixed64`` field named
``*_unix_nano`` (nanoseconds since the Unix epoch, UTC) — the proto has no
other time encoding (no ``google.protobuf.Timestamp``, no milli/micro/second
fields). Any column sourced from a ``*_unix_nano`` field is therefore typed
``timestamp('ns', tz='UTC')`` (values pass through unchanged), and the
generator refuses to run if the protos ever grow a time-like field outside
that convention (see ``check_time_fields``), so a new encoding cannot slip in
as a plain integer.

Usage:
    python tools/generate_schemas.py [--out-dir src/infino_otel/schemas]

The generated files are committed to the repo and packaged with the daemon so
they can be overridden. Re-run this script whenever the opentelemetry-proto
version changes or the mapping table is edited.
"""

from __future__ import annotations

import argparse
import re
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

from google.protobuf.descriptor import FieldDescriptor as _FieldDescriptor

# The pyarrow type of every OTLP timestamp column (rendered as ``pa.<expr>``).
TIMESTAMP = "timestamp('ns', tz='UTC')"

# Suffix of every OTLP timestamp field (fixed64, ns since epoch, UTC).
UNIX_NANO_SUFFIX = "_unix_nano"

# ---------------------------------------------------------------------------
# Mapping model
# ---------------------------------------------------------------------------


@dataclass
class Column:
    """One column in the generated Infino schema.

    ``proto_field`` is the name of the source proto field (for traceability
    and validation). ``transform`` describes how the proto value is mapped to
    the column value at runtime (consumed by the transform layer, not by this
    generator — the generator only needs it to pick the pyarrow type).
    """

    name: str
    # pyarrow type constructor expression, rendered as ``pa.<pa_type>``:
    # "int64()", "large_utf8()", TIMESTAMP, ...
    pa_type: str
    nullable: bool
    proto_field: str
    transform: str  # identity | hex | anyvalue | kvlist | message | json | composite
    description: str = ""
    # True when the column is resolved at transform time from outside the
    # record-level proto message (e.g. resource/scope from the parent
    # envelope, or data-point fields from a nested oneof branch). The
    # validator skips these because they have no direct field on the
    # record message to check against.
    synthetic: bool = False


@dataclass
class SignalSchema:
    """The full schema for one signal (logs, metrics, traces)."""

    signal: str
    table_default: str
    proto_message: str  # e.g. "LogRecord", "Metric", "Span"
    columns: list[Column] = field(default_factory=list)
    fts_fields: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Mapping tables (hand-written)
# ---------------------------------------------------------------------------

LOGS_SCHEMA = SignalSchema(
    signal="logs",
    table_default="otel_logs",
    proto_message="LogRecord",
    columns=[
        Column("timestamp", TIMESTAMP, False, "time_unix_nano", "identity",
               "Log event time (falls back to observed time when unset)"),
        Column("observed_timestamp", TIMESTAMP, True, "observed_time_unix_nano", "identity",
               "Time the log was observed"),
        Column("severity_number", "int32()", True, "severity_number", "identity",
               "OTel SeverityNumber enum value"),
        Column("severity_text", "large_utf8()", True, "severity_text", "identity",
               "Severity text (e.g. INFO, ERROR)"),
        Column("body", "large_utf8()", False, "body", "anyvalue",
               "Log body flattened to text"),
        Column("trace_id", "large_utf8()", True, "trace_id", "hex",
               "Associated trace ID (hex-encoded)"),
        Column("span_id", "large_utf8()", True, "span_id", "hex",
               "Associated span ID (hex-encoded)"),
        Column("event_name", "large_utf8()", True, "event_name", "identity",
               "Event name (if this is an event log)"),
        Column("attributes", "large_utf8()", True, "attributes", "kvlist",
               "Log attributes as JSON object"),
        Column("resource", "large_utf8()", True, "resource", "kvlist",
               "Resource attributes as JSON object", synthetic=True),
        Column("scope", "large_utf8()", True, "scope", "message",
               "InstrumentationScope as JSON", synthetic=True),
    ],
    fts_fields=["body", "severity_text"],
)

TRACES_SCHEMA = SignalSchema(
    signal="traces",
    table_default="otel_traces",
    proto_message="Span",
    columns=[
        Column("timestamp", TIMESTAMP, False, "start_time_unix_nano", "identity",
               "Span start time"),
        Column("end_timestamp", TIMESTAMP, False, "end_time_unix_nano", "identity",
               "Span end time"),
        Column("name", "large_utf8()", False, "name", "identity",
               "Span name"),
        Column("kind", "int32()", True, "kind", "identity",
               "SpanKind enum value"),
        Column("trace_id", "large_utf8()", True, "trace_id", "hex",
               "Trace ID (hex-encoded)"),
        Column("span_id", "large_utf8()", True, "span_id", "hex",
               "Span ID (hex-encoded)"),
        Column("parent_span_id", "large_utf8()", True, "parent_span_id", "hex",
               "Parent span ID (hex-encoded)"),
        Column("status_code", "int32()", True, "status.code", "identity",
               "Status code enum value"),
        Column("status_message", "large_utf8()", True, "status.message", "identity",
               "Status message"),
        Column("body", "large_utf8()", False, "body", "composite",
               "Span name + key attributes, FTS-friendly"),
        Column("attributes", "large_utf8()", True, "attributes", "kvlist",
               "Span attributes as JSON object"),
        Column("events", "large_utf8()", True, "events", "message",
               "Span events as JSON array"),
        Column("links", "large_utf8()", True, "links", "message",
               "Span links as JSON array"),
        Column("resource", "large_utf8()", True, "resource", "kvlist",
               "Resource attributes as JSON object", synthetic=True),
        Column("scope", "large_utf8()", True, "scope", "message",
               "InstrumentationScope as JSON", synthetic=True),
    ],
    fts_fields=["body", "name"],
)

METRICS_SCHEMA = SignalSchema(
    signal="metrics",
    table_default="otel_metrics",
    proto_message="Metric",
    columns=[
        Column("name", "large_utf8()", False, "name", "identity",
               "Metric name"),
        Column("description", "large_utf8()", True, "description", "identity",
               "Metric description"),
        Column("unit", "large_utf8()", True, "unit", "identity",
               "Metric unit"),
        Column("metric_type", "large_utf8()", False, "metric_type", "identity",
               "Oneof discriminator: gauge|sum|histogram|exp_hist|summary"),
        Column("is_monotonic", "bool_()", True, "sum.is_monotonic", "identity",
               "Sum monotonicity flag"),
        Column("aggregation_temporal", "int32()", True, "sum.aggregation_temporality",
               "identity", "Sum aggregation temporality enum"),
        Column("timestamp", TIMESTAMP, True, "time_unix_nano", "identity",
               "Data point time", synthetic=True),
        Column("value", "float64()", True, "value", "identity",
               "Gauge/sum data point value", synthetic=True),
        Column("count", "int64()", True, "count", "identity",
               "Histogram/summary data point count", synthetic=True),
        Column("sum", "float64()", True, "sum", "identity",
               "Histogram/summary data point sum", synthetic=True),
        Column("bucket_counts", "large_utf8()", True, "bucket_counts", "json",
               "Histogram bucket counts as JSON array", synthetic=True),
        Column("bounds", "large_utf8()", True, "explicit_bounds", "json",
               "Histogram explicit bounds as JSON array", synthetic=True),
        Column("quantiles", "large_utf8()", True, "quantile_values", "message",
               "Summary quantile values as JSON array", synthetic=True),
        Column("attributes", "large_utf8()", True, "attributes", "kvlist",
               "Data point attributes as JSON object", synthetic=True),
        Column("resource", "large_utf8()", True, "resource", "kvlist",
               "Resource attributes as JSON object", synthetic=True),
        Column("scope", "large_utf8()", True, "scope", "message",
               "InstrumentationScope as JSON", synthetic=True),
    ],
    fts_fields=["name"],
)

ALL_SCHEMAS = [LOGS_SCHEMA, TRACES_SCHEMA, METRICS_SCHEMA]

# ---------------------------------------------------------------------------
# Proto validation
# ---------------------------------------------------------------------------

# Maps each signal to the pb2 module and the message name to validate against.
PROTO_MODULES = {
    "logs": ("opentelemetry.proto.logs.v1.logs_pb2", "LogRecord"),
    "metrics": ("opentelemetry.proto.metrics.v1.metrics_pb2", "Metric"),
    "traces": ("opentelemetry.proto.trace.v1.trace_pb2", "Span"),
}


def _import_pb2(module_path: str):
    """Import a pb2 module by dotted path."""
    import importlib

    return importlib.import_module(module_path)


def _field_names(msg_desc) -> set[str]:
    """Return the set of top-level field names on a message descriptor."""
    return {f.name for f in msg_desc.fields}


def validate_against_proto(signal: str, schema: SignalSchema) -> list[str]:
    """Validate that every proto_field reference in the mapping table exists
    on the actual proto message. Returns a list of error strings (empty if OK).

    Nested references (e.g. ``status.code``) are validated by walking into the
    nested message. References that are not direct proto fields (e.g. the
    composite ``body`` or the oneof discriminator ``metric_type``) are skipped.
    """
    errors: list[str] = []
    module_path, msg_name = PROTO_MODULES[signal]
    try:
        pb2 = _import_pb2(module_path)
    except ImportError as e:
        return [f"cannot import {module_path}: {e}"]

    file_desc = pb2.DESCRIPTOR
    msg_desc = None
    for name in file_desc.message_types_by_name:
        if name == msg_name:
            msg_desc = file_desc.message_types_by_name[name]
            break
    if msg_desc is None:
        return [f"message {msg_name!r} not found in {module_path}"]

    top_fields = _field_names(msg_desc)

    for col in schema.columns:
        ref = col.proto_field
        # Timestamp typing: a column is a timestamp iff its source field is an
        # OTLP *_unix_nano field (checked for synthetic columns too: the rule
        # is on the source field's name, which they still declare).
        is_unix_nano = ref.endswith(UNIX_NANO_SUFFIX)
        if is_unix_nano != (col.pa_type == TIMESTAMP):
            errors.append(
                f"{schema.signal}: column {col.name!r} (source {ref!r}) must "
                f"be typed {TIMESTAMP} if and only if its source field ends "
                f"in {UNIX_NANO_SUFFIX!r}; got {col.pa_type}"
            )
        # Composite / synthetic columns don't map to a single proto field
        # on the record message; they are resolved at transform time.
        if col.transform == "composite" or col.synthetic:
            continue
        # Oneof discriminator is synthetic.
        if ref == "metric_type":
            continue
        # Nested reference: walk into the parent message.
        if "." in ref:
            parent_name, child_name = ref.split(".", 1)
            parent = None
            for f in msg_desc.fields:
                if f.name == parent_name and f.message_type is not None:
                    parent = f.message_type
                    break
            if parent is None:
                errors.append(
                    f"{schema.signal}: column {col.name!r} references "
                    f"nested field {ref!r} but parent {parent_name!r} "
                    f"is not a message field on {msg_name}"
                )
            elif child_name not in _field_names(parent):
                errors.append(
                    f"{schema.signal}: column {col.name!r} references "
                    f"nested field {ref!r} but {child_name!r} not found "
                    f"on {parent.name}"
                )
            continue
        # Direct field reference.
        if ref not in top_fields:
            errors.append(
                f"{schema.signal}: column {col.name!r} references "
                f"proto field {ref!r} not found on {msg_name}"
            )
        elif is_unix_nano and (
            msg_desc.fields_by_name[ref].type != _FieldDescriptor.TYPE_FIXED64
        ):
            errors.append(
                f"{schema.signal}: column {col.name!r} source {ref!r} is a "
                f"*{UNIX_NANO_SUFFIX} field but not fixed64 on {msg_name}; "
                "the OTLP timestamp convention changed — review the mapping"
            )

    return errors


# Proto modules whose messages feed the generated tables: each signal's
# module plus the shared common/resource messages they embed.
TIME_GUARD_MODULES = [m for m, _ in PROTO_MODULES.values()] + [
    "opentelemetry.proto.common.v1.common_pb2",
    "opentelemetry.proto.resource.v1.resource_pb2",
]

# A field name with any of these words (``_``-separated) looks like it
# carries a time. Matched per word so ``aggregation_temporality`` does not.
_TIME_WORDS = re.compile(
    r"(?:^|_)(?:time|times|timestamp|timestamps|unix|epoch|date|"
    r"nano|nanos|micro|micros|milli|millis|second|seconds)(?:_|$)"
)


def check_time_fields(modules: list[str] = TIME_GUARD_MODULES) -> list[str]:
    """Guard: every time-like proto field must follow the OTLP timestamp
    convention (``fixed64`` named ``*_unix_nano``).

    The column typing rule (``*_unix_nano`` → ns timestamp) is only correct
    while that convention holds. If a future opentelemetry-proto adds, say,
    a ``*_unix_milli`` or a ``google.protobuf.Timestamp`` field, this fails
    the generator so the new encoding is mapped deliberately rather than
    landing as a plain integer column. Returns error strings (empty if OK).
    """
    errors: list[str] = []
    seen: set[str] = set()

    def walk(msg_desc) -> None:
        if msg_desc.full_name in seen:
            return
        seen.add(msg_desc.full_name)
        for f in msg_desc.fields:
            is_ts_msg = (
                f.message_type is not None
                and f.message_type.full_name == "google.protobuf.Timestamp"
            )
            if not (_TIME_WORDS.search(f.name) or is_ts_msg):
                continue
            if not (
                f.name.endswith(UNIX_NANO_SUFFIX)
                and f.type == _FieldDescriptor.TYPE_FIXED64
            ):
                errors.append(
                    f"{msg_desc.full_name}.{f.name}: time-like field outside "
                    f"the OTLP convention (fixed64 *{UNIX_NANO_SUFFIX}); "
                    "decide how it maps before regenerating"
                )
        for nested in msg_desc.nested_types:
            walk(nested)

    for module_path in modules:
        try:
            pb2 = _import_pb2(module_path)
        except ImportError as e:
            errors.append(f"cannot import {module_path}: {e}")
            continue
        for msg_desc in pb2.DESCRIPTOR.message_types_by_name.values():
            walk(msg_desc)
    return errors


# ---------------------------------------------------------------------------
# Code generation
# ---------------------------------------------------------------------------

HEADER = '''\
# AUTO-GENERATED by tools/generate_schemas.py — do not edit by hand.
# Source: opentelemetry-proto, {proto_message} ({proto_module}).
# Regenerate with: python tools/generate_schemas.py
'''


def _render_schema(schema: SignalSchema, proto_module: str) -> str:
    """Render one signal's schema as a Python module string."""
    lines: list[str] = []
    lines.append(HEADER.format(
        proto_message=schema.proto_message,
        proto_module=proto_module,
    ))
    lines.append("import infino\nimport pyarrow as pa\n")
    lines.append(f"TABLE_DEFAULT = {schema.table_default!r}\n")
    lines.append("SCHEMA = pa.schema([")
    for col in schema.columns:
        nullable = "True" if col.nullable else "False"
        comment = f"  # {col.description}" if col.description else ""
        lines.append(
            f'    pa.field({col.name!r}, pa.{col.pa_type}, '
            f'nullable={nullable}),{comment}'
        )
    lines.append("])\n")

    if schema.fts_fields:
        spec = "infino.IndexSpec()"
        for f in schema.fts_fields:
            spec += f'.fts({f!r})'
        lines.append(f"INDEX_SPEC = {spec}\n")
    else:
        lines.append("INDEX_SPEC = infino.IndexSpec()\n")

    # Column metadata for the transform layer (traceability).
    lines.append("# Column → proto field mapping (for the transform layer).")
    lines.append("COLUMN_SOURCES = {")
    for col in schema.columns:
        lines.append(f"    {col.name!r}: {col.proto_field!r},")
    lines.append("}\n")

    return "\n".join(lines)


def generate(out_dir: Path) -> list[Path]:
    """Generate all schema files into out_dir. Returns the written paths."""
    out_dir.mkdir(parents=True, exist_ok=True)
    written: list[Path] = []

    # Validate all mappings against the actual protos before writing anything.
    all_errors: list[str] = check_time_fields()
    for schema in ALL_SCHEMAS:
        all_errors.extend(validate_against_proto(schema.signal, schema))
    if all_errors:
        print("Schema validation failed:", file=sys.stderr)
        for e in all_errors:
            print(f"  - {e}", file=sys.stderr)
        sys.exit(1)

    for schema in ALL_SCHEMAS:
        module_path, _ = PROTO_MODULES[schema.signal]
        content = _render_schema(schema, module_path)
        path = out_dir / f"{schema.signal}.py"
        path.write_text(content)
        written.append(path)
        print(f"wrote {path}")

    # Write an __init__.py that re-exports the schemas.
    init_lines = [
        "from .logs import SCHEMA as LOGS_SCHEMA, INDEX_SPEC as LOGS_INDEX_SPEC",
        "from .metrics import SCHEMA as METRICS_SCHEMA, INDEX_SPEC as METRICS_INDEX_SPEC",
        "from .traces import SCHEMA as TRACES_SCHEMA, INDEX_SPEC as TRACES_INDEX_SPEC",
        "",
        "SCHEMAS = {",
        '    "logs": (LOGS_SCHEMA, LOGS_INDEX_SPEC),',
        '    "metrics": (METRICS_SCHEMA, METRICS_INDEX_SPEC),',
        '    "traces": (TRACES_SCHEMA, TRACES_INDEX_SPEC),',
        "}",
        "",
    ]
    init_path = out_dir / "__init__.py"
    init_path.write_text("\n".join(init_lines))
    written.append(init_path)
    print(f"wrote {init_path}")

    return written


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--out-dir",
        type=Path,
        default=Path("src/infino_otel/schemas"),
        help="Output directory for generated schema files",
    )
    args = parser.parse_args()
    generate(args.out_dir)


if __name__ == "__main__":
    main()
