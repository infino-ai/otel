"""Shared helpers for decoding OTLP proto values into Python/JSON.

These operate on proto message instances (from ``opentelemetry-proto``) and
return plain Python values. They are shared by the per-signal transform
modules.
"""

from __future__ import annotations

import json
from typing import Any

# ---------------------------------------------------------------------------
# AnyValue → Python
# ---------------------------------------------------------------------------


def anyvalue_to_python(av) -> Any:
    """Convert an OTLP ``AnyValue`` proto to a Python value.

    ``AnyValue`` is a oneof with seven variants. The mapping:

    ==============  ==========================
    proto variant   Python value
    ==============  ==========================
    string_value    str
    bool_value      bool
    int_value       int
    double_value    float
    bytes_value     base64 str
    array_value     list
    kvlist_value    dict
    ==============  ==========================

    An unset ``AnyValue`` (no variant set) returns ``None``.
    """
    if av is None:
        return None
    which = av.WhichOneof("value")
    if which is None:
        return None
    if which == "string_value":
        return av.string_value
    if which == "bool_value":
        return av.bool_value
    if which == "int_value":
        return int(av.int_value)
    if which == "double_value":
        return av.double_value
    if which == "bytes_value":
        import base64

        return base64.b64encode(av.bytes_value).decode("ascii")
    if which == "array_value":
        return [anyvalue_to_python(v) for v in av.array_value.values]
    if which == "kvlist_value":
        return {kv.key: anyvalue_to_python(kv.value) for kv in av.kvlist_value.values}
    # string_value_strindex (a rare, deprecated variant) — fall back to None.
    return None


def anyvalue_to_text(av) -> str:
    """Convert an ``AnyValue`` to a human-readable string (for the FTS ``body``
    column).

    Scalar variants render as their natural string form. Composite variants
    (array, kvlist, bytes) render as compact JSON so no information is lost in
    the searchable body.
    """
    if av is None:
        return ""
    which = av.WhichOneof("value")
    if which is None:
        return ""
    if which == "string_value":
        return av.string_value
    if which == "bool_value":
        return "true" if av.bool_value else "false"
    if which == "int_value":
        return str(int(av.int_value))
    if which == "double_value":
        return repr(av.double_value)
    # Composite / bytes: JSON-encode so the body stays searchable.
    return json.dumps(anyvalue_to_python(av), separators=(",", ":"))


# ---------------------------------------------------------------------------
# KeyValue list → dict
# ---------------------------------------------------------------------------


def kvlist_to_dict(kv_list) -> dict[str, Any]:
    """Convert a repeated ``KeyValue`` proto to a Python dict.

    Duplicate keys: last one wins (matches OTLP semantics for attributes).
    """
    result: dict[str, Any] = {}
    for kv in kv_list:
        result[kv.key] = anyvalue_to_python(kv.value)
    return result


def kvlist_to_json(kv_list) -> str | None:
    """Convert a repeated ``KeyValue`` proto to a compact JSON string.

    Returns ``None`` for an empty list (so the column is NULL, not ``"{}"``).
    """
    d = kvlist_to_dict(kv_list)
    if not d:
        return None
    return json.dumps(d, separators=(",", ":"), sort_keys=True)


# ---------------------------------------------------------------------------
# InstrumentationScope → JSON
# ---------------------------------------------------------------------------


def scope_to_json(scope) -> str | None:
    """Convert an ``InstrumentationScope`` proto to a compact JSON string.

    Returns ``None`` if the scope has no name, version, or attributes.
    """
    if scope is None:
        return None
    d: dict[str, Any] = {}
    if scope.name:
        d["name"] = scope.name
    if scope.version:
        d["version"] = scope.version
    attrs = kvlist_to_dict(scope.attributes)
    if attrs:
        d["attributes"] = attrs
    if not d:
        return None
    return json.dumps(d, separators=(",", ":"), sort_keys=True)


# ---------------------------------------------------------------------------
# Resource attributes → JSON
# ---------------------------------------------------------------------------


def resource_to_json(resource) -> str | None:
    """Convert a ``Resource`` proto's attributes to a compact JSON string.

    Returns ``None`` if the resource has no attributes.
    """
    if resource is None:
        return None
    return kvlist_to_json(resource.attributes)


# ---------------------------------------------------------------------------
# IDs
# ---------------------------------------------------------------------------


def bytes_to_hex(b: bytes) -> str | None:
    """Convert an OTLP ID (bytes) to a lowercase hex string.

    Returns ``None`` for an empty/absent ID (so the column is NULL).
    """
    if not b:
        return None
    return b.hex()
