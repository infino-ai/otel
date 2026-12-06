"""Tests for transform/traces.py: Span protos → Infino row dicts."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel import decode  # noqa: E402
from infino_otel.transform import transform_traces  # noqa: E402
from tests.helpers import rows_ns, load_fixture, j  # noqa: E402


def _rows() -> list[dict]:
    """Transform output as plain dicts (timestamps as int64 ns)."""
    rb = transform_traces(decode.decode("traces", load_fixture("traces")))
    return rows_ns(rb)


class TestTraceTransform:
    def test_row_count(self):
        assert len(_rows()) == 2

    def test_full_span(self):
        r = _rows()[0]
        assert r == {
            "timestamp": 1_700_000_000_000_000_000,
            "end_timestamp": 1_700_000_000_100_000_000,
            "name": "GET /api/users",
            "kind": 2,  # SPAN_KIND_SERVER
            "trace_id": "000102030405060708090a0b0c0d0e0f",
            "span_id": "0001020304050607",
            "parent_span_id": "08090a0b0c0d0e0f",
            "status_code": 1,  # STATUS_CODE_OK
            "status_message": None,
            "body": "GET /api/users | "
            + j({"http.method": "GET", "http.status_code": 200,
                 "http.url": "https://example.com/api/users"}),
            "attributes": j({
                "custom.attr": "not-in-body",
                "http.method": "GET",
                "http.status_code": 200,
                "http.url": "https://example.com/api/users",
            }),
            "events": j([{
                "attributes": {"exception.type": "TimeoutError"},
                "name": "exception",
                "time_unix_nano": 1_700_000_000_050_000_000,
            }]),
            "links": j([{
                "attributes": {"link.reason": "follow"},
                "span_id": "18191a1b1c1d1e1f",
                "trace_id": "202122232425262728292a2b2c2d2e2f",
                "trace_state": None,
            }]),
            "resource": j({"service.name": "fixture-svc"}),
            "scope": j({"name": "fixture-tracer", "version": "2.0"}),
        }

    def test_body_only_includes_key_attrs(self):
        """The body should include key attrs but NOT custom.attr."""
        r = _rows()[0]
        assert "http.method" in r["body"]
        assert "custom.attr" not in r["body"]

    def test_minimal_span(self):
        r = _rows()[1]
        assert r == {
            "timestamp": 1_700_000_001_000_000_000,
            "end_timestamp": 1_700_000_001_010_000_000,
            "name": "internal-op",
            "kind": None,
            "trace_id": "303132333435363738393a3b3c3d3e3f",
            "span_id": "28292a2b2c2d2e2f",
            "parent_span_id": None,
            "status_code": None,
            "status_message": None,
            "body": "internal-op",
            "attributes": None,
            "events": None,
            "links": None,
            "resource": j({"service.name": "fixture-svc"}),
            "scope": j({"name": "fixture-tracer", "version": "2.0"}),
        }


class TestTraceSchemaConformance:
    def test_keys_match_schema(self):
        from infino_otel.schemas.traces import SCHEMA

        expected_keys = {f.name for f in SCHEMA}
        for r in _rows():
            assert set(r.keys()) == expected_keys, (
                f"key mismatch: {set(r.keys()) ^ expected_keys}"
            )
