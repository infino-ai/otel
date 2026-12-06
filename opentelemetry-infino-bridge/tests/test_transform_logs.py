"""Tests for transform/logs.py: LogRecord protos → Infino row dicts."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel import decode  # noqa: E402
from infino_otel.transform import transform_logs  # noqa: E402
from tests.helpers import rows_ns, load_fixture, j  # noqa: E402


def _rows() -> list[dict]:
    """Transform output as plain dicts (timestamps as int64 ns)."""
    rb = transform_logs(decode.decode("logs", load_fixture("logs")))
    return rows_ns(rb)


class TestLogTransform:
    def test_row_count(self):
        assert len(_rows()) == 10

    def test_string_body_full_context(self):
        r = _rows()[0]
        assert r == {
            "timestamp": 1_700_000_000_000_000_000,
            "observed_timestamp": 1_700_000_000_000_500_000,
            "severity_number": 17,  # SEVERITY_NUMBER_ERROR
            "severity_text": "ERROR",
            "body": "database connection failed",
            "trace_id": "000102030405060708090a0b0c0d0e0f",
            "span_id": "0001020304050607",
            "event_name": None,
            "attributes": j({"db.system": "postgres", "retry.count": 3}),
            "resource": j({"service.name": "fixture-svc", "service.version": "1.2.3"}),
            "scope": j({"name": "fixture-scope", "version": "0.1.0"}),
        }

    def test_int_body(self):
        r = _rows()[1]
        assert r["body"] == "42"
        assert r["severity_number"] == 9  # SEVERITY_NUMBER_INFO
        assert r["severity_text"] == "INFO"
        assert r["trace_id"] is None
        assert r["attributes"] is None

    def test_double_body(self):
        assert _rows()[2]["body"] == "3.14"

    def test_bool_body(self):
        assert _rows()[3]["body"] == "true"

    def test_bytes_body_base64_json(self):
        # b"\x00\x01\x02" → base64 "AAEC" → JSON string '"AAEC"'
        assert _rows()[4]["body"] == '"AAEC"'

    def test_array_body_json(self):
        assert _rows()[5]["body"] == j([1, "two", 3.0])

    def test_kvlist_body_json(self):
        assert _rows()[6]["body"] == j({"k": "v"})

    def test_empty_body(self):
        assert _rows()[7]["body"] == ""

    def test_event_name(self):
        r = _rows()[8]
        assert r["body"] == "user logged in"
        assert r["event_name"] == "login"
        assert r["trace_id"] is None

    def test_second_resource(self):
        """Record from a different resource carries that resource's attrs,
        and an empty scope serializes to None."""
        r = _rows()[9]
        assert r["body"] == "hello from other-svc"
        assert r["resource"] == j({"service.name": "other-svc"})
        assert r["scope"] is None


class TestLogSchemaConformance:
    """Every row must have exactly the keys in schemas/logs.py SCHEMA."""

    def test_keys_match_schema(self):
        from infino_otel.schemas.logs import SCHEMA

        expected_keys = {f.name for f in SCHEMA}
        for r in _rows():
            assert set(r.keys()) == expected_keys, (
                f"key mismatch: {set(r.keys()) ^ expected_keys}"
            )


def _one_log(time_ns: int, observed_ns: int):
    """Transform a single LogRecord with the given event/observed times."""
    from opentelemetry.proto.collector.logs.v1 import logs_service_pb2

    req = logs_service_pb2.ExportLogsServiceRequest()
    lr = req.resource_logs.add().scope_logs.add().log_records.add()
    lr.time_unix_nano = time_ns
    lr.observed_time_unix_nano = observed_ns
    lr.body.string_value = "x"
    rb = transform_logs(decode.decode("logs", req.SerializeToString()))
    return rb, rows_ns(rb)[0]


class TestLogTimestamps:
    """OTLP *_unix_nano → timestamp('ns', tz='UTC'), values unchanged."""

    def test_columns_are_utc_ns_timestamps(self):
        import pyarrow as pa

        rb, _ = _one_log(1, 2)
        for name in ("timestamp", "observed_timestamp"):
            assert rb.schema.field(name).type == pa.timestamp("ns", tz="UTC")

    def test_sub_microsecond_precision_kept(self):
        _, r = _one_log(1_700_000_000_000_000_123, 1_700_000_000_000_000_456)
        assert r["timestamp"] == 1_700_000_000_000_000_123
        assert r["observed_timestamp"] == 1_700_000_000_000_000_456

    def test_unknown_event_time_falls_back_to_observed(self):
        # OTLP 0 = unknown; the OTel logs data model says use observed time.
        _, r = _one_log(0, 1_700_000_000_000_000_789)
        assert r["timestamp"] == 1_700_000_000_000_000_789
        assert r["observed_timestamp"] == 1_700_000_000_000_000_789

    def test_both_times_unknown(self):
        # Nothing to fall back to: the non-nullable column keeps 0 (epoch).
        _, r = _one_log(0, 0)
        assert r["timestamp"] == 0
        assert r["observed_timestamp"] is None
