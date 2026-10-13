"""Tests for decode.py: OTLP/Protobuf bytes → typed proto records."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel import decode  # noqa: E402
from tests.helpers import load_fixture  # noqa: E402


class TestDecodeCounts:
    """The decoder should produce the expected number of records."""

    def test_logs(self):
        records = decode.decode("logs", load_fixture("logs"))
        assert len(records) == 10

    def test_traces(self):
        records = decode.decode("traces", load_fixture("traces"))
        assert len(records) == 2

    def test_metrics(self):
        records = decode.decode("metrics", load_fixture("metrics"))
        assert len(records) == 6


class TestDecodeStructure:
    """Each record should carry its resource and scope context."""

    def test_log_record_type(self):
        records = decode.decode("logs", load_fixture("logs"))
        for r in records:
            assert r.record.DESCRIPTOR.name == "LogRecord"
            assert r.resource is not None
            assert r.scope is not None

    def test_span_record_type(self):
        records = decode.decode("traces", load_fixture("traces"))
        for r in records:
            assert r.record.DESCRIPTOR.name == "Span"
            assert r.resource is not None
            assert r.scope is not None

    def test_metric_record_type(self):
        records = decode.decode("metrics", load_fixture("metrics"))
        for r in records:
            assert r.record.DESCRIPTOR.name == "Metric"
            assert r.resource is not None
            assert r.scope is not None

    def test_resource_context_preserved(self):
        """Records from different resources should carry distinct resource
        attributes."""
        records = decode.decode("logs", load_fixture("logs"))
        # Record 0 is from fixture-svc, record 9 is from other-svc.
        res0 = {kv.key: kv.value.string_value for kv in records[0].resource.attributes}
        res9 = {kv.key: kv.value.string_value for kv in records[9].resource.attributes}
        assert res0["service.name"] == "fixture-svc"
        assert res9["service.name"] == "other-svc"


class TestDecodeErrors:
    def test_unknown_signal(self):
        with pytest.raises(ValueError, match="unknown signal"):
            decode.decode("bogus", b"")

    def test_invalid_proto_bytes(self):
        """Garbage bytes should raise (proto parse error), not silently pass."""
        with pytest.raises(Exception):
            decode.decode("logs", b"\xff\xff\xff\xff not proto")

    def test_empty_bytes(self):
        """Empty bytes decode to zero records (valid empty request)."""
        assert decode.decode("logs", b"") == []
        assert decode.decode("traces", b"") == []
        assert decode.decode("metrics", b"") == []
