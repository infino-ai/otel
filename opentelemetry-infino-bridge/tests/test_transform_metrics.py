"""Tests for transform/metrics.py: Metric protos → Infino row dicts.

Metrics fan out: one row per data point. The fixture has 6 metrics yielding
7 rows (the last gauge has 2 data points).
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel import decode  # noqa: E402
from infino_otel.transform import transform_metrics  # noqa: E402
from tests.helpers import rows_ns, load_fixture, j  # noqa: E402


def _rows() -> list[dict]:
    """Transform output as plain dicts (timestamps as int64 ns)."""
    rb = transform_metrics(decode.decode("metrics", load_fixture("metrics")))
    return rows_ns(rb)


class TestMetricTransform:
    def test_row_count_fanout(self):
        # 6 metrics, but gauge.multi has 2 data points → 7 rows.
        assert len(_rows()) == 7

    def test_gauge_double(self):
        r = _rows()[0]
        assert r == {
            "name": "gauge.temp",
            "description": "Current temperature",
            "unit": "celsius",
            "metric_type": "gauge",
            "is_monotonic": None,
            "aggregation_temporal": None,
            "timestamp": 1_700_000_000_000_000_000,
            "value": 21.5,
            "count": None,
            "sum": None,
            "bucket_counts": None,
            "bounds": None,
            "quantiles": None,
            "attributes": j({"host": "web-1"}),
            "resource": j({"service.name": "fixture-svc"}),
            "scope": j({"name": "fixture-meter"}),
        }

    def test_sum_int_monotonic(self):
        r = _rows()[1]
        assert r["name"] == "sum.requests"
        assert r["metric_type"] == "sum"
        assert r["is_monotonic"] is True
        assert r["aggregation_temporal"] == 2  # CUMULATIVE
        assert r["value"] == 1234  # as_int
        assert r["count"] is None
        assert r["sum"] is None
        assert r["attributes"] == j({"method": "GET"})

    def test_histogram(self):
        import json

        r = _rows()[2]
        assert r["name"] == "hist.latency"
        assert r["metric_type"] == "histogram"
        assert r["count"] == 100
        assert r["sum"] == 5000.0
        # json.dumps of a list of ints uses default separators (space after comma).
        assert r["bucket_counts"] == json.dumps([10, 20, 30, 40])
        assert r["bounds"] == json.dumps([100.0, 200.0, 300.0])
        assert r["value"] is None
        assert r["quantiles"] is None

    def test_exponential_histogram(self):
        r = _rows()[3]
        assert r["name"] == "exp_hist.size"
        assert r["metric_type"] == "exp_hist"
        assert r["count"] == 50
        assert r["sum"] == 2500.0
        bc = r["bucket_counts"]
        assert bc is not None
        # Verify structure: scale, positive/negative buckets.
        import json
        parsed = json.loads(bc)
        assert parsed["scale"] == 1
        assert parsed["positive"] == {"offset": -2, "bucket_counts": [5, 10, 15, 20]}
        assert parsed["negative"] == {"offset": 0, "bucket_counts": [1, 2]}

    def test_summary(self):
        r = _rows()[4]
        assert r["name"] == "summary.response"
        assert r["metric_type"] == "summary"
        assert r["count"] == 200
        assert r["sum"] == 10000.0
        q = r["quantiles"]
        assert q is not None
        import json
        parsed = json.loads(q)
        assert parsed == [
            {"quantile": 0.5, "value": 25.0},
            {"quantile": 0.99, "value": 150.0},
        ]
        assert r["bucket_counts"] is None
        assert r["bounds"] is None

    def test_gauge_fanout_two_datapoints(self):
        """A gauge with 2 data points yields 2 rows."""
        r0, r1 = _rows()[5], _rows()[6]
        assert r0["name"] == r1["name"] == "gauge.multi"
        assert r0["value"] == 1.0
        assert r1["value"] == 2.0
        assert r0["attributes"] == j({"region": "us"})
        assert r1["attributes"] == j({"region": "eu"})


class TestMetricSchemaConformance:
    def test_keys_match_schema(self):
        from infino_otel.schemas.metrics import SCHEMA

        expected_keys = {f.name for f in SCHEMA}
        for r in _rows():
            assert set(r.keys()) == expected_keys, (
                f"key mismatch: {set(r.keys()) ^ expected_keys}"
            )
