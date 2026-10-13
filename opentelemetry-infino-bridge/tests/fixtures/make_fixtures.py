"""Build synthetic OTLP/Protobuf fixtures for decode/transform tests.

Each builder returns the serialized bytes of an ``Export*ServiceRequest`` —
exactly the wire format the OTel NATS exporter publishes. The corresponding
expected rows are asserted in the test modules.

Run directly to (re)generate the .bin files under tests/fixtures/:
    python tests/fixtures/make_fixtures.py
"""

from __future__ import annotations

from pathlib import Path

from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2
from opentelemetry.proto.common.v1 import common_pb2
from opentelemetry.proto.logs.v1 import logs_pb2
from opentelemetry.proto.metrics.v1 import metrics_pb2
from opentelemetry.proto.resource.v1 import resource_pb2
from opentelemetry.proto.trace.v1 import trace_pb2

FIXTURES_DIR = Path(__file__).resolve().parent


def _kv(key: str, value) -> common_pb2.KeyValue:
    """Build a KeyValue from a Python value (str/int/float/bool/list/dict)."""
    kv = common_pb2.KeyValue(key=key)
    if isinstance(value, bool):
        kv.value.bool_value = value
    elif isinstance(value, int):
        kv.value.int_value = value
    elif isinstance(value, float):
        kv.value.double_value = value
    elif isinstance(value, str):
        kv.value.string_value = value
    elif isinstance(value, (list, tuple)):
        for v in value:
            _fill_anyvalue(kv.value.array_value.values.add(), v)
    elif isinstance(value, dict):
        for k, v in value.items():
            inner = kv.value.kvlist_value.values.add()
            inner.key = k
            _fill_anyvalue(inner.value, v)
    else:
        raise TypeError(f"unsupported value type: {type(value)}")
    return kv


def _fill_anyvalue(av: common_pb2.AnyValue, value) -> None:
    if isinstance(value, bool):
        av.bool_value = value
    elif isinstance(value, int):
        av.int_value = value
    elif isinstance(value, float):
        av.double_value = value
    elif isinstance(value, str):
        av.string_value = value
    elif isinstance(value, (list, tuple)):
        for v in value:
            _fill_anyvalue(av.array_value.values.add(), v)
    elif isinstance(value, dict):
        for k, v in value.items():
            inner = av.kvlist_value.values.add()
            inner.key = k
            _fill_anyvalue(inner.value, v)
    else:
        raise TypeError(f"unsupported value type: {type(value)}")


def _resource(attrs: dict) -> resource_pb2.Resource:
    return resource_pb2.Resource(attributes=[_kv(k, v) for k, v in attrs.items()])


def _scope(name: str = "", version: str = "", attrs: dict | None = None):
    return common_pb2.InstrumentationScope(
        name=name, version=version, attributes=[_kv(k, v) for k, v in (attrs or {}).items()]
    )


# ---------------------------------------------------------------------------
# Logs
# ---------------------------------------------------------------------------


def build_logs() -> bytes:
    """A logs payload exercising every AnyValue body variant plus attributes."""
    req = logs_service_pb2.ExportLogsServiceRequest()

    # --- resource 1, scope 1 ---
    rl1 = req.resource_logs.add()
    rl1.resource.CopyFrom(_resource({"service.name": "fixture-svc", "service.version": "1.2.3"}))
    sl = rl1.scope_logs.add()
    sl.scope.CopyFrom(_scope("fixture-scope", "0.1.0"))

    # 1. String body, full context.
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_000_000_000_000
    lr.observed_time_unix_nano = 1_700_000_000_000_500_000
    lr.severity_number = logs_pb2.SEVERITY_NUMBER_ERROR
    lr.severity_text = "ERROR"
    lr.body.string_value = "database connection failed"
    lr.trace_id = bytes(range(16))
    lr.span_id = bytes(range(8))
    lr.attributes.add().CopyFrom(_kv("db.system", "postgres"))
    lr.attributes.add().CopyFrom(_kv("retry.count", 3))

    # 2. Int body.
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_001_000_000_000
    lr.severity_number = logs_pb2.SEVERITY_NUMBER_INFO
    lr.severity_text = "INFO"
    lr.body.int_value = 42

    # 3. Double body.
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_002_000_000_000
    lr.body.double_value = 3.14

    # 4. Bool body.
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_003_000_000_000
    lr.body.bool_value = True

    # 5. Bytes body (→ base64 in JSON text form).
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_004_000_000_000
    lr.body.bytes_value = b"\x00\x01\x02"

    # 6. Array body (→ JSON text form).
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_005_000_000_000
    for v in (1, "two", 3.0):
        _fill_anyvalue(lr.body.array_value.values.add(), v)

    # 7. Kvlist body (→ JSON text form).
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_006_000_000_000
    inner = lr.body.kvlist_value.values.add()
    inner.key = "k"
    inner.value.string_value = "v"

    # 8. Empty body (no variant set) → body == "".
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_007_000_000_000

    # 9. event_name set, no trace context.
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_008_000_000_000
    lr.body.string_value = "user logged in"
    lr.event_name = "login"

    # --- resource 2 (different service), empty scope ---
    rl2 = req.resource_logs.add()
    rl2.resource.CopyFrom(_resource({"service.name": "other-svc"}))
    sl2 = rl2.scope_logs.add()
    sl2.scope.CopyFrom(_scope())  # empty scope
    lr = sl2.log_records.add()
    lr.time_unix_nano = 1_700_000_009_000_000_000
    lr.body.string_value = "hello from other-svc"

    return req.SerializeToString()


# ---------------------------------------------------------------------------
# Traces
# ---------------------------------------------------------------------------


def build_traces() -> bytes:
    """A traces payload with a rich span (events, links, status, attrs)."""
    req = trace_service_pb2.ExportTraceServiceRequest()

    rs = req.resource_spans.add()
    rs.resource.CopyFrom(_resource({"service.name": "fixture-svc"}))
    ss = rs.scope_spans.add()
    ss.scope.CopyFrom(_scope("fixture-tracer", "2.0"))

    # Span 1: full-featured.
    span = ss.spans.add()
    span.trace_id = bytes(range(16))
    span.span_id = bytes(range(8))
    span.parent_span_id = bytes(range(8, 16))
    span.name = "GET /api/users"
    span.kind = 2  # SPAN_KIND_SERVER
    span.start_time_unix_nano = 1_700_000_000_000_000_000
    span.end_time_unix_nano = 1_700_000_000_100_000_000
    span.attributes.add().CopyFrom(_kv("http.method", "GET"))
    span.attributes.add().CopyFrom(_kv("http.url", "https://example.com/api/users"))
    span.attributes.add().CopyFrom(_kv("http.status_code", 200))
    span.attributes.add().CopyFrom(_kv("custom.attr", "not-in-body"))
    span.status.code = 1  # STATUS_CODE_OK
    # event
    ev = span.events.add()
    ev.name = "exception"
    ev.time_unix_nano = 1_700_000_000_050_000_000
    ev.attributes.add().CopyFrom(_kv("exception.type", "TimeoutError"))
    # link
    link = span.links.add()
    link.trace_id = bytes(range(32, 48))
    link.span_id = bytes(range(24, 32))
    link.attributes.add().CopyFrom(_kv("link.reason", "follow"))

    # Span 2: minimal (no parent, no status, no events/links).
    span = ss.spans.add()
    span.trace_id = bytes(range(48, 64))
    span.span_id = bytes(range(40, 48))
    span.name = "internal-op"
    span.start_time_unix_nano = 1_700_000_001_000_000_000
    span.end_time_unix_nano = 1_700_000_001_010_000_000

    return req.SerializeToString()


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------


def build_metrics() -> bytes:
    """A metrics payload with all five metric types."""
    req = metrics_service_pb2.ExportMetricsServiceRequest()

    rm = req.resource_metrics.add()
    rm.resource.CopyFrom(_resource({"service.name": "fixture-svc"}))
    sm = rm.scope_metrics.add()
    sm.scope.CopyFrom(_scope("fixture-meter"))

    # 1. Gauge (double data point).
    m = sm.metrics.add()
    m.name = "gauge.temp"
    m.unit = "celsius"
    m.description = "Current temperature"
    dp = m.gauge.data_points.add()
    dp.time_unix_nano = 1_700_000_000_000_000_000
    dp.as_double = 21.5
    dp.attributes.add().CopyFrom(_kv("host", "web-1"))

    # 2. Sum (int data point, monotonic, cumulative).
    m = sm.metrics.add()
    m.name = "sum.requests"
    m.unit = "{request}"
    m.sum.is_monotonic = True
    m.sum.aggregation_temporality = metrics_pb2.AGGREGATION_TEMPORALITY_CUMULATIVE
    dp = m.sum.data_points.add()
    dp.time_unix_nano = 1_700_000_000_000_000_000
    dp.as_int = 1234
    dp.attributes.add().CopyFrom(_kv("method", "GET"))

    # 3. Histogram (explicit bounds).
    m = sm.metrics.add()
    m.name = "hist.latency"
    m.unit = "ms"
    dp = m.histogram.data_points.add()
    dp.time_unix_nano = 1_700_000_000_000_000_000
    dp.count = 100
    dp.sum = 5000.0
    dp.bucket_counts.extend([10, 20, 30, 40])
    dp.explicit_bounds.extend([100.0, 200.0, 300.0])

    # 4. Exponential histogram.
    m = sm.metrics.add()
    m.name = "exp_hist.size"
    m.unit = "bytes"
    dp = m.exponential_histogram.data_points.add()
    dp.time_unix_nano = 1_700_000_000_000_000_000
    dp.count = 50
    dp.sum = 2500.0
    dp.scale = 1
    dp.positive.offset = -2
    dp.positive.bucket_counts.extend([5, 10, 15, 20])
    dp.negative.offset = 0
    dp.negative.bucket_counts.extend([1, 2])

    # 5. Summary (quantiles).
    m = sm.metrics.add()
    m.name = "summary.response"
    m.unit = "ms"
    dp = m.summary.data_points.add()
    dp.time_unix_nano = 1_700_000_000_000_000_000
    dp.count = 200
    dp.sum = 10000.0
    q = dp.quantile_values.add()
    q.quantile = 0.5
    q.value = 25.0
    q = dp.quantile_values.add()
    q.quantile = 0.99
    q.value = 150.0

    # 6. Gauge with two data points (fan-out test).
    m = sm.metrics.add()
    m.name = "gauge.multi"
    dp = m.gauge.data_points.add()
    dp.time_unix_nano = 1_700_000_000_000_000_000
    dp.as_double = 1.0
    dp.attributes.add().CopyFrom(_kv("region", "us"))
    dp = m.gauge.data_points.add()
    dp.time_unix_nano = 1_700_000_000_000_000_000
    dp.as_double = 2.0
    dp.attributes.add().CopyFrom(_kv("region", "eu"))

    return req.SerializeToString()


def main() -> None:
    FIXTURES_DIR.mkdir(parents=True, exist_ok=True)
    fixtures = {
        "logs.bin": build_logs(),
        "traces.bin": build_traces(),
        "metrics.bin": build_metrics(),
    }
    for name, data in fixtures.items():
        path = FIXTURES_DIR / name
        path.write_bytes(data)
        print(f"wrote {path} ({len(data)} bytes)")


if __name__ == "__main__":
    main()
