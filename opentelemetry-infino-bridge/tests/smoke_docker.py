"""Container-level end-to-end data-integrity smoke test.

Validates the *whole* Docker container (NATS boot, config render, daemon
boot, /metrics, and the full write path) — not just the daemon.

Assumes the container is already running (see the build/run steps in the
docstring below). This script publishes OTLP log payloads to the container's
NATS port from the host, waits for the daemon to append them, reads the rows
back out of the mounted Infino directory, and verifies integrity.

Build & run the container first:
    docker build -t infino-otel:dev .
    rm -rf /tmp/infino-docker-data && mkdir -p /tmp/infino-docker-data
    docker run -d --name infino-otel-test \
        -p 4222:4222 -p 8080:8080 \
        -v /tmp/infino-docker-data:/data \
        -e INFINO_URL=/data/infino \
        -e LOGS_TABLE=smoke_logs \
        -e METRICS_TABLE=smoke_metrics \
        -e TRACES_TABLE=smoke_traces \
        infino-otel:dev

Then run this test:
    .venv/bin/python tests/smoke_docker.py
"""
from __future__ import annotations

import asyncio
import json
import os
import sys
import time
import urllib.request
from pathlib import Path

import infino
import pyarrow as pa
import nats
from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.logs.v1 import logs_pb2

# Defaults match the container run command above.
NATS_URL = os.environ.get("NATS_SERVER_URL", "nats://127.0.0.1:4222")
INFINO_DIR = os.environ.get("INFINO_DIR", "/tmp/infino-docker-data/infino")
PROM_PORT = int(os.environ.get("PROMETHEUS_PORT", "8080"))
TABLE = "smoke_logs"

# Distinct, deterministic inputs. trace_id is 16 bytes -> 32 hex chars.
INPUTS = [
    {"body": "e2e-docker-alpha", "severity": logs_pb2.SEVERITY_NUMBER_INFO,
     "trace_id": bytes(range(16)), "resource": "svc-a"},
    {"body": "e2e-docker-beta", "severity": logs_pb2.SEVERITY_NUMBER_ERROR,
     "trace_id": bytes(range(16, 32)), "resource": "svc-b"},
    {"body": "e2e-docker-gamma", "severity": logs_pb2.SEVERITY_NUMBER_WARN,
     "trace_id": bytes(range(32, 48)), "resource": "svc-c"},
]
TS_NANO = 1_700_000_000_000_000_000


def _build_log_payload(inp: dict) -> bytes:
    req = logs_service_pb2.ExportLogsServiceRequest()
    rl = req.resource_logs.add()
    kv = rl.resource.attributes.add()
    kv.key = "service.name"
    kv.value.string_value = inp["resource"]
    sl = rl.scope_logs.add()
    lr = sl.log_records.add()
    lr.time_unix_nano = TS_NANO
    lr.body.string_value = inp["body"]
    lr.severity_number = inp["severity"]
    lr.trace_id = inp["trace_id"]
    return req.SerializeToString()


def _expected_row(inp: dict) -> dict:
    return {
        "body": inp["body"],
        "timestamp": TS_NANO,
        "severity_number": inp["severity"],
        "trace_id": inp["trace_id"].hex(),
        "resource": json.dumps({"service.name": inp["resource"]},
                               separators=(",", ":"), sort_keys=True),
    }


def _wait_sync(pred, timeout=30.0, interval=0.2):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return
        time.sleep(interval)
    raise AssertionError("timeout waiting for condition")


def _fetch_metrics() -> str:
    with urllib.request.urlopen(
        f"http://127.0.0.1:{PROM_PORT}/metrics", timeout=2
    ) as r:
        return r.read().decode()


def _metric_value(text: str, prefix: str) -> float:
    for line in text.splitlines():
        if line.startswith(prefix):
            return float(line.split()[-1])
    raise AssertionError(f"metric not found: {prefix!r}")


def _row_key(r: dict) -> tuple:
    return (r["body"], r["timestamp"], r["severity_number"],
            r["trace_id"], r["resource"])


def _read_back(db, table: str) -> list[dict]:
    if table not in db.list_tables():
        return []
    t = db.query_sql(f"SELECT * FROM {table}")
    cols = t.column_names
    # Timestamp columns (timestamp('ns', tz='UTC')) compare as int64 ns.
    col_vals = {
        c: (t[c].cast(pa.int64()) if pa.types.is_timestamp(t[c].type)
            else t[c]).to_pylist()
        for c in cols
    }
    return [{c: col_vals[c][i] for c in cols} for i in range(t.num_rows)]


def _rows_match(rows: list[dict]) -> bool:
    if len(rows) != len(INPUTS):
        return False
    expected = {_row_key(_expected_row(inp)) for inp in INPUTS}
    got = {_row_key(r) for r in rows}
    return got == expected


async def _publish():
    pub = await nats.connect(NATS_URL)
    js = pub.jetstream()
    try:
        for inp in INPUTS:
            await js.publish("otel_logs", _build_log_payload(inp))
    finally:
        await pub.close()


def smoke():
    print(f"[smoke-docker] nats: {NATS_URL}, infino dir: {INFINO_DIR}",
          flush=True)

    # Wait for the daemon's metrics endpoint to be up.
    def _server_up() -> bool:
        try:
            _fetch_metrics()
            return True
        except Exception:
            return False

    _wait_sync(_server_up, timeout=30.0)
    print("[smoke-docker] daemon /metrics is up", flush=True)

    # Publish one payload per input record.
    asyncio.run(_publish())
    print(f"[smoke-docker] published {len(INPUTS)} log records", flush=True)

    # Wait until the daemon reports having appended all rows.
    def _rows_appended() -> bool:
        return _metric_value(
            _fetch_metrics(),
            f'infino_otel_infino_rows_appended_total{{signal="logs"}}',
        ) >= len(INPUTS)

    _wait_sync(_rows_appended, timeout=30.0)
    print(f"[smoke-docker] /metrics reports {len(INPUTS)} rows appended",
          flush=True)

    # Read the data back out of Infino and verify integrity.
    db = infino.connect(INFINO_DIR)
    _wait_sync(lambda: _rows_match(_read_back(db, TABLE)), timeout=30.0)
    rows = _read_back(db, TABLE)
    print(f"[smoke-docker] read back {len(rows)} rows from Infino", flush=True)

    assert len(rows) == len(INPUTS), \
        f"expected {len(INPUTS)} rows, got {len(rows)}"

    expected = {_row_key(_expected_row(inp)) for inp in INPUTS}
    got = {_row_key(r) for r in rows}
    missing = expected - got
    extra = got - expected
    assert not missing, f"missing expected rows: {missing}"
    assert not extra, f"unexpected rows: {extra}"

    sample = next(r for r in rows if r["body"] == "e2e-docker-alpha")
    assert sample["resource"] == json.dumps(
        {"service.name": "svc-a"}, separators=(",", ":"), sort_keys=True)
    assert sample["trace_id"] == bytes(range(16)).hex()

    print("--- read-back rows (body / severity / trace_id / resource) ---")
    for r in sorted(rows, key=lambda r: r["body"]):
        print(f"  {r['body']!r} sev={r['severity_number']} "
              f"trace={r['trace_id'][:8]}… resource={r['resource']}")

    print("\nCONTAINER E2E INTEGRITY OK", flush=True)


if __name__ == "__main__":
    smoke()
