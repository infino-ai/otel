"""End-to-end data-integrity smoke test for the daemon.

Runs the *real* daemon (``infino_otel.main``) in a **subprocess** — exactly how
it runs in the container — against a real NATS JetStream and a real Infino
engine on a temp local path, then verifies the data that comes *out* of Infino
matches the OTLP data that went *in* (not just the /metrics counts).

Flow:
    purge otel-stream + delete stale daemon durables (clean slate on a
    server that survives across runs)
    -> spawn daemon subprocess (Infino -> temp dir, NATS -> test server)
    -> publish OTLP log payloads (distinct body/severity/trace_id + resource)
    -> daemon: JetStream -> decode -> transform -> Batcher -> InfinoSink
    -> read rows back from Infino (separate connect() to the same path)
    -> assert each input record round-trips to the expected row
    -> SIGTERM the daemon (graceful shutdown) and confirm it exits cleanly

Run with a throwaway NATS up on 4223 (never the live stack's server: this
script purges its ``otel-stream``):
    docker run -d --name infino-otel-nats-test -p 4223:4222 nats:2-alpine -js
    NATS_SERVER_URL=nats://127.0.0.1:4223 .venv/bin/python tests/smoke_main.py
    docker rm -f infino-otel-nats-test
"""
from __future__ import annotations

import asyncio
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import infino  # noqa: E402
import pyarrow as pa  # noqa: E402
import nats  # noqa: E402
from opentelemetry.proto.collector.logs.v1 import logs_service_pb2  # noqa: E402
from opentelemetry.proto.logs.v1 import logs_pb2  # noqa: E402

from infino_otel.consumer import DURABLE_BY_SIGNAL, STREAM_NAME  # noqa: E402

REPO_ROOT = Path(__file__).resolve().parent.parent


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


# ---------------------------------------------------------------------------
# Input records + expected rows
# ---------------------------------------------------------------------------

# Distinct, deterministic inputs. trace_id is 16 bytes -> 32 hex chars.
INPUTS = [
    {"body": "e2e-log-alpha", "severity": logs_pb2.SEVERITY_NUMBER_INFO,
     "trace_id": bytes(range(16)), "resource": "svc-a"},
    {"body": "e2e-log-beta", "severity": logs_pb2.SEVERITY_NUMBER_ERROR,
     "trace_id": bytes(range(16, 32)), "resource": "svc-b"},
    {"body": "e2e-log-gamma", "severity": logs_pb2.SEVERITY_NUMBER_WARN,
     "trace_id": bytes(range(32, 48)), "resource": "svc-c"},
]
TS_NANO = 1_700_000_000_000_000_000


def _build_log_payload(inp: dict) -> bytes:
    """Serialize an ExportLogsServiceRequest with a single log record."""
    req = logs_service_pb2.ExportLogsServiceRequest()
    rl = req.resource_logs.add()
    kv = rl.resource.attributes.add()
    kv.key = "service.name"
    kv.value.string_value = inp["resource"]
    sl = rl.scope_logs.add()
    lr = sl.log_records.add()
    lr.time_unix_nano = TS_NANO
    # Ingest stamp: the collector fills this in production; without it the
    # observed_timestamp column is all-null and the message-age hook (and
    # this smoke's assertion on it) would never fire.
    lr.observed_time_unix_nano = time.time_ns()
    lr.body.string_value = inp["body"]
    lr.severity_number = inp["severity"]
    lr.trace_id = inp["trace_id"]
    return req.SerializeToString()


def _expected_row(inp: dict) -> dict:
    """The row the transform should produce for one input record.

    The transform emits compact, key-sorted JSON for the resource column
    (see otlp.kvlist_to_json), so match that exactly.
    """
    return {
        "body": inp["body"],
        "timestamp": TS_NANO,
        "severity_number": inp["severity"],
        "trace_id": inp["trace_id"].hex(),
        "resource": json.dumps({"service.name": inp["resource"]},
                               separators=(",", ":"), sort_keys=True),
    }


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _wait_sync(pred, timeout=20.0, interval=0.1):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return
        time.sleep(interval)
    raise AssertionError("timeout waiting for condition")


def _fetch_metrics(prom_port: int) -> str:
    with urllib.request.urlopen(
        f"http://127.0.0.1:{prom_port}/metrics", timeout=2
    ) as r:
        return r.read().decode()


def _metric_value(text: str, prefix: str) -> float:
    for line in text.splitlines():
        if line.startswith(prefix):
            return float(line.split()[-1])
    raise AssertionError(f"metric not found: {prefix!r}")


def _row_key(r: dict) -> tuple:
    """Hashable identity of the columns we verify (order-insensitive compare)."""
    return (r["body"], r["timestamp"], r["severity_number"],
            r["trace_id"], r["resource"])


def _rows_match(rows: list[dict]) -> bool:
    """True once the read-back rows exactly match the expected input rows."""
    if len(rows) != len(INPUTS):
        return False
    expected = {_row_key(_expected_row(inp)) for inp in INPUTS}
    got = {_row_key(r) for r in rows}
    return got == expected


def _read_back(db, table: str) -> list[dict]:
    """Read all rows back from Infino as plain dicts."""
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


async def _clean_stream(nats_url: str) -> None:
    """Purge ``otel-stream`` and delete the daemon's durable consumers.

    The smoke asserts the daemon ingested *exactly* the records it published
    in this run. With the old Limits retention, a NATS server that survives
    across runs accumulates acked but never-deleted messages (Limits
    retention does not delete on ack — by design, on any version), and a
    fresh daemon with fresh durables would re-consume the whole backlog and
    re-append it, breaking the exact-match assertion. The stream now uses
    WorkQueue retention (acked data is deleted server-side on ack, so the
    stream self-bounds), but purging and dropping the durables first still
    guarantees a clean slate (the same isolation as the test_consumer.py
    fixture).
    """
    nc = await nats.connect(nats_url)
    try:
        jsm = nc.jsm()
        for durable in DURABLE_BY_SIGNAL.values():
            try:
                await jsm.delete_consumer(STREAM_NAME, durable)
            except Exception:
                pass  # not created yet
        try:
            await nc.jetstream().purge_stream(STREAM_NAME)
        except Exception:
            pass  # stream not created yet
    finally:
        await nc.close()


# ---------------------------------------------------------------------------
# Smoke
# ---------------------------------------------------------------------------

def smoke():
    nats_url = os.environ.get("NATS_SERVER_URL", "nats://127.0.0.1:4222")
    prom_port = _free_port()
    data_dir = tempfile.mkdtemp(prefix="infino-e2e-")
    table = "smoke_logs"
    print(f"[smoke] infino data dir: {data_dir}", flush=True)
    print(f"[smoke] nats: {nats_url}, prometheus: {prom_port}", flush=True)

    # Purge the stream and drop stale durables so the daemon only ingests
    # the records published by this run (see _clean_stream for why).
    asyncio.run(_clean_stream(nats_url))
    print("[smoke] stream purged, stale durables deleted", flush=True)

    # --- Spawn the real daemon as a subprocess ---------------------------
    env = dict(os.environ)
    env.update(
        INFINO_URL=data_dir,
        LOGS_TABLE=table,
        METRICS_TABLE="smoke_metrics",
        TRACES_TABLE="smoke_traces",
        NATS_URL=nats_url,
        PROMETHEUS_PORT=str(prom_port),
        BATCH_IDLE_TIMEOUT_S="0.3",
        POLL_INTERVAL_S="0.05",
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "infino_otel.main"],
        cwd=str(REPO_ROOT / "src"),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    print("[smoke] daemon subprocess started", flush=True)

    try:
        # Wait for the metrics server (i.e. the daemon is up and subscribed).
        def _server_up() -> bool:
            try:
                _fetch_metrics(prom_port)
                return True
            except Exception:
                return False

        _wait_sync(_server_up, timeout=20.0)
        print("[smoke] metrics server up", flush=True)

        # Publish one payload per input record.
        import asyncio as _asyncio
        async def _publish():
            pub = await nats.connect(nats_url)
            js = pub.jetstream()
            try:
                for inp in INPUTS:
                    await js.publish("otel_logs", _build_log_payload(inp))
            finally:
                await pub.close()
        _asyncio.run(_publish())
        print(f"[smoke] published {len(INPUTS)} log records", flush=True)

        # Wait until the daemon reports having appended all rows.
        def _rows_appended() -> bool:
            return _metric_value(
                _fetch_metrics(prom_port),
                f'infino_otel_infino_rows_appended_total{{signal="logs"}}',
            ) >= len(INPUTS)

        _wait_sync(_rows_appended, timeout=20.0)
        print(f"[smoke] /metrics reports {len(INPUTS)} rows appended", flush=True)

        # --- Read the data back out of Infino and verify integrity --------
        db = infino.connect(data_dir)
        _wait_sync(lambda: _rows_match(_read_back(db, table)), timeout=20.0)
        rows = _read_back(db, table)
        print(f"[smoke] read back {len(rows)} rows from Infino", flush=True)

        # 1. Row count matches (no loss, no duplication).
        assert len(rows) == len(INPUTS), \
            f"expected {len(INPUTS)} rows, got {len(rows)}"

        # 2. Every input record round-trips to the expected row (as a set,
        #    since JetStream/Infino don't guarantee ordering).
        expected = {_row_key(_expected_row(inp)) for inp in INPUTS}
        got = {_row_key(r) for r in rows}
        missing = expected - got
        extra = got - expected
        assert not missing, f"missing expected rows: {missing}"
        assert not extra, f"unexpected rows: {extra}"

        # 3. Spot-check one full row for readability.
        sample = next(r for r in rows if r["body"] == "e2e-log-alpha")
        assert sample["resource"] == json.dumps(
            {"service.name": "svc-a"}, separators=(",", ":"), sort_keys=True)
        assert sample["trace_id"] == bytes(range(16)).hex()

        print("--- read-back rows (body / severity / trace_id / resource) ---")
        for r in sorted(rows, key=lambda r: r["body"]):
            print(f"  {r['body']!r} sev={r['severity_number']} "
                  f"trace={r['trace_id'][:8]}… resource={r['resource']}")

        print("\nE2E INTEGRITY OK", flush=True)

        # 4. The end-to-end message-age histogram observed the appends (the
        # hook fires on the append executor thread, so the daemon must still
        # be alive here to fetch /metrics).
        age_count = _metric_value(
            _fetch_metrics(prom_port),
            'infino_otel_message_age_seconds_count{signal="logs"}',
        )
        assert age_count >= 1, "message-age histogram observed no appends"
        print(f"[smoke] message-age histogram observed {age_count:g} appends",
              flush=True)

        # --- Graceful shutdown: SIGTERM the daemon, expect clean exit -----
        proc.send_signal(signal.SIGTERM)
        try:
            proc.wait(timeout=15.0)
            print(f"[smoke] daemon exited cleanly (code {proc.returncode})",
                  flush=True)
        except subprocess.TimeoutExpired:
            proc.kill()
            raise AssertionError("daemon did not exit within 15s of SIGTERM")
    finally:
        if proc.poll() is None:
            proc.kill()
        shutil.rmtree(data_dir, ignore_errors=True)


if __name__ == "__main__":
    smoke()
