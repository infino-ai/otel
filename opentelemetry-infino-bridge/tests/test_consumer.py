"""Integration tests for consumer.py: SignalConsumer against a real NATS server.

These tests spin up a real NATS server (JetStream) and use a ``memory://``
Infino connection, so the full path is exercised:

    NATS publish → JetStream → SignalConsumer → decode → transform
    → Batcher → InfinoSink.append (memory://) → ack

This is the closest unit-level proxy for the e2e test (package 7); it verifies
the ack-after-durable contract, decode-error handling, and batch flushing.

The NATS server is provided either by:
- the ``NATS_SERVER_URL`` env var (external server, e.g. Docker), or
- a local ``nats-server`` subprocess (if the binary is on PATH).

Skipped (with a clear message) if neither is available.

Each test purges the stream and uses a fixed durable consumer name, so tests
are isolated from each other and from any leftover server state.
"""

from __future__ import annotations

import asyncio
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import pytest
import pytest_asyncio

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import infino  # noqa: E402
import nats  # noqa: E402
import nats.errors  # noqa: E402
import nats.js.api  # noqa: E402

from infino_otel import decode, transform  # noqa: E402
from infino_otel.consumer import DURABLE_BY_SIGNAL, SignalConsumer  # noqa: E402
from infino_otel.schemas import SCHEMAS  # noqa: E402
from infino_otel.sink import InfinoSink  # noqa: E402

NATS_SERVER = shutil.which("nats-server")
EXTERNAL_NATS_URL = os.environ.get("NATS_SERVER_URL")

pytestmark = pytest.mark.skipif(
    NATS_SERVER is None and EXTERNAL_NATS_URL is None,
    reason="nats-server binary not found on PATH and NATS_SERVER_URL not set",
)

STREAM = "otel-stream"


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@pytest_asyncio.fixture
async def nats_stream():
    """Connect to NATS, ensure the stream exists with WorkQueue retention, and purge it.

    Uses ``NATS_SERVER_URL`` if set (external server, e.g. Docker); otherwise
    spawns a local ``nats-server`` subprocess on a free port. The external
    server's ``otel-stream`` is considered disposable: it is purged, migrated
    to WorkQueue retention if it predates the switch, and its durables are
    dropped. Purging ensures each test starts with a clean slate.
    """
    if EXTERNAL_NATS_URL:
        url = EXTERNAL_NATS_URL
        proc = None
    else:
        port = _free_port()
        data_dir = tempfile.mkdtemp(prefix="nats-js-")
        proc = subprocess.Popen(
            [NATS_SERVER, "-js", f"-p {port}", f"-sd {data_dir}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        deadline = time.time() + 10
        while time.time() < deadline:
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.25):
                    break
            except OSError:
                if proc.poll() is not None:
                    raise RuntimeError("nats-server exited during startup")
                time.sleep(0.1)
        else:
            raise RuntimeError("nats-server did not start in time")
        url = f"nats://127.0.0.1:{port}"

    nc = await nats.connect(url)
    js = nc.jetstream()
    jsm = nc.jsm()
    try:
        await js.add_stream(
            name=STREAM,
            subjects=["otel_logs", "otel_metrics", "otel_spans"],
            retention=nats.js.api.RetentionPolicy.WORK_QUEUE,
        )
    except Exception:
        # Stream already exists. It may predate the switch to WorkQueue
        # retention; the tests rely on workqueue delete-on-ack semantics, so
        # migrate it the same way the daemon does (the server cannot change
        # retention in place).
        try:
            info = await jsm.stream_info(STREAM)
            if info.config.retention != nats.js.api.RetentionPolicy.WORK_QUEUE:
                await jsm.delete_stream(STREAM)
                await js.add_stream(
                    name=STREAM,
                    subjects=["otel_logs", "otel_metrics", "otel_spans"],
                    retention=nats.js.api.RetentionPolicy.WORK_QUEUE,
                )
        except Exception:
            pass
    # Purge all messages so tests are isolated.
    try:
        await js.purge_stream(STREAM)
    except Exception:
        pass
    # Drop the well-known durable consumers too: a stream purge leaves their
    # server-side config in place, and an earlier test's parameters would
    # otherwise set the in-flight window (max_ack_pending) for later tests.
    # Each test's SignalConsumer recreates the durable with its own params.
    for durable in DURABLE_BY_SIGNAL.values():
        try:
            await jsm.delete_consumer(STREAM, durable)
        except Exception:
            pass  # not created yet
    yield nc
    await nc.close()
    if proc is not None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _add_resource_attr(resource, key: str, value: str) -> None:
    """Add a string attribute to a proto Resource (key and value on the same KeyValue)."""
    kv = resource.attributes.add()
    kv.key = key
    kv.value.string_value = value


def _build_fixture(signal: str) -> bytes:
    """Serialize a minimal Export*ServiceRequest with one record."""
    if signal == "logs":
        from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
        from opentelemetry.proto.logs.v1 import logs_pb2

        req = logs_service_pb2.ExportLogsServiceRequest()
        rl = req.resource_logs.add()
        _add_resource_attr(rl.resource, "service.name", "it-svc")
        sl = rl.scope_logs.add()
        lr = sl.log_records.add()
        lr.time_unix_nano = 1_700_000_000_000_000_000
        lr.body.string_value = "it-log-body"
        lr.severity_number = logs_pb2.SEVERITY_NUMBER_INFO
        return req.SerializeToString()
    if signal == "traces":
        from opentelemetry.proto.collector.trace.v1 import trace_service_pb2

        req = trace_service_pb2.ExportTraceServiceRequest()
        rs = req.resource_spans.add()
        _add_resource_attr(rs.resource, "service.name", "it-svc")
        ss = rs.scope_spans.add()
        span = ss.spans.add()
        span.trace_id = bytes(range(16))
        span.span_id = bytes(range(8))
        span.name = "it-span"
        span.start_time_unix_nano = 1_700_000_000_000_000_000
        span.end_time_unix_nano = 1_700_000_000_050_000_000
        return req.SerializeToString()
    if signal == "metrics":
        from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2

        req = metrics_service_pb2.ExportMetricsServiceRequest()
        rm = req.resource_metrics.add()
        _add_resource_attr(rm.resource, "service.name", "it-svc")
        sm = rm.scope_metrics.add()
        m = sm.metrics.add()
        m.name = "it.gauge"
        dp = m.gauge.data_points.add()
        dp.time_unix_nano = 1_700_000_000_000_000_000
        dp.as_double = 7.5
        return req.SerializeToString()
    raise ValueError(signal)


def _expected_row_count(signal: str) -> int:
    """How many rows one fixture payload produces."""
    data = _build_fixture(signal)
    return len(transform.transform(signal, decode.decode(signal, data)))


def _make_sink(db, signal: str, table: str) -> InfinoSink:
    schema, index_spec = SCHEMAS[signal]
    return InfinoSink(db, table, schema, index_spec)


async def _wait_until(pred, timeout: float = 10.0, interval: float = 0.05) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError("condition not met within timeout")


async def _wait_until_async(pred, timeout: float = 10.0, interval: float = 0.05) -> None:
    """Async variant of :func:`_wait_until`: ``pred`` is an async callable."""
    deadline = time.time() + timeout
    while time.time() < deadline:
        if await pred():
            return
        await asyncio.sleep(interval)
    raise AssertionError("condition not met within timeout")


def _count_rows(db, table: str) -> int:
    """Row count for ``table``; 0 if the table does not exist yet."""
    if table not in db.list_tables():
        return 0
    return db.query_sql(f"SELECT count(*) as c FROM {table}").column("c")[0].as_py()


# ---------------------------------------------------------------------------
# Happy path: publish → consume → append → ack
# ---------------------------------------------------------------------------


async def test_logs_publish_append_ack(nats_stream):
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_max_rows=1000,
        batch_max_bytes=32 * 1024 * 1024,
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("logs")
        expected = _expected_row_count("logs")
        for i in range(3):
            await js.publish("otel_logs", payload)

        await _wait_until(lambda: _count_rows(db, "it_logs") == 3 * expected)
        await _wait_until(lambda: consumer.messages_acked == 3)
        assert consumer.messages_received == 3
        assert consumer.pending_messages == 0
        assert consumer.decode_errors == 0
        rows = db.query_sql("SELECT body FROM it_logs").column("body").to_pylist()
        assert rows.count("it-log-body") == 3
    finally:
        await consumer.stop()


async def test_rows_bytes_received_tracked(nats_stream):
    # rows_received / bytes_received count the rows decoded off the wire, so
    # they equal the rows durably appended (nothing dropped in the happy path).
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_rcvd")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_max_rows=1000,
        batch_max_bytes=32 * 1024 * 1024,
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("logs")
        expected = _expected_row_count("logs")
        for _ in range(3):
            await js.publish("otel_logs", payload)
        await _wait_until(lambda: consumer.messages_acked == 3)
        assert consumer.rows_received == 3 * expected
        # Exact Arrow bytes: received sums each message's RecordBatch nbytes;
        # appended sums the sink's batch slices. They differ only by
        # per-batch string offset-array overhead when a chunk re-concatenates
        # several messages' batches, so allow a little slack.
        assert consumer.bytes_received > 0
        assert abs(
            consumer.bytes_received - consumer.sink_stats.bytes_appended
        ) <= 0.01 * consumer.bytes_received + 1024
    finally:
        await consumer.stop()


async def test_traces_publish_append_ack(nats_stream):
    db = infino.connect("memory://")
    sink = _make_sink(db, "traces", "it_traces")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="traces",
        nc=nc,
        sink=sink,
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("traces")
        expected = _expected_row_count("traces")
        await js.publish("otel_spans", payload)
        await _wait_until(lambda: _count_rows(db, "it_traces") == expected)
        await _wait_until(lambda: consumer.messages_acked == 1)
        names = db.query_sql("SELECT name FROM it_traces").column("name").to_pylist()
        assert "it-span" in names
    finally:
        await consumer.stop()


async def test_metrics_publish_append_ack(nats_stream):
    db = infino.connect("memory://")
    sink = _make_sink(db, "metrics", "it_metrics")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="metrics",
        nc=nc,
        sink=sink,
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("metrics")
        expected = _expected_row_count("metrics")
        await js.publish("otel_metrics", payload)
        await _wait_until(lambda: _count_rows(db, "it_metrics") == expected)
        await _wait_until(lambda: consumer.messages_acked == 1)
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Decode errors: acked + counted (no poison-message loop)
# ---------------------------------------------------------------------------


async def test_decode_error_acked_and_counted(nats_stream):
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_err")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs", nc=nc, sink=sink,
        batch_idle_timeout_s=0.2, poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        # Garbage bytes: proto parsing "succeeds" (lenient) but yields no
        # records → decoded-but-empty path, OR an exception → decode-error
        # path. Either way the message must be acked and never loop.
        await js.publish("otel_logs", b"\xff\xff\xff\xff not a proto")
        await _wait_until(lambda: consumer.messages_acked == 1)
        if "it_logs_err" in db.list_tables():
            assert _count_rows(db, "it_logs_err") == 0
    finally:
        await consumer.stop()


async def test_chunk_with_poisoned_message(nats_stream, monkeypatch):
    # A single undecodable message in a fetched chunk must not block the
    # good ones: the parallel decode isolates its failure (gather with
    # return_exceptions), the poison message is counted and acked, and the
    # good messages' rows still land.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_poison")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs", nc=nc, sink=sink,
        batch_idle_timeout_s=0.2, poll_interval_s=0.02,
    )

    POISON = b"poison-marker"
    real_decode = decode.decode

    def _poisoned_decode(signal, data, max_bytes=8 * 1024**2):
        if data.startswith(POISON):
            raise ValueError("simulated decode failure")
        return real_decode(signal, data, max_bytes)

    monkeypatch.setattr(decode, "decode", _poisoned_decode)
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("logs")
        expected = _expected_row_count("logs")
        for _ in range(2):
            await js.publish("otel_logs", payload)
        await js.publish("otel_logs", POISON + b"\x00" * 16)
        await _wait_until(lambda: consumer.messages_acked == 3)
        assert consumer.messages_received == 3
        assert consumer.decode_errors == 1
        assert consumer.pending_messages == 0
        await _wait_until(lambda: _count_rows(db, "it_logs_poison") == 2 * expected)
    finally:
        await consumer.stop()


async def test_multi_chunk_transcode(nats_stream):
    # A fetched chunk that spans several transcode groups (30 messages,
    # group size 8 -> 4 groups) must stay indexed to messages across group
    # boundaries: every row lands, every message acked, no decode errors.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_multi")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs", nc=nc, sink=sink,
        transcode_chunk_size=8,
        batch_max_rows=1000,
        batch_idle_timeout_s=0.2, poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("logs")
        expected = _expected_row_count("logs")
        for _ in range(30):
            await js.publish("otel_logs", payload)
        await _wait_until(lambda: consumer.messages_acked == 30)
        assert consumer.messages_received == 30
        assert consumer.decode_errors == 0
        assert consumer.pending_messages == 0
        await _wait_until(lambda: _count_rows(db, "it_logs_multi") == 30 * expected)
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Append failure: NOT acked (stays redeliverable)
# ---------------------------------------------------------------------------


async def test_append_failure_not_acked(nats_stream, monkeypatch):
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_fail")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs", nc=nc, sink=sink,
        batch_idle_timeout_s=0.2, poll_interval_s=0.02,
    )
    await consumer.start()

    def _boom(rows):
        raise RuntimeError("simulated infino outage")

    monkeypatch.setattr(sink, "append", _boom)
    try:
        js = nc.jetstream()
        payload = _build_fixture("logs")
        await js.publish("otel_logs", payload)
        await _wait_until(lambda: consumer.messages_received == 1)
        await asyncio.sleep(0.4)
        # Append failed → message not acked (stays redeliverable).
        assert consumer.messages_acked == 0
        assert consumer.pending_messages == 1
    finally:
        monkeypatch.undo()
        await consumer.stop()


# ---------------------------------------------------------------------------
# Row-triggered flush (batch boundary by rows, not idle)
# ---------------------------------------------------------------------------


async def test_row_trigger_flush(nats_stream):
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_rows")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_max_rows=2,
        batch_idle_timeout_s=60.0,
        poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("logs")
        for _ in range(4):
            await js.publish("otel_logs", payload)
        await _wait_until(lambda: _count_rows(db, "it_logs_rows") == 4)
        await _wait_until(lambda: consumer.messages_acked == 4)
        bs = consumer.batcher_stats
        assert bs.flushes_by_rows == 2
        assert bs.flushes_by_idle == 0
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Ack pacing: a slow writer must ack in sub-batches (drain protection)
# ---------------------------------------------------------------------------


async def test_ack_pacing_slow_writer(nats_stream):
    # Regression test for the redelivery-storm livelock: when a backlog
    # burst delivers more than one batch's worth before the first ack
    # lands, the un-acked window must still drain in step with the append
    # rate. We simulate a slow Infino writer (sleep per append) and a small
    # ack chunk; if acks were all-or-nothing per batch, the un-acked window
    # would stay at the full burst size until the end. With pacing, the
    # window must shrink back down while the writer is still mid-burst.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_pace")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_max_rows=1000,          # whole burst is one batch
        batch_max_bytes=32 * 1024 * 1024,
        ack_chunk_rows=2,             # append+ack in sub-batches of 2 rows
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )

    orig_append = sink.append

    def _slow_append(rows):
        time.sleep(0.05)  # ~20 rows/s: a 6-row burst takes ~0.3s
        orig_append(rows)

    sink.append = _slow_append
    await consumer.start()
    try:
        js = nc.jetstream()
        payload = _build_fixture("logs")
        # Burst: 6 messages x 1 row, published before the writer starts.
        for _ in range(6):
            await js.publish("otel_logs", payload)

        # The un-acked window must shrink back to a small value while the
        # burst is still being appended (acked < received), proving acks
        # keep pace with the append rate rather than arriving all at once.
        # Sync predicate: _wait_until calls it without awaiting. An async
        # def here would return a (always-truthy) coroutine and the wait
        # would return immediately without checking anything.
        def _window_drained():
            return (
                consumer.messages_acked > 0
                and consumer.messages_acked < consumer.messages_received
                and consumer._unacked_count <= 2
            )

        await _wait_until(_window_drained, timeout=10.0)

        # And everything still lands, acked exactly once.
        await _wait_until(lambda: consumer.messages_acked == 6)
        assert consumer.messages_received == 6
        assert consumer.pending_messages == 0
        assert consumer._unacked_count == 0
        assert consumer._unacked_msgs == []
        assert _count_rows(db, "it_logs_pace") == 6
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Shutdown flush: buffered rows are appended on stop()
# ---------------------------------------------------------------------------


async def test_stop_flushes_pending(nats_stream):
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_stop")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_idle_timeout_s=60.0,
        poll_interval_s=0.02,
    )
    await consumer.start()
    js = nc.jetstream()
    payload = _build_fixture("logs")
    await js.publish("otel_logs", payload)
    await _wait_until(lambda: consumer.messages_received == 1)
    await asyncio.sleep(0.1)
    await consumer.stop()
    expected = _expected_row_count("logs")
    # The shutdown flush is async (dispatched as a task); give it a moment.
    await _wait_until(lambda: _count_rows(db, "it_logs_stop") == expected)
    assert consumer.messages_acked == 1


# ---------------------------------------------------------------------------
# Reconnect: a dropped connection must not kill the consume loop
# ---------------------------------------------------------------------------


async def test_reconnect_after_connection_drop(nats_stream):
    # Simulates a NATS connection drop. The client's disconnected_cb calls
    # mark_disconnected(); the consumer's poll loop notices and re-binds the
    # pull subscription (resuming the durable consumer) rather than dying. We
    # trigger it directly for a deterministic test.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_reconn")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_idle_timeout_s=0.5,
        poll_interval_s=0.02,
    )
    await consumer.start()

    # start() binds synchronously, so the sub is live immediately.
    first_sub = consumer._sub
    assert first_sub is not None

    # Simulate the connection drop (as the client's disconnected_cb would).
    consumer.mark_disconnected()

    # The poll loop must re-bind: a new, distinct subscription object, with a
    # fresh consume task still alive. Wait for the fresh *task* (not just the
    # sub swap, which happens mid-reconnect before the task exists).
    first_task = consumer._task
    await _wait_until(lambda: consumer._sub is not first_sub and consumer._task is not first_task)
    assert not consumer._task.done()

    # Ingestion resumes after the reconnect: a freshly published message is
    # fetched, decoded, appended, and acked through the new subscription. The
    # short idle timeout (0.5s) ensures the row is flushed well within the
    # wait.
    js = nc.jetstream()
    payload = _build_fixture("logs")
    await js.publish("otel_logs", payload)

    expected = _expected_row_count("logs")

    await _wait_until(lambda: _count_rows(db, "it_logs_reconn") == expected)

    await consumer.stop()





# ---------------------------------------------------------------------------

# Idle stream: a fetch timeout must not kill the consume loop
# ---------------------------------------------------------------------------


async def test_idle_stream_fetch_timeout_keeps_loop_alive(nats_stream):
    # Regression for the live-daemon bug: with an empty stream, every fetch()
    # window times out. nats-py raises nats.errors.TimeoutError (not
    # FetchTimeoutError) for an empty window; the consume loop must treat
    # that as "nothing there yet" and keep polling, rather than logging a
    # traceback and exiting (which stopped the signal's ingestion until
    # restart). We use a short fetch timeout so the idle windows lapse
    # quickly, let several lapse on the empty stream, then publish and assert
    # the loop is still alive and the message is consumed.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_idle")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        fetch_timeout_s=1.0,          # idle windows lapse fast
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        # Let several fetch windows lapse on the empty stream. Before the fix
        # the first timeout killed the consume loop here.
        await asyncio.sleep(2.5)
        task = consumer._task
        assert task is not None and not task.done(), (
            "consume loop died on an idle-stream fetch timeout"
        )

        # The loop must still be consuming: a freshly published message is
        # fetched, appended, and acked.
        js = nc.jetstream()
        payload = _build_fixture("logs")
        await js.publish("otel_logs", payload)
        expected = _expected_row_count("logs")
        await _wait_until(lambda: _count_rows(db, "it_logs_idle") == expected)
        await _wait_until(lambda: consumer.messages_acked == 1)
        assert not task.done(), "consume loop died while consuming"
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Unexpected loop killer: poll loop must respawn the consume loop
# ---------------------------------------------------------------------------


async def test_unexpected_error_respawns_consume_loop(nats_stream):
    # Regression: before the fix, any non-timeout exception that escaped the
    # consume loop left it dead with no respawn (disconnects were the only
    # trigger), silently stopping the signal's ingestion until process
    # restart. We simulate such an error by making the first fetch raise a
    # non-timeout exception; the poll loop must detect the dead task,
    # re-bind, respawn, and keep consuming.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_kill")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )
    await consumer.start()
    first_sub = consumer._sub
    try:
        # Make the first fetch call raise a non-timeout error, killing the
        # consume loop the way an unexpected bug would. start() spawns the
        # consume task but does not await it, so the wrapper is installed
        # before the loop's first fetch runs.
        real_fetch = first_sub.fetch
        calls = [0]

        async def flaky_fetch(*args, **kwargs):
            calls[0] += 1
            if calls[0] == 1:
                raise RuntimeError("simulated unexpected loop killer")
            return await real_fetch(*args, **kwargs)

        first_sub.fetch = flaky_fetch

        # Wait for the poll loop to detect the dead loop and respawn it with
        # a fresh subscription.
        first_task = consumer._task
        await _wait_until(
            lambda: consumer._sub is not first_sub
            and consumer._task is not first_task
            and not consumer._task.done()
        )
        assert calls[0] == 1, "the killing fetch must have been called once"

        # Ingestion continues after the respawn.
        js = nc.jetstream()
        payload = _build_fixture("logs")
        await js.publish("otel_logs", payload)
        expected = _expected_row_count("logs")
        await _wait_until(lambda: _count_rows(db, "it_logs_kill") == expected)
        await _wait_until(lambda: consumer.messages_acked == 1)
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# Deep backlog: must drain with a bounded in-flight window and no disconnects
# ---------------------------------------------------------------------------


async def test_deep_backlog_drains_smoothly(nats_stream):
    # Regression test for the slow-consumer drop/reconnect livelock. A push
    # consumer, faced with a deep backlog, gets the full un-acked window
    # re-pushed on (re)connect, overfills the receive buffer, gets dropped,
    # and redelivers into an already-full buffer — forever. A pull consumer
    # cannot overfill: we fetch in bounded chunks and only request more after
    # the previous chunk is durably appended and acked.
    #
    # We seed a backlog well above one fetch chunk, run a slow writer, and
    # assert: (1) everything drains (acked == published), (2) the server-side
    # in-flight window (num_ack_pending) stays bounded by the fetch chunk at
    # all times, and (3) no disconnect ever fires.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_backlog")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        fetch_batch_size=8,              # small chunk: the in-flight window
        batch_max_rows=1000,             # whole backlog is a few batches
        batch_max_bytes=32 * 1024 * 1024,
        ack_chunk_rows=4,
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )

    orig_append = sink.append

    def _slow_append(rows):
        time.sleep(0.03)  # ~33 rows/s: the backlog takes seconds to drain
        orig_append(rows)

    sink.append = _slow_append

    N = 40  # 40 msgs x 1 row: 5 fetch chunks deep
    js = nc.jetstream()
    payload = _build_fixture("logs")
    for _ in range(N):
        await js.publish("otel_logs", payload)

    # Watch the server-side in-flight window while it drains. It must never
    # exceed the fetch chunk (plus a small slack for the ack round-trip).
    observed_max_ack_pending = 0

    def _drained():
        nonlocal observed_max_ack_pending
        if consumer.num_ack_pending is not None:
            observed_max_ack_pending = max(
                observed_max_ack_pending, consumer.num_ack_pending
            )
        return consumer.messages_acked >= N

    await consumer.start()
    try:
        await _wait_until(_drained, timeout=60.0)
        # (1) Everything drained, acked exactly once.
        assert consumer.messages_received >= N
        assert consumer.messages_acked == N
        assert consumer.pending_messages == 0
        assert _count_rows(db, "it_logs_backlog") == N
        # (2) The in-flight window stayed bounded by the server's
        #     max_ack_pending (fetch chunk + one ack chunk), i.e. we never
        #     fetch ahead of the writer by more than one chunk.
        assert observed_max_ack_pending <= 8 + 8, (
            f"in-flight window exceeded the fetch chunk: {observed_max_ack_pending}"
        )
        # (3) No disconnect fired at any point during the drain.
        assert not consumer._disconnected.is_set()
    finally:
        await consumer.stop()


# ---------------------------------------------------------------------------
# WorkQueue retention: the server deletes a message once it is acked, and a
# recreated durable consumer does not rescan the stream from the beginning
# ---------------------------------------------------------------------------


async def test_workqueue_deletes_on_ack(nats_stream):
    # The stream uses WorkQueue retention (see the nats_stream fixture): a
    # message is physically deleted once the consumer acks it. This pins
    # that contract — it is what keeps the stream self-bounded and makes a
    # recreated durable unable to re-read acked data (the failure mode that
    # drove the switch away from Limits retention).
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_wq_ack")
    nc = nats_stream
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )
    await consumer.start()
    try:
        js = nc.jetstream()
        await js.publish("otel_logs", _build_fixture("logs"))
        # Wait until the row is durable and the ack has landed client-side.
        await _wait_until(lambda: consumer.messages_acked == 1)
        # Then the server must have deleted the message from the stream.
        jsm = nc.jsm()
        deadline = time.time() + 10
        while time.time() < deadline:
            if (await jsm.stream_info(STREAM)).state.messages == 0:
                break
            await asyncio.sleep(0.2)
        else:
            raise AssertionError("acked message not deleted from workqueue stream")
    finally:
        await consumer.stop()


async def test_durable_recreate_redelivers_unacked(nats_stream):
    # A stale durable (max_ack_pending mismatch) is deleted and recreated on
    # the next bind. WorkQueue streams force deliver_policy ALL (the server
    # rejects anything else, error 10101), so the recreated consumer reads
    # from the stream beginning. That is safe precisely because acked data
    # has already been deleted from a workqueue stream: the only messages a
    # fresh consumer can see are the un-acked remainder of the prior
    # incarnation, and redelivering them is the at-least-once recovery path.
    # We simulate a crash (fetched, un-acked, no flush/ack) and assert the
    # second incarnation redelivers and persists the row — nothing lost.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_recreate")
    nc = nats_stream
    durable = DURABLE_BY_SIGNAL["logs"]

    # First incarnation: big idle timeout so the message is fetched but
    # never flushed (and therefore never acked).
    c1 = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        batch_idle_timeout_s=60.0,
        poll_interval_s=0.02,
    )
    await c1.start()
    js = nc.jetstream()
    jsm = nc.jsm()
    await js.publish("otel_logs", _build_fixture("logs"))
    await _wait_until(lambda: c1.messages_received == 1)
    # And it must be un-acked server-side too (the 60 s idle timeout
    # guarantees no flush/ack happened in the meantime).
    async def _unacked() -> bool:
        return (await jsm.consumer_info(STREAM, durable)).num_ack_pending >= 1

    await _wait_until_async(_unacked)

    # "Crash" the first incarnation: cancel its loops and drop the
    # subscription WITHOUT acking or flushing — exactly what a crash does
    # (stop() would ack + flush, which a crash does not). c1 is left
    # abandoned deliberately, like a crashed process.
    c1._task.cancel()
    c1._poll_task.cancel()
    await asyncio.gather(c1._task, c1._poll_task, return_exceptions=True)
    if c1._sub is not None:
        try:
            await c1._sub.unsubscribe()
        except Exception:
            pass
        c1._sub = None

    # The un-acked message must still be in the stream (workqueue only
    # deletes on ack).
    assert (await jsm.stream_info(STREAM)).state.messages >= 1

    # Second incarnation: fetch_batch_size=10 changes the desired
    # max_ack_pending (10 + default ack_chunk_rows 50 = 60, vs the default
    # 306), forcing _subscribe to delete + recreate the stale durable.
    # Short idle timeout so the redelivered row is flushed + acked promptly.
    c2 = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        fetch_batch_size=10,
        batch_idle_timeout_s=0.5,
        poll_interval_s=0.02,
    )
    await c2.start()
    try:
        # start() binds synchronously, so the durable is already recreated
        # with the new window.
        info = (await jsm.consumer_info(STREAM, durable)).config
        assert info.max_ack_pending == 10 + 50
        # The un-acked message is redelivered to the fresh consumer (forced
        # deliver-all) and its row is durably appended — nothing lost.
        expected = _expected_row_count("logs")
        await _wait_until(lambda: c2.messages_received == 1)
        await _wait_until(lambda: _count_rows(db, "it_logs_recreate") == expected)
        await _wait_until(lambda: c2.messages_acked == 1)
        # And once acked, the server deleted it from the stream.
        deadline = time.time() + 10
        while time.time() < deadline:
            if (await jsm.stream_info(STREAM)).state.messages == 0:
                break
            await asyncio.sleep(0.2)
        else:
            raise AssertionError("acked message not deleted from workqueue stream")
    finally:
        await c2.stop()


# ---------------------------------------------------------------------------
# Large messages: fetch chunks must stay byte-bounded (slow-consumer guard)
# ---------------------------------------------------------------------------


def _build_large_log_payload(body_size: int) -> bytes:
    """One ExportLogsServiceRequest with a single log record of ~``body_size`` bytes."""
    from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
    from opentelemetry.proto.logs.v1 import logs_pb2

    req = logs_service_pb2.ExportLogsServiceRequest()
    rl = req.resource_logs.add()
    _add_resource_attr(rl.resource, "service.name", "it-svc-large")
    sl = rl.scope_logs.add()
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_000_000_000_000
    lr.severity_number = logs_pb2.SEVERITY_NUMBER_INFO
    lr.body.string_value = "x" * body_size
    return req.SerializeToString()


async def test_large_messages_keep_fetch_chunks_byte_bounded(nats_stream):
    # Regression test for the slow-consumer drop under large messages.
    # fetch_batch_size is a *message* count; at ~256 KiB per message, a chunk
    # of 100 authorizes ~25 MiB of delivery, and the default 256 at ~1 MiB
    # each is 256 MiB — past NATS' 64 MiB per-connection MaxPending (shared
    # by all consumers on the connection). The server then declares a slow
    # consumer and drops the connection, turning the drain into a
    # drop/reconnect storm. The per-fetch count must be clamped by
    # fetch_max_bytes via the running size estimate so every chunk stays
    # byte-bounded, and everything must still drain exactly once.
    db = infino.connect("memory://")
    sink = _make_sink(db, "logs", "it_logs_big")
    nc = nats_stream
    N = 30
    MSG = 256 * 1024  # ~256 KiB per message
    consumer = SignalConsumer(
        signal="logs",
        nc=nc,
        sink=sink,
        fetch_batch_size=100,         # would authorize 100 × 256 KiB ≈ 25 MiB
        fetch_max_bytes=1024 * 1024,  # ...but the byte bound is 1 MiB
        batch_max_rows=1000,
        batch_idle_timeout_s=0.2,
        poll_interval_s=0.02,
    )
    await consumer.start()
    recorded_batches: list[int] = []
    try:
        # Record the batch argument of every fetch, the way the respawn test
        # wraps the subscription (start() spawns the consume task without
        # awaiting it, so the wrapper is installed before the first fetch).
        first_sub = consumer._sub
        real_fetch = first_sub.fetch

        async def recording_fetch(*args, **kwargs):
            if args:
                recorded_batches.append(args[0])
            return await real_fetch(*args, **kwargs)

        first_sub.fetch = recording_fetch

        js = nc.jetstream()
        for _ in range(N):
            await js.publish("otel_logs", _build_large_log_payload(MSG))

        await _wait_until(lambda: consumer.messages_acked >= N, timeout=120.0)
        # (1) Everything drained, acked exactly once.
        assert consumer.messages_received >= N
        assert consumer.messages_acked == N
        assert consumer.pending_messages == 0
        assert _count_rows(db, "it_logs_big") == N
        # (2) No fetch ever requested more than 1 MiB / 256 KiB = 4 messages:
        #     the byte bound clamped the 100-message fetch throughout, even
        #     as the size estimate converged on the true 256 KiB.
        assert recorded_batches, "no fetches were recorded"
        assert max(recorded_batches) <= 4, (
            f"a fetch requested more than 4 messages: {recorded_batches}"
        )
        # (3) No disconnect fired while the large backlog drained.
        assert not consumer._disconnected.is_set()
    finally:
        await consumer.stop()
