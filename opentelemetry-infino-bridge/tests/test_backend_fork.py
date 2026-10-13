"""Unit tests for backend.py: ForkBackend (forked transcode workers).

Linux-only: the fork start method is required (the project runs on Linux).
No NATS / Infino needed: transcode only exercises decode + transform, and
append is duck-typed through a fake sink.
"""

from __future__ import annotations

import asyncio
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import pyarrow as pa  # noqa: E402

from infino_otel.backend import (  # noqa: E402
    ForkBackend,
    TranscodeError,
    WorkerDiedError,
)
from tests.helpers import load_fixture  # noqa: E402

# Suppression, scoped to this module and this exact message only: the pytest
# process is multi-threaded (asyncio loop + threads from other tests), so
# CPython emits a DeprecationWarning on every fork(). This is harness noise,
# not a fork misuse — in production the daemon forks before any thread is
# started (invariant: backend built before asyncio.run, see AGENTS.md), and
# workers only do lock-free CPU-bound decode+transform. Broad suppression
# is deliberately avoided so any *other* warning still surfaces.
pytestmark = pytest.mark.filterwarnings(
    "ignore:This process \\(pid=\\d+\\) is multi-threaded, "
    "use of fork\\(\\) may lead to deadlocks in the child:DeprecationWarning"
)


def _payload(i: int) -> bytes:
    """Serialize a minimal ExportLogsServiceRequest with one log record."""
    from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
    from opentelemetry.proto.logs.v1 import logs_pb2

    req = logs_service_pb2.ExportLogsServiceRequest()
    rl = req.resource_logs.add()
    sl = rl.scope_logs.add()
    lr = sl.log_records.add()
    lr.time_unix_nano = 1_700_000_000_000_000_000 + i
    lr.body.string_value = f"body-{i}"
    lr.severity_number = logs_pb2.SEVERITY_NUMBER_INFO
    return req.SerializeToString()


class _FakeSink:
    """Duck-typed InfinoSink: records appends, exposes a stats object."""

    def __init__(self) -> None:
        self.tables: list[pa.Table] = []
        self.stats = object()

    def append(self, table: pa.Table) -> None:
        self.tables.append(table)


@pytest.fixture
def fake_sinks():
    return {sig: _FakeSink() for sig in ("logs", "metrics", "traces")}


async def _until(cond) -> None:
    """Poll until cond() is true (the pump's liveness check is 0.5s cadence)."""
    while not cond():
        await asyncio.sleep(0.05)


async def test_fork_transcode_batch_real_payloads(fake_sinks):
    backend = ForkBackend(fake_sinks, num_workers=2)
    try:
        payloads = [load_fixture("logs")] * 3
        outcomes = await backend.transcode_batch("logs", payloads)
        assert len(outcomes) == 3
        for rb in outcomes:
            assert isinstance(rb, pa.RecordBatch)
            assert rb.num_rows == 10  # the logs fixture has 10 records
        # Append stays in-process (composed InProcessBackend).
        await backend.append("logs", pa.Table.from_batches(outcomes))
        assert len(fake_sinks["logs"].tables) == 1
        assert fake_sinks["logs"].tables[0].num_rows == 30
    finally:
        await backend.close()


async def test_fork_transcode_batch_poison_reified(fake_sinks):
    # A poison payload must not break the batch: its outcome stays indexed
    # to its input position, reified as TranscodeError (the consumer counts
    # + acks these), and the good payloads around it still decode.
    backend = ForkBackend(fake_sinks, num_workers=2)
    try:
        outcomes = await backend.transcode_batch(
            "logs", [_payload(0), b"\xff\xff\xff\xff", _payload(1)]
        )
        assert len(outcomes) == 3
        assert outcomes[0].num_rows == 1
        assert isinstance(outcomes[1], TranscodeError)
        assert "DecodeError" in str(outcomes[1]) or "proto" in str(outcomes[1]).lower()
        assert outcomes[2].num_rows == 1
    finally:
        await backend.close()


async def test_fork_transcode_single(fake_sinks):
    backend = ForkBackend(fake_sinks, num_workers=1)
    try:
        rb = await backend.transcode("logs", load_fixture("logs"))
        assert rb.num_rows == 10
        with pytest.raises(TranscodeError):
            await backend.transcode("logs", b"\xff\xff")
    finally:
        await backend.close()


async def test_fork_concurrent_batches_routed(fake_sinks):
    # Many in-flight transcode_batch calls at once: each response must land
    # on its own awaiting request (request-id routing), not cross-wire.
    backend = ForkBackend(fake_sinks, num_workers=4)
    try:
        n_tasks, per = 8, 8
        payloads = [
            [_payload(i * per + j) for j in range(per)] for i in range(n_tasks)
        ]
        results = await asyncio.gather(
            *(backend.transcode_batch("logs", p) for p in payloads)
        )
        for i, outcomes in enumerate(results):
            bodies = [rb.column("body").to_pylist()[0] for rb in outcomes]
            assert bodies == [f"body-{i * per + j}" for j in range(per)]
    finally:
        await backend.close()


async def test_fork_worker_death_sets_fatal(fake_sinks):
    backend = ForkBackend(fake_sinks, num_workers=2)
    try:
        in_flight = asyncio.create_task(
            backend.transcode_batch("logs", [_payload(0)] * 4)
        )
        # SIGKILL both workers (no clean exit).
        for w in backend._workers:
            w.kill()
        # The pump's liveness check (0.5s cadence) must detect the death.
        await asyncio.wait_for(_until(lambda: backend.fatal is not None), timeout=10.0)
        # The in-flight request either completed before the kill or was
        # failed with WorkerDiedError; both are correct.
        try:
            result = await asyncio.wait_for(in_flight, timeout=10.0)
            assert [rb.num_rows for rb in result] == [1, 1, 1, 1]
        except WorkerDiedError:
            pass
        assert "died" in backend.fatal
        # Subsequent requests fail fast without round-tripping.
        with pytest.raises(WorkerDiedError):
            await backend.transcode_batch("logs", [_payload(1)])
    finally:
        await backend.close()


async def test_fork_when_fatal(fake_sinks):
    backend = ForkBackend(fake_sinks, num_workers=1)
    try:
        watcher = asyncio.create_task(backend.when_fatal())
        backend._workers[0].kill()
        reason = await asyncio.wait_for(watcher, timeout=10.0)
        assert "died" in reason
    finally:
        await backend.close()


async def test_fork_close_idempotent(fake_sinks):
    backend = ForkBackend(fake_sinks, num_workers=2)
    await backend.close()
    await backend.close()  # second call is a no-op
    assert all(not w.is_alive() for w in backend._workers)
    with pytest.raises(WorkerDiedError):
        await backend.transcode_batch("logs", [_payload(0)])


def test_fork_zero_workers_rejected(fake_sinks):
    # 0 is the daemon's in-process escape hatch (main picks
    # InProcessBackend); the fork backend itself must reject it.
    with pytest.raises(ValueError, match="num_workers"):
        ForkBackend(fake_sinks, num_workers=0)
