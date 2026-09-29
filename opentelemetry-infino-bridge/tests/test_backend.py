"""Unit tests for backend.py: InProcessBackend.transcode_batch.

No NATS / Infino needed: transcode_batch only exercises decode + transform,
so the backend can be built with an empty sinks dict.
"""

from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

import pyarrow as pa  # noqa: E402

from infino_otel import decode  # noqa: E402
from infino_otel.backend import Backend, InProcessBackend  # noqa: E402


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


async def test_transcode_batch_order_preserved():
    backend = InProcessBackend({})
    payloads = [_payload(i) for i in range(5)]
    outcomes = await backend.transcode_batch("logs", payloads)
    assert len(outcomes) == 5
    for i, rb in enumerate(outcomes):
        assert rb.num_rows == 1
        assert rb.column("body").to_pylist() == [f"body-{i}"]


async def test_transcode_batch_empty():
    backend = InProcessBackend({})
    assert await backend.transcode_batch("logs", []) == []


async def test_transcode_batch_poison_indexed(monkeypatch):
    # A poison payload must not break the batch: its outcome stays indexed
    # to its input position (the consumer counts + acks per outcome), and
    # the good payloads around it still decode.
    backend = InProcessBackend({})
    POISON = b"poison-marker"
    real_decode = decode.decode

    def _poisoned(signal, data, max_bytes=8 * 1024**2):
        if data.startswith(POISON):
            raise ValueError("simulated decode failure")
        return real_decode(signal, data, max_bytes)

    monkeypatch.setattr(decode, "decode", _poisoned)
    payloads = [_payload(0), POISON + b"\x00" * 16, _payload(2)]
    outcomes = await backend.transcode_batch("logs", payloads)
    assert len(outcomes) == 3
    assert outcomes[0].num_rows == 1
    assert isinstance(outcomes[1], ValueError)
    assert outcomes[2].num_rows == 1


class _StubBackend(Backend):
    """Minimal backend that only implements transcode()."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, bytes]] = []

    async def transcode(self, signal: str, data: bytes) -> pa.RecordBatch:
        self.calls.append((signal, data))
        return pa.record_batch(
            {"body": [f"stub-{len(self.calls)}"]},
            schema=pa.schema([pa.field("body", pa.large_utf8())]),
        )

    async def append(self, signal: str, table: pa.Table) -> None:
        pass

    def sink_stats(self, signal: str):
        return None

    @property
    def fatal(self) -> str | None:
        return None

    async def close(self) -> None:
        pass


async def test_transcode_batch_default_delegates_per_message():
    # A backend that only implements transcode() still gets transcode_batch
    # (the ABC default delegates per message), so the consumer's contract
    # holds for any Backend implementation.
    stub = _StubBackend()
    outcomes = await stub.transcode_batch("logs", [b"x", b"y"])
    assert [d for _, d in stub.calls] == [b"x", b"y"]
    assert [rb.column("body").to_pylist() for rb in outcomes] == [
        ["stub-1"],
        ["stub-2"],
    ]
