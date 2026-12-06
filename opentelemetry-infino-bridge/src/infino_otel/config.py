"""Environment-variable configuration for the daemon.

All runtime configuration is read from the environment (set by the container
entrypoint or the operator). See DESIGN.md "Docker Configuration" for the
full list. This module centralises parsing, validation, and defaults so the
rest of the codebase never touches ``os.environ`` directly.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

from infino_otel.sink import DEFAULT_MAX_BATCH_BYTES, DEFAULT_MAX_BATCH_ROWS


def _env_str(name: str, default: str | None = None) -> str | None:
    val = os.environ.get(name)
    if val is None or val == "":
        return default
    return val


def _env_int(name: str, default: int) -> int:
    val = os.environ.get(name)
    if val is None or val == "":
        return default
    try:
        return int(val)
    except ValueError as e:
        raise ValueError(f"{name} must be an integer, got {val!r}") from e


def _env_float(name: str, default: float) -> float:
    val = os.environ.get(name)
    if val is None or val == "":
        return default
    try:
        return float(val)
    except ValueError as e:
        raise ValueError(f"{name} must be a number, got {val!r}") from e


def _env_bytes(name: str, default: int) -> int:
    """Parse a byte count that may carry a KiB/MiB/GiB suffix."""
    val = os.environ.get(name)
    if val is None or val == "":
        return default
    val = val.strip()
    multipliers = {
        "kib": 1024, "kb": 1024, "k": 1024,
        "mib": 1024**2, "mb": 1024**2, "m": 1024**2,
        "gib": 1024**3, "gb": 1024**3, "g": 1024**3,
    }
    for suffix, mult in sorted(multipliers.items(), key=lambda kv: -len(kv[0])):
        if val.lower().endswith(suffix):
            num = val[: -len(suffix)].strip()
            try:
                return int(float(num) * mult)
            except ValueError as e:
                raise ValueError(f"{name} must be a byte count, got {val!r}") from e
    try:
        return int(val)
    except ValueError as e:
        raise ValueError(f"{name} must be a byte count, got {val!r}") from e


@dataclass(frozen=True)
class Config:
    """Parsed daemon configuration."""

    # Infino
    infino_url: str
    infino_key: str | None
    infino_database: str | None
    # Watchdog on one Infino append: longer than this and the consumer treats
    # the append as failed (no ack, so JetStream redelivers). The Infino SDK
    # exposes no request timeout, so a hung connection would otherwise block
    # that signal's append executor forever with nothing logged. ``None``
    # (``INFINO_TIMEOUT`` <= 0) disables the watchdog.
    infino_timeout: float | None
    # After a watchdog timeout the abandoned append thread is still running;
    # the signal holds (fetches nothing, queues nothing) until it returns. If
    # it has not returned within this many seconds the connection is deemed
    # hung and the daemon exits non-zero (container restart → fresh
    # connection → redelivery). Must exceed the sink's own 503 retry budget
    # (~90 s of backoff). ``None`` (``INFINO_WEDGE_TIMEOUT`` <= 0) holds
    # forever instead.
    infino_wedge_timeout: float | None
    # Cap, in seconds, of the per-signal backoff after a failed append: the
    # signal holds 1 s, 2 s, 4 s, ... (±20% jitter) up to this before its
    # next append, resetting on the first success, so an Infino-side failure
    # is never retried in a tight perpetual loop. ``None``
    # (``INFINO_FAILURE_BACKOFF`` <= 0) disables it.
    infino_failure_backoff: float | None

    # Tables (one per signal)
    logs_table: str
    metrics_table: str
    traces_table: str

    # NATS
    nats_url: str
    # Pull consumption: messages requested per fetch() call, and the bound on
    # the in-flight (fetched, not-yet-acked) window. See the consumer module
    # docstring ("Pull consumption").
    fetch_batch_size: int
    # Byte bound on each fetch chunk: the per-fetch message count is clamped
    # so a chunk's delivery stays under this. NATS' per-connection MaxPending
    # (64 MiB, shared by all consumers on the connection) is a *byte* limit,
    # so a message-count bound alone cannot keep a chunk under it.
    fetch_max_bytes: int
    # How long a fetch() waits for a full chunk before returning what it has
    # (or raising TimeoutError if nothing arrived). Only bounds idle/tail
    # waits — with a backlog, a fetch returns a full chunk immediately. See
    # the consumer module docstring ("Pull consumption").
    fetch_timeout_s: float

    # Batching
    batch_max_rows: int
    batch_max_bytes: int
    batch_idle_timeout_s: float
    # Drain pacing: the batch is appended in sub-batches of at most this many
    # rows, acking each as it becomes durable so the un-acked window (and thus
    # the server-side redelivery window) stays bounded during a backlog drain.
    # See the consumer module docstring ("Ack pacing").
    ack_chunk_rows: int

    # Sink: bound on each Infino append() call (Arrow bytes and rows). The
    # sink splits larger tables into sub-batches of at most these sizes. The
    # 64 MiB default leaves headroom under Infino Cloud's 128 MiB request cap
    # for the SDK's re-encode overhead; a 413 means split, a 503 means retry.
    sink_max_batch_bytes: int
    sink_max_batch_rows: int

    # Metrics
    prometheus_port: int

    # Consumer tuning
    poll_interval_s: float
    # Max interval between server-side backlog gauge refreshes (each refresh
    # is one JetStream consumer_info API request per signal).
    backlog_refresh_s: float

    # Transcode: number of forked worker processes for decode/transform
    # (the GIL-bound part of the pipeline). 0 selects the in-process backend
    # (escape hatch for debugging); the daemon builds the fork backend in
    # main() before the event loop so the workers are forked single-threaded.
    transcode_workers: int

    # Decode: reject payloads larger than this before ParseFromString
    # (defense-in-depth; NATS max_payload is the primary bound).
    max_decode_bytes: int

    def infino_connect_uri(self) -> str:
        """Build the URI passed to ``infino.connect``.

        ``INFINO_URL`` is the primary source. If it does not already include a
        database path and ``INFINO_DATABASE`` is set, the database is appended.
        """
        url = self.infino_url
        if self.infino_database:
            # Only append if the URL has no path component yet.
            from urllib.parse import urlparse

            parsed = urlparse(url)
            if not parsed.path or parsed.path == "/":
                return f"{url.rstrip('/')}/{self.infino_database}"
        return url


def load_config() -> Config:
    """Read and validate configuration from the environment.

    Raises ``ValueError`` if a required variable is missing or malformed.
    """
    infino_url = _env_str("INFINO_URL")
    if infino_url is None:
        raise ValueError("INFINO_URL is required")

    # Append watchdog: <= 0 disables it (see Config.infino_timeout).
    timeout_s = _env_float("INFINO_TIMEOUT", 30.0)
    # Wedged-append escalation: <= 0 disables it (see Config.infino_wedge_timeout).
    wedge_s = _env_float("INFINO_WEDGE_TIMEOUT", 300.0)
    # Failed-append backoff cap: <= 0 disables it (see Config.infino_failure_backoff).
    backoff_s = _env_float("INFINO_FAILURE_BACKOFF", 60.0)

    return Config(
        infino_url=infino_url,
        infino_key=_env_str("INFINO_KEY"),
        infino_database=_env_str("INFINO_DATABASE"),
        infino_timeout=timeout_s if timeout_s > 0 else None,
        infino_wedge_timeout=wedge_s if wedge_s > 0 else None,
        infino_failure_backoff=backoff_s if backoff_s > 0 else None,
        logs_table=_env_str("LOGS_TABLE", "otel_logs"),
        metrics_table=_env_str("METRICS_TABLE", "otel_metrics"),
        traces_table=_env_str("TRACES_TABLE", "otel_traces"),
        nats_url=_env_str("NATS_URL", "nats://localhost"),
        fetch_batch_size=_env_int("FETCH_BATCH_SIZE", 1024),
        fetch_max_bytes=_env_bytes("FETCH_MAX_BYTES", 32 * 1024**2),
        fetch_timeout_s=_env_float("FETCH_TIMEOUT_S", 1.0),
        batch_max_rows=_env_int("BATCH_MAX_ROWS", 300_000),
        batch_max_bytes=_env_bytes("BATCH_MAX_BYTES", 128 * 1024**2),
        batch_idle_timeout_s=_env_float("BATCH_IDLE_TIMEOUT_S", 1.0),
        ack_chunk_rows=_env_int("ACK_CHUNK_ROWS", 500_000),
        sink_max_batch_bytes=_env_bytes("SINK_MAX_BATCH_BYTES", DEFAULT_MAX_BATCH_BYTES),
        sink_max_batch_rows=_env_int("SINK_MAX_BATCH_ROWS", DEFAULT_MAX_BATCH_ROWS),
        prometheus_port=_env_int("PROMETHEUS_PORT", 8080),
        poll_interval_s=_env_float("POLL_INTERVAL_S", 0.1),
        backlog_refresh_s=_env_float("BACKLOG_REFRESH_S", 1.0),
        transcode_workers=_env_int("TRANSCODE_WORKERS", 4),
        max_decode_bytes=_env_bytes("MAX_DECODE_BYTES", 32 * 1024**2),
    )
