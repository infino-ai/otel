"""Asyncio entrypoint: wire consumers → sinks, serve /metrics, run.

Lifecycle:

1. Load config from the environment (``config.load_config``).
2. Connect to Infino, migrate existing tables to the generated schemas
   (lossless changes only; an unsafe difference exits with code 3 and
   changes nothing — see ``schema_migrate``), ensure the three tables
   exist, and build the write
   backend (forked transcode workers when ``TRANSCODE_WORKERS > 0``) — all
   before the event loop exists, because the fork backend must be
   constructed while the process is still single-threaded.
3. Connect to NATS and ensure the ``otel-stream`` exists.
4. Build one :class:`SignalConsumer` per signal (logs / metrics / traces),
   sharing the backend, with per-signal backpressure limits.
5. Start the Prometheus poller and the HTTP ``/metrics`` endpoint.
6. Start all three consumers and block until SIGINT/SIGTERM (or a fatal
   backend error).
7. Graceful shutdown: stop consumers (flush + drain in-flight appends),
   stop the metrics poller (final sync), close NATS, close the backend.
   A fatal backend (dead transcode worker) exits non-zero so the container
   restarts and JetStream redelivers the un-acked messages.
   Once shutdown begins the NATS client stops reconnecting and its errors
   are logged as one-line INFOs: on a stack restart the peer usually goes
   away before we finish draining, and a backtrace per dropped connection
   is pure noise (see ``_make_nats_error_cb`` / ``_close_nats_quietly``).
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal as signal_mod
import sys
from collections.abc import Awaitable, Callable
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import infino
import nats
import nats.js.api

from . import schema_migrate
from .batcher import Batch
from .backend import Backend, ForkBackend, InProcessBackend
from .config import Config, load_config
from .consumer import STREAM_NAME, SignalConsumer
from .metrics import Metrics
from .schemas import SCHEMAS
from .sink import InfinoSink

logger = logging.getLogger(__name__)

# Signal → table-name attribute on Config.
_TABLE_ATTR = {
    "logs": "logs_table",
    "metrics": "metrics_table",
    "traces": "traces_table",
}


class _MetricsHandler(BaseHTTPRequestHandler):
    """Minimal HTTP handler that serves Prometheus text on GET /metrics."""

    # Set by the server factory; one handler instance per request in
    # ThreadingHTTPServer, so this is safe to share.
    metrics: Metrics

    def do_GET(self) -> None:
        try:
            if self.path == "/metrics":
                body = self.metrics.generate_latest()
                self.send_response(200)
                self.send_header("Content-Type", self.metrics.content_type)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            else:
                self.send_response(404)
                self.end_headers()
        except (BrokenPipeError, ConnectionResetError):
            # The client (e.g. the container healthcheck under a GIL-heavy
            # load) went away before the response finished. Nothing to do —
            # socketserver's handle_error would otherwise print a traceback
            # for every occurrence.
            logger.debug("metrics client disconnected early")

    def log_message(self, format, *args):
        # Route access logs through the standard logger at debug level.
        logger.debug("metrics http: " + format, *args)


def _ensure_database(db: infino.Connection, uri: str) -> None:
    """Create the Infino database if it does not already exist.

    Existence is probed with ``list_tables()``: it returns a list when the
    database exists and raises ``KeyError`` when it does not. We only call
    ``create_database()`` for the missing case, because on a hosted target
    (Infino Cloud) ``create_database()`` raises if the database already
    exists — so an unconditional create would fail on every boot after the
    first. On a local-path backend ``create_database()`` is a no-op when the
    database exists, but the probe makes the intent explicit and uniform.

    Failures are wrapped in a ``RuntimeError`` with an actionable message so
    the operator sees a clear cause (bad key, wrong URL, no permission)
    instead of a raw ``KeyError``.
    """
    try:
        try:
            db.list_tables()
            logger.info("infino database already exists: %s", uri)
            return
        except KeyError:
            logger.info("infino database missing, creating: %s", uri)
            db.create_database()
            logger.info("infino database created: %s", uri)
    except RuntimeError:
        raise
    except Exception as e:
        raise RuntimeError(
            f"could not create Infino database at {uri!r}: {e}\n"
            "Check that INFINO_URL is correct, INFINO_KEY has permission to "
            "create databases, and the service is reachable."
        ) from e


def _start_metrics_server(metrics: Metrics, port: int) -> ThreadingHTTPServer:
    _MetricsHandler.metrics = metrics
    server = ThreadingHTTPServer(("0.0.0.0", port), _MetricsHandler)
    asyncio.get_running_loop().run_in_executor(None, server.serve_forever)
    logger.info("prometheus /metrics listening on :%d", port)
    return server


def _make_nats_error_cb(
    is_shutting_down: Callable[[], bool],
) -> Callable[[Exception], Awaitable[None]]:
    """Build the NATS client's ``error_cb``: one line, never a backtrace.

    The client routes every connection-level hiccup here: the EOF when the
    server dies, and every failed connect once it starts its reconnect
    loop. Mid-run the client's own reconnect machinery recovers from all
    of them, and during a stack restart the peer is going away on purpose
    (compose stops containers concurrently) — a Python backtrace per
    occurrence buries real errors in routine noise. The exception stays
    named on the line so the cause is still visible.
    """

    async def _nats_error_cb(ex: Exception) -> None:
        if is_shutting_down():
            logger.info(
                "nats: error during shutdown (expected; the server may be "
                "stopping first): %s", ex,
            )
        else:
            logger.error("nats: encountered error: %s", ex)

    return _nats_error_cb


async def _close_nats_quietly(nc: nats.aio.client.Client) -> None:
    """Close the NATS client without ever raising.

    ``nc.close()`` flushes the transport before dropping it, which raises
    (ConnectionResetError) when the server already went away — the normal
    case on a stack restart, and harmless: un-acked messages redeliver
    after the restart. Letting it unwind would print a traceback and exit
    non-zero on an otherwise clean shutdown.
    """
    try:
        await nc.close()
    except Exception as e:
        logger.info(
            "nats: connection already gone during shutdown (%s); "
            "closed locally", e,
        )


async def run(
    cfg: Config,
    sinks: dict[str, InfinoSink] | None = None,
    backend: Backend | None = None,
) -> None:
    """Run the daemon until cancelled.

    ``sinks`` and ``backend`` are built in :func:`main` before the event
    loop (the fork backend must be constructed single-threaded); when
    omitted they are built here (the pre-fork layout, kept for tests).
    """
    # --- Infino ---------------------------------------------------------
    if sinks is None:
        db = infino.connect(
            cfg.infino_connect_uri(),
            api_key=cfg.infino_key,
        )
        _ensure_database(db, cfg.infino_connect_uri())

        sinks = {}
        for sig in ("logs", "metrics", "traces"):
            schema, index_spec = SCHEMAS[sig]
            table_name = getattr(cfg, _TABLE_ATTR[sig])
            sinks[sig] = InfinoSink(
                db, table_name, schema, index_spec,
                max_batch_bytes=cfg.sink_max_batch_bytes,
                max_batch_rows=cfg.sink_max_batch_rows,
            )
            # Fail fast if the table can't be opened/created.
            sinks[sig].ensure_table()

    # Created before the NATS client so its error callback can check it:
    # while set, connection errors are expected (we are exiting, or the
    # peer is exiting alongside us) and the callback downgrades them to
    # one-line INFOs instead of ERROR + backtrace.
    stop_event = asyncio.Event()

    # --- NATS -----------------------------------------------------------
    # The NATS client's default error callback only logs, so client-side
    # errors (SlowConsumerError, connection resets) are otherwise invisible.
    # We pass a logging error_cb (re-raising would corrupt the client's
    # internal read loop, so we must not) and a disconnected_cb that flags
    # the consumers: when the connection drops, each consumer's poll loop
    # notices the flag, tears down its (stale) subscription, and re-subscribes
    # once the client has reconnected. The client itself is resilient
    # (allow_reconnect), so we only need to refresh our JetStream subs.
    _nats_error_cb = _make_nats_error_cb(stop_event.is_set)

    # Consumers are populated below; the closure reads the dict by name, so it
    # sees the populated entries when the callback fires.
    consumers: dict[str, SignalConsumer] = {}

    async def _nats_disconnected_cb() -> None:
        for c in consumers.values():
            c.mark_disconnected()

    nc = await nats.connect(
        cfg.nats_url,
        error_cb=_nats_error_cb,
        disconnected_cb=_nats_disconnected_cb,
    )
    js = nc.jetstream()
    jsm = nc.jsm()
    # WorkQueue retention: the server deletes a message once it is acked
    # (ack + delete are one server-side operation), so the stream
    # self-bounds to the un-processed backlog and a recreated durable
    # consumer can never re-read acked data. (With the old Limits retention
    # acked messages accumulated forever, and every stale-durable
    # recreation re-ingested the whole backlog as duplicate rows.)
    existing = None
    try:
        existing = await jsm.stream_info(STREAM_NAME)
    except Exception:
        pass  # no stream yet
    if existing is None:
        await js.add_stream(
            name=STREAM_NAME,
            subjects=["otel_logs", "otel_metrics", "otel_spans"],
            retention=nats.js.api.RetentionPolicy.WORK_QUEUE,
        )
        logger.info("created stream %s (workqueue retention)", STREAM_NAME)
    elif existing.config.retention != nats.js.api.RetentionPolicy.WORK_QUEUE:
        # The server refuses to change retention in place (error 10052), so
        # migration is a one-time delete + recreate at startup. Acked data
        # is already in Infino; only in-flight un-acked messages are
        # dropped (bounded by the consumers' max_ack_pending windows).
        logger.warning(
            "stream %s has retention %r (expected workqueue); the server "
            "cannot change retention in place, so deleting and recreating "
            "it — in-flight un-acked messages are dropped (acked data is "
            "already in Infino)",
            STREAM_NAME, existing.config.retention,
        )
        await jsm.delete_stream(STREAM_NAME)
        await js.add_stream(
            name=STREAM_NAME,
            subjects=["otel_logs", "otel_metrics", "otel_spans"],
            retention=nats.js.api.RetentionPolicy.WORK_QUEUE,
        )
        logger.info("recreated stream %s (workqueue retention)", STREAM_NAME)
    else:
        logger.info("stream %s exists (workqueue retention)", STREAM_NAME)

    # --- Metrics --------------------------------------------------------
    metrics = Metrics()

    # End-to-end message age: the sink observes (durable-append time − the
    # row's collector ingest stamp) per appended batch, straight from its
    # append thread. Logs only — the metrics/traces schemas carry no
    # observed-time field.
    for sig, sink in sinks.items():
        sink.message_age_hook = (
            lambda age, _sig=sig: metrics.record_message_age(_sig, age)
        )

    def _on_batch(sig: str) -> Callable[[Batch], None]:
        return lambda batch: metrics.record_batch(
            sig, batch.row_count, batch.nbytes
        )

    # A consumer-level fatal (e.g. its poll loop crashed) must stop the
    # daemon so the container restarts and JetStream redelivers the un-acked
    # messages — the same contract as a fatal backend (see below). Without
    # this, a crashed poll loop would freeze one signal's ingestion silently.
    # (stop_event itself was created above, before the NATS client.)
    consumer_fatal: list[str] = []

    def _on_consumer_fatal(reason: str) -> None:
        logger.error("consumer fatal: %s; shutting down", reason)
        consumer_fatal.append(reason)
        stop_event.set()

    # --- Consumers ------------------------------------------------------
    for sig in ("logs", "metrics", "traces"):
        consumers[sig] = SignalConsumer(
            signal=sig,
            nc=nc,
            backend=backend,
            sink=None if backend is not None else sinks[sig],
            fetch_batch_size=cfg.fetch_batch_size,
            fetch_max_bytes=cfg.fetch_max_bytes,
            fetch_timeout_s=cfg.fetch_timeout_s,
            batch_max_rows=cfg.batch_max_rows,
            batch_max_bytes=cfg.batch_max_bytes,
            ack_chunk_rows=cfg.ack_chunk_rows,
            append_timeout_s=cfg.infino_timeout,
            append_wedge_timeout_s=cfg.infino_wedge_timeout,
            append_failure_backoff_s=cfg.infino_failure_backoff,
            batch_idle_timeout_s=cfg.batch_idle_timeout_s,
            poll_interval_s=cfg.poll_interval_s,
            backlog_refresh_s=cfg.backlog_refresh_s,
            on_batch=_on_batch(sig),
            on_fatal=_on_consumer_fatal,
        )
        metrics.register_consumer(sig, consumers[sig])

    # --- Start everything ------------------------------------------------
    http_server = _start_metrics_server(metrics, cfg.prometheus_port)
    await metrics.start(interval_s=1.0)
    for sig, consumer in consumers.items():
        await consumer.start()
    logger.info("daemon started (signals: %s)", ", ".join(consumers))

    # --- Wait for shutdown signal ----------------------------------------
    loop = asyncio.get_running_loop()
    for sig_name in (signal_mod.SIGINT, signal_mod.SIGTERM):
        try:
            loop.add_signal_handler(sig_name, stop_event.set)
        except NotImplementedError:
            # Windows etc.: fall back to KeyboardInterrupt in the caller.
            pass

    # A fatal backend (dead/wedged transcode worker) must stop the daemon:
    # without this, the consumers' poll loops would just keep re-spawning
    # consume loops that die again on the fatal backend.
    fatal_task = None
    if backend is not None:
        async def _on_backend_fatal() -> None:
            reason = await backend.when_fatal()
            logger.error("backend fatal: %s; shutting down", reason)
            stop_event.set()

        fatal_task = asyncio.create_task(
            _on_backend_fatal(), name="backend-fatal-watcher"
        )

    cancelled = False
    try:
        await stop_event.wait()
        logger.info("shutdown signal received")
    except asyncio.CancelledError:
        # run() was cancelled directly (e.g. by a test or a supervisor);
        # treat it the same as a signal so we still flush + clean up, then
        # re-raise so the caller's asyncio.run() unwinds.
        logger.info("run() cancelled; shutting down")
        cancelled = True

    # --- Graceful shutdown (signal, cancellation, or fatal backend) ------
    # Also covers the cancellation path (stop_event may not be set yet):
    # from here on the NATS error callback reports shutdown-time drops as
    # expected one-line INFOs rather than ERROR backtraces.
    stop_event.set()
    # The daemon is exiting; the client must never reconnect. If the peer
    # is also going down (compose stops containers concurrently), reconnect
    # attempts would only fail against a dead server while we drain.
    # nats-py re-reads this option on every failed read/connect.
    nc.options["allow_reconnect"] = False
    if fatal_task is not None:
        fatal_task.cancel()
        try:
            await fatal_task
        except asyncio.CancelledError:
            pass
    for sig, consumer in consumers.items():
        await consumer.stop()
    await metrics.stop()
    http_server.shutdown()
    await _close_nats_quietly(nc)
    if backend is not None:
        # The shared backend outlives the consumers: consumer.stop() has
        # drained every in-flight append, so the forked transcode workers
        # can be reaped now.
        fatal = backend.fatal
        await backend.close()
        if fatal is not None:
            # Un-acked messages remain in the stream; exit non-zero so the
            # container restarts and JetStream redelivers them.
            raise RuntimeError(f"transcode backend fatal: {fatal}")
    if consumer_fatal:
        # Same contract as a fatal backend: exit non-zero so the container
        # restarts and JetStream redelivers the un-acked messages.
        raise RuntimeError(f"consumer fatal: {consumer_fatal[0]}")
    logger.info("daemon stopped")
    if cancelled:
        raise asyncio.CancelledError()



def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    try:
        cfg = load_config()
    except ValueError as e:
        logger.error("configuration error: %s", e)
        return 2
    # --- Infino + backend, before the event loop exists -------------------
    # The fork backend's workers must be forked while this process is still
    # single-threaded (forking a threaded process is unsafe in CPython): the
    # NATS client, the metrics HTTP server, and the append executors all
    # start threads once asyncio.run() runs. infino's client is synchronous
    # and starts none, so connecting and building the sinks here is safe.
    db = infino.connect(
        cfg.infino_connect_uri(),
        api_key=cfg.infino_key,
    )
    _ensure_database(db, cfg.infino_connect_uri())
    # Bring existing tables up to the generated schemas (lossless changes
    # only) before anything writes to them; an unsafe difference stops the
    # daemon here with nothing changed. See schema_migrate.
    try:
        checked = schema_migrate.reconcile(
            db,
            {getattr(cfg, _TABLE_ATTR[sig]): SCHEMAS[sig] for sig in _TABLE_ATTR},
            apply=True,
        )
        logger.info(
            "schema check: %d existing table(s) match the bridge schema%s",
            len(checked),
            "" if checked else " (tables will be created)",
        )
    except schema_migrate.SchemaMismatchError as e:
        logger.error("%s", e)
        logger.error(
            "refusing to start: run `infino-otel-schema check` for the report"
        )
        return schema_migrate.EXIT_UNSAFE
    sinks: dict[str, InfinoSink] = {}
    for sig in ("logs", "metrics", "traces"):
        schema, index_spec = SCHEMAS[sig]
        table_name = getattr(cfg, _TABLE_ATTR[sig])
        sinks[sig] = InfinoSink(
            db, table_name, schema, index_spec,
            max_batch_bytes=cfg.sink_max_batch_bytes,
            max_batch_rows=cfg.sink_max_batch_rows,
        )
        # Fail fast if the table can't be opened/created.
        sinks[sig].ensure_table()
    if cfg.transcode_workers > 0:
        backend: Backend = ForkBackend(
            sinks, cfg.transcode_workers, max_decode_bytes=cfg.max_decode_bytes
        )
        logger.info(
            "write backend: %d forked transcode workers",
            cfg.transcode_workers,
        )
    else:
        backend = InProcessBackend(sinks, max_decode_bytes=cfg.max_decode_bytes)
        logger.info("write backend: in-process (TRANSCODE_WORKERS=0)")
    rc = 0
    try:
        asyncio.run(run(cfg, sinks, backend))
    except KeyboardInterrupt:
        pass
    except RuntimeError as e:
        logger.error("%s", e)
        rc = 1
    wedged = backend.wedged_appends
    if wedged:
        # An append thread is still blocked inside the Infino SDK. The
        # interpreter joins executor threads at exit, so a normal exit would
        # hang forever (the 2026-11-17 incident needed a manual kill). Its
        # rows were never acked, so nothing is lost: hard-exit non-zero and
        # let the container restart.
        logger.error(
            "append thread(s) still blocked in the Infino SDK (%s); "
            "hard-exiting", ", ".join(wedged),
        )
        logging.shutdown()
        os._exit(1)
    return rc


if __name__ == "__main__":
    sys.exit(main())
