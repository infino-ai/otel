"""Write backend: the seam between the consumer and decode/transform + Infino append.

The consumer talks to a :class:`Backend` instead of a sink directly:

- ``transcode(signal, data)`` — decode the OTLP payload and transform it to
  a ``pa.RecordBatch`` typed to the signal's schema. Raises on failure (the
  consumer's poison path).
- ``append(signal, table)`` — append an Arrow Table durably; blocks (as a
  coroutine) until the commit is confirmed.
- ``sink_stats(signal)`` — a ``SinkStats``-shaped object for the signal
  (duck-typed by ``metrics.py``).
- ``close()`` — release backend resources.

:class:`InProcessBackend` runs decode/transform in a worker thread and
appends on a per-signal single-thread executor — the original in-process
pipeline re-exposed behind the seam. Pass ``sink=`` to
:class:`~infino_otel.consumer.SignalConsumer` and this is what you get (the
consumer builds and owns one).

:class:`ForkBackend` runs decode/transform in a pool of forked worker
processes (the transcode is GIL-bound, so threads cannot spread it across
cores) and appends in-process. The daemon builds one in ``main()`` before
``asyncio.run`` and shares it across all three consumers.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import functools
import logging
import multiprocessing
import queue as queue_mod
from abc import ABC, abstractmethod
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import pyarrow as pa

from . import decode, transform
from .sink import InfinoSink

logger = logging.getLogger(__name__)


class TranscodeError(RuntimeError):
    """Decode/transform failed for a payload (a poison message).

    The consumer acks these (the message is undecodable and would loop
    forever); the ``decode_errors`` metric is the actionable signal.
    """


class TranscodeTimeout(RuntimeError):
    """The transcode worker did not answer in time.

    An infrastructure failure, not a data problem: the consumer must NOT
    ack (the payload is presumably fine and will be retried on redelivery).
    """


class AppendError(RuntimeError):
    """A remote append failed. The caller leaves the messages un-acked."""


class AppendBusyError(AppendError):
    """The signal's previous append is still running (abandoned by the
    consumer's watchdog, its thread still blocked in the SDK).

    Raised instead of queueing behind it: the executor's work queue is
    unbounded, and every job parked there pins its Arrow table — a hung
    connection would otherwise leak one table per watchdog period
    (2026-11-17: 66 GB RSS after ~24 h). The caller leaves the messages
    un-acked, as for any failed append.
    """


class WorkerDiedError(RuntimeError):
    """A backend worker process died; the backend is now fatal.

    Pending and subsequent requests fail with this. The consumer must NOT
    ack (un-acked messages are redelivered after the daemon restarts).
    """


class Backend(ABC):
    """Interface the consumer uses for transcode + durable append."""

    @abstractmethod
    async def transcode(self, signal: str, data: bytes) -> pa.RecordBatch:
        """Decode + transform one NATS message payload. Raises on failure."""

    async def transcode_batch(
        self, signal: str, payloads: list[bytes]
    ) -> list[pa.RecordBatch | BaseException]:
        """Decode + transform a group of payloads.

        Returns one outcome per payload, in input order: a
        ``pa.RecordBatch`` on success or the raised exception (the caller
        decides ack/redelivery per outcome). The default runs
        :meth:`transcode` per payload; backends that decode in their own
        workers override this to batch the round-trip (per-message dispatch
        from the event loop is an O(messages) glue cost — the 2026-09
        profile showed it starving the worker pool and capping intake).
        """
        return list(
            await asyncio.gather(
                *(self.transcode(signal, p) for p in payloads),
                return_exceptions=True,
            )
        )

    @abstractmethod
    async def append(self, signal: str, table: pa.Table) -> None:
        """Append an Arrow Table durably. Blocks until committed (or raises)."""

    @abstractmethod
    def sink_stats(self, signal: str) -> Any:
        """The signal's ``SinkStats``-shaped stats object."""

    @property
    @abstractmethod
    def fatal(self) -> str | None:
        """Fatal error reason (worker death); ``None`` while healthy."""

    async def when_fatal(self) -> str:
        """Await until the backend becomes fatal; return the reason.

        The in-process backend never goes fatal, so this awaits forever —
        the caller cancels the awaiting task on shutdown. The fork backend
        goes fatal when a transcode worker dies or wedges, and the daemon
        uses this to trigger a graceful shutdown (which exits non-zero so
        the container restarts and JetStream redelivers the un-acked
        messages).
        """
        await asyncio.Event().wait()
        return ""  # unreachable

    @property
    def wedged_appends(self) -> list[str]:
        """Signals whose append thread was still running at :meth:`close`.

        Such a thread is blocked in the SDK and can never be joined, so the
        process cannot exit normally (the interpreter joins executor threads
        at exit); ``main`` hard-exits instead. Empty for backends without
        append threads.
        """
        return []

    @abstractmethod
    async def close(self) -> None:
        """Release backend resources. Idempotent."""


class InProcessBackend(Backend):
    """Decode/transform in threads; append on a per-signal single-thread executor.

    The per-signal append executor preserves Infino's one-writer-per-table
    constraint (serial by construction) while keeping the event loop free to
    own the NATS pull, acks, and reconnection.
    """

    # close(): how long to wait for a still-running append thread before
    # giving up on it (it is then reported via wedged_appends).
    _CLOSE_APPEND_WAIT_S = 10.0

    def __init__(
        self,
        sinks: dict[str, InfinoSink],
        max_decode_bytes: int = 8 * 1024**2,
    ) -> None:
        self._sinks = sinks
        self._max_decode_bytes = max_decode_bytes
        self._append_executors = {
            sig: ThreadPoolExecutor(
                max_workers=1, thread_name_prefix=f"infino-append-{sig}"
            )
            for sig in sinks
        }
        # The signal's most recent append job. At most one job per executor
        # ever exists: append() refuses to submit while it is still running
        # (see AppendBusyError), so the executor's own (unbounded) work queue
        # never holds a parked job.
        self._append_jobs: dict[str, concurrent.futures.Future | None] = {
            sig: None for sig in sinks
        }
        self._wedged: list[str] = []
        self._closed = False

    async def transcode(self, signal: str, data: bytes) -> pa.RecordBatch:
        def work() -> pa.RecordBatch:
            records = decode.decode(signal, data, self._max_decode_bytes)
            return transform.transform(signal, records)

        # Off the event loop: the OTLP decode is fast and the transform is
        # the CPU-bound part of the pipeline.
        return await asyncio.to_thread(work)

    async def transcode_batch(
        self, signal: str, payloads: list[bytes]
    ) -> list[pa.RecordBatch | BaseException]:
        def work() -> list[pa.RecordBatch | BaseException]:
            outcomes: list[pa.RecordBatch | BaseException] = []
            for data in payloads:
                try:
                    records = decode.decode(signal, data, self._max_decode_bytes)
                    outcomes.append(transform.transform(signal, records))
                except Exception as e:
                    # Per-message poison: keep the outcome indexed to
                    # payloads (the consumer counts + acks these).
                    outcomes.append(e)
            return outcomes

        # One executor round-trip for the whole group instead of one per
        # message: per-message dispatch from the event loop was the serial
        # intake limit (2026-09 profile), not the decode/transform CPU.
        return await asyncio.to_thread(work)

    async def append(self, signal: str, table: pa.Table) -> None:
        prev = self._append_jobs[signal]
        if prev is not None and not prev.done():
            raise AppendBusyError(
                f"previous {signal} append is still running; not queueing "
                f"behind it"
            )
        job = self._append_executors[signal].submit(
            self._sinks[signal].append, table
        )
        self._append_jobs[signal] = job
        # Cancelling this await (e.g. a watchdog) cannot stop the thread; the
        # job stays tracked in _append_jobs until it really finishes.
        await asyncio.wrap_future(job)

    def sink_stats(self, signal: str) -> Any:
        return self._sinks[signal].stats

    @property
    def fatal(self) -> str | None:
        return None

    @property
    def wedged_appends(self) -> list[str]:
        return list(self._wedged)

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        # Normally every append has finished (the consumers drained). An
        # append thread still running is blocked in the SDK: give it a short
        # grace period, then abandon it rather than hang shutdown on a join
        # that can never complete.
        running = {
            sig: job for sig, job in self._append_jobs.items()
            if job is not None and not job.done()
        }
        if running:
            await asyncio.wait(
                [asyncio.wrap_future(j) for j in running.values()],
                timeout=self._CLOSE_APPEND_WAIT_S,
            )
        for sig, ex in self._append_executors.items():
            job = running.get(sig)
            if job is not None and not job.done():
                self._wedged.append(sig)
                logger.error(
                    "append thread for %r still blocked after %.0fs at close; "
                    "abandoning it (its rows stay un-acked)",
                    sig, self._CLOSE_APPEND_WAIT_S,
                )
                ex.shutdown(wait=False, cancel_futures=True)
            else:
                ex.shutdown(wait=True)


def _transcode_worker(
    request_q: "queue_mod.Queue",
    response_q: "queue_mod.Queue",
    max_bytes: int = 8 * 1024**2,
) -> None:
    """Transcode worker main loop (runs in a forked child process).

    Workers compete with each other for requests on ``request_q`` (the OS
    delivers each item to exactly one of the forked readers — natural load
    balancing); each response goes to ``response_q`` tagged with the
    request id so the parent can route it back to the awaiting coroutine.
    Exits on a ``None`` sentinel (``close()`` puts one per worker).

    The child must never touch inherited state beyond the read-only module
    objects (OTel protos, Arrow schemas — shared copy-on-write) and the two
    queues: the NATS client, the Infino connection, and the event loop
    belong to the parent's live threads, whose forked copies are stale.
    """
    while True:
        item = request_q.get()
        if item is None:
            return  # sentinel: the parent is shutting down
        request_id, signal, payloads = item
        outcomes: list[pa.RecordBatch | BaseException] = []
        for data in payloads:
            try:
                records = decode.decode(signal, data, max_bytes)
                outcomes.append(transform.transform(signal, records))
            except (TranscodeError, TranscodeTimeout) as e:
                # Pass through unchanged: the parent's consumer treats
                # these differently (ack vs. redelivery).
                outcomes.append(e)
            except Exception as e:
                # Poison or unforeseen failure: reify as TranscodeError so
                # the consumer can count + ack it. The original
                # type/message ride along in the text.
                outcomes.append(TranscodeError(f"{type(e).__name__}: {e}"))
        try:
            response_q.put((request_id, outcomes))
        except (EOFError, OSError):
            return  # response pipe closed: the parent is going away


class ForkBackend(Backend):
    """Decode/transform in forked worker processes; append in-process.

    The 2026-09 profile showed transcode is GIL-bound: one process caps at
    ~68% real CPU no matter how many threads help. Forking N workers
    (copy-on-write: the OTel protos and Arrow schemas are inherited, not
    re-imported or re-serialized) spreads that CPU across N cores.

    The workers are forked in :meth:`__init__`, so this backend must be
    constructed while the process is still single-threaded — in the daemon
    that means in ``main()`` before ``asyncio.run`` (the NATS client, the
    metrics HTTP server, and the append executors all start threads once
    the loop runs). Forking a threaded process is unsafe in CPython.

    Appends stay in-process (an :class:`InProcessBackend` is composed in):
    Infino is one-writer-per-table, so forking buys no append parallelism.

    Failure: a dead or wedged worker makes the backend fatal — in-flight
    and subsequent requests fail with :class:`WorkerDiedError`, the
    consumer leaves the messages un-acked (JetStream redelivers after a
    restart), and the daemon exits non-zero via :meth:`when_fatal`.
    """

    # Response-queue get timeout: bounds the pump cycle so worker liveness
    # is checked at least this often even while no response is in flight.
    _PUMP_POLL_S = 0.5
    # Safety net around the pump's get(timeout=...): a timed get must never
    # exceed this; if it does, the pool is wedged.
    _PUMP_GET_DEADLINE_S = 5.0

    def __init__(
        self,
        sinks: dict[str, InfinoSink],
        num_workers: int,
        request_timeout_s: float = 30.0,
        max_decode_bytes: int = 8 * 1024**2,
    ) -> None:
        if num_workers < 1:
            raise ValueError(f"num_workers must be >= 1, got {num_workers}")
        self._request_timeout_s = request_timeout_s
        self._max_decode_bytes = max_decode_bytes
        self._fatal: str | None = None
        self._fatal_event = asyncio.Event()
        self._closed = False
        self._next_request_id = 0
        # request id → awaiting future. Event-loop thread only
        # (transcode_batch, the pump, and _fail all run on it), so no lock.
        self._pending: dict[int, asyncio.Future] = {}
        self._pump_task: asyncio.Task | None = None

        # Fork the workers before starting any thread in this process (see
        # the class docstring). The queues are created first so the parent
        # holds the write ends and each child inherits its end through the
        # fork.
        ctx = multiprocessing.get_context("fork")
        self._request_q = ctx.Queue()
        self._response_q = ctx.Queue()
        self._workers = [
            ctx.Process(
                target=_transcode_worker,
                args=(self._request_q, self._response_q, self._max_decode_bytes),
                name=f"infino-transcode-{i}",
                daemon=True,
            )
            for i in range(num_workers)
        ]
        for w in self._workers:
            w.start()
        # The pump's blocking response-queue get runs on a dedicated thread;
        # it starts only after the fork so the fork moment stays clean.
        self._pump_executor = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="fork-resp-pump"
        )
        # Appends are in-process by design (one writer per table).
        self._append_backend = InProcessBackend(sinks)
        logger.info("fork backend: %d transcode workers started", num_workers)

    # ------------------------------------------------------------------
    # Backend interface
    # ------------------------------------------------------------------

    async def transcode(self, signal: str, data: bytes) -> pa.RecordBatch:
        outcome = (await self.transcode_batch(signal, [data]))[0]
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    async def transcode_batch(
        self, signal: str, payloads: list[bytes]
    ) -> list[pa.RecordBatch | BaseException]:
        if self._closed:
            raise WorkerDiedError("fork backend is closed")
        if self._fatal is not None:
            raise WorkerDiedError(self._fatal)
        self._ensure_pump()
        request_id = self._next_request_id
        self._next_request_id += 1
        fut: asyncio.Future = asyncio.get_running_loop().create_future()
        self._pending[request_id] = fut
        self._request_q.put((request_id, signal, list(payloads)))
        try:
            return await asyncio.wait_for(fut, timeout=self._request_timeout_s)
        except asyncio.TimeoutError:
            # The worker(s) never answered: treat the pool as wedged.
            # wait_for() has already cancelled ``fut``; drop the pending
            # entry so the pump can ignore a late response.
            self._pending.pop(request_id, None)
            self._fail(
                f"transcode request timed out after "
                f"{self._request_timeout_s:.0f}s (workers wedged?)"
            )
            raise WorkerDiedError(self._fatal) from None

    async def append(self, signal: str, table: pa.Table) -> None:
        await self._append_backend.append(signal, table)

    @property
    def wedged_appends(self) -> list[str]:
        return self._append_backend.wedged_appends

    def sink_stats(self, signal: str) -> Any:
        return self._append_backend.sink_stats(signal)

    @property
    def fatal(self) -> str | None:
        return self._fatal

    async def when_fatal(self) -> str:
        # Ensure the response pump is running so worker liveness is checked
        # from the moment the watcher starts — a worker that dies before
        # the first transcode request would otherwise go undetected.
        self._ensure_pump()
        await self._fatal_event.wait()
        return self._fatal or "unknown"

    # ------------------------------------------------------------------
    # Internals (event-loop thread unless noted)
    # ------------------------------------------------------------------

    def _ensure_pump(self) -> None:
        if self._pump_task is None:
            self._pump_task = asyncio.get_running_loop().create_task(
                self._pump(), name="fork-backend-resp-pump"
            )

    async def _pump(self) -> None:
        """Deliver worker responses to their awaiting requests; watch liveness.

        The blocking response-queue get runs on the dedicated pump thread
        (a blocking get would stall the loop); each cycle the loop also
        checks that the workers are alive, so a dead worker is detected
        even while no response is in flight.
        """
        loop = asyncio.get_running_loop()
        while not self._closed:
            try:
                request_id, outcomes = await asyncio.wait_for(
                    loop.run_in_executor(
                        self._pump_executor,
                        functools.partial(
                            self._response_q.get, timeout=self._PUMP_POLL_S
                        ),
                    ),
                    timeout=self._PUMP_GET_DEADLINE_S,
                )
            except (queue_mod.Empty, EOFError):
                # Empty: nothing in flight this cycle. EOFError: every
                # response writer (the workers) is gone. Both cases fall
                # through to the liveness check, which fails the backend
                # if a worker died.
                if self._check_workers_alive():
                    return
                continue
            except asyncio.CancelledError:
                return
            except asyncio.TimeoutError:
                logger.error(
                    "fork backend: response pump stalled (get exceeded "
                    "its deadline); failing"
                )
                self._fail("response pump stalled")
                return
            fut = self._pending.pop(request_id, None)
            if fut is not None and not fut.done():
                fut.set_result(outcomes)

    def _check_workers_alive(self) -> bool:
        """Fail the backend if any worker has died. Returns True on failure."""
        if self._closed:
            return False
        for w in self._workers:
            if not w.is_alive():
                w.join(timeout=5.0)  # reap
                self._fail(
                    f"transcode worker {w.name} died (exit code {w.exitcode})"
                )
                return True
        return False

    def _fail(self, reason: str) -> None:
        """Mark the backend fatal, kill the workers, fail pending requests."""
        if self._fatal is None:
            self._fatal = reason
            logger.error("fork backend fatal: %s", reason)
            self._fatal_event.set()
        self._terminate_workers()
        pending, self._pending = self._pending, {}
        for fut in pending.values():
            if not fut.done():
                fut.set_exception(WorkerDiedError(reason))

    def _terminate_workers(self) -> None:
        for w in self._workers:
            if w.is_alive():
                w.terminate()

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        if self._fatal is None:
            # Graceful: one sentinel per worker. Sentinels are
            # indistinguishable queue items, so the workers consume them
            # while competing for the last real requests — the queue is
            # fully drained (with final responses delivered by the still-
            # running pump) before every worker exits.
            for _ in self._workers:
                self._request_q.put(None)
            for w in self._workers:
                w.join(timeout=10.0)
        # Reap whatever is left (already dead, or stuck in a long transcode).
        self._terminate_workers()
        for w in self._workers:
            w.join(timeout=5.0)
        if self._pump_task is not None:
            self._pump_task.cancel()
            try:
                await self._pump_task
            except asyncio.CancelledError:
                pass
            self._pump_task = None
        self._pump_executor.shutdown(wait=True)
        # The request queue may still hold items no worker will read (a
        # fatal backend skips the sentinel drain). Its feeder thread is a
        # daemon, but the queue also registers an atexit finalizer that
        # joins it — if the unread data exceeds the pipe capacity the
        # feeder is stuck writing into closed readers and the join hangs
        # the process. We own the queue's lifetime, so cancel the finalizer.
        self._request_q.close()
        self._response_q.close()
        for q in (self._request_q, self._response_q):
            finalizer = getattr(q, "_join_thread", None)
            if finalizer is not None:
                finalizer.cancel()
        await self._append_backend.close()
        logger.info("fork backend closed")
