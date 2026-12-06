"""NATS JetStream consumer: the per-signal ingest pipeline.

One :class:`SignalConsumer` per signal. It:

1. Binds a durable **pull** consumer on the signal's JetStream subject.
2. Fetches messages in bounded chunks (``fetch_batch_size`` per ``fetch()``
   call), then decodes OTLP/Protobuf and transforms to rows for **all
   messages in the chunk in parallel** — grouped into ``transcode_batch``
   calls so the event loop issues one executor round-trip per group
   instead of one per message (see "Processing model" below).
3. Feeds the decoded rows to a :class:`~infino_otel.batcher.Batcher`, in
   message order.
4. On batch flush, appends the rows to the :class:`~infino_otel.sink.InfinoSink`
   (serially, on a dedicated single-thread append executor, independent of
   the event loop), then acks the messages that produced the batch in paced
   sub-batches (see "Ack pacing" below) — **only after the append is durable**.

Delivery is at-least-once: a message is acked only after its rows are durably
appended. A crash between append and ack causes redelivery (and a possible
duplicate row, which Infino does not deduplicate — an accepted v1 edge case).

**Pull consumption (why not push).** With a *push* consumer the server
streams messages into the client's receive buffer as fast as it likes; under
a deep backlog the server re-pushes the full un-acked window on (re)connect,
the buffer overfills, NATS declares us a slow consumer and drops us, and the
un-acked burst redelivers into an already-full buffer — a drop/reconnect
storm that livelocks the drain no matter how the pending limits are tuned.

A *pull* consumer inverts control: the server sends nothing until we ask. We
fetch in bounded chunks and size the durable's in-flight window
(``max_ack_pending``, reconciled on every bind) to one fetch chunk plus one
ack chunk. The in-flight (fetched, not-yet-acked) window is therefore bounded
by that window rather than by the server's push rate, so the receive buffer
can never overfill and the slow-consumer condition is impossible — a deep
backlog drains smoothly, at append rate.

Chunks are bounded in *both* messages (``FETCH_BATCH_SIZE``) and bytes
(``FETCH_MAX_BYTES``). The message count alone does not cap delivery size:
a fetch of 256 messages at ~1 MiB each authorizes 256 MiB of delivery, far
past NATS' 64 MiB per-connection MaxPending — a *byte* limit shared by
every consumer on the client connection. The server declares a slow consumer
and drops the connection once pending bytes exceed it, which under a backlog
of large messages turns the drain into a drop/reconnect storm. The per-fetch
message count is therefore adapted from a running estimate of message size
so each chunk stays within ``FETCH_MAX_BYTES`` (see ``_fetch_batch_for``).

**Ack pacing (drain protection).** A flushed batch is appended in
sub-batches of at most ``ack_chunk_rows`` rows, acking each sub-batch as soon
as it is durable. Acks then keep pace with the append rate rather than
arriving all at once at the end of the batch, so the server-side un-acked
window (capped at ``max_ack_pending = fetch_batch_size + ack_chunk_rows``)
stays small and the backlog drains in step with the append rate.

**Append watchdog (``INFINO_TIMEOUT``).** The Infino SDK exposes no request
timeout, so an append whose connection goes silent never raises: it would
block that signal's single-thread append executor forever, with nothing
logged, and the xmit chain would stall silently. Every append's *wait* is
therefore capped at ``append_timeout_s`` at the one choke point all appends
pass through (:meth:`SignalConsumer._append_with_watchdog`). A timeout is
handled exactly like an append failure: warn (one line, no traceback), do
**not** ack, and let JetStream redeliver after ``ack_wait``. If the server did
commit the batch but the response was lost, redelivery writes duplicate rows;
that is the accepted at-least-once tradeoff, never a reason to ack sooner.

**Abandoned appends hold the chain (``INFINO_WEDGE_TIMEOUT``).** The timed-out
append is not cancelled — a running thread cannot be killed — so it keeps the
executor busy. Nothing may be queued behind it: the executor's work queue is
unbounded and each parked job pins its Arrow table, so a hung connection used
to leak one batch per watchdog period while the chain kept "advancing"
(2026-11-17: 22.5M rows / 66 GB RSS after ~24 h). Instead the timed-out batch
is dropped from memory (its messages stay un-acked on the stream) and its xmit
task keeps the in-flight slot until the abandoned append actually returns, so
the feed and fetch gates hold the consumer and client WIP stays at the
constant below — JetStream remains the only queue. If the abandoned append
has not returned within ``append_wedge_timeout_s``, the signal is wedged: the
consumer goes fatal (``on_fatal`` → daemon exits non-zero → container restart
with a fresh connection → redelivery). As a backstop, the in-process backend
refuses to submit an append while the previous one is still running
(:class:`~infino_otel.backend.AppendBusyError`), so the parked-job leak is
structurally impossible.

**Failed appends back off (``INFINO_FAILURE_BACKOFF``).** A failed append
(any error the sink did not retry away, or a watchdog timeout) leaves its
messages un-acked, and the next flushed batch would otherwise append at once:
against a fast-failing Infino (a cloud-side outage, a read-after-write-lagged
schema refusing the batch) that is a perpetual retry loop at the flush rate,
at least once a second per signal. So after a failure the xmit task keeps the
chain's in-flight slot for an exponential backoff — 1 s, 2 s, 4 s, ... capped
at ``append_failure_backoff_s`` (default 60 s), ±20% jitter so the signals do
not retry in lockstep — and the first successful append resets it. Holding
the slot engages the feed and fetch gates, so nothing new is fetched and
JetStream keeps the backlog; the ack contract is unchanged (failed messages
stay un-acked and redeliver after ``ack_wait``).

**Processing model (overlap, with a 1-deep WIP bound).**
Decode+transform and the Infino append run on the consumer's
:class:`~infino_otel.backend.Backend` (in-process worker threads, or the
daemon's forked worker processes — see ``backend.py``), so neither the
CPU-bound row building nor the Infino write blocks the event loop, which
owns the NATS pull, acks, and reconnection. The chunk's rows are fed to the
batcher in message order, so the ack/row lockstep the batcher relies on is
preserved.

Flushed batches flow through a **serial xmit chain**: at most one batch is
being appended (in-flight) plus at most one more queued behind it
(1-deep FIFO). The consume loop fetches and transcodes the *next* chunk
while the in-flight batch appends — the overlap that removes the old
fetch/append sawtooth — but a feed gate before each
:meth:`~infino_otel.batcher.Batcher.add` call halts the loop the moment the
chain is full (in-flight + queued), and a top-of-loop gate blocks new
fetches the same way. Per-signal client-side WIP is therefore bounded to
one fetch chunk (≤ ``fetch_max_bytes``) plus at most two flushed batches
(≤ 2 × ``batch_max_bytes``) plus the batcher's in-progress buffer (≤
``batch_max_bytes``) — a constant independent of backlog depth. The serial
chain also makes out-of-order appends impossible: batches append in
dispatch order, sub-batches in batch order. NATS JetStream remains the only
*unbounded* queue; client-side buffering cannot grow past the constant
above.

**Stream retention (WorkQueue).** ``otel-stream`` uses WorkQueue retention:
the server deletes a message once it is acked (ack + delete are one
server-side operation). The stream therefore self-bounds to the un-processed
backlog, and a recreated durable consumer can never re-read acked data — the
failure mode of the old Limits retention, where acked messages accumulated
forever and a stale-durable recreation re-ingested the whole backlog as
duplicate rows. A crash between append and ack is recovered by the server
redelivering the un-acked message after ``ack_wait`` (``ACK_WAIT_S``, sized
well above the worst-case fetch→ack time so a slow drain is never mistaken
for a dead consumer) to the same durable consumer.
"""

from __future__ import annotations

import asyncio
import itertools
import logging
import random
import time
from typing import Callable

import nats
import nats.errors
import nats.js.api
import pyarrow as pa

from .backend import (
    Backend,
    InProcessBackend,
    TranscodeTimeout,
    WorkerDiedError,
)
from .batcher import Batcher, Batch
from .sink import InfinoSink

logger = logging.getLogger(__name__)

# Signal → NATS subject (matches the OTel NATS exporter defaults).
SUBJECT_BY_SIGNAL = {
    "logs": "otel_logs",
    "metrics": "otel_metrics",
    "traces": "otel_spans",
}

# Durable consumer name per signal (one durable consumer per subject).
DURABLE_BY_SIGNAL = {
    "logs": "infino-otel-logs",
    "metrics": "infino-otel-metrics",
    "traces": "infino-otel-traces",
}

# Stream that captures all three signal subjects.
STREAM_NAME = "otel-stream"

# Hard cap on the best-effort consumer_info() round-trip in the poll loop.
# That await is the poll loop's only blocking call, and the loop also owns
# the batcher idle-flush -- so a stuck server request must not be allowed to
# starve the flush indefinitely. Internal safety bound, not an operator
# tunable. Cancellation just abandons the reply (the client's own request
# path already cleans up its response map on cancel/timeout).
BACKLOG_INFO_TIMEOUT_S = 3.0

# The durable pull consumer's ack_wait: how long a fetched message may sit
# un-acked before the server redelivers it. It must exceed the worst-case
# fetch→ack time — the time to drain the in-flight window (max_ack_pending
# rows) at the minimum sustainable append rate. The server default (30 s) is
# far below that under sustained load: redelivered messages are decoded and
# appended a second time, producing duplicate rows (2026-10-02: a
# multi-signal load produced 554k duplicate spans). 600 s bounds
# fetch→ack far above any realistic drain (the ~501k-row window would have
# to drain slower than ~835 rows/s to trip it). Internal constant, not an
# operator tunable; the trade-off is slower redelivery after a crash (up to
# 10 min) in exchange for no load-induced duplication.
ACK_WAIT_S = 600.0


# First failed-append backoff step, seconds; doubles per consecutive failure
# up to append_failure_backoff_s (see module docstring, "Failed appends back
# off"). A module constant so tests can shrink the time scale.
_FAILURE_BACKOFF_BASE_S = 1.0


class SignalConsumer:
    """Ingest one signal from NATS JetStream into an Infino table."""

    def __init__(
        self,
        *,
        signal: str,
        nc: nats.aio.client.Client,
        sink: InfinoSink | None = None,
        backend: Backend | None = None,
        subject: str | None = None,
        durable: str | None = None,
        stream: str = STREAM_NAME,
        fetch_batch_size: int = 256,
        fetch_timeout_s: float = 1.0,
        fetch_max_bytes: int = 8 * 1024 * 1024,
        batch_max_rows: int = 10_000,
        batch_max_bytes: int = 32 * 1024 * 1024,
        ack_chunk_rows: int = 50,
        append_timeout_s: float | None = None,
        append_wedge_timeout_s: float | None = None,
        append_failure_backoff_s: float | None = None,
        transcode_chunk_size: int = 32,
        batch_idle_timeout_s: float = 1.0,
        poll_interval_s: float = 0.1,
        backlog_refresh_s: float = 1.0,
        on_batch: Callable[[Batch], None] | None = None,
        on_fatal: Callable[[str], None] | None = None,
    ) -> None:
        self.signal = signal
        self._on_batch_hook = on_batch
        self._on_fatal = on_fatal
        self._nc = nc
        # Decode/transform + append go through the backend. When only a sink
        # is given (tests, single-process use) the consumer builds and owns
        # an in-process backend for it; a shared backend (the daemon's
        # multiprocess backend) is closed by its owner, not by us.
        if backend is None:
            if sink is None:
                raise ValueError("one of sink= or backend= is required")
            self._backend = InProcessBackend({signal: sink})
            self._owns_backend = True
        else:
            self._backend = backend
            self._owns_backend = False
        self._subject = subject or SUBJECT_BY_SIGNAL[signal]
        self._durable = durable or DURABLE_BY_SIGNAL[signal]
        self._stream = stream
        # Pull consumption: messages requested per fetch() call, and the bound
        # on the in-flight (fetched, not-yet-acked) window. See the module
        # docstring ("Pull consumption").
        self._fetch_batch_size = fetch_batch_size
        # Byte bound on each fetch chunk: the per-fetch message count is
        # clamped so a chunk's delivery stays under this (see
        # _fetch_batch_for and the module docstring, "Pull consumption").
        self._fetch_max_bytes = fetch_max_bytes
        # EMA of observed message size (bytes), used to adapt the per-fetch
        # message count to the byte bound. Starts at 1 MiB — a conservative
        # upper bound for the OTLP payloads this daemon sees — so the first
        # chunks are small and safe for unknown sizes; the estimate decays
        # toward the true size as messages arrive, and the batch count grows
        # back toward fetch_batch_size for small messages.
        self._est_msg_bytes: float = 1 * 1024 * 1024
        # Drain pacing: the batch is appended in sub-batches of at most this
        # many rows, acking each sub-batch as soon as it is durable, so the
        # un-acked window drains in step with the append rate. See the module
        # docstring ("Ack pacing").
        self._ack_chunk_rows = ack_chunk_rows
        # Watchdog on one backend.append() (see the module docstring, "Append
        # watchdog"). None disables it. Enforced in _on_batch, the only path
        # to an append, so it covers every backend implementation.
        self._append_timeout_s = append_timeout_s
        # How long a timed-out (abandoned) append may keep running before the
        # signal is declared wedged and the consumer goes fatal (see the
        # module docstring, "Abandoned appends hold the chain"). None = hold
        # until it returns or the consumer stops, never fatal.
        self._append_wedge_timeout_s = append_wedge_timeout_s
        # The backend append the watchdog gave up waiting for; its thread is
        # still running. Set by _append_with_watchdog, cleared once it
        # returns. While set, no further append is submitted.
        self._abandoned_append: asyncio.Task | None = None
        # Failed-append backoff cap (see the module docstring, "Failed appends
        # back off"); None disables it. _append_failures counts consecutive
        # failed appends (reset by a success); _append_failed marks the
        # current xmit task's batch as failed so _xmit_batch holds after it.
        self._append_failure_backoff_s = append_failure_backoff_s
        self._append_failures = 0
        self._append_failed = False
        # Messages grouped per backend.transcode_batch call: keeps the
        # event loop's dispatch cost O(groups) instead of O(messages) —
        # per-message dispatch was the serial intake limit (2026-09
        # profile). 32 ≈ one fetch chunk (256) in 8 round-trips.
        self._transcode_chunk_size = transcode_chunk_size
        self._poll_interval_s = poll_interval_s
        # Backlog gauges are refreshed from the server at most this often:
        # each refresh is a JetStream consumer_info API request, and the poll
        # loop ticks far more often than an operator needs a fresh backlog
        # number (its 0.1 s cadence is for the batcher idle trigger).
        self._backlog_refresh_s = backlog_refresh_s
        self._last_backlog_ts = 0.0

        # Stats surfaced via Prometheus in package 5.
        self.messages_received = 0
        self.messages_acked = 0
        self.decode_errors = 0
        # Appends that exceeded append_timeout_s (treated as failures: their
        # messages stay un-acked). Counted separately from sink errors so a
        # hung connection is visible even though the sink never returns.
        self.append_timeouts = 0
        # Times the signal held after a failed append, and for how long in
        # total (seconds): the backoff is visible without reading logs.
        self.append_backoffs = 0
        self.append_backoff_seconds = 0.0
        # Rows/bytes decoded off the wire (before batching). Compared 1:1
        # against rows_appended/bytes_appended to spot rows dropped between
        # NATS-dequeue and durable Infino write.
        self.rows_received = 0
        self.bytes_received = 0
        self._pending_messages = 0  # gauge: un-acked messages in flight

        # The batcher is synchronous (called from add() / poll_idle()), so it
        # cannot await the async append. on_flush is therefore a sync
        # dispatcher that schedules _on_batch on the running event loop.
        self._batcher = Batcher(
            max_rows=batch_max_rows,
            max_bytes=batch_max_bytes,
            idle_timeout_s=batch_idle_timeout_s,
            on_flush=self._dispatch_flush,
        )
        self._sub = None  # PullSubscription, once bound
        # Messages fetched but not yet handed to the batcher (set by the
        # consume loop between fetch() and the parallel decode step; the
        # poll loop
        # reads it to clamp the ack_pending gauge — see _update_backlog).
        self._fetch_inflight = 0
        self._stopped = asyncio.Event()
        # fetch() timeout: bounds how long a fetch blocks for a full chunk.
        # When it expires, fetch() returns the partial chunk already
        # collected, or raises nats.errors.TimeoutError if nothing arrived
        # (the consume loop treats that as "empty for now" and re-fetches),
        # so this only caps the wait when the stream is idle.
        self._fetch_timeout_s = fetch_timeout_s
        # Set by the NATS disconnected_cb (see main.py) when the connection
        # drops. The poll loop notices it and re-binds, because a dropped
        # connection leaves the consume loop blocked in fetch() (the client
        # neither raises nor ends the fetch promptly), so the loop alone
        # can't detect the drop.
        self._disconnected = asyncio.Event()
        # Set while the poll loop is mid-reconnect (see _reconnect); the
        # consume loop checks self._sub is None and waits instead of racing
        # _reconnect over the subscription.
        self._reconnecting = False
        # Serial xmit chain (see module docstring, "Processing model"): at
        # most one batch in-flight (appending) plus a 1-deep FIFO slot for
        # the next. The feed/top-of-loop gates pause the consume loop while
        # both are occupied, bounding per-signal WIP to a constant.
        self._xmit_inflight: asyncio.Task | None = None
        self._xmit_queued: Batch | None = None
        # Set whenever the chain shrinks (in _on_xmit_done); the gates wait
        # on it. No lost-wakeup window: the _xmit_full() check and the
        # clear() in _wait_xmit_slot happen with no await between, and the
        # wait loop re-checks the condition (guards spurious wakes).
        self._xmit_slot_free = asyncio.Event()
        # Un-acked window, keyed by JetStream stream sequence: seq -> rows.
        # The sequence is stable across redeliveries (the server re-sends
        # the same one), so a redelivered message overwrites its first
        # delivery's entry instead of leaking a stale msg object that can
        # never be acked.
        self._unacked: dict[int, int] = {}
        # Seqs counted in _pending_messages (fetched, not yet acked); a
        # redelivery of a still-tracked seq must not be counted twice.
        self._pending_seqs: set[int] = set()
        # Key space for messages without JS metadata (defensive fallback):
        # a negative counter, disjoint from real stream sequences. id() is
        # unsafe as a key — it can be reused after GC.
        self._anon_seq = itertools.count(1)
        # Backlog observability: refreshed from the server by the poll loop
        # (see _update_backlog). num_pending = messages still in the stream
        # awaiting delivery to this consumer (the upstream backlog, which the
        # daemon can only see by asking); num_ack_pending = fetched but not
        # yet acked (should track the in-flight window, bounded by
        # fetch_batch_size).
        self._num_pending: int | None = None
        self._num_ack_pending: int | None = None
        # --- ack/append integrity instrumentation -------------------------
        # Rows belonging to messages we have acked. We always append a
        # sub-batch before acking its messages, so this must never exceed the
        # sink's rows_appended; a violation means rows were acked without a
        # durable append.
        self._acked_rows_total = 0
        # Reason string once a fatal (poll-loop crash) is detected; on_fatal
        # (if wired) is invoked to trigger daemon shutdown.
        self._fatal: str | None = None
        # Watchdog: last time the xmit chain made progress (a batch
        # dispatched or completed). Used to detect a wedged chain.
        self._xmit_last_progress = time.monotonic()
        self._stuck_warned = False

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    async def start(self) -> None:
        """Bind the initial pull subscription and start the consume + poll
        loops.

        The subscription is bound here (before the consume loop starts) so
        that ``self._sub`` is live when the loop fetches from it. Reconnection
        is handled separately by :meth:`_reconnect` (driven by the poll loop),
        which owns all subsequent bind/unbind calls.
        """
        logger.info(
            "consumer[%s] will bind pull subscription to %s (durable=%s, fetch_batch=%d)",
            self.signal, self._subject, self._durable, self._fetch_batch_size,
        )
        await self._subscribe()
        # Start the consume loop (drains self._sub) and the idle-poll loop.
        self._task = asyncio.create_task(self._run(), name=f"consume-{self.signal}")
        self._poll_task = asyncio.create_task(
            self._poll_loop(), name=f"poll-{self.signal}"
        )

    async def stop(self) -> None:
        """Stop consuming, flush pending rows, and unbind.

        The consume loop is cancelled (not just signalled) so that a blocked
        ``fetch()`` cannot hang shutdown; the batcher is then force-flushed so
        buffered rows are appended.

        Messages whose rows were NOT durably appended are left un-acked —
        never acked here. On a WorkQueue stream an ack deletes the message,
        so final-acking would be silent data loss; leaving them un-acked lets
        the durable store redeliver them after ``ack_wait`` (at-least-once).
        """
        self._stopped.set()
        for attr in ("_task", "_poll_task"):
            task = getattr(self, attr, None)
            if task is not None and not task.done():
                task.cancel()
        for attr in ("_task", "_poll_task"):
            task = getattr(self, attr, None)
            if task is not None:
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        # Drain the xmit chain (in-flight + queued batches) before
        # force-flushing, so the shutdown flush doesn't race a concurrent
        # append (which would duplicate the batch's rows).
        await self._drain_xmit()
        # Flush any rows still buffered so we don't lose them on shutdown.
        # This dispatches a new batch into the (now empty) chain; drain it
        # too so the rows are durably written before stop() returns.
        self._batcher.flush_if_nonempty()
        await self._drain_xmit()
        # All appends are now durable (every flush task drained above), so
        # the backend holds no in-flight work and closing is immediate.
        # A shared backend (the daemon's multiprocess backend) is closed by
        # its owner (main) after all consumers have stopped.
        if self._owns_backend:
            await self._backend.close()
        # Leave anything still un-acked UN-ACKED — never ack here. In the
        # normal flow the xmit chain is fully drained above (every in-flight
        # / queued / buffered message appended then acked), so _unacked
        # should be EMPTY here. A non-empty window means rows that were NOT
        # durably appended (a failed append, or a batch cancelled mid-flight).
        # Acking would delete them on the WorkQueue stream = silent data
        # loss; leaving them un-acked lets the durable store redeliver them
        # after ack_wait (at-least-once, no loss).
        if self._unacked:
            unacked_rows = sum(self._unacked.values())
            logger.warning(
                "consumer[%s] stop(): leaving %d un-acked msgs (%d rows) "
                "UN-ACKED for JetStream redelivery — their rows may not be "
                "durably appended (state: %s)",
                self.signal, len(self._unacked), unacked_rows,
                self._state_dump(),
            )
        # Clear local tracking WITHOUT counting these as acked (they are
        # still on the stream), then check the ack/append invariant over what
        # we actually acked.
        self._pending_messages -= len(self._pending_seqs)
        self._pending_seqs.clear()
        self._unacked.clear()
        self._check_ack_append_invariant("stop")
        # Unsubscribe best-effort: destroys the pull inbox so no further
        # fetch responses can arrive. The durable consumer persists on the
        # server side and resumes where it left off on the next start.
        if self._sub is not None:
            try:
                await self._sub.unsubscribe()
            except Exception:
                logger.debug(
                    "consumer[%s] unsubscribe failed during stop", self.signal, exc_info=True
                )
            self._sub = None

    # ------------------------------------------------------------------
    # Pull subscription + consume loop
    # ------------------------------------------------------------------

    async def _subscribe(self) -> None:
        """Bind (or re-bind) the durable pull subscription.

        Called at start and after any transient connection drop. The durable
        consumer is keyed by name, so re-binding resumes from where the server
        left off (un-acked messages are redelivered on the next fetch).

        The consumer is configured with ``max_ack_pending =
        fetch_batch_size + ack_chunk_rows``: this is the in-flight window
        bound the design relies on (the client fetches at most one chunk at a
        time; the window additionally covers the ack round-trip for the
        current sub-batch — see module docstring, "Ack pacing").

        ``ack_wait`` is set to ``ACK_WAIT_S``: it must exceed the worst-case
        time to drain the in-flight window, or a slow drain under load
        redelivers messages that are still mid-pipeline — and the
        redelivered copies append duplicate rows.

        For a pre-existing *pull* durable, ``pull_subscribe`` binds to the
        server-side config and ignores ours, so if the durable's
        ``max_ack_pending`` differs from the desired value (created by an
        older version or with different parameters) we delete it and let
        ``pull_subscribe`` recreate it; in-flight un-acked messages are
        redelivered once (at-least-once, an accepted v1 edge case).

        Migration: a pre-existing durable with a ``deliver_subject`` is a
        *push* consumer (created by an older version). NATS cannot convert
        push→pull, so we delete it and let pull_subscribe recreate it as a
        pull consumer. The stream still holds the un-acked messages, which
        are redelivered on the fresh consumer (at-least-once).

        A *recreated* durable starts at the stream beginning — the server
        default, and the only policy allowed on a WorkQueue stream (the
        server rejects anything else: "consumer must be deliver all on
        workqueue stream", error 10101). This is safe precisely because
        acked data has already been deleted from the stream: the only
        messages a fresh consumer can see are the un-acked in-flight
        remainder of a prior incarnation, and redelivering them is exactly
        the at-least-once recovery we want.
        """
        js = self._nc.jetstream()
        jsm = self._nc.jsm()
        existing = None
        try:
            existing = (await jsm.consumer_info(self._stream, self._durable)).config
        except Exception:
            pass  # no durable yet
        desired_max_ack_pending = self._fetch_batch_size + self._ack_chunk_rows
        desired_ack_wait = ACK_WAIT_S
        if existing is not None and existing.deliver_subject is not None:
            logger.warning(
                "consumer[%s] durable %r is a push consumer; deleting it so "
                "pull_subscribe can recreate it as a pull consumer (un-acked "
                "messages will be redelivered)", self.signal, self._durable,
            )
            try:
                await jsm.delete_consumer(self._stream, self._durable)
            except Exception:
                logger.debug(
                    "consumer[%s] delete_consumer failed", self.signal, exc_info=True
                )
        elif existing is not None and (
            existing.max_ack_pending != desired_max_ack_pending
            or existing.ack_wait != desired_ack_wait
        ):
            # A stale in-flight window would silently void the backpressure
            # bound: the server would allow far more un-acked messages than
            # we assume, and a deep backlog could overfill the pipeline. A
            # stale ack_wait (e.g. the server default of 30 s) redelivers
            # messages that are still mid-pipeline under load — the
            # redelivered copies append duplicate rows.
            logger.warning(
                "consumer[%s] durable %r config drift: max_ack_pending=%d "
                "(want %d), ack_wait=%s (want %s); recreating it (in-flight "
                "un-acked messages will be redelivered once)",
                self.signal, self._durable, existing.max_ack_pending,
                desired_max_ack_pending, existing.ack_wait,
                desired_ack_wait,
            )
            try:
                await jsm.delete_consumer(self._stream, self._durable)
            except Exception:
                logger.debug(
                    "consumer[%s] delete_consumer failed", self.signal, exc_info=True
                )
        config = nats.js.api.ConsumerConfig(
            durable_name=self._durable,
            filter_subject=self._subject,
            max_ack_pending=desired_max_ack_pending,
            ack_wait=desired_ack_wait,
        )
        # For a first-run (no durable) this creates the consumer with our
        # config; for an existing pull durable it binds to the server config.
        self._sub = await js.pull_subscribe(
            self._subject,
            durable=self._durable,
            stream=self._stream,
            config=config,
        )
        logger.info(
            "consumer[%s] bound pull subscription to %s (durable=%s, fetch_batch=%d, max_ack_pending=%d, ack_wait=%.0fs)",
            self.signal, self._subject, self._durable, self._fetch_batch_size,
            self._fetch_batch_size + self._ack_chunk_rows, desired_ack_wait,
        )

    def _fetch_batch_for(self) -> int:
        """Per-fetch message count, clamped by both the message and byte bounds.

        A fetch authorizes the server to deliver up to the requested number
        of messages, so the chunk's delivery size is count × (actual message
        size). The message-count bound alone does not cap bytes: at ~1 MiB
        per message, the default 256 is 256 MiB of delivery, which overflows
        NATS' 64 MiB per-connection MaxPending (shared by every consumer on
        this client connection) and triggers a slow-consumer drop. Clamping
        the count to fetch_max_bytes ÷ the running size estimate keeps the
        in-flight window bounded in bytes as well as in messages.

        A single message larger than the byte bound still gets a batch of 1
        (a message cannot be split) — the only case the bound cannot honour.
        """
        est = max(1, int(self._est_msg_bytes))
        return max(1, min(self._fetch_batch_size, self._fetch_max_bytes // est))

    async def _run(self) -> None:
        """Consume loop: fetch messages in bounded chunks and feed the batcher.

        Each iteration fetches a chunk sized by :meth:`_fetch_batch_for` —
        ``fetch_batch_size`` messages, further clamped by ``fetch_max_bytes``
        via the running size estimate. While a batch's rows are being
        appended (in a flush task) no further fetch is issued, so the
        in-flight (fetched, not-yet-acked) window stays bounded by one fetch
        chunk — the structural protection against the receive-buffer overfill
        that livelocks a push consumer under a deep backlog (see module
        docstring, "Pull consumption").

        When a fetch's timeout expires, nats-py's ``fetch()`` returns the
        partial chunk already collected — if any — and raises
        ``nats.errors.TimeoutError`` when nothing arrived: the idle case,
        which we loop past and re-fetch. A trickle of small messages still
        drains, because each fetch returns what it got and the idle trigger
        flushes.

        Any other exception (a dropped connection, a client error) exits the
        loop after logging; the poll loop re-binds and re-spawns a fresh one
        (via the client's disconnected_cb on a real drop, or by detecting the
        dead task on anything else — a spurious exit must not stop the
        signal silently).

        Cancellation (shutdown) is re-raised so stop() unwinds.
        """
        try:
            while not self._stopped.is_set():
                sub = self._sub
                if sub is None:
                    # _reconnect is tearing down / re-binding; wait for it to
                    # install a fresh sub (or for shutdown) before fetching.
                    await self._sleep_or_stop(0.05)
                    continue
                # Don't fetch ahead of the writer: while the xmit chain is
                # full (in-flight + queued) wait for it to shrink. Fetching
                # the *next* chunk only happens once the chain has room
                # again, so client-side WIP stays bounded (see module
                # docstring, "Processing model").
                if self._xmit_full():
                    await self._wait_xmit_slot()
                    continue
                try:
                    msgs = await sub.fetch(
                        self._fetch_batch_for(),
                        timeout=self._fetch_timeout_s,
                    )
                except asyncio.TimeoutError:
                    # Idle window: nothing arrived before the timeout, so
                    # fetch() raised instead of returning. nats-py raises
                    # its own TimeoutError subclass for the next_msg path,
                    # and a bare asyncio.TimeoutError from the fetch
                    # deadline checks; both mean "nothing more right now".
                    # A dropped connection raises ConnectionClosedError,
                    # never a TimeoutError, so this never masks a real
                    # failure. Loop and re-fetch.
                    continue
                self._fetch_inflight = len(msgs)
                if msgs:
                    # Adapt the size estimate toward the observed chunk so
                    # the next fetch request is byte-accurate for this
                    # workload: equal-weight EMA, floored at 128 bytes.
                    avg = sum(len(m.data) for m in msgs) / len(msgs)
                    self._est_msg_bytes = max(
                        0.5 * self._est_msg_bytes + 0.5 * avg, 128
                    )
                try:
                    # Decode+transform the whole chunk in parallel: msgs are
                    # grouped into transcode_batch calls of
                    # _transcode_chunk_size, so the event loop issues one
                    # executor round-trip per group instead of one per
                    # message (per-message dispatch was the serial intake
                    # limit — 2026-09 profile). Outcomes stay indexed to
                    # msgs (each: a RecordBatch or the raised exception),
                    # so the bookkeeping below runs in message order — the
                    # batcher's ack/row lockstep depends on it.
                    groups = [
                        msgs[i : i + self._transcode_chunk_size]
                        for i in range(0, len(msgs), self._transcode_chunk_size)
                    ]
                    group_outcomes = await asyncio.gather(
                        *(self._backend.transcode_batch(
                            self.signal, [m.data for m in group]
                        ) for group in groups),
                        return_exceptions=True,
                    )
                    outcomes: list = []
                    for group_outcome in group_outcomes:
                        if isinstance(group_outcome, BaseException):
                            # The batch call itself failed (worker
                            # infrastructure, not per-message data): leave
                            # every fetched message un-acked for
                            # redelivery and exit; the backend is fatal or
                            # wedged and main is shutting down.
                            logger.error(
                                "consumer[%s] backend transcode batch failure: %s; "
                                "leaving fetched messages un-acked for redelivery",
                                self.signal, group_outcome,
                            )
                            return
                        outcomes.extend(group_outcome)
                    for msg, outcome in zip(msgs, outcomes):
                        if self._stopped.is_set():
                            break
                        self.messages_received += 1
                        seq = self._note_fetch(msg)
                        if isinstance(outcome, BaseException):
                            if isinstance(outcome, (WorkerDiedError, TranscodeTimeout)):
                                # Infrastructure failure, not bad data:
                                # leave the message un-acked (JetStream
                                # redelivers it) and exit the loop. The
                                # backend is fatal or wedged and main is
                                # (or is about to be) shutting down.
                                logger.error(
                                    "consumer[%s] backend transcode failure: %s; "
                                    "leaving fetched messages un-acked for redelivery",
                                    self.signal, outcome,
                                )
                                return
                            # Undecodable message: count it, ack it (so we
                            # don't loop on a poison message), and move on.
                            # Data loss here is a decode bug, not an Infino
                            # failure — surfacing it via the metric is the
                            # actionable signal.
                            self.decode_errors += 1
                            logger.warning(
                                "consumer[%s] decode error: %s", self.signal, outcome
                            )
                            await msg.ack()
                            self._drop_pending(seq)
                            self.messages_acked += 1
                            continue
                        rb = outcome
                        # Exact Arrow accounting: the bytes decoded off the
                        # wire equal what the sink reports appended.
                        self.rows_received += rb.num_rows
                        self.bytes_received += rb.nbytes
                        if rb.num_rows:
                            # Track this message as un-acked until its rows
                            # are durably appended (the batcher flush acks it
                            # in sub-batches; see _on_batch / _ack_messages).
                            # Keyed by stream sequence: a redelivery of this
                            # message overwrites the entry (no stale leak).
                            self._unacked[seq] = rb.num_rows
                            # Feed gate BEFORE add: the batcher must not
                            # accumulate rows while the xmit chain is full
                            # (in-flight + queued). add() can synchronously
                            # flush and fill the chain, and the poll loop's
                            # idle-flush also dispatches -- if rows sat in the
                            # batcher while the chain was already full, that
                            # idle-flush would push a third batch past the
                            # 1-deep FIFO (the "xmit chain exceeded 1-deep
                            # FIFO" crash). Gating before add() keeps the
                            # batcher empty while the chain is full, so no
                            # dispatch source can overfill it. (See module
                            # docstring, "Processing model".)
                            if self._xmit_full():
                                await self._wait_xmit_slot()
                            self._batcher.add(msg, rb)
                            # New data arrived: reset the stuck-watchdog clock. The
                            # watchdog should flag "data sitting un-appended with no
                            # activity for 60s", not "no dispatch since startup" — an
                            # idle daemon that just received its first load would
                            # otherwise trip it on a stale timestamp before the first
                            # flush (seen in the 2026-10-01 lossless-load test).
                            self._xmit_last_progress = time.monotonic()
                            self._stuck_warned = False
                        else:
                            # Decoded but produced no rows (e.g. empty
                            # payload); ack now.
                            await msg.ack()
                            self._drop_pending(seq)
                            self.messages_acked += 1
                finally:
                    self._fetch_inflight = 0
        except asyncio.CancelledError:
            raise
        except Exception as ex:
            # Connection drop or client error: the poll loop (via the
            # client's disconnected_cb) will re-bind and re-spawn this loop.
            # One line, no backtrace: a drop is a routine event the daemon
            # recovers from on its own (and during a stack restart it is
            # expected); the exception type + message keep the cause
            # visible, and a spurious unexpected exit repeats the line on
            # every respawn — itself the actionable signal.
            if self._stopped.is_set():
                logger.info(
                    "consumer[%s] consume loop exiting on shutdown "
                    "(%s: %s)", self.signal, type(ex).__name__, ex,
                )
            else:
                logger.warning(
                    "consumer[%s] consume loop exited (%s: %s); awaiting "
                    "reconnect", self.signal, type(ex).__name__, ex,
                )

    def mark_disconnected(self) -> None:
        """Flag that the NATS connection dropped (called from the client's
        disconnected_cb). The poll loop reacts by re-binding the pull
        subscription and re-spawning the consume loop.

        Safe to call from the client's callback context: it only sets an
        event.
        """
        self._disconnected.set()

    async def _poll_loop(self) -> None:
        """Periodically check the batcher's idle trigger, reconnect, and
        refresh the backlog gauges.

        The consume loop is blocked in ``fetch()`` waiting for messages, so
        these things must be checked from this separate task:

        - the idle timeout (essential for the many-small-messages case),
        - a dropped NATS connection. On a drop the client neither raises nor
          ends the fetch immediately, so we detect the drop here (via the
          ``disconnected`` flag set by the client's disconnected_cb) and
          re-bind, which cancels the stale consume loop and starts a fresh
          one, and
        - a consume loop that exited on an unexpected error (it logs the
          traceback in _run); we re-bind and respawn it the same way, so a
          spurious exit cannot stop this signal's ingestion silently.

        It also refreshes the server-side backlog gauges (``num_pending`` /
        ``num_ack_pending``) for the operator: with pull consumption the
        daemon only sees what it fetches, so the upstream backlog is only
        visible by asking the server.
        """
        while not self._stopped.is_set():
            try:
                await asyncio.wait_for(self._stopped.wait(), timeout=self._poll_interval_s)
            except asyncio.TimeoutError:
                pass
            if self._stopped.is_set():
                break
            try:
                self._idle_flush_gated()
                # Re-bind + respawn the consume loop when (a) the NATS
                # connection dropped (client's disconnected_cb →
                # mark_disconnected), or (b) the consume loop exited on an
                # unexpected error (it logged the traceback in _run). Without
                # (b), a spurious loop exit would stop this signal's
                # ingestion silently until process restart.
                task = getattr(self, "_task", None)
                loop_alive = task is None or not task.done()
                if self._disconnected.is_set() or (
                    not loop_alive and not self._stopped.is_set()
                ):
                    await self._reconnect()
                await self._update_backlog()
                self._stuck_watchdog()
            except asyncio.CancelledError:
                raise
            except Exception:
                # A crash here (batcher idle-flush, reconnect, or backlog
                # refresh) would otherwise kill this task silently and freeze
                # the signal's ingestion with no log at all. Make it loud,
                # record the fatal, and trigger daemon shutdown (container
                # restart → redelivery) if a fatal handler is wired.
                self._fatal = "poll loop crashed"
                logger.error(
                    "consumer[%s] poll loop crashed; state: %s",
                    self.signal, self._state_dump(), exc_info=True,
                )
                if self._on_fatal is not None:
                    self._on_fatal(self._fatal)
                break

    async def _reconnect(self) -> None:
        """Tear down the stale consume loop + subscription and start fresh.

        Called from the poll loop when the connection drops. Cancelling the
        consume task interrupts its blocked ``fetch()``; a fresh task then
        re-binds (the durable consumer resumes from where the server left
        off). Retries with backoff until the client is reconnected and the
        bind succeeds.
        """
        self._disconnected.clear()
        self._reconnecting = True
        backoff = 1.0
        try:
            while not self._stopped.is_set():
                # Cancel the stale consume loop (interrupts its blocked fetch)
                # and wait for it to exit, so it can't re-enter and race us.
                task = getattr(self, "_task", None)
                if task is not None and not task.done():
                    task.cancel()
                    try:
                        await task
                    except asyncio.CancelledError:
                        pass
                    except Exception:
                        logger.debug(
                            "consumer[%s] stale consume loop raised during reconnect",
                            self.signal, exc_info=True,
                        )
                # Unsubscribe the current sub (destroys the pull inbox) so the
                # fresh bind gets a clean inbox. Best-effort; a dropped
                # connection has no live sub to unsubscribe.
                stale_sub = self._sub
                self._sub = None
                if stale_sub is not None:
                    try:
                        await stale_sub.unsubscribe()
                    except Exception:
                        logger.debug(
                            "consumer[%s] stale unsubscribe failed during reconnect",
                            self.signal, exc_info=True,
                        )
                # Re-bind; if the client isn't reconnected yet this raises,
                # which we back off on.
                try:
                    await self._subscribe()
                    logger.info(
                        "consumer[%s] re-bound; consume loop restarted",
                        self.signal,
                    )
                    # Spawn a fresh consume loop that fetches from the new sub.
                    self._task = asyncio.create_task(
                        self._run(), name=f"consume-{self.signal}"
                    )
                    return
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    logger.warning(
                        "consumer[%s] re-bind failed (%s); retrying in %.1fs",
                        self.signal, type(e).__name__, backoff,
                    )
                    await self._sleep_or_stop(backoff)
                    backoff = min(backoff * 2, 30.0)
        finally:
            self._reconnecting = False

    async def _update_backlog(self) -> None:
        """Refresh the server-side backlog gauges (best-effort).

        At most one consumer_info() API request per ``backlog_refresh_s``:
        the poll loop ticks far more often than an operator needs a fresh
        backlog number, so the server round-trip is throttled here (the poll
        cadence still services the batcher idle trigger). Failures (e.g.
        mid-reconnect) are ignored: the gauges keep their last value.

        The server's num_ack_pending includes messages the consume loop has
        fetched but not yet handed to the batcher (up to one fetch chunk,
        visible for a few milliseconds), which would make the gauge look
        like the window is unbounded. We clamp it to the true in-flight
        window: whatever is in the batcher (not yet acked) plus whatever is
        in the fetch loop, both of which are bounded by the fetch chunk.
        """
        now = time.monotonic()
        if now - self._last_backlog_ts < self._backlog_refresh_s:
            return
        self._last_backlog_ts = now
        try:
            # Bound the round-trip (see BACKLOG_INFO_TIMEOUT_S): this is the
            # poll loop's only blocking await, and the loop also owns the
            # batcher idle-flush, so a stuck request must not starve it.
            info = await asyncio.wait_for(
                self._nc.jsm().consumer_info(self._stream, self._durable),
                timeout=BACKLOG_INFO_TIMEOUT_S,
            )
            self._num_pending = info.num_pending
            in_flight = len(self._unacked) + self._fetch_inflight
            if self._sub is not None:
                # The client's subscription buffer also holds fetched-but-
                # unconsumed messages (a lingering fetch can park a chunk
                # there), so include it in the in-flight bound.
                in_flight += self._sub.pending_msgs
            self._num_ack_pending = min(info.num_ack_pending, in_flight)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass

    async def _sleep_or_stop(self, seconds: float) -> None:
        """Sleep up to ``seconds``, waking early on shutdown."""
        try:
            await asyncio.wait_for(self._stopped.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            pass

    # ------------------------------------------------------------------
    # Batch flush → append → ack
    # ------------------------------------------------------------------

    def _dispatch_flush(self, batch: Batch) -> None:
        """Sync on_flush callback: hand the batch to the serial xmit chain.

        Called from the (synchronous) batcher inside the consume/poll tasks,
        so a running event loop is always available. Either starts the batch
        in-flight (chain empty) or parks it in the 1-deep FIFO slot (chain
        has an in-flight batch). The feed gate in the consume loop keeps the
        chain from ever filling a second slot, so the assert below is a
        bug-detector, not a reachable state.
        """
        # Notify the metrics hook before the append starts, so the batch-size
        # histograms capture the batch even if the append fails.
        if self._on_batch_hook is not None:
            self._on_batch_hook(batch)
        # Progress marker for the stuck watchdog: a batch just entered the
        # chain, so the chain is (re-)active.
        self._xmit_last_progress = time.monotonic()
        self._stuck_warned = False
        if self._xmit_inflight is None:
            self._start_xmit(batch)
        else:
            assert self._xmit_queued is None, "xmit chain exceeded 1-deep FIFO"
            self._xmit_queued = batch

    def _start_xmit(self, batch: Batch) -> None:
        """Start ``batch``'s append+ack task as the chain's in-flight batch."""
        task = asyncio.get_running_loop().create_task(self._xmit_batch(batch))
        self._xmit_inflight = task
        task.add_done_callback(self._on_xmit_done)

    def _on_xmit_done(self, task: asyncio.Task) -> None:
        """Task done callback: shrink the chain and advance it.

        Runs on the event loop (call_soon after the task finishes).
        _on_batch catches its own append errors, so a task exception here
        would be a bug — log it. Then promote the queued batch (if any)
        and wake any gate waiter.
        """
        if not task.cancelled():
            exc = task.exception()
            if exc is not None:
                logger.error(
                    "consumer[%s] xmit task raised: %s",
                    self.signal, exc, exc_info=exc,
                )
        # Progress marker for the stuck watchdog: a batch completed.
        self._xmit_last_progress = time.monotonic()
        self._stuck_warned = False
        self._xmit_inflight = None
        if self._xmit_queued is not None:
            self._start_xmit(self._xmit_queued)
            self._xmit_queued = None
        self._xmit_slot_free.set()

    def _xmit_full(self) -> bool:
        """True while the chain holds its maximum WIP (in-flight + queued)."""
        return self._xmit_inflight is not None and self._xmit_queued is not None

    def _idle_flush_gated(self) -> None:
        """Idle-flush the batcher only when the xmit chain has room.

        Dispatching into a full chain (in-flight + queued) would exceed the
        1-deep FIFO (the "xmit chain exceeded 1-deep FIFO" crash). The consume
        loop's feed gate keeps the batcher empty while the chain is full, so
        this gate is defense in depth: it guards the poll loop's idle trigger,
        which is an independent dispatch source from the consume loop's
        add-triggered flushes.
        """
        if not self._xmit_full():
            self._batcher.poll_idle()

    async def _wait_xmit_slot(self) -> None:
        """Consume-loop backpressure: wait until the chain has room.

        Bails out on shutdown so stop() can cancel the loop. Re-checks the
        condition after every wake (spurious-wake safe).
        """
        while self._xmit_full() and not self._stopped.is_set():
            self._xmit_slot_free.clear()
            await self._xmit_slot_free.wait()

    async def _drain_xmit(self) -> None:
        """Wait until the xmit chain is fully drained (stop path).

        Must NOT be gated on _stopped: stop() sets _stopped before calling
        us, and the in-flight batch must finish for durability. The in-
        flight task is never cancelled here; _on_batch swallows append
        errors, so awaiting it is safe.
        """
        while True:
            task = self._xmit_inflight
            if task is None:
                if self._xmit_queued is None:
                    return
                # Defensive: queued but nothing in-flight — start it.
                self._start_xmit(self._xmit_queued)
                self._xmit_queued = None
                continue
            try:
                await task
            except asyncio.CancelledError:
                # Distinguish whose cancellation this is: if the xmit task
                # itself was cancelled, swallow it and keep draining; if
                # *we* (stop) were cancelled, the task is not cancelled and
                # we must propagate.
                if not task.cancelled():
                    raise
            except Exception:
                logger.debug(
                    "consumer[%s] xmit task raised during drain", self.signal,
                    exc_info=True,
                )

    async def _xmit_batch(self, batch: Batch) -> None:
        """The xmit task body: append+ack the batch, then, if an append was
        abandoned by the watchdog, keep holding the chain slot until it
        returns (see module docstring, "Abandoned appends hold the chain").

        The batch reference is dropped before holding, so the only rows kept
        alive meanwhile are the ones the abandoned append thread itself has.
        """
        self._append_failed = False
        await self._on_batch(batch)
        del batch
        if self._abandoned_append is not None:
            await self._hold_for_abandoned_append()
        if self._append_failed:
            await self._failure_backoff()

    def _failure_delay(self) -> float | None:
        """Backoff before the next append after ``_append_failures``
        consecutive failures: 1 s doubling, capped, ±20% jitter."""
        cap = self._append_failure_backoff_s
        if cap is None or self._append_failures == 0:
            return None
        # Exponent capped: an outage of a day or more counts past 1024
        # failures, where 2.0 ** n raises OverflowError.
        steps = min(self._append_failures - 1, 30)
        base = min(_FAILURE_BACKOFF_BASE_S * 2.0 ** steps, cap)
        return min(base * random.uniform(0.8, 1.2), cap)

    async def _failure_backoff(self) -> None:
        """Hold the chain's in-flight slot after a failed append, so the
        signal does not hammer a failing Infino (see module docstring,
        "Failed appends back off"). Wakes early on stop()."""
        delay = self._failure_delay()
        if delay is None or self._stopped.is_set():
            return
        self.append_backoffs += 1
        logger.warning(
            "consumer[%s] %d consecutive failed append(s); holding the signal "
            "%.1fs before the next append (JetStream keeps the backlog)",
            self.signal, self._append_failures, delay,
        )
        started = time.monotonic()
        await self._sleep_or_stop(delay)
        self.append_backoff_seconds += time.monotonic() - started

    async def _hold_for_abandoned_append(self) -> None:
        """Wait for the abandoned append to return; go fatal if it never does.

        Returns early on stop() (shutdown must not hang on a blocked thread;
        main reports a still-blocked thread via the backend's
        ``wedged_appends``).
        """
        task = self._abandoned_append
        assert task is not None
        started = time.monotonic()
        deadline = self._append_wedge_timeout_s
        stop_wait = asyncio.ensure_future(self._stopped.wait())
        try:
            while not task.done() and not self._stopped.is_set():
                remaining = None
                if deadline is not None and self._fatal is None:
                    remaining = max(deadline - (time.monotonic() - started), 0.0)
                await asyncio.wait(
                    {task, stop_wait},
                    timeout=remaining,
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if task.done() or self._stopped.is_set():
                    break
                if remaining is not None and self._fatal is None:
                    # Wedge deadline expired: the connection is hung, not
                    # slow. Restarting the daemon is the only way to get a
                    # fresh connection; keep holding the slot meanwhile.
                    self._fatal = (
                        f"{self.signal} append wedged: abandoned append still "
                        f"running after {deadline:g}s"
                    )
                    logger.error(
                        "consumer[%s] %s; un-acked messages stay on the stream "
                        "(state: %s)", self.signal, self._fatal,
                        self._state_dump(),
                    )
                    if self._on_fatal is not None:
                        self._on_fatal(self._fatal)
        finally:
            stop_wait.cancel()
        if task.done():
            self._abandoned_append = None
            if task.cancelled():
                outcome = "cancelled"
            elif task.exception() is not None:
                outcome = f"failed: {task.exception()}"
            else:
                outcome = "succeeded (its rows stay un-acked; redelivery may duplicate them)"
            logger.warning(
                "consumer[%s] abandoned append returned after a further %.0fs, %s; resuming",
                self.signal, time.monotonic() - started, outcome,
            )

    async def _on_batch(self, batch: Batch) -> None:
        """Append the batch's rows and ack in paced sub-batches.

        The batch is split into sub-batches of at most ``ack_chunk_rows``
        rows, keeping each message's rows whole (a single message always
        fits in its own sub-batch). Each sub-batch is appended (serially per
        table inside the backend) and its messages are acked *before* the
        next sub-batch's append is submitted (see module docstring, "Ack
        pacing"). This keeps the un-acked window bounded by one sub-batch
        even when a backlog burst delivered the whole batch before the first
        ack landed — the condition that otherwise livelocks the consumer on
        a slow-consumer drop.
        """
        # Build (record batches, messages) sub-batches of at most
        # ack_chunk_rows rows, keeping rows and the messages to ack in
        # lockstep. batch.batches is laid out in message order, so a
        # sub-batch is a contiguous slice of it.
        sub_batches: list[tuple[list[pa.RecordBatch], list]] = []
        cur_batches: list[pa.RecordBatch] = []
        cur_msgs: list = []
        cur_rows_n = 0
        for rb, msg, n in zip(batch.batches, batch.messages, batch.rows_by_message):
            # Split first if this message's rows would exceed the chunk cap.
            if cur_batches and cur_rows_n + n > self._ack_chunk_rows:
                sub_batches.append((cur_batches, cur_msgs))
                cur_batches, cur_msgs, cur_rows_n = [], [], 0
            cur_batches.append(rb)
            cur_msgs.append(msg)
            cur_rows_n += n
        if cur_batches:
            sub_batches.append((cur_batches, cur_msgs))

        for chunk_batches, chunk_msgs in sub_batches:
            abandoned = self._abandoned_append
            if abandoned is not None and not abandoned.done():
                # Only reachable on the stop path (normally the in-flight
                # xmit task holds the chain until the abandoned append
                # returns): never queue behind a blocked append thread.
                n_msgs = sum(len(m) for _, m in sub_batches)
                logger.warning(
                    "consumer[%s] previous append still blocked; leaving %d "
                    "msgs un-acked for redelivery", self.signal, n_msgs,
                )
                return
            # Assemble the sub-batch's rows into one Table (one append unit).
            table = pa.Table.from_batches(chunk_batches)
            try:
                await self._append_with_watchdog(table)
            except asyncio.TimeoutError:
                # The watchdog fired: no response was observed, so this is a
                # failed append — do NOT ack (the rows may or may not have
                # landed; see the module docstring, "Append watchdog"). Warn
                # rather than log a traceback: a hung endpoint re-hits this
                # every append_timeout_s per signal, so the detail would be
                # repetitive noise, and the retry policy is unchanged.
                self.append_timeouts += 1
                self._note_append_failure()
                logger.warning(
                    "consumer[%s] append timed out after %gs for %d rows; leaving %d msgs un-acked for redelivery",
                    self.signal, self._append_timeout_s, table.num_rows,
                    len(chunk_msgs),
                )
                return
            except Exception as e:
                # Append failed: do NOT ack. The messages stay un-acked
                # so JetStream redelivers them (at-least-once). Log for
                # the operator; the sink stats' last_error has detail.
                self._note_append_failure()
                logger.error(
                    "consumer[%s] append failed for %d rows; leaving %d msgs un-acked for redelivery: %s",
                    self.signal, table.num_rows, len(chunk_msgs), e,
                )
                return
            self._append_failures = 0  # durable: the backoff resets
            # Ack this sub-batch BEFORE submitting the next one's append, so
            # the server-side un-acked window stays bounded by one fetch
            # chunk plus one ack chunk (see _subscribe). The append is
            # durable at this point; the next append is queued behind it in
            # the backend (serial per table by construction).
            await self._ack_messages(chunk_msgs)

    def _note_append_failure(self) -> None:
        """Count a failed append; _xmit_batch backs off after this batch."""
        self._append_failures += 1
        self._append_failed = True

    async def _append_with_watchdog(self, table: pa.Table) -> None:
        """Append one table, capping the wait at ``append_timeout_s``.

        The Infino SDK exposes no request timeout, so a connection that goes
        silent never raises: the append executor thread would block forever
        and nothing would be logged. The watchdog bounds the *wait* only: the
        append thread keeps running (a thread cannot be killed). On expiry
        the still-running append is recorded in ``_abandoned_append`` — the
        xmit task then holds the chain until it returns, so nothing queues
        behind it (see module docstring, "Abandoned appends hold the chain")
        — and ``asyncio.TimeoutError`` is raised; ``_on_batch`` turns that
        into a warning + no ack. Disabled when ``append_timeout_s`` is None.
        """
        append = asyncio.ensure_future(self._backend.append(self.signal, table))
        if self._append_timeout_s is None:
            await append
            return
        try:
            done, _ = await asyncio.wait({append}, timeout=self._append_timeout_s)
        except asyncio.CancelledError:
            append.cancel()
            raise
        if not done:
            # Retrieve the eventual outcome so a late failure is never
            # reported as "Task exception was never retrieved".
            append.add_done_callback(
                lambda t: t.cancelled() or t.exception()
            )
            self._abandoned_append = append
            raise asyncio.TimeoutError
        append.result()

    async def _ack_messages(self, messages: list) -> None:
        """Ack a group of messages (already durably appended), per-message.

        Called per sub-batch by :meth:`_on_batch`, so the un-acked window
        drains in step with the append rate (see module docstring, "Ack
        pacing"). The consume loop keeps feeding the batcher while we are
        here, so new messages join the un-acked window after our snapshot —
        each message is acked exactly once by the flush that appended its
        rows.

        Each ``ack()`` is counted immediately (atomically per message): if an
        ack fails mid-loop, the already-acked messages keep their counters and
        stay removed from the un-acked window, while the failed one is left
        un-acked (the server redelivers it) and logged loudly. A single
        whole-loop try/except would lose the counters of messages acked
        before the failure (a counter desync).
        """
        for msg in messages:
            try:
                await msg.ack()
            except Exception as e:
                if self._stopped.is_set():
                    # Shutdown with the NATS connection already gone (the
                    # server stops concurrently on a stack restart): every
                    # remaining ack in this chunk would fail the same way.
                    # One line, no backtrace, and stop trying — the rest
                    # stay un-acked and JetStream redelivers them after the
                    # restart (at-least-once, no loss).
                    logger.info(
                        "consumer[%s] ack failed during shutdown (%s); "
                        "leaving this and the remaining messages of the "
                        "chunk un-acked for redelivery",
                        self.signal, e,
                    )
                    break
                logger.error(
                    "consumer[%s] ack failed for one message; its rows were "
                    "appended but the ack did not land — leaving it un-acked "
                    "for redelivery (state: %s)",
                    self.signal, self._state_dump(), exc_info=True,
                )
                continue
            seq = self._seq_key(msg)
            self._drop_pending(seq)
            self.messages_acked += 1
            self._acked_rows_total += self._unacked.pop(seq, 0)
        self._check_ack_append_invariant("_ack_messages")

    # ------------------------------------------------------------------
    # ack/append integrity instrumentation
    # ------------------------------------------------------------------

    def _seq_key(self, msg) -> int:
        """Stable tracking key for a fetched message: its JetStream stream
        sequence. The sequence is stable across redeliveries, so the same
        key is reused when the server re-sends an un-acked message (see
        ``_unacked``). Messages without metadata (defensive) get a unique
        negative key.
        """
        try:
            return int(msg.metadata.sequence.stream)
        except Exception:
            return -next(self._anon_seq)

    def _note_fetch(self, msg) -> int:
        """Track a fetched message; returns its tracking seq.

        Counts the seq in ``_pending_messages`` exactly once: a redelivery
        of a still-tracked seq (first delivery not yet acked) is not
        counted again, so the gauge stays exact.
        """
        seq = self._seq_key(msg)
        if seq not in self._pending_seqs:
            self._pending_seqs.add(seq)
            self._pending_messages += 1
        return seq

    def _drop_pending(self, seq: int) -> None:
        """Un-count a fetched message once its ack path completes."""
        if seq in self._pending_seqs:
            self._pending_seqs.discard(seq)
            self._pending_messages -= 1

    def _state_dump(self) -> str:
        """One compact line of consumer state for loud error logs."""
        inf = self._xmit_inflight
        if inf is None:
            inf_s = "none"
        else:
            inf_s = f"done={inf.done()},cancelled={inf.cancelled()}"
        queued_rows = self._xmit_queued.row_count if self._xmit_queued is not None else 0
        task = getattr(self, "_task", None)
        poll = getattr(self, "_poll_task", None)
        try:
            appended = self._backend.sink_stats(self.signal).rows_appended
        except Exception:
            appended = -1
        ab = self._abandoned_append
        ab_s = "none" if ab is None else f"done={ab.done()}"
        return (
            f"xmit_inflight[{inf_s}] xmit_queued_rows={queued_rows} "
            f"abandoned_append[{ab_s}] "
            f"pending_msgs={self._pending_messages} unacked_msgs={len(self._unacked)} "
            f"batcher_pending_rows={self._batcher.pending_rows} "
            f"consume_done={task.done() if task is not None else 'n/a'} "
            f"poll_done={poll.done() if poll is not None else 'n/a'} "
            f"acked_rows_total={self._acked_rows_total} rows_appended={appended} "
            f"fatal={self._fatal!r}"
        )

    def _check_ack_append_invariant(self, context: str) -> None:
        """Loudly flag rows acked without a durable append (data loss).

        We always append a sub-batch before acking its messages, so the rows
        belonging to acked messages can never exceed the rows the sink has
        durably appended. A violation means messages were acked whose rows
        were never appended — the exact signature of the dropped-metrics bug.
        """
        try:
            appended = self._backend.sink_stats(self.signal).rows_appended
        except Exception:
            return  # backend gone; nothing to compare against
        if self._acked_rows_total > appended:
            logger.error(
                "consumer[%s] ACK-APPEND INVARIANT VIOLATION (%s): %d rows acked "
                "but only %d durably appended — rows were acked without a durable "
                "write (state: %s)",
                self.signal, context, self._acked_rows_total, appended,
                self._state_dump(),
            )

    def _stuck_watchdog(self) -> None:
        """Warn once if un-acked data sits with an idle xmit chain (wedged).

        Normal flow always has either an in-flight/queued xmit task (a batch
        is appending) or nothing un-acked (idle). Un-acked data with an empty
        chain for a long time means the chain wedged: log the full state once
        (latched) so the operator can see it.
        """
        if self._stopped.is_set() or self._fatal is not None:
            return
        if self._xmit_inflight is not None or self._xmit_queued is not None:
            return  # a batch is appending; not stuck
        if not (self._unacked or self._batcher.pending_rows):
            return  # nothing un-acked; idle
        idle = time.monotonic() - self._xmit_last_progress
        if idle > 60.0 and not self._stuck_warned:
            self._stuck_warned = True
            logger.error(
                "consumer[%s] xmit chain stuck: %d un-acked msgs / %d batcher "
                "rows with no in-flight/queued append for %.0fs; "
                "force-flushing (state: %s)",
                self.signal, len(self._unacked),
                self._batcher.pending_rows, idle, self._state_dump(),
            )
            # Self-heal: a wedged chain is holding decoded rows with nothing
            # appending. Force-flush so the batch dispatches into the (empty)
            # chain instead of waiting for the next idle tick. Idempotent --
            # a no-op if the batcher is empty. _dispatch_flush resets the
            # progress marker and the warned latch on a real dispatch.
            self._batcher.flush_if_nonempty()

    # ------------------------------------------------------------------
    # Introspection (for package 5 metrics)
    # ------------------------------------------------------------------

    @property
    def pending_messages(self) -> int:
        return self._pending_messages

    @property
    def num_pending(self) -> int | None:
        """Messages still in the stream awaiting delivery to this consumer
        (the upstream backlog). Refreshed from the server by the poll loop;
        None until the first refresh succeeds."""
        return self._num_pending

    @property
    def num_ack_pending(self) -> int | None:
        """Fetched but not yet acked (the in-flight window; bounded by
        fetch_batch_size). None until the first refresh succeeds."""
        return self._num_ack_pending

    @property
    def batcher_stats(self):
        return self._batcher.stats

    @property
    def sink_stats(self):
        return self._backend.sink_stats(self.signal)
