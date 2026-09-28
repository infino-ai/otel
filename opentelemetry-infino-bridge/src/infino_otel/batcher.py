"""Per-signal batcher: aggregate decoded RecordBatches and flush on a trigger.

The batcher accumulates ``(msg, record batch)`` pairs and flushes when *any*
of three triggers fires (whichever comes first):

- **rows**: the batch reaches ``max_rows`` rows
- **bytes**: the batch reaches ``max_bytes`` Arrow bytes (exact — each
  message contributes its RecordBatch's ``nbytes``)
- **idle**: no new data for ``idle_timeout_s`` seconds

The idle trigger is essential for the many-small-messages case: without it a
steady trickle would never fill the row/byte triggers and rows would sit in
the buffer indefinitely. The row/byte triggers bound batch size at high
volume; the idle trigger bounds write latency at low volume.

The batcher is signal-agnostic: it does not know about Infino or NATS acks.
It yields a :class:`Batch` (RecordBatches + the NATS messages that produced
them) and the caller (the consumer) appends the rows and acks the messages.
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable

import pyarrow as pa

# A NATS message handle (typed loosely to avoid importing nats here).
Message = Any


class Trigger(str, Enum):
    ROWS = "rows"
    BYTES = "bytes"
    IDLE = "idle"


@dataclass
class Batch:
    """A flushed batch: the Arrow rows to append and the messages to ack.

    ``batches`` holds one RecordBatch per message, in message order (all
    batches share the signal's schema). ``rows_by_message`` records, in
    message order, how many rows each message produced. This lets the
    consumer split the batch into sub-batches whose rows and the messages to
    ack stay in lockstep (see consumer "Ack pacing").
    """

    batches: list[pa.RecordBatch]
    messages: list[Message]
    trigger: Trigger
    rows_by_message: list[int] = field(default_factory=list)

    @property
    def row_count(self) -> int:
        return sum(self.rows_by_message)

    @property
    def nbytes(self) -> int:
        """Exact Arrow byte size of the batch's rows."""
        return sum(rb.nbytes for rb in self.batches)

    def to_table(self) -> pa.Table:
        """All of the batch's rows as a single Arrow Table (one append unit)."""
        return pa.Table.from_batches(self.batches)


@dataclass
class BatcherStats:
    """Counts of flushes by trigger (exposed via Prometheus in package 5)."""

    flushes_by_rows: int = 0
    flushes_by_bytes: int = 0
    flushes_by_idle: int = 0
    total_rows_flushed: int = 0
    total_bytes_flushed: int = 0


class Batcher:
    """Accumulate RecordBatches and flush on a trigger.

    Call :meth:`add` for each decoded message. When a trigger fires, the
    batcher invokes ``on_flush(batch)`` with the accumulated batch. The
    caller is responsible for appending ``batch.to_table()`` and acking
    ``batch.messages``.
    """

    def __init__(
        self,
        *,
        max_rows: int,
        max_bytes: int,
        idle_timeout_s: float,
        on_flush: Callable[[Batch], None],
    ) -> None:
        self._max_rows = max_rows
        self._max_bytes = max_bytes
        self._idle_timeout_s = idle_timeout_s
        self._on_flush = on_flush
        self._batches: list[pa.RecordBatch] = []
        self._messages: list[Message] = []
        self._rows_by_message: list[int] = []
        self._rows = 0
        self._bytes = 0
        self._last_add = time.monotonic()
        self.stats = BatcherStats()

    # ------------------------------------------------------------------
    # Feeding
    # ------------------------------------------------------------------

    def add(self, msg: Message, batch: pa.RecordBatch) -> None:
        """Add the rows produced by one NATS message.

        ``batch`` is the message's decoded+transformed rows; a zero-row
        batch is a no-op (the caller still acks the message itself). May
        invoke ``on_flush`` synchronously if a row/byte trigger fires.
        """
        n = batch.num_rows
        if n == 0:
            return
        self._batches.append(batch)
        self._messages.append(msg)
        self._rows_by_message.append(n)
        self._rows += n
        self._bytes += batch.nbytes
        self._last_add = time.monotonic()

        # Check row/byte triggers (idle is checked by the poller).
        if self._rows >= self._max_rows:
            self._flush(Trigger.ROWS)
        elif self._bytes >= self._max_bytes:
            self._flush(Trigger.BYTES)

    # ------------------------------------------------------------------
    # Idle polling
    # ------------------------------------------------------------------

    def poll_idle(self) -> None:
        """Check the idle trigger. Call periodically from the consumer's
        poll loop. Flushes if the batch is non-empty and has been idle for
        ``idle_timeout_s``.
        """
        if not self._batches:
            return
        if time.monotonic() - self._last_add >= self._idle_timeout_s:
            self._flush(Trigger.IDLE)

    def flush_if_nonempty(self) -> None:
        """Force-flush any pending rows (used on shutdown)."""
        if self._batches:
            self._flush(Trigger.IDLE)

    # ------------------------------------------------------------------
    # Flushing
    # ------------------------------------------------------------------

    def _flush(self, trigger: Trigger) -> None:
        batch = Batch(
            batches=self._batches,
            messages=self._messages,
            trigger=trigger,
            rows_by_message=self._rows_by_message,
        )
        # Record stats before handing off (the batch lists are reused/reset).
        self.stats.total_rows_flushed += batch.row_count
        self.stats.total_bytes_flushed += self._bytes
        if trigger is Trigger.ROWS:
            self.stats.flushes_by_rows += 1
        elif trigger is Trigger.BYTES:
            self.stats.flushes_by_bytes += 1
        else:
            self.stats.flushes_by_idle += 1

        # Reset buffers *before* calling on_flush so a re-entrant add()
        # (unlikely but safe) starts from a clean state.
        self._batches = []
        self._messages = []
        self._rows_by_message = []
        self._rows = 0
        self._bytes = 0

        self._on_flush(batch)

    @property
    def pending_rows(self) -> int:
        return self._rows
