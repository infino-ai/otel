"""Infino sink: table management and batched, retried Arrow appends.

This module owns the write path to Infino. It is deliberately decoupled from
NATS: the consumer (via its backend) hands it an Arrow Table and waits for
ack, which only returns once the rows are durably appended.

Key behaviors:
- **Table bootstrap**: list → open if exists, else create (with the signal's
  schema and index spec).
- **Batched append**: the table is split into batches bounded by row count
  *and* exact Arrow byte size (≤ ~100 MiB, well under Infino Cloud's
  128 MiB request cap).
- **Retry**: transient 503 errors (cold start, burst shedding) are retried
  with exponential backoff. 413 (over cap) is handled by splitting the batch.
  412/ConflictError (concurrent write) is not expected with one writer per
  table but is surfaced clearly.
- **Synchronous**: ``append`` is a blocking call. The backend runs it in a
  thread (or in the forked append worker) to keep the NATS event loop
  responsive.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass
from typing import Callable

import infino
import pyarrow as pa
import pyarrow.compute as pc

logger = logging.getLogger(__name__)

# Target max Arrow bytes per append. Infino Cloud caps a request body at
# 128 MiB and recommends ≤ 100 MiB; we use 64 MiB to leave headroom for the
# SDK's re-encoding overhead (the wire bytes can exceed the client-side
# size by tens of percent).
DEFAULT_MAX_BATCH_BYTES = 64 * 1024 * 1024  # 64 MiB

# Max rows per append (secondary bound; byte bound usually hits first for
# wide rows, row bound protects against many tiny rows).
DEFAULT_MAX_BATCH_ROWS = 300_000

# Retry parameters for transient 503 errors.
DEFAULT_MAX_RETRIES = 8
DEFAULT_BASE_DELAY = 0.5  # seconds
DEFAULT_MAX_DELAY = 30.0  # seconds

# Sustained-failure observability (internal, not operator tunables). After
# this many consecutive failed appends we log a warning (data is safe: un-acked
# messages stay on the stream and are redelivered after ack_wait), and re-log
# on an interval while the failure persists.
_SUSTAINED_FAILURE_THRESHOLD = 3
_SUSTAINED_RELOG_INTERVAL_S = 60.0


def _is_transient_503(exc: Exception) -> bool:
    """True if the exception is a transient 503 (safe to retry).

    Per the Infino Cloud docs, a transient 503 surfaces as an error whose
    message contains ``server returned 503``.
    """
    return "server returned 503" in str(exc)


def _is_413(exc: Exception) -> bool:
    """True if the exception is a 413 (request body over cap — must split)."""
    msg = str(exc)
    return "413" in msg or "request entity too large" in msg.lower() or "too large" in msg.lower()


@dataclass
class SinkStats:
    """Accumulated stats for one sink (exposed via Prometheus in package 5)."""

    rows_appended: int = 0
    batches_appended: int = 0
    bytes_appended: int = 0
    retries: int = 0
    errors: int = 0
    last_append_duration_s: float = 0.0
    last_error: str | None = None
    # Consecutive failed appends since the last success (sustained-failure
    # signal; resets to 0 on a successful append).
    consecutive_append_failures: int = 0


class InfinoSink:
    """Append transformed Arrow rows to a single Infino table.

    One ``InfinoSink`` per signal (one writer per table). The sink is
    synchronous; callers should run :meth:`append` in a thread.
    """

    def __init__(
        self,
        db: infino.Connection,
        table_name: str,
        schema: pa.Schema,
        index_spec: infino.IndexSpec,
        *,
        max_batch_bytes: int = DEFAULT_MAX_BATCH_BYTES,
        max_batch_rows: int = DEFAULT_MAX_BATCH_ROWS,
        max_retries: int = DEFAULT_MAX_RETRIES,
        base_delay: float = DEFAULT_BASE_DELAY,
        max_delay: float = DEFAULT_MAX_DELAY,
        message_age_hook: Callable[[float], None] | None = None,
    ) -> None:
        self._db = db
        self._table_name = table_name
        self._schema = schema
        self._index_spec = index_spec
        self._max_batch_bytes = max_batch_bytes
        self._max_batch_rows = max_batch_rows
        self._max_retries = max_retries
        self._base_delay = base_delay
        self._max_delay = max_delay
        # Called once per successful batch append with the end-to-end age of
        # the batch's oldest row (see _note_message_age). Plain attribute so
        # it can be wired after construction: main() builds the sinks before
        # the Metrics object exists.
        self.message_age_hook: Callable[[float], None] | None = message_age_hook
        self._table: infino.Table | None = None
        self.stats = SinkStats()
        # Monotonic timestamp of the last sustained-failure log line; 0.0 means
        # "not in a sustained failure" (used to throttle re-logs).
        self._sustained_last_log = 0.0

    @property
    def table_name(self) -> str:
        return self._table_name

    def ensure_table(self) -> infino.Table:
        """Open the table if it exists, else create it. Idempotent.

        Returns the ``Table`` handle. Safe to call multiple times; subsequent
        calls return the cached handle.
        """
        if self._table is not None:
            return self._table

        existing = self._db.list_tables()
        if self._table_name in existing:
            self._table = self._db.open_table(self._table_name)
            logger.info("opened existing table %r", self._table_name)
        else:
            self._table = self._db.create_table(
                self._table_name, self._schema, self._index_spec
            )
            logger.info("created table %r", self._table_name)
        return self._table

    def append(self, table: pa.Table) -> None:
        """Append an Arrow Table, splitting into batches and retrying.

        Blocks until all rows are durably appended or a non-retryable error
        is raised. Raises on failure (the caller decides how to handle it —
        typically by not acking the NATS message so it is redelivered).
        """
        if table.num_rows == 0:
            return
        infino_table = self.ensure_table()
        try:
            for batch in self._split_batches(table):
                self._append_batch_with_retry(infino_table, batch)
        except Exception:
            self._note_append_failure()
            raise
        self._note_append_success()

    def _note_message_age(self, batch: pa.Table) -> None:
        """Report the end-to-end age of ``batch``'s oldest row, if known.

        Rows carry ``observed_timestamp`` — when the collector received them
        (ns since epoch). The age (durable-append time − that stamp) is the
        full internal pipeline latency: collector hop, NATS queueing,
        transcode, batching, and the append itself. Logs only (the
        metrics/traces schemas carry no observed-time field), and assumes
        roughly synchronized clocks between the collector's host and ours —
        negative ages (our clock behind) are clamped to 0.

        One observation per batch: the oldest row is the operationally
        meaningful figure (how long the longest-waiting record waited).
        Called from the append executor thread.
        """
        hook = self.message_age_hook
        if hook is None or "observed_timestamp" not in batch.column_names:
            return
        # Cast to int64 ns first: the column is timestamp('ns'), whose
        # .as_py() refuses sub-microsecond values (no lossless datetime).
        oldest_ns = pc.min(
            pc.cast(batch.column("observed_timestamp"), pa.int64())
        ).as_py()
        if oldest_ns is None:  # every row null: no usable ingest stamp
            return
        age_s = (time.time_ns() - oldest_ns) / 1e9
        hook(max(0.0, age_s))

    def _note_append_success(self) -> None:
        self.stats.consecutive_append_failures = 0
        self._sustained_last_log = 0.0

    def _note_append_failure(self) -> None:
        n = self.stats.consecutive_append_failures + 1
        self.stats.consecutive_append_failures = n
        now = time.monotonic()
        if n == _SUSTAINED_FAILURE_THRESHOLD:
            logger.warning(
                "sustained append failure on %r (%d consecutive failed appends) — "
                "data is safe: un-acked messages stay on the NATS stream and are "
                "redelivered after ack_wait; check Infino availability",
                self._table_name, n,
            )
            self._sustained_last_log = now
        elif (
            n > _SUSTAINED_FAILURE_THRESHOLD
            and now - self._sustained_last_log >= _SUSTAINED_RELOG_INTERVAL_S
        ):
            logger.warning(
                "sustained append failure on %r still ongoing (%d consecutive failed appends)",
                self._table_name, n,
            )
            self._sustained_last_log = now

    # ------------------------------------------------------------------
    # Batch splitting
    # ------------------------------------------------------------------

    def _split_batches(self, table: pa.Table) -> list[pa.Table]:
        """Split ``table`` into batches bounded by row count and exact bytes."""
        batches: list[pa.Table] = []
        offset = 0
        n = table.num_rows
        while offset < n:
            k = min(self._max_batch_rows, n - offset)
            # Shrink to the byte bound if needed. Slicing is metadata-only
            # (O(columns)), so the binary search below is cheap.
            if table.slice(offset, k).nbytes > self._max_batch_bytes:
                k = self._byte_fit(table, offset, k)
            batches.append(table.slice(offset, k))
            offset += k
        return batches

    def _byte_fit(self, table: pa.Table, offset: int, upper: int) -> int:
        """Largest k in [1, upper] with slice(offset, k).nbytes ≤ the budget.

        If even a single row exceeds the budget, return 1: the row goes in
        its own batch (the append will 413 and the retry path handles it).
        """
        if table.slice(offset, 1).nbytes > self._max_batch_bytes:
            return 1
        lo, hi, best = 1, upper, 1
        while lo <= hi:
            mid = (lo + hi) // 2
            if table.slice(offset, mid).nbytes <= self._max_batch_bytes:
                best = mid
                lo = mid + 1
            else:
                hi = mid - 1
        return best

    # ------------------------------------------------------------------
    # Append with retry
    # ------------------------------------------------------------------

    def _append_batch_with_retry(
        self, table: infino.Table, batch: pa.Table
    ) -> None:
        """Append one batch, retrying transient 503s with backoff.

        If a 413 occurs (batch too large), splits the batch in half and
        retries each half.
        """
        attempt = 0
        while True:
            start = time.monotonic()
            try:
                table.append(batch)
                elapsed = time.monotonic() - start
                self.stats.rows_appended += batch.num_rows
                self.stats.batches_appended += 1
                self.stats.bytes_appended += batch.nbytes
                self.stats.last_append_duration_s = elapsed
                self.stats.last_error = None
                # After the stats: the age covers this append, so it is only
                # known once the append has durably succeeded.
                self._note_message_age(batch)
                return
            except infino.ConflictError as e:
                # Concurrent write won the race. Not expected with one writer
                # per table, but surface it clearly rather than retry blindly.
                self.stats.errors += 1
                self.stats.last_error = f"conflict: {e}"
                logger.error("conflict appending to %r: %s", self._table_name, e)
                raise
            except Exception as e:
                if _is_413(e):
                    # Batch too large — split and retry the halves.
                    if batch.num_rows <= 1:
                        # Single row is too large; can't split further.
                        self.stats.errors += 1
                        self.stats.last_error = f"413 single row: {e}"
                        logger.error(
                            "single row exceeds Infino cap for %r: %s",
                            self._table_name, e,
                        )
                        raise
                    mid = batch.num_rows // 2
                    logger.warning(
                        "413 on %r batch of %d rows; splitting", self._table_name, batch.num_rows
                    )
                    self._append_batch_with_retry(table, batch.slice(0, mid))
                    self._append_batch_with_retry(table, batch.slice(mid))
                    return
                if _is_transient_503(e) and attempt < self._max_retries:
                    delay = min(self._base_delay * (2**attempt), self._max_delay)
                    self.stats.retries += 1
                    logger.warning(
                        "transient 503 appending to %r (attempt %d/%d); retrying in %.1fs",
                        self._table_name, attempt + 1, self._max_retries, delay,
                    )
                    time.sleep(delay)
                    attempt += 1
                    continue
                # Non-retryable error.
                self.stats.errors += 1
                self.stats.last_error = str(e)
                logger.error("failed appending to %r: %s", self._table_name, e)
                raise
