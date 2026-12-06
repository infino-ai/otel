# OTel to Infino Stream

This document describes a data stream that flows data from the OpenTelemetry
Collector into Infino. The system supports OTel logs, metrics, and traces as
input streams, and uses NATS JetStream to ensure reliable delivery.

```
OTel entities ──OTLP──► OTel Collector ──OTLP/Protobuf──► NATS JetStream ──pull──► infino-otel daemon ──► Infino
                          (otelcol-nats)                     (nats service)          (one process)      otel_logs
                                                                                                          otel_metrics
                                                                                                          otel_traces
```

## Data Flow

### OTel to NATS

The system uses the existing [OpenTelemetry NATS exporter](https://github.com/synadia-io/opentelemetry-collector-nats/tree/main/exporter/natsexporter)
to stream data from OTel into NATS. NATS provides "at least once" message
delivery guarantee, using memory and local disk to hold the message queue.

The exporter is configured with `jetstream: {}` so that each publish blocks
until the server acknowledges persistence. The exporter does **not** create or
manage streams; the stream must already exist. The daemon creates the stream
at startup if it is missing (with WorkQueue retention — see "Stream
retention" below).

By default the exporter marshals signals as **OTLP/Protobuf** (`otlp_proto`).
The daemon decodes Protobuf using the `opentelemetry-proto` Python package.

In the reference compose setup NATS is a standalone service (the official
`nats:2-alpine` image with JetStream enabled and a durable store volume);
producers publish to it and the daemon consumes from it. Nothing in the
daemon depends on a particular NATS deployment — any reachable `nats://`
endpoint with JetStream works.

See the [NATS exporter README](https://github.com/m3nowak/otelcol-nats/blob/v0.0.3/exporter/otlpnatsjetstreamexporter/README.md) for details.

### NATS to Infino

This project develops a Python daemon which listens to the NATS JetStream
message queue, pulls messages from the queue, decodes and transforms them in
parallel worker processes, batches them, and appends them durably to Infino —
acking each message only after its rows are written.

#### Process model: one process, one writer per table

The daemon runs as a **single process** that owns all three signals. It
maintains three independent JetStream durable consumers (one per signal
subject) and three independent Infino table sinks. This gives exactly **one
writer per table**, which is required by Infino (concurrent writers to the
same table from different processes are serialized via retry; a single
process avoids the contention entirely) and **one durable consumer per
JetStream subject**, which eliminates cross-worker races on the stream.

There is no `WORKERS` parameter for the consumers. If horizontal scale is
ever needed, the natural split is one daemon per signal (three containers),
not multiple writers on one table. Parallelism *inside* the process comes
from the write backend (below), not from multiple consumers.

```
OTel Collector ──NATS JetStream──►  infino-otel daemon (one process)
                                      ├── consumer: otel_logs    ─┐
                                      ├── consumer: otel_metrics  ─┼─► shared write backend
                                      └── consumer: otel_spans    ─┘     ├── N forked transcode workers (decode + transform)
                                                                         └── per-signal InfinoSink (serial appends)
```

#### Write backend: forked transcode workers

Decode + transform (OTLP unmarshal → flat rows → Arrow) is **GIL-bound**: a
profile showed one process caps at ~68% real CPU no matter how many threads
help, so thread-level parallelism cannot spread the work across cores. The
daemon therefore forks a pool of worker **processes** (`ForkBackend`):

- `TRANSCODE_WORKERS` (default 4) child processes are forked in `main()`
  **before the event loop exists** — forking a threaded process is unsafe in
  CPython, and the NATS client, the metrics HTTP server, and the append
  executors all start threads once `asyncio.run()` runs.
- Workers are copy-on-write children: the OTel protos and Arrow schemas are
  inherited, not re-imported or re-serialized.
- The parent dispatches **groups** of payloads per IPC round-trip (not one
  round-trip per message — per-message dispatch starves the pool and caps
  intake); workers compete for requests on a shared queue, which is natural
  load balancing. Results cross the process boundary as Arrow
  `RecordBatch`es, so the consumer feeds the batcher typed Arrow without
  Python-level dict marshaling.
- Appends stay **in-process**: Infino allows one writer per table, so forking
  buys no append parallelism. The fork backend composes an in-process
  per-signal single-thread append executor for that.
- `TRANSCODE_WORKERS=0` selects the in-process backend (worker threads), an
  escape hatch for debugging.
- A dead or wedged transcode worker is **fatal**: the daemon shuts down and
  exits non-zero so the container restarts and JetStream redelivers the
  un-acked messages.

#### Tables and schemas

Infino tables are `otel_logs`, `otel_metrics`, and `otel_traces` unless
otherwise specified by environment variables. The tables are created if they
do not already exist (via `db.list_tables()` → `create_table` or `open_table`),
otherwise the daemon appends to the existing table.

The schema for each signal is **generated from the OTel proto definitions**
(see "Schema generation" below) and packaged alongside the daemon so that it
can be overridden if necessary.

The Infino Python SDK is synchronous: `table.append(rows)` is one atomic
commit, durable on return. The daemon runs appends on a dedicated
single-thread executor per signal (off the event loop), so the NATS consumer
event loop is never blocked by an Infino commit.

**Delivery semantics.** A NATS message is acknowledged only *after* the
Infino append has returned successfully. This is what makes the end-to-end
delivery "at-least-once": if the daemon crashes between the append and the
ack, the message is redelivered. Infino does not deduplicate, so a crash in
that window can produce a duplicate row; this is an accepted edge case for
v1. Appends within a signal are **in-order** (the serial xmit chain, below).

**Infino Cloud error handling** (see [Infino Cloud errors & retries](https://infino.ai/docs/cloud/errors)):

- **HTTP 503** (transient — cold start, burst shedding): the request did not
  run; retry the same batch with exponential backoff. The SDK surfaces this
  as an error whose message contains `server returned 503`.
- **HTTP 413** (permanent — request body over the 128 MiB cap): split the
  batch and retry the halves.
- **HTTP 412 / `ConflictError`** (concurrent write won the race): raised, so
  the messages stay un-acked and JetStream redelivers; not expected with one
  writer per table.

**Batch sizing.** One `append` is one atomic commit, so batch size is the
main ingest-throughput knob. Infino Cloud caps a single request body at
128 MiB of Arrow data and recommends targeting **≤ 100 MiB per append**. The
daemon batches by row count *and* by exact Arrow byte size
(`RecordBatch.nbytes`), splitting a batch that would exceed the target
before sending.

#### Per-signal pipeline and the serial xmit chain

The per-signal pipeline, in order:

1. **Pull** a bounded chunk from the JetStream pull consumer (see
   "Backpressure and batching").
2. **Transcode** the chunk via the write backend (parallel across fork
   workers; one IPC round-trip per group).
3. **Feed the batcher** in message order; flush on rows / bytes / idle
   timeout.
4. **Append through the serial xmit chain**, acking in paced sub-batches.

Flushed batches flow through a **serial xmit chain** (double buffering): at
most **one batch is being appended (in-flight) plus at most one more queued
behind it** (a 1-deep FIFO). The consume loop fetches and transcodes the
*next* chunk while the in-flight batch appends — the overlap that removes the
old fetch/append sawtooth — while two gates bound work-in-progress:

- a **feed gate** before each batcher `add` call halts the loop the moment the
  chain is full (in-flight + queued). Gating fetches alone is insufficient:
  one fetch chunk can fire many batcher flushes (a single collector message
  is itself a batch of records), so the gate must sit on the batcher feed.
- a **top-of-loop gate** blocks issuing a new fetch while the chain is full.

Per-signal client-side WIP is therefore bounded to one fetch chunk
(≤ `FETCH_MAX_BYTES`) plus at most two flushed batches
(≤ 2 × `BATCH_MAX_BYTES`) plus the batcher's in-progress buffer
(≤ `BATCH_MAX_BYTES`) — a constant independent of backlog depth. The serial
chain also makes out-of-order appends impossible: batches append in dispatch
order, sub-batches in batch order. NATS JetStream remains the only
*unbounded* queue; client-side buffering cannot grow past the constant above.

On shutdown the chain is drained: a final flush is issued and the chain runs
to completion — an in-flight batch is never cancelled (durability first).
Messages whose rows were *not* durably appended are left **un-acked** —
never final-acked at stop: on WorkQueue an ack deletes the message, so
final-acking would be silent data loss. The durable store redelivers them
after `ack_wait` (at-least-once, no loss).

#### Backpressure and batching

Queue depth is controlled at two independent points:

1. **NATS → Python (pull discipline).** The daemon consumes with a durable
   **pull** consumer: the server sends nothing until the daemon asks. Each
   `fetch()` requests at most `FETCH_BATCH_SIZE` messages — further clamped
   to `FETCH_MAX_BYTES` per chunk via a running size estimate, because the
   server's MaxPending cap is a *byte* limit — and no further fetch is issued
   while the xmit chain is full. The in-flight (fetched, not-yet-acked)
   window is bounded by `max_ack_pending = FETCH_BATCH_SIZE + ACK_CHUNK_ROWS`
   (501024 at defaults) — *we* decide how much data is in flight, so the
   receive buffer can never overfill and the slow-consumer drop condition is
   impossible. A deep backlog drains smoothly, at append rate, instead of
   livelocking the consumer.
2. **Python → Infino (in-flight appends).** Each signal's appends run on a
   dedicated single-thread executor, so at most one append is in flight per
   table. This is forced by Infino's one-writer-per-table constraint
   (concurrent appends to the same table risk `412 ConflictError`), so it is
   not configurable. Running appends off the event loop also keeps the NATS
   pull, acks, and reconnection responsive while a commit is in flight.

**Why pull, not push.** A push consumer lets the server stream messages into
the client's receive buffer as fast as it likes; under a deep backlog the
server re-pushes the full un-acked window on (re)connect, the buffer
overfills, NATS declares the client a slow consumer and drops it, and the
un-acked burst redelivers into an already-full buffer — a drop/reconnect
storm that no pending-limit tuning can fix. Pull inverts control and removes
the failure mode structurally.

Fetch chunks are bounded in *both* messages and bytes. The message count
alone does not cap delivery size: a fetch of 1024 messages at ~1 MiB each
authorizes 1024 MiB of delivery, far past NATS' 64 MiB per-connection
MaxPending — a *byte* limit shared by every consumer on the client
connection. The server declares a slow consumer and drops the connection
once pending bytes exceed it, which under a backlog of large messages turns
the drain into a drop/reconnect storm. The per-fetch message count is
therefore adapted from a running estimate of message size so each chunk
stays within `FETCH_MAX_BYTES`.

The consumer runs a **per-signal batcher** that aggregates decoded rows and
flushes to Infino when *any* trigger fires (whichever comes first):

| Trigger | Env var | Default | Purpose |
| ------- | ------- | ------- | ------- |
| Row count | `BATCH_MAX_ROWS` | 300000 | Bound batch size for wide rows |
| Byte size | `BATCH_MAX_BYTES` | 128 MiB | Bound batch size (feeds the sink's ≤64 MiB append cap) |
| Idle timeout | `BATCH_IDLE_TIMEOUT_S` | 1.0 | So a trickle of small messages is still written promptly |

The OTel Collector and NATS do **not** aggregate for us: the collector
publishes one message per export batch (its own config), and JetStream
delivers messages individually. The batcher is therefore essential for the
many-small-messages case that dominates observability data.

**Throttle interaction.** With small NATS messages, `FETCH_BATCH_SIZE`
may be small enough that the batcher rarely reaches the row/byte triggers
before a fetch chunk lands: the *idle timeout* then becomes the effective
flush trigger (with the fetch chunk acting as the de-facto batch size). The
remedy for a hot small-message stream is to *raise* `FETCH_BATCH_SIZE` so the
row/byte triggers have room to fire. The flush-trigger-type metric below is
the diagnostic for this condition.

Pull-consumption env vars:

* `FETCH_BATCH_SIZE` (default 1024) — messages requested per `fetch()` call;
  also the base of the in-flight (fetched, not-yet-acked) window bound
* `FETCH_MAX_BYTES` (default 32MiB) — byte bound on each fetch chunk: the
  per-fetch message count is adapted (running average of observed message
  sizes) so a chunk's delivery stays under this. NATS' per-connection
  MaxPending (64 MiB) is a *byte* limit shared by all consumers on the
  connection, so a message-count bound alone cannot keep a chunk of large
  messages under it — and an oversized chunk is exactly what triggered the
  slow-consumer drop/reconnect storm under a large-message backlog
* `FETCH_TIMEOUT_S` (default 1.0) — how long a `fetch()` waits for a full
  chunk before returning what it has (or treating the window as idle). Only
  bounds idle/tail waits: with a backlog a fetch returns a full chunk
  immediately, so this does not affect mid-load throughput — it only makes
  the daemon react faster to a stream going quiet (or back to life)

**Ack pacing (drain protection).** A flushed batch is appended in sub-batches
of at most `ACK_CHUNK_ROWS` rows, acking each sub-batch as soon as it is
durable. Acks then keep pace with the append rate rather than arriving all at
once at the end of the batch, so the server-side un-acked window
(capped at `max_ack_pending = FETCH_BATCH_SIZE + ACK_CHUNK_ROWS`, 501024 at
defaults) stays bounded and the backlog drains in step with the append rate.
`ACK_CHUNK_ROWS` should be small enough that one chunk's bytes stay well
under `BATCH_MAX_BYTES`; the default (500000) is tuned for large,
well-aggregated messages (the Cloud-throughput case) and can be lowered for a
faster drain of a large backlog.

**Stream retention (WorkQueue).** `otel-stream` uses WorkQueue retention:
the server deletes a message once it is acked (ack + delete are one
server-side operation). The stream therefore self-bounds to the un-processed
backlog, and a recreated durable consumer can never re-read acked data — the
failure mode of the old Limits retention, where acked messages accumulated
forever and a stale-durable recreation re-ingested the whole backlog as
duplicate rows. A crash between append and ack is recovered by the server
redelivering the un-acked message after `ack_wait` to the same durable
consumer. `ack_wait` is set to `ACK_WAIT_S` (600 s) in the durable config and
reconciled on every bind like `max_ack_pending`: it must stay well above the
worst-case fetch→ack time (draining the in-flight window at the minimum
sustainable append rate). Too short, and a slow drain under load redelivers
messages that are still mid-pipeline — the redelivered copies append
duplicate rows (a 30 s ack_wait produced ~46% duplicate spans under a
multi-signal load; 600 s eliminates it, at the cost of a slower redelivery
after a crash). On first start, an existing Limits-retention stream is
migrated by deleting and recreating it (the server refuses in-place
retention changes); acked data is already in Infino, and only in-flight
un-acked messages (bounded by the consumer's in-flight window) are dropped
in that one-time migration.

#### Retry and backoff

Every failure mode is **bounded** — there is no path that retries in a tight
loop or spins on a hung connection. The layers:

| Layer | Trigger | Behavior | Bounded by |
| ----- | ------- | -------- | ---------- |
| Sink append | `503` (transient) | Exponential backoff `0.5s → 30s`, ≤ 8 retries (9 attempts, ~91 s), then raise → not acked | ~91 s per batch, then JetStream redelivery |
| Sink append | `413` (over cap) | Split the batch in half and append the halves | — (finite: a single row is the floor) |
| Sink append | `412` / `400` / other errors | Raise → not acked; the signal then backs off (next row) | Failed-append backoff, then JetStream redelivery |
| Failed append (any of the above after the sink gives up, or a watchdog timeout) | Hold the signal (no fetch, no append) `1s → 2s → 4s → … → INFINO_FAILURE_BACKOFF` (60 s), ±20% jitter; reset on the first success | ≤ 1 append attempt per signal per 60 s during an outage |
| Append watchdog | Append slower than `INFINO_TIMEOUT` (30 s) | Warn (one line, no traceback) → not acked; the append thread is *not* cancelled, so the signal **holds** (no new fetch/append) until it returns | 30 s per batch, then JetStream redelivery |
| Wedged append | Abandoned append still running after `INFINO_WEDGE_TIMEOUT` (300 s) | Consumer fatal → daemon exits non-zero (hard exit if the thread is still blocked) → container restart | 300 s, then restart + redelivery |
| Schema migration (startup) | `ConflictError` (stale schema version: Infino Cloud reads lag writes) or `503` | Re-read, re-diff, retry: `2s → 4s → … → 60s`, ±20% jitter, 6 retries | ~2 min, then exit → Docker restart backoff |
| Daemon / one-shot exit | Any startup failure | Docker `restart: unless-stopped` (daemon only; the `schema-check` one-shot never restarts): 100 ms doubling to 1 min, reset after 10 s up | ≤ ~1 restart per minute while failing fast |
| NATS connection | Lost | Exponential backoff `1s → 30s`, rebind the consumer, respawn the loop | 30 s cap |
| JetStream | Un-acked message | Redeliver after `ack_wait` (600 s) | **600 s** |
| Backpressure | Over-delivery | Pull consumer's `max_ack_pending` (501024) | The server will not over-deliver |

**Poison vs. infrastructure.** A message that cannot be decoded
(`TranscodeError`) is acked and skipped (counted in `decode_errors`); leaving
it un-acked would make JetStream redeliver it forever. A message whose rows
could not be appended — a sink append failure (`AppendError` is the declared
wrapper; the sink re-raises the Infino SDK's own exception types unchanged),
an append that exceeded `INFINO_TIMEOUT`, `TranscodeTimeout`,
`WorkerDiedError` —
is left **un-acked**, so the durable store redelivers it after `ack_wait`. The
600 s `ack_wait` is the single bound on both the poison-retry cadence and the
risk of a load-induced duplicate (a shorter value redelivers mid-pipeline and
doubles rows, so it must stay well above the worst-case fetch→ack time).

**Append watchdog (`INFINO_TIMEOUT`, default 30 s).** The Infino SDK has no
request timeout, so a connection that goes silent never raises: the signal's
append executor would stay blocked forever and nothing would be logged. The
consumer therefore bounds each append *wait* with
`asyncio.wait_for(..., INFINO_TIMEOUT)` at its single append choke point; on
expiry it logs one warning line (no traceback — a hung endpoint re-hits this
every timeout) and treats the append as failed, so the batch stays un-acked
and shows up as `infino_otel_infino_errors_total{type="timeout"}`. The append
itself is not cancelled (a running thread cannot be killed), so it keeps the
executor busy. `0` disables the watchdog. If the server did commit the batch
and only the response was lost, redelivery duplicates those rows: the accepted
at-least-once tradeoff.

**Failed appends back off (`INFINO_FAILURE_BACKOFF`, default 60 s).** Before
this, a failed append left its batch un-acked and the next flushed batch
appended at once: against a fast-failing Infino (a cloud-side outage, or a
read-after-write-lagged schema refusing batches) that was a perpetual retry
loop at the flush rate — at least once a second per signal, more under load
— on top of the un-acked window redelivering every `ack_wait`. Now the xmit
task keeps the chain's in-flight slot after a failure for 1 s, 2 s, 4 s, …
up to the cap (±20% jitter, so the three signals do not retry in lockstep);
holding the slot closes the feed and fetch gates, so nothing new is fetched
and JetStream keeps the backlog. The first successful append resets it. The
ack contract is untouched: failed messages stay un-acked. Exposed as
`infino_otel_append_backoff_seconds_total{signal}`; each hold logs one
warning line. `0` disables it.

**Abandoned appends hold the signal (`INFINO_WEDGE_TIMEOUT`, default 300 s).**
Nothing is ever queued behind an abandoned append. The timed-out batch is
dropped from memory (its messages stay un-acked on the stream) and its xmit
task keeps the chain's in-flight slot until the append thread returns, so the
feed and fetch gates pause the signal and client memory stays at the
WIP constant; JetStream holds the backlog. Once the thread returns, the signal
resumes. If it has not returned within `INFINO_WEDGE_TIMEOUT` the connection is
treated as hung: the consumer goes fatal and the daemon exits non-zero (a hard
exit when the thread is still blocked, since the interpreter would otherwise
hang joining it), and the restart gets a fresh connection. As a backstop the
in-process backend refuses to submit an append while the signal's previous one
is still running (`AppendBusyError`). History: before 2026-11-17 the chain
advanced on timeout and each next batch was parked in the append executor's
unbounded work queue behind the hung thread — one leaked batch per 30 s, which
reached 66 GB RSS after ~24 h against a hung Infino endpoint.

**Sustained-failure observability.** The sink tracks
`consecutive_append_failures` per signal (exposed as the
`infino_otel_sink_consecutive_append_failures` gauge) and logs a throttled
warning once a failure persists (re-logged at most every 60 s). This surfaces
"Infino is down / rejected and not recovering" without flooding the log; the
data is safe because the un-acked messages remain on the stream.

**Backpressure upstream.** The bounded in-flight window keeps client-side WIP
constant, but the *server-side* store is capped too: JetStream's `max_disk`
(8 G in the reference config) bounds total store usage. If the daemon stalls
and appends stop, un-acked messages accumulate until the store is full, at
which point new publishes are rejected (`507`); the OTel Collector's bounded
exporter buffer then applies backpressure to the OTLP receivers instead of the
local filesystem filling up.

#### Metrics endpoint

The daemon exposes metrics via a prometheus-compatible HTTP endpoint. All
metrics carry a `signal` label (`logs` / `metrics` / `traces`).

**Flush-trigger counters** — diagnose which trigger is flushing (key for the
throttle interaction above):

* `infino_otel_flushes_total{signal, trigger}` — `trigger` ∈ {`rows`, `bytes`, `idle`}

**Batch-size histograms** — for bandwidth-delay-product analysis:

* `infino_otel_batch_rows{signal}` — histogram of rows per flushed batch
* `infino_otel_batch_bytes{signal}` — histogram of Arrow bytes per flushed batch

**Infino append latency + volume:**

* `infino_otel_infino_append_duration_seconds{signal}` — histogram
* `infino_otel_infino_rows_appended_total{signal}` — counter
* `infino_otel_infino_bytes_appended_total{signal}` — counter
* `infino_otel_infino_appends_total{signal}` — counter (successful append calls)

**Error / retry:**

* `infino_otel_infino_retries_total{signal}` — counter (transient 503 retries)
* `infino_otel_infino_errors_total{signal, type}` — counter, `type` ∈ {`503`, `413`, `conflict`, `timeout`, `other`}
* `infino_otel_append_backoff_seconds_total{signal}` — counter, seconds the signal held after failed appends (`INFINO_FAILURE_BACKOFF`); rising means Infino appends are failing and the bridge is backing off
* `infino_otel_sink_consecutive_append_failures{signal}` — gauge (consecutive failed appends; sustained-failure signal, resets to `0` on a successful append)

**Ingest / queue depth** (the backpressure view):

* `infino_otel_messages_received_total{signal}` — counter
* `infino_otel_messages_acked_total{signal}` — counter
* `infino_otel_rows_received_total{signal}` — counter (rows decoded off the wire, NATS → daemon)
* `infino_otel_bytes_received_total{signal}` — counter (exact Arrow bytes decoded off the wire)
* `infino_otel_pending_messages{signal}` — gauge (current un-acked count; shows the in-flight window in real time)
* `infino_otel_nats_backlog{signal}` — gauge (messages still in the stream awaiting delivery to this consumer — the upstream queue depth, refreshed from the server at most once per `BACKLOG_REFRESH_S`)
* `infino_otel_nats_ack_pending{signal}` — gauge (fetched but not yet acked, as seen by the server; should track the in-flight window, bounded by `max_ack_pending`)
* `infino_otel_decode_errors_total{signal}` — counter (bad proto / unknown signal)

The `rows_received` / `bytes_received` counters let the operator compare rows
in (decoded off NATS) against rows out (`infino_otel_infino_rows_appended_total`) 1:1 to
spot rows dropped between dequeue and the durable write.

The `pending_messages` gauge plus `flushes_total{trigger=idle}` give the
operator a direct, real-time view of the throttle condition. With pull
consumption the daemon only sees what it fetches, so the *upstream* backlog is
only visible via the `nats_backlog` gauge: a sustained non-zero backlog with a
flat `messages_received_total` rate means the pull is not keeping up (or the
consumer is down). `nats_ack_pending` staying near its bound while
`nats_backlog` climbs is the signature of an Infino-bound drain.

See the [Infino Python SDK README](https://github.com/infino-ai/infino/blob/main/infino-python/README.md) for details.

## Schema generation

The Infino table schemas are **generated from the OTel proto definitions**,
not hand-written. The `opentelemetry-proto` Python package ships compiled
proto descriptors with full reflection, so no `.proto` files need to be
fetched or compiled: the installed package *is* the source of truth.

A helper script, `tools/generate_schemas.py`:

1. Imports `opentelemetry.proto.{logs,metrics,trace}.v1.*_pb2` (already a
   runtime dependency for decoding).
2. Walks the `DESCRIPTOR` for each signal's record type (`LogRecord`,
   `Metric`, `Span`).
3. Applies a **mapping table** (hand-written, per signal) that decides:
   - which proto fields become top-level columns (e.g. `time_unix_nano` →
     `timestamp` timestamp(ns, UTC), `trace_id` bytes → `trace_id` utf8 hex),
   - which fields are **flattened** (e.g. `AnyValue` body → `body`
     large_utf8 via type dispatch),
   - which fields are **serialized** (e.g. `attributes` KeyValue list →
     `attributes` large_utf8 JSON),
   - which nested message types get their own columns vs. get
     JSON-serialized.
4. Emits a pyarrow schema file per signal:
   `src/infino_otel/schemas/{logs,metrics,traces}.py`.

The mapping table is the key: proto reflection supplies field names, types,
and nesting; the mapping table supplies the Infino column semantics. The
result is a *flat, queryable* schema per signal with a handful of well-typed
columns plus a JSON column for structured attributes — not a 1:1
column-per-proto-field schema (which would be unwieldy: `Metric` has five
data-point variants, `Span` has events and links, etc.).

### Timestamps

Every OTLP timestamp is a `fixed64` field named `*_unix_nano`: nanoseconds
since the Unix epoch, UTC. That is the only time encoding in the OTLP protos
(checked across every installed module, profiles included: no
`google.protobuf.Timestamp`, no milli/micro/second fields). Sources that
stamp in other units (e.g. epoch seconds in a log file) are converted by the
collector's receivers before export, so the bridge only ever sees ns.

So the generator types every column sourced from a `*_unix_nano` field as
`timestamp('ns', tz='UTC')`: the values pass through unchanged (no divide, no
precision lost — sub-millisecond span durations survive), and the column is
a real time type to Infino and to OpenSearch on top of it (date field: time
picker, range, sort, date histograms) rather than a bare int64. Two guards
keep the rule honest across `opentelemetry-proto` upgrades:

- a column is a timestamp **iff** its source field ends in `_unix_nano`,
  and a direct source field must be `fixed64`;
- `check_time_fields` fails generation if any field in the source modules
  looks time-like (`time`, `unix`, `epoch`, `nano`, `milli`, `micro`,
  `seconds`, …, or a `google.protobuf.Timestamp`) but does not follow the
  convention, so a new encoding is mapped deliberately instead of landing as
  an integer.

OTLP uses `0` for "unknown". The logs transform follows the OTel logs data
model and falls back to `observed_time_unix_nano` when `time_unix_nano` is
0 (both 0 stays 0, the epoch: the column is non-nullable); the metrics
transform stores an unset data-point time as null.

### Schema migration of existing tables

A table keeps the schema it was created with, so a bridge release that
changes `schemas/*.py` would otherwise have every append refused by an
existing table (a 400 the sink treats as a non-fatal failure: no ack,
endless redelivery, a silently growing backlog). `schema_migrate.py`
reconciles each existing table with the generated schema, column by column,
against Infino's own schema document (`Connection.schema`); the expected
document comes from creating the table in a throwaway `memory://`
connection, so there is no hand-kept type mapping.

Infino accepts *any* in-place type change and silently nulls or truncates
data that does not fit (int64 → int32 nulls large values, string → int64
nulls everything, float64 → int64 truncates), so the bridge applies only an
explicit allow-list of lossless changes, as one compare-and-set patch per
table (`expected_schema_id`):

| difference | action |
| ---------- | ------ |
| `i64` → `timestamp_ns` (UTC) | convert in place (same values, reinterpreted as ns since epoch) |
| column missing from the table | add it, nullable (existing rows read null), with its FTS index |
| table non-nullable, schema nullable | relax to nullable |
| table nullable, schema non-nullable | tolerated (an in-place conversion makes a column nullable, and it cannot be made non-nullable again while the table holds rows; the bridge never writes nulls to it) |
| table column the bridge does not write | tolerated if nullable; unsafe if non-nullable |
| anything else (re-typing, narrowing, a changed index, a column still `converting_from` an earlier change) | **unsafe** |
| more than half the expected columns missing | **unsafe**: not a bridge table (e.g. a mistyped `*_TABLE`); nothing is grafted onto it |

Infino Cloud can serve the previous schema version for a while after a
change (observed on a 7M-row table). So a migration is verified against the
document the patch itself returns, not a fresh read, and a patch refused
with `ConflictError` (it carried a stale `schema_id`) is re-read, re-diffed
— usually "already migrated" — and retried (6 × 5 s) before giving up.

Any unsafe difference in any table changes **nothing in any table**. Tables
are never dropped, renamed, or re-typed outside the allow-list. (The Infino
SDK has no table rename; to start fresh instead, point `*_TABLE` at new
names and the old tables stay as they are.)

It runs in two places, both before anything writes:

- **The `schema-check` compose service** — a one-shot container from the
  daemon's image (`infino-otel-schema migrate`, `restart: "no"`); the daemon
  `depends_on` it with `service_completed_successfully`. On an unsafe
  difference it exits 3, so `docker compose up` fails at once with
  "dependency failed to start" and the daemon never starts — no restart
  loop burying the report (`docker compose logs schema-check`).
- **The daemon's `main()`**, before the fork backend (after a VM reboot
  Docker restarts the daemon without re-running the one-shot). Unsafe →
  logs the report and exits 3.

`infino-otel-schema check` is the read-only report (exit 0 up to date,
1 safe changes pending, 3 unsafe; 2 configuration error).

### Generated schemas (v1)

**`otel_logs`** (from `LogRecord`):

| column | type | source |
| ------ | ---- | ------ |
| `timestamp` | timestamp(ns, UTC) | `time_unix_nano`; `observed_time_unix_nano` when unset (0) |
| `observed_timestamp` | timestamp(ns, UTC), nullable | `observed_time_unix_nano` |
| `severity_number` | int32, nullable | `severity_number` |
| `severity_text` | large_utf8, nullable | `severity_text` |
| `body` | large_utf8 | `body` (AnyValue → text) |
| `trace_id` | large_utf8, nullable | `trace_id` (bytes → hex) |
| `span_id` | large_utf8, nullable | `span_id` (bytes → hex) |
| `event_name` | large_utf8, nullable | `event_name` |
| `attributes` | large_utf8, nullable | `attributes` (KeyValue[] → JSON) |
| `resource` | large_utf8, nullable | resource attributes → JSON |
| `scope` | large_utf8, nullable | `InstrumentationScope` → JSON |

Index: FTS on `body`, `severity_text`.

**`otel_traces`** (from `Span`):

| column | type | source |
| ------ | ---- | ------ |
| `timestamp` | timestamp(ns, UTC) | `start_time_unix_nano` |
| `end_timestamp` | timestamp(ns, UTC) | `end_time_unix_nano` |
| `name` | large_utf8 | `name` |
| `kind` | int32, nullable | `kind` (SpanKind) |
| `trace_id` | large_utf8, nullable | `trace_id` (bytes → hex) |
| `span_id` | large_utf8, nullable | `span_id` (bytes → hex) |
| `parent_span_id` | large_utf8, nullable | `parent_span_id` (bytes → hex) |
| `status_code` | int32, nullable | `status.code` |
| `status_message` | large_utf8, nullable | `status.message` |
| `body` | large_utf8 | `name` + key attributes (FTS-friendly) |
| `attributes` | large_utf8, nullable | `attributes` (KeyValue[] → JSON) |
| `events` | large_utf8, nullable | `events` (SpanEvent[] → JSON) |
| `links` | large_utf8, nullable | `links` (SpanLink[] → JSON) |
| `resource` | large_utf8, nullable | resource attributes → JSON |
| `scope` | large_utf8, nullable | `InstrumentationScope` → JSON |

Index: FTS on `body`, `name`.

**`otel_metrics`** (from `Metric`):

`Metric` is a oneof with five variants (Gauge, Sum, Histogram,
ExponentialHistogram, Summary). The schema flattens the common fields and
stores data-point fields that apply across variants:

| column | type | source |
| ------ | ---- | ------ |
| `name` | large_utf8 | `name` |
| `description` | large_utf8, nullable | `description` |
| `unit` | large_utf8, nullable | `unit` |
| `metric_type` | large_utf8 | oneof discriminator: `gauge`/`sum`/`histogram`/`exp_hist`/`summary` |
| `is_monotonic` | bool, nullable | `sum.is_monotonic` |
| `aggregation_temporal` | int32, nullable | `sum.aggregation_temporality` |
| `timestamp` | timestamp(ns, UTC), nullable | data point `time_unix_nano` |
| `value` | double, nullable | gauge/sum value |
| `count` | int64, nullable | histogram/summary count |
| `sum` | double, nullable | histogram/summary sum |
| `bucket_counts` | large_utf8, nullable | histogram bucket counts → JSON |
| `bounds` | large_utf8, nullable | histogram bounds → JSON |
| `quantiles` | large_utf8, nullable | summary quantile values → JSON |
| `attributes` | large_utf8, nullable | data point attributes → JSON |
| `resource` | large_utf8, nullable | resource attributes → JSON |
| `scope` | large_utf8, nullable | `InstrumentationScope` → JSON |

Index: FTS on `name`.

> **Note:** metrics are stored at the *data point* granularity — one row per
> data point per metric, so a single `Metric` message can expand to multiple
> rows (one per data point, one per resource/scope combination). This keeps
> the schema flat and queryable at the point level.

The `raw` escape-hatch column (full record as JSON) was considered and
**dropped** for v1 to keep storage lean; the flat columns plus the JSON
attribute columns are sufficient.

## Packaging

The reference deployment is a three-service `docker-compose.yml`, one image
per service:

```
nats          nats:2-alpine (official)          JetStream, durable store
schema-check  the daemon's image, one-shot      migrate existing tables, exit
infino-otel   python:3.14-slim + the daemon     the consumer/writer
collector     otel/Dockerfile.collector (ocb)   OTLP in → NATS out
```

(plus `nats-exporter`, the Prometheus exporter for the dashboard.)

Startup ordering is enforced by dependencies: `schema-check` must exit 0
before `infino-otel` starts (see "Schema migration of existing tables"),
`nats` must be
healthy before `infino-otel` starts (the daemon connects at boot), and
`infino-otel` must be healthy before `collector` starts — the daemon is what
creates `otel-stream`, and a JetStream publish before the stream exists
would fail (the collector also waits on `nats`).

### `nats` — NATS JetStream (official image)

- **`nats:2-alpine`** — a major-pinned floating tag, deliberately no minor
  pin: 2.x security/bugfix updates flow in without a major-version bump.
- JetStream enabled; durable store on the `nats-data` named volume
  (`store_dir: /data/jetstream`).
- Static config `nats/nats-server.conf` (mounted read-only, no templating):
  `max_payload: 32MB` (the OTel exporter publishes whole export batches as
  single messages, which exceed the 1 MB default under load; the daemon's
  `FETCH_MAX_BYTES` bound assumes 32 MiB-class messages) plus the JetStream
  store dir. No stream or consumer definitions — the daemon creates the
  stream itself.
- Healthcheck via the 8222 monitoring port (`/healthz`); the monitoring port
  is not published to the host, and 4222 is internal to the compose network
  (producers send OTLP to the Collector, never NATS directly).

### `infino-otel` — the daemon (`python:3.14-slim`)

- A plain CPython runtime. The daemon is the container's only process and
  runs as PID 1, so `docker stop` (SIGTERM) reaches it directly → graceful
  shutdown: flush pending batches, drain the xmit chain, close.
- **protobuf upb is required.** Decode-path throughput depends on the C++
  protobuf implementation being selected at install time; a musl base
  silently falls back to the pure-Python implementation (~10x slower on the
  OTLP wire decode). The Dockerfile asserts upb at build time, making that
  failure mode a build failure.
- **Healthcheck** = the daemon's `/metrics` endpoint answering
  (`healthcheck.py`). The daemon only reports healthy after connecting to
  NATS and ensuring the stream exists, so dependents that need the stream
  can gate on this healthcheck.
- `infino-otel-stat` (the vmstat-style realtime monitor) is installed in the
  image (`tools/infino-otel-stat` copied to `/usr/local/bin`; stdlib-only),
  so it works in-container without a host port mapping.
  `tools/verify_infino.py` (row-count readback) and `tools/e2e_check.py`
  (boundary counters for `run_loss_test.sh`) are copied to `/app/tools/`
  for in-container lossless verification.
- The `/data` named volume holds the local-path Infino database (E2E only).
- The Infino connection env vars are deliberately **not** baked into the
  image: config parsing treats an empty value as unset, so the daemon fails
  fast at startup with a clear "INFINO_URL is required" error instead of a
  confusing later failure, and secrets are never baked into an image.

### `collector` — custom OTel Collector (ocb)

- Built by `otel/Dockerfile.collector` with the Collector Builder (ocb):
  the NATS exporter (compiled in — it is not in any public distribution)
  plus the stock OTLP receiver and the batch processor. The binary is
  built fully static (no libc) and runs in a distroless/static base.
- First build compiles Go (~1–2 min); subsequent builds are cached.
- The NATS exporter is configured in `otel/otel-collector-config.yaml`
  (OTLP in on 4317/4318 → `nats://nats:4222` with `jetstream: {}`). Its
  per-signal subject defaults (`otel_logs`, `otel_metrics`, `otel_spans`)
  match the daemon's consumers, so no subject overrides are needed.

**Why three services.** Keeping NATS on its official image and the daemon on
a plain Python image keeps each container simple and repeatable: no
entrypoint scripts that render configs or supervise sibling processes, no
compound healthchecks, and each service can be replaced or scaled
independently. The earlier single-image design (NATS + daemon, `nats:2-alpine`
base, jinja2 config templating, `entrypoint.sh`) was split when the stack
moved to production-shaped load testing.

### Docker Configuration

The daemon is configured via environment variables (set in `.env` for
compose, or `-e` flags for `docker run`); see `env-example` for the
annotated list:

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `INFINO_URL` | — (**required**) | Infino database URL. Cloud: `https://api.platform.infino.ws`. Local: a path like `/data/infino`. |
| `INFINO_KEY` | — | Infino API key (required for Cloud). |
| `INFINO_DATABASE` | — | Database name, appended to `INFINO_URL` if the URL has no path. Created at startup if missing. |
| `INFINO_TIMEOUT` | `30` | **Append watchdog**, seconds: an Infino append slower than this is treated as failed (warn, do not ack → redelivery). Bounds a hung connection; the Infino SDK exposes no request timeout. `0` disables it. See "Retry and backoff". |
| `INFINO_WEDGE_TIMEOUT` | `300` | **Wedged-append escalation**, seconds: after a watchdog timeout the signal holds until the abandoned append returns; past this, the daemon exits non-zero so the container restarts with a fresh connection. Must exceed the sink's ~91 s 503-retry budget. `0` = hold forever. See "Retry and backoff". |
| `INFINO_FAILURE_BACKOFF` | `60` | **Failed-append backoff cap**, seconds: after a failed append the signal holds 1 s, 2 s, 4 s, … (±20% jitter) up to this before its next append; reset by a success. `0` disables it. See "Retry and backoff". |
| `LOGS_TABLE` | `otel_logs` | Table for OTel logs (created if missing). |
| `METRICS_TABLE` | `otel_metrics` | Table for OTel metrics (created if missing). |
| `TRACES_TABLE` | `otel_traces` | Table for OTel traces (created if missing). |
| `NATS_URL` | `nats://localhost` | NATS connection URL. Compose hard-codes `nats://nats` (the service name) in the daemon's env block, so `.env` does not change it there. |
| `FETCH_BATCH_SIZE` | `1024` | Messages requested per `fetch()` call. The un-acked window is bounded separately by the durable's `max_ack_pending` = `FETCH_BATCH_SIZE + ACK_CHUNK_ROWS`. |
| `FETCH_MAX_BYTES` | `32MiB` | Byte bound on each fetch chunk (per-fetch count adapted from a running size estimate). |
| `FETCH_TIMEOUT_S` | `1.0` | How long a `fetch()` waits for a full chunk; only bounds idle/tail waits. |
| `BATCH_MAX_ROWS` | `300000` | Flush the batch at this many rows. |
| `BATCH_MAX_BYTES` | `128MiB` | Flush the batch at this many Arrow bytes (exact: RecordBatch `nbytes`). |
| `BATCH_IDLE_TIMEOUT_S` | `1.0` | Flush the batch after this much inactivity. |
| `ACK_CHUNK_ROWS` | `500000` | Append+ack sub-batch size for drain pacing. |
| `SINK_MAX_BATCH_BYTES` | `64MiB` | Bound on each Infino append (Arrow bytes); the sink splits a flushed batch into sub-appends of at most this size. Keep under Infino Cloud's 128 MiB request cap. |
| `SINK_MAX_BATCH_ROWS` | `300000` | Bound on each Infino append (rows); secondary to the byte bound. |
| `PROMETHEUS_PORT` | `8080` | Prometheus `/metrics` HTTP port. |
| `POLL_INTERVAL_S` | `0.1` | Consume-loop poll interval. |
| `BACKLOG_REFRESH_S` | `1.0` | Max interval between server-side backlog gauge refreshes. |
| `MAX_DECODE_BYTES` | `32MiB` | Reject payloads larger than this before decoding (defense-in-depth; should match NATS `max_payload`). |
| `TRANSCODE_WORKERS` | `4` | Forked decode/transform worker processes. `0` = in-process backend (debugging). |

Byte-valued variables accept `KiB`/`MiB`/`GiB` suffixes. Compose-only host
port variables: `PROMETHEUS_PORT` (8080, mapped to the same container port),
`OTEL_GRPC_PORT` (4317), `OTEL_HTTP_PORT` (4318), and `OTELCOL_METRICS_PORT`
(the host side of the mapping to the collector's fixed internal `:8888`).

## Directory structure

```
infino-otel/
├── README.md                     # operator docs: quick start, config, monitoring
├── AGENTS.md                     # guide for LLM agents working in this repo
├── docs/
│   └── DESIGN.md                 # this document
├── pyproject.toml                # package + pytest config (asyncio_mode=auto)
├── env-example                   # annotated env template (copy to .env)
├── Dockerfile                    # python:3.14-slim + daemon + operator tools + HEALTHCHECK
├── docker-compose.yml            # E2E: nats + infino-otel + collector
├── healthcheck.py                # Dockerfile HEALTHCHECK: daemon /metrics
├── nats/
│   └── nats-server.conf          # static NATS config (max_payload 32MB, JetStream /data/jetstream)
├── otel/
│   ├── Dockerfile.collector      # ocb build: OTLP receiver + NATS exporter + batch
│   ├── builder-config.yaml       # ocb manifest (published natsexporter v0.2.0)
│   └── otel-collector-config.yaml# OTLP in → NATS JetStream out
├── src/infino_otel/
│   ├── config.py                 # env-var config (single source of truth)
│   ├── schemas/
│   │   ├── logs.py               # generated
│   │   ├── metrics.py            # generated
│   │   └── traces.py             # generated
│   ├── otlp.py                   # shared OTLP/AnyValue/KeyValue helpers
│   ├── decode.py                 # OTLP proto → typed records (per signal)
│   ├── transform/
│   │   ├── logs.py               # LogRecord → row dict
│   │   ├── metrics.py            # Metric → row dict
│   │   └── traces.py             # Span → row dict
│   ├── batcher.py                # rows/bytes/idle batcher
│   ├── backend.py                # Backend seam: InProcessBackend / ForkBackend
│   ├── sink.py                   # InfinoSink: table mgmt, batched append, retry/split
│   ├── schema_migrate.py         # existing tables → generated schemas (lossless only); infino-otel-schema CLI
│   ├── consumer.py               # per-signal pull consumer, xmit chain, ack pacing
│   ├── metrics.py                # prometheus_client: rates, errors, latency
│   └── main.py                   # asyncio entrypoint: wire consumers → sinks, /metrics
├── tools/
│   ├── infino-otel-stat          # vmstat-style /metrics monitor (stdlib-only; in the image)
│   ├── gen_otel_stream.sh        # telemetrygen: generate logs|metrics|traces|all (-h for options)
│   ├── verify_infino.py          # row-count readback of the Infino tables (in the image)
│   ├── e2e_check.py              # end-to-end boundary counters (in the image)
│   ├── run_tests.sh              # dev: pytest, [fast|full] (full = zero skips, starts throwaway NATS)
│   ├── run_loss_test.sh          # dev: iterative loss test harness
│   ├── drop_otel_test_db.py      # dev: drop the otel-test database only
│   ├── generate_schemas.py       # proto reflection → schemas/*.py (run in dev)
│   └── inspect_stream.py         # dev: inspect JetStream stream/consumer state
└── tests/
│   ├── test_consumer.py          # integration vs real NATS (skipped unless available)
│   ├── test_consumer_xmit.py     # xmit chain: unit (fake sink) + NATS WIP-cap test
│   ├── test_backend.py           # InProcessBackend
│   ├── test_backend_fork.py      # ForkBackend (forking in pytest is expected to warn)
│   ├── test_batcher.py
│   ├── test_sink.py              # against memory:// Infino
│   ├── test_config.py
│   ├── test_decode.py
│   ├── test_transform_*.py       # golden OTLP payloads → expected rows
│   ├── test_generate_schemas.py
│   ├── test_main.py
│   ├── test_metrics.py
│   ├── test_stat.py
│   ├── helpers.py
│   ├── fixtures/                 # golden OTLP payloads
│   ├── smoke_main.py             # daemon subprocess + local Infino integrity
│   └── smoke_docker.py           # full-container build+run integrity
```

## Work packages

| # | Package | Output | Deps |
| - | ------- | ------ | ---- |
| 1 | **Schema generator** | `tools/generate_schemas.py` + the 3 `schemas/*.py` files | `opentelemetry-proto` |
| 2 | **Decode + Transform** | `decode.py`, `otlp.py`, `transform/*.py` + unit tests with golden OTLP payloads | #1 |
| 3 | **Infino Sink** | `sink.py` + tests against `memory://` | #1 |
| 4 | **Consumer** | `consumer.py` (3 durable pull consumers, ack-after-write) | #2, #3 |
| 5 | **Metrics + Config + Main** | `metrics.py`, `config.py`, `main.py` | #4 |
| 6 | **Packaging** | `Dockerfile`, `healthcheck.py`; smoke tests | #5 |
| 7 | **E2E validation** | `docker-compose.yml` + `otel/` (collector image, config, log gen); verify all 3 tables | #6 |
| 8 | **Realtime monitor** | `tools/infino-otel-stat` (`infino-otel-stat`), vmstat-style /metrics polling CLI | #5 |
| 9 | **Service split** | NATS as a standalone compose service (official `nats:2-alpine` image, `nats/nats-server.conf`); daemon image re-based on `python:3.14-slim` | #6 |
| 10 | **Forked transcode backend** | `backend.py` (`Backend` / `InProcessBackend` / `ForkBackend`), `TRANSCODE_WORKERS` | #4 |
| 11 | **Serial xmit chain** | double-buffered append path with a 1-deep WIP bound (in `consumer.py`); `test_consumer_xmit.py` | #10 |

**Status:** Packages 1–11 complete.

- Package 6 validated by building the image and running `tests/smoke_docker.py`
  against the live container (daemon boot, `/metrics`, full write path, and
  clean SIGTERM shutdown verified). The daemon fails fast at startup if
  `INFINO_URL` is unset.
- Package 7 validated with `docker compose up -d` + `tools/gen_otel_stream.sh`
  for **all three signals**: telemetrygen → OTLP → custom collector (NATS
  exporter) → JetStream → daemon → Infino. Verified round-trip into all three
  tables. Live data can be fed through the same OTLP port when available.
- The Dockerfile `HEALTHCHECK` is validated: reports `healthy` at steady state
  and flips to `unhealthy` when the daemon's `/metrics` stops answering.
- Packages 9–11 were developed under sustained load testing (multi-million-
  record synthetic loads through the full pipeline) and validated lossless:
  exact Infino table-count deltas against the generated record counts, with
  zero redelivered and zero error counters. The xmit chain removed the
  fetch/append sawtooth (concurrent non-zero receive + append rates in every
  sample).

**E2E note:** the NATS exporter is not in any official Collector distribution,
so the collector image is compiled with `ocb` from the published
`natsexporter v0.2.0` (core v0.159.0). The synadia repo's own
`deploy/builder-config.yaml` is broken (pins core v0.133.0 but uses local
v0.0.0 modules targeting core v0.159.0); `otel/builder-config.yaml` fixes this
by using the published v0.2.0 gomod with no local replaces.

## Testing

- **Unit tests** (no external services): run with
  `.venv/bin/python -m pytest tests/ -q`. `asyncio_mode = "auto"` is set in
  `pyproject.toml`.
- **NATS-gated integration tests** (`test_consumer.py`, the NATS test in
  `test_consumer_xmit.py`, `smoke_main.py`): skipped unless a `nats-server`
  binary is on `PATH` or `NATS_SERVER_URL` is set. A throwaway server is the
  standard pattern:
  ```sh
  docker run -d --name infino-otel-nats-test -p 4223:4222 nats:2-alpine -js
  NATS_SERVER_URL=nats://127.0.0.1:4223 .venv/bin/python -m pytest tests/ -q
  docker rm -f infino-otel-nats-test
  ```
- **Full stack:** `docker compose up -d --build`, then `tools/gen_otel_stream.sh`
  and `tools/verify_infino.py` (row-count readback; see the README).
- **Lossless verification ground truth:** exact Infino table-count deltas, not
  stream sequence numbers (stream seqs are lifetime counters; daemon
  restarts reset client-side counters). Query the counts inside the container
  against a live stack with `/app/tools/verify_infino.py` (in the image).
