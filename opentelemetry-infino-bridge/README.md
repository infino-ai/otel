# OpenTelemetry to Infino Bridge

Bridge OpenTelemetry streams (logs, metrics, traces) into [Infino](https://infino.ai) via NATS JetStream.

![OpenTelemetry to Infino Bridge data plane](docs/otel-bridge-diagram.svg)

The reference `docker-compose.yml` runs three services: a standalone
`nats` (JetStream), the `infino-otel` daemon (consumes the OTel subjects,
transforms, and appends to Infino), and a custom `collector` (OTLP receiver +
NATS exporter). This enables telemetry on a standard OTLP port to be loaded
into Infino. Delivery is **at-least-once**: a message is acknowledged only
after it is durably written to Infino.

## How it works

| Stage | What happens |
| ----- | ------------ |
| OTel → NATS | An OTel Collector with the [NATS exporter](https://github.com/synadia-io/opentelemetry-collector-nats) publishes OTLP/Protobuf to JetStream subjects `otel_logs`, `otel_metrics`, `otel_spans` on a WorkQueue-retained stream. |
| NATS → Infino | The daemon runs one durable **pull** consumer per signal, decodes + transforms payloads in parallel **forked worker processes**, batches rows (rows / bytes / idle timeout), appends to the corresponding Infino table through a **serial xmit chain** (at most one batch appending + one queued), and acks each message only after its rows are durable. |

The daemon creates the Infino database, the tables, and the JetStream stream
at startup — but only if each is missing (it probes first, because a hosted
`create_database` raises if the database already exists). A deep backlog
drains smoothly at append rate: the pull consumer fetches in bounded chunks,
so the daemon's receive buffer can never overfill.

See [DESIGN.md](docs/DESIGN.md) for the full architecture, including the
backpressure model, the xmit chain, and the WIP bound. See the
[Infino Documentation](https://infino.ai/docs) to learn more about the
Infino engine and cloud service.

## Quick start (docker compose)

### 1. Get the code

```sh
git clone https://github.com/infino-ai/solutions.git
cd solutions/opentelemetry-infino-bridge
```

### 2. Configure

```sh
cp env-example .env
# Edit .env for your target:
#   Infino Cloud  -> set INFINO_URL, INFINO_KEY, INFINO_DATABASE
#   local Infino  -> set INFINO_URL=/data/infino and clear INFINO_KEY and
#                    INFINO_DATABASE (data goes in the infino-otel named
#                    volume, mounted at /data in the container)
```

For **Infino Cloud**:

```env
INFINO_URL=https://api.platform.infino.ws
INFINO_KEY=<your-api-key>
INFINO_DATABASE=<database-name>
```

The database is created at startup only if it does not already exist (the API
key needs permission to create databases).

For **local-path Infino** (E2E testing; the database lives in compose's
`infino-otel` named volume, at `/data/infino` inside the container):

```env
INFINO_URL=/data/infino
```

### 3. Build and start

```sh
docker compose up -d --build
```

This builds two images: `infino-otel:dev` and the custom OTel Collector
(ocb Go compile, ~1–2 min the first time, cached after). The `nats` service
uses the official `nats:2-alpine` image.

Verify the stack is up (startup ordering is gated: schema-check must exit
0, then nats → infino-otel → collector):

```sh
docker compose ps
# nats         → healthy
# infino-otel  → healthy
# collector    → up
```

`schema-check` is a one-shot container that runs before the daemon on every
`docker compose up`. When a bridge update changes the table schema, it
migrates existing tables in place, but only with lossless changes (e.g. the
int64 → timestamp time columns) and it never drops data. If a table differs in
a way it cannot migrate safely, it changes nothing and `docker compose up`
fails with `dependency failed to start`; `docker compose logs schema-check`
shows the per-column report. See [Schema updates](#schema-updates).

### 4. Send telemetry

Any OTel entity on the network can send OTLP to the collector:

- **OTLP/gRPC:** `localhost:4317`
- **OTLP/HTTP:** `localhost:4318`

For a quick smoke test, use the bundled `telemetrygen` script:

```sh
# Install telemetrygen (one-time):
go install github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen@latest

# Run with no args (or -h) for full help:
GOBIN=$HOME/go/bin tools/gen_otel_stream.sh -h

# Generate logs (100 per worker x 10 workers = 1000 total) at 10/s per worker:
GOBIN=$HOME/go/bin tools/gen_otel_stream.sh -s logs

# Generate 50 metrics per worker at 5/s:
GOBIN=$HOME/go/bin tools/gen_otel_stream.sh -s metrics -c 50 -r 5.0

# Generate 25 traces per worker (2 spans each) at 5/s:
GOBIN=$HOME/go/bin tools/gen_otel_stream.sh -s traces -c 25 -r 5.0

# All three signals concurrently, 1000 each, no rate limit:
GOBIN=$HOME/go/bin tools/gen_otel_stream.sh -s all -c 1000 -r 0
```

**Counting gotchas** (they bite every load test):

- The script's `-c COUNT` is **per worker, with 10 workers by default** —
  `-s logs -c 1000000 -r 0` sends 10,000,000 logs, not 1,000,000.
- `traces` sends **2 spans per count** (parent + child).
- Un-paced trace generation (`-r 0` with large counts) is lossy inside
  telemetrygen itself: its batch processor silently drops export batches.
  Pace trace loads (e.g. `-s traces -c 1000 -r 200`).

### 5. Verify data landed in Infino

**Infino Cloud** — query via the Infino UI or API.

**Local-path** — the database is in the compose `infino-otel` named volume
(`/data/infino` in the container). Count the rows of each table with the
bundled readback tool, run inside the container against the live database
(a second read-only process is safe while the daemon writes):

```sh
docker compose exec -T infino-otel python3 /app/tools/verify_infino.py \
    --url /data/infino
# otel_logs        12345
# otel_metrics     123
# otel_traces      1234
```

Or copy the database out (e.g. after stopping the stack) and read it
locally with the repo venv (see [Tools](#tools) below to create it), from
the repo root:

```sh
docker cp "$(docker compose ps -q infino-otel):/data/infino" ./infino-readback
.venv/bin/python tools/verify_infino.py --url infino-readback
rm -rf ./infino-readback
```

## Tools

Operator tools live in `tools/` — each is a standalone script. The shell
script documents itself via `-h`; the Python tools via `--help`:

| Tool | Purpose | Dependencies |
| ---- | ------- | ------------ |
| `tools/infino-otel-stat` | vmstat-style realtime monitor of the daemon's `/metrics` endpoint | none (Python 3 stdlib) |
| `tools/gen_otel_stream.sh` | synthetic telemetry load generator (wraps `telemetrygen`) | [telemetrygen](https://github.com/open-telemetry/opentelemetry-collector-contrib/tree/main/cmd/telemetrygen) (Go) |
| `tools/verify_infino.py` | row-count readback of the Infino tables (lossless verification) | [infino Python SDK](https://pypi.org/project/infino/) |

Set up the pieces you need:

```sh
# infino-otel-stat — stdlib-only, nothing to install:
python3 tools/infino-otel-stat -n 1

# gen_otel_stream.sh — install telemetrygen once (requires Go):
go install github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen@latest

# verify_infino.py — the infino SDK in a venv (the Development venv below already has it;
# see "Which Python" there before picking an interpreter):
python3 -m venv .venv
.venv/bin/pip install infino
```

`verify_infino.py` accepts the same `INFINO_URL` / `INFINO_DATABASE` /
`INFINO_KEY` env vars as the daemon (or `--url` / `--database` / `--key`
flags), so it can be pointed at the database the daemon writes to — a second
read-only process is safe on a local-path database while the daemon is
writing.

## Using your own OTel Collector

This service contains an OTel Collector with support for the NATS messagebus,
which is not present in the existing OTel Collector builds.  There are two
ways to integrate this into your OTel Collector infrastructure:

### A) Relay OTLP messages to this collector (recommended)

The simplest way to integrate into your OTel infrastructure is to relay
OTLP messages to the gRPC OTLP port on this collector. Add the following
configuration to your existing OTel Collector configuration file to define
the OTLP endpoint:

```yaml
exporters:
  otlp_grpc:
    endpoint: THIS_SERVER_IP:4317
    tls:
      insecure: true
```

You can then add the `otlp_grpc` exporter to your `service:` definition.

### B) Run your own OTel collector

If you already run an OTel Collector, you don't need the compose `collector`
service. You just need a Collector with the **NATS exporter** configured to
publish to a NATS server with the `otel-stream` (the daemon creates it at
startup if missing).

The NATS exporter is **not** in any official Collector distribution. You must
compile it in with [ocb](https://github.com/open-telemetry/opentelemetry-collector/tree/main/cmd/ocb).
This repo includes a working `otel/builder-config.yaml` (published
`natsexporter v0.2.0`, core v0.159.0) you can use as a starting point.

Minimal collector config:

```yaml
receivers:
  otlp:
    protocols:
      grpc:
        endpoint: 0.0.0.0:4317
      http:
        endpoint: 0.0.0.0:4318

processors:
  # Larger collector batches than the OTel defaults: fewer, bigger NATS
  # messages raise Infino append throughput over the small defaults, and the
  # daemon re-batches for Infino downstream regardless of collector batch size.
  batch:
    timeout: 1000ms
    send_batch_size: 65536



exporters:
  nats:
    endpoint: nats://<nats-host>:4222
    jetstream: {}

service:
  pipelines:
    logs:
      receivers: [otlp]
      processors: [batch]
      exporters: [nats]
    metrics:
      receivers: [otlp]
      processors: [batch]
      exporters: [nats]
    traces:
      receivers: [otlp]
      processors: [batch]
      exporters: [nats]
```

The exporter's per-signal subject defaults (`otel_logs`, `otel_metrics`,
`otel_spans`) match the daemon's consumers, so no subject overrides are needed.

Note the NATS server's `max_payload` must be raised (the repo's
`nats/nats-server.conf` uses `32MB`): the exporter publishes whole export
batches as single messages, which exceed the 1 MB default under load. The
collector's `batch` processor controls message size — with it enabled, the
upstream batch size matters less than it looks, since the daemon re-batches
either way.

You must run your OTel Collector in the same Docker compose network in order
to communicate with NATS. If this is not practical, you can modify the
`docker-compose.yml` to expose the NATS port `:4222` to your LAN network interface.

## Configuration

All configuration is via environment variables (set in `.env` for compose, or
`-e` flags for `docker run`). `env-example` is the annotated template.

### Required

| Variable | Description |
| -------- | ----------- |
| `INFINO_URL` | Infino database URL. Cloud: `https://api.platform.infino.ws`. Local: a path like `/data/infino`. |

### Infino connection

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `INFINO_KEY` | — | Infino API key (required for Cloud). |
| `INFINO_DATABASE` | — | Database name, appended to `INFINO_URL` if the URL has no path. Created at startup if missing. |
| `INFINO_TIMEOUT` | `30` | **Append watchdog**, seconds. An Infino append slower than this is treated as failed: one warning line in the log, the batch is **not** acked, and JetStream redelivers it after `ack_wait`. Bounds a hung connection — the Infino SDK exposes no request timeout, so without it a silent connection would stall that signal forever with nothing logged. Counted as `infino_otel_infino_errors_total{type="timeout"}`. `0` disables the watchdog. A timed-out batch may still have committed server-side, so its redelivery can duplicate rows (at-least-once). After a timeout the signal pauses (nothing new is fetched or appended; NATS holds the backlog) until the abandoned append returns — see `INFINO_WEDGE_TIMEOUT`. |
| `INFINO_WEDGE_TIMEOUT` | `300` | **Wedged-append escalation**, seconds. If an append abandoned by the watchdog still has not returned after this long, the connection is treated as hung: the daemon logs `append wedged`, exits non-zero, and the container restarts with a fresh connection (un-acked messages are redelivered). Must exceed the sink's ~91 s 503-retry budget. `0` = keep waiting, never exit. |
| `INFINO_FAILURE_BACKOFF` | `60` | **Failed-append backoff cap**, seconds. After a failed append (error or watchdog timeout; the batch stays un-acked for redelivery) the signal pauses before its next append — 1 s, 2 s, 4 s, … with ±20% jitter, up to this cap — and the first successful append resets it. NATS holds the backlog meanwhile. Keeps an Infino outage from being retried in a tight loop; visible as `infino_otel_append_backoff_seconds_total`. `0` disables it. |

### Tables

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `LOGS_TABLE` | `otel_logs` | Table for OTel logs (created if missing; migrated if older, see [Schema updates](#schema-updates)). |
| `METRICS_TABLE` | `otel_metrics` | Table for OTel metrics (created if missing; migrated if older). |
| `TRACES_TABLE` | `otel_traces` | Table for OTel traces (created if missing; migrated if older). |

### Ports

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `NATS_URL` | `nats://localhost` | NATS connection URL. Under compose this is hard-coded to `nats://nats` in `docker-compose.yml`, so setting it in `.env` has no effect there. |
| `PROMETHEUS_PORT` | `9464` | Host port for the collector's aggregated Prometheus metrics view (all bridge metrics, prefixed `infinobridge_`). The daemon's own endpoint stays internal on `:8080`. |
| `OTEL_GRPC_PORT` | `4317` | OTLP/gRPC ingest port (compose only). |
| `OTEL_HTTP_PORT` | `4318` | OTLP/HTTP ingest port (compose only). |
| `OTELCOL_METRICS_PORT` | `8888` | The collector's internal telemetry reader (no host mapping; scraped internally by the aggregated view). |
| `NATS_EXPORTER_METRICS_PORT` | `7777` | The prometheus-nats-exporter sidecar's endpoint (no host mapping; scraped internally by the aggregated view). |

### Backpressure and batching

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `FETCH_BATCH_SIZE` | `1024` | Messages requested per `fetch()` call from the JetStream pull consumer. Raise this if you see many small messages and idle-timeout flushes dominating. It does **not** bound the un-acked window: the server admits `FETCH_BATCH_SIZE + ACK_CHUNK_ROWS` messages in flight (the durable's `max_ack_pending`, 501024 at the defaults), and un-acked messages are redelivered after `ack_wait` (600 s). |
| `FETCH_MAX_BYTES` | `32MiB` | Byte bound on each fetch chunk, in addition to the message bound: the per-fetch count is adapted (from a running average of observed message sizes) so a chunk's delivery stays under this. It exists because NATS' per-connection MaxPending (64 MiB) is a *byte* limit shared by all three consumers on the one NATS connection — a message-count bound alone cannot keep a chunk of large messages under it, and an oversized chunk triggers a slow-consumer drop and reconnect storm under a backlog. |
| `FETCH_TIMEOUT_S` | `1.0` | How long a `fetch()` waits for a full chunk before returning what it has (or treating the window as idle). Only bounds idle/tail waits — with a backlog a fetch returns a full chunk immediately, so this does not affect mid-load throughput. |
| `BATCH_MAX_ROWS` | `300000` | Flush the batch at this many rows. |
| `BATCH_MAX_BYTES` | `128MiB` | Flush the batch at this many Arrow bytes (exact — each message contributes its RecordBatch's `nbytes`). |
| `BATCH_IDLE_TIMEOUT_S` | `1.0` | Flush the batch after this much inactivity (essential for low-rate streams). |
| `ACK_CHUNK_ROWS` | `500000` | Drain pacing: a flushed batch is appended in sub-batches of at most this many rows, acking each sub-batch as soon as it is durable. This keeps the server-side un-acked window small while a backlog drains, so the drain keeps pace with the append rate. Lower it for a faster drain of a large backlog; raise it for larger, well-aggregated messages. |
| `SINK_MAX_BATCH_BYTES` | `64MiB` | Bound on each Infino append (Arrow bytes): the sink splits a flushed batch into sub-appends of at most this size. Keep under Infino Cloud's 128 MiB request cap — the SDK re-encodes rows, so wire bytes can exceed the client-side size (413 = split, 503 = retry). |
| `SINK_MAX_BATCH_ROWS` | `300000` | Bound on each Infino append (rows); secondary to the byte bound (protects against many tiny rows). |
| `POLL_INTERVAL_S` | `0.1` | Consume-loop poll interval. |
| `BACKLOG_REFRESH_S` | `1.0` | Max interval between server-side backlog gauge refreshes (one JetStream API request per signal per refresh). |
| `MAX_DECODE_BYTES` | `32MiB` | Reject payloads larger than this before decoding (defense-in-depth; should match NATS `max_payload`). |
| `TRANSCODE_WORKERS` | `4` | Forked decode/transform worker processes. Transcode is GIL-bound, so this is the parallelism knob for the CPU-bound part of the pipeline. `0` = in-process backend (escape hatch for debugging). |

The daemon consumes with a **pull** consumer (the server sends nothing until
the daemon asks), so the receive buffer can never overfill and the
slow-consumer drop condition is impossible — a deep backlog drains smoothly at
append rate instead of livelocking the connection. Flushed batches then flow
through a **serial xmit chain** (at most one batch appending + one queued),
which overlaps decoding the next chunk with appending the current one while
bounding client-side work-in-progress to a constant — so the two stages run
concurrently without unbounded buffering. See
[DESIGN.md](docs/DESIGN.md#per-signal-pipeline-and-the-serial-xmit-chain).

Byte-valued variables accept `KiB`/`MiB`/`GiB` suffixes.

### Storage

There is no data-directory variable: the local database path **is**
`INFINO_URL` (e.g. `/data/infino`). In compose, `/data` is the `infino-otel`
named volume (local Infino database only); NATS' JetStream queue lives on the
separate `nats-data` volume. Both survive container restarts and image
rebuilds. For Infino Cloud, only the NATS JetStream queue is stored locally.

## Monitoring

The daemon exposes Prometheus metrics internally on port `8080`:

```
docker compose exec infino-otel python3 -c \
  'import urllib.request; print(urllib.request.urlopen("http://127.0.0.1:8080/metrics").read().decode())' | head
```

The OTel Collector exposes its own internal Prometheus endpoint on `:8888`:

```
docker compose exec collector sh -c 'wget -qO- http://127.0.0.1:8888/metrics | head'  # distroless: use the aggregated view below instead
```

Neither is published to the host by the compose stack. These are distinct
from the aggregated view below: the daemon's reports its per-signal bridge
counters; the collector's reports `otelcol_receiver_accepted_*` /
`otelcol_exporter_sent_*` — the upstream OTLP boundary (what the collector
accepted from your clients vs. what it forwarded to NATS), useful for
accounting losses at the ingest edge. For the consolidated, host-facing view
see the next section, "Monitoring the OpenTelemetry to Infino Bridge".

Key metrics (all carry a `signal` label: `logs` / `metrics` / `traces`):

| Metric | Type | Description |
| ------ | ---- | ----------- |
| `infino_otel_flushes_total{trigger}` | counter | Which trigger flushed the batch (`rows` / `bytes` / `idle`). |
| `infino_otel_batch_rows` | histogram | Rows per flushed batch. |
| `infino_otel_batch_bytes` | histogram | Arrow bytes per flushed batch. |
| `infino_otel_infino_append_duration_seconds` | histogram | Infino append latency. |
| `infino_otel_message_age_seconds` | histogram | End-to-end message age: collector ingest (`observed_timestamp`) to durable Infino append. Logs only — the metrics/traces schemas carry no observed-time field. Assumes roughly synchronized clocks between the collector's host and the daemon's. |
| `infino_otel_infino_rows_appended_total` | counter | Rows written to Infino. |
| `infino_otel_infino_bytes_appended_total` | counter | Bytes written to Infino. |
| `infino_otel_infino_retries_total` | counter | Transient 503 retries. |
| `infino_otel_infino_errors_total{type}` | counter | Errors by type (`503` / `413` / `conflict` / `timeout` / `other`). |
| `infino_otel_append_backoff_seconds_total` | counter | Seconds the signal held after failed appends (`INFINO_FAILURE_BACKOFF`). Rising = appends are failing and the bridge is backing off. |
| `infino_otel_sink_consecutive_append_failures` | gauge | Consecutive failed Infino appends (sustained-failure signal; resets to `0` on a successful append). |
| `infino_otel_messages_received_total` | counter | Messages received from NATS. |
| `infino_otel_messages_acked_total` | counter | Messages acked (durable write confirmed). |
| `infino_otel_pending_messages` | gauge | Current un-acked messages (in-flight window). |
| `infino_otel_nats_backlog` | gauge | Messages still in the stream awaiting delivery to this consumer (upstream queue depth, refreshed from the server). |
| `infino_otel_nats_ack_pending` | gauge | Fetched but not yet acked, as seen by the server (should track the in-flight window). |
| `infino_otel_decode_errors_total` | counter | Messages that failed to decode. |

**Tuning tip:** if `flushes_total{trigger="idle"}` dominates and
`pending_messages` is pinned near its bound, you're receiving many small NATS
messages and the fetch chunk is acting as the de-facto batch size. Raise
`FETCH_BATCH_SIZE` so the row/byte triggers have room to fire.

**Backlog watch:** with pull consumption the daemon only sees what it fetches,
so `infino_otel_nats_backlog` is the direct view of upstream queue depth. A
sustained non-zero backlog with a flat `messages_received_total` rate means
the pull is not keeping up (or the consumer is down). `nats_ack_pending`
staying near its bound while the backlog climbs is the signature of an
Infino-bound drain.

### Realtime monitor: `infino-otel-stat`

For benchmarking and load testing, `infino-otel-stat` is a vmstat-style CLI
that polls `/metrics` every N seconds (default 5, minimum 1) and prints a
one-line-per-sample table of rolling rates — higher resolution than standing
up a Prometheus + Grafana pipeline:

```
    TIME  RATE                  MSG/S      ROW/S    BYTE/S    ERR/S   PENDING     BACKLOG
--------  ----------------  ---------  ---------  --------  -------  --------  ----------
14:16:44  rcvd (nats)               -          -         -                  0         0.0
14:16:44  append (infino)                      -         -        -
14:16:49  rcvd (nats)             1.8     16.13k     1.72M                  3       467.0
14:16:49  append (infino)                 16.13k     1.72M      0.0
```

- **rcvd (nats)** — what the daemon fetched off JetStream, per second (all signals): **MSG/S** messages dequeued (`infino_otel_messages_received_total`, *not* the OTel Collector's enqueue into NATS, which the daemon never sees; it counts as soon as a message is fetched), plus **ROW/S** / **BYTE/S** rows and exact Arrow bytes decoded off the wire (`infino_otel_rows_received_total` / `infino_otel_bytes_received_total`). **PENDING** is the current un-acked message count (gauge); **BACKLOG** is the messages still in the stream awaiting delivery (`infino_otel_nats_backlog`, summed across signals).
- **append (infino)** — what was durably written to Infino, per second (all signals): **ROW/S** / **BYTE/S** rows and bytes appended, plus **ERR/S** Infino errors.
- Rates are the delta between samples over the elapsed wall-clock time. The first sample shows `-` for the rate columns (no prior reference).

**Reading the saturation signal:** the two lines are a 1:1 in/out comparison.
`rcvd (nats)` ROW/S is the rows the daemon decoded off NATS;
`append (infino)` ROW/S is the rows durably written. When the system keeps up,
the two track each other and `BACKLOG` stays near zero. When Infino is the
bottleneck, `append (infino)` ROW/S lags `rcvd (nats)` ROW/S and `BACKLOG`
climbs. (One NATS message is a *batch* of records, so MSG/S is typically much
smaller than ROW/S.) A flat `rcvd (nats)` rate with a climbing `BACKLOG`
means the pull itself is starved (consumer down or fetch not keeping up).
With the xmit chain in place, expect the two lines to be **concurrently
non-zero** while a backlog drains (that was the whole point); alternating
burst/zero samples indicate a serialization somewhere upstream of the chain.

Run it from the host against the aggregated metrics view (the compose port
mapping exposes it on `:9464`):

```sh
python3 tools/infino-otel-stat                # every 5s, until Ctrl-C
python3 tools/infino-otel-stat -n 1           # every 1s (min)
python3 tools/infino-otel-stat --count 60     # stop after 60 samples
python3 tools/infino-otel-stat --url http://host:9464/metrics
```

The tool also understands the daemon's own (unprefixed) endpoint, e.g. from
inside the container, where the tool is installed as `infino-otel-stat`:

```sh
docker compose exec infino-otel infino-otel-stat -n 1
```

The tool is stdlib-only (no third-party deps to install).

## Monitoring the OpenTelemetry to Infino Bridge

The `infino-otel-stat` CLI above is a point-in-time view. For continuous,
historical monitoring, Prometheus + Grafana covers the whole pipeline:
message flow per OTLP signal (logs / metrics / traces) at each hop —
received by the collector → exported to NATS → fetched by the daemon →
appended to Infino — plus batch sizes, Infino append latency, error and
retry rates, and NATS server health.

### The data-plane diagram

The diagram at the top of this README — and inside the Grafana dashboard's
Message flow section — is rendered from `docs/otel-bridge-diagram.dot`. Edit
the DOT, then run `python3 tools/render_dashboard_diagram.py` (requires
graphviz) to regenerate `docs/otel-bridge-diagram.svg` and the dashboard's
diagram panel in one step.

### What Prometheus scrapes

One endpoint covers the whole pipeline. The collector runs a second config
(`otel/otel-collector-metrics.yaml`) that:

1. scrapes the daemon (`infino-otel:8080`), nats-exporter
   (`nats-exporter:7777`), and its own internal telemetry reader
   (`localhost:8888`) on the internal docker network;
2. re-serves everything as a single aggregated Prometheus view on
   `0.0.0.0:9464`, with every metric prefixed `infinobridge_` (via the
   prometheus exporter's `namespace`) so nothing collides with the metrics
   already in your stack.

Compose publishes that one view on the host via `PROMETHEUS_PORT`
(default 9464); the daemon's, collector's, and nats-exporter's own endpoints
stay internal. NATS's 8222 monitoring port stays internal too — only the
exporter talks to it.

Point your Prometheus at it:

```yaml
scrape_configs:
  - job_name: infino-bridge
    static_configs: [{ targets: ['<host>:9464'] }]
```

Metric names on the aggregated view are the source names with the
`infinobridge_` prefix — `infinobridge_infino_otel_messages_received_total`,
`infinobridge_gnatsd_varz_in_msgs`, `infinobridge_otelcol_exporter_sent_log_records_total`,
etc. (counters re-exposed through the collector gain a Prometheus `_total`
suffix).

Two things to know about labels and windows:

- The bridge's internal scrape jobs (`infino-otel`, `nats`, `otelcol-nats`)
  arrive as labels on the exported series. A Prometheus that does not honor
  scraped labels (the default) renames them to `exported_job` /
  `exported_instance`, so e.g. `infinobridge_up{exported_job="infino-otel"}`
  tells you whether the collector can reach the daemon. With
  `honor_labels: true` they stay `job` / `instance`.
- The collector re-scrapes its upstreams every 15s, but your Prometheus's
  scrape interval sets how many samples land in a rate window — keep rate
  windows at 5m or larger (the dashboard does) or `rate()` returns empty for
  windows holding fewer than two samples.

### Grafana dashboard

`grafana/otel-infino-bridge.json` is a dashboard template. Import it via
**Dashboards → New dashboard → Import** (or **Home → Import**): Grafana will
prompt you to **choose the Prometheus datasource** to bind at import time,
then all panels resolve against it.

The dashboard is organized top-down:

1. **Status stats** — daemon/collector up (via the receiver's per-target
   `up` series), rows/s appended, pending messages, NATS backlog,
   consecutive append failures. This row alone answers "is it flowing, and
   is it keeping up?"
2. **Message flow** — records received by the collector, exported to NATS,
   fetched by the daemon, appended to Infino, per signal, plus a
   received-vs-appended overlay whose divergence is backlog growth or loss.
3. **Message size** — batch byte/row distributions on the daemon and collector
   side as heatmaps (one cell per size band per 5-minute window; the underlying
   bucket edges are an order of magnitude wide, so a heatmap is shown instead
   of interpolated percentile lines), plus byte throughput.
4. **Latency** — the Infino append ACK latency distribution (the external
   Infino Cloud round-trip: intermittent slow appends show up as cells in the
   upper bands) and the collector's internal gRPC export duration
   distribution, both as heatmaps; plus the end-to-end message-age
   distribution heatmap (collector ingest → durable append), where a cluster
   of cells just past the 600 s band is the expected signature of an append
   timeout: the messages wait out `ACK_WAIT_S` (600 s) before JetStream
   redelivers them.
5. **Errors & retries** — Infino errors by type (503 / 413 / timeout /
   conflict / other), daemon decode errors, collector receiver failures, and
   the 503 retry rate.
6. **NATS server** — message rates, connections, slow/stale consumers,
   JetStream storage used vs the configured cap, and JetStream API errors.

Only signals that are flowing appear (metrics/traces series are zero until
those streams carry traffic).

### Known gaps (future instrumentation)

- **End-to-end internal latency** is measured for logs via
  `infino_otel_message_age_seconds` (collector ingest stamp → durable
  append). Metrics and traces cannot use it: their schemas carry no
  observed-time field, so their age is only visible as
  collector-hop + append-duration segments.
- **Per-message size percentiles** are approximated by per-batch histograms.
- The collector's NATS exporter exposes no retry counter, so internal retry
  visibility stops at the daemon's Infino retries.

## Data model

Tables are created with schemas generated from the OTel proto definitions.
See [DESIGN.md](docs/DESIGN.md#generated-schemas-v1) for the full column layout.

- **`otel_logs`** — one row per `LogRecord`. FTS index on `body`, `severity_text`.
- **`otel_metrics`** — one row per data point (a `Metric` with multiple data points expands to multiple rows). FTS index on `name`.
- **`otel_traces`** — one row per `Span`. FTS index on `body`, `name`.

Structured fields (attributes, resource, scope, events, links, histogram
buckets) are stored as JSON strings in dedicated columns.

Time columns (`timestamp`, `observed_timestamp`, `end_timestamp`) are
`timestamp('ns', tz='UTC')`: OTLP's nanosecond values, unchanged, as a real
time type (OpenSearch on Infino sees a date field). A log record with no
event time uses its observed time.

### Schema updates

A table keeps the schema it was created with. When an update changes the
bridge's schema, the next `docker compose up -d --build` migrates existing
tables before the daemon starts (the daemon also checks at its own startup):

- **Applied automatically (lossless only):** int64 → timestamp(ns, UTC), adding
  a new column (nullable; existing rows read null), relaxing a column to
  nullable. Logged as `WARNING ... schema migration: ...`.
- **Refused (nothing changed in any table):** any other type change (Infino
  itself would accept e.g. int64 → int32 and silently null the values that do
  not fit), index changes, or a table that is mostly missing the bridge's
  columns (likely a wrong `*_TABLE` name). The daemon does not start
  (`schema-check` / the daemon exit 3).

Tables are never dropped. To inspect without changing anything:

```sh
docker compose run --rm schema-check check   # or: infino-otel-schema check
# exit 0 up to date, 1 safe changes pending, 3 unsafe difference
```

To keep an old table as is and start a new one, point `LOGS_TABLE` (etc.) at
a new name.

## Delivery semantics

- **At-least-once.** A NATS message is acked only after the Infino append
  returns successfully. A crash between the append and the ack causes a
  redelivery (and a possible duplicate row). Infino does not deduplicate.
- **In-order per signal.** Appends within a signal go through the serial
  xmit chain, so rows land in Infino in dispatch order (batches in order,
  sub-batches in order).
- **Retry.** Transient Infino 503s are retried with exponential backoff.
  413s (batch over the 128 MiB cap) are handled by splitting the batch.
- **One writer per table.** The daemon serializes appends per table on a
  dedicated single-thread append executor (off the event loop), matching
  Infino's single-writer constraint.
- **Stream retention (WorkQueue).** `otel-stream` is created with WorkQueue
  retention: once a message is acked, the server deletes it (ack + delete
  are one server-side operation), so the stream self-bounds to the
  un-processed backlog. This matters because the daemon recreates stale
  durable consumers when their configuration has changed (e.g.
  `max_ack_pending` differs from the desired value): under the old Limits
  retention, acked messages accumulated forever and every recreation
  re-ingested the entire backlog as duplicate rows. Under WorkQueue, a
  recreated consumer can never read acked data — at most the small un-acked
  in-flight window is redelivered once. On first start, an existing
  Limits-retention stream is migrated by deleting and recreating it (the
  server refuses in-place retention changes); acked data is already in
  Infino, and only in-flight un-acked messages are dropped in that one-time
  migration.

## Security

> **This stack is designed for trusted / internal networks only.**

- The OTel Collector's ingest ports (**OTLP/gRPC 4317**, **OTLP/HTTP 4318**)
  are opened with **no authentication or ACLs** — any client that can
  reach them can write telemetry into your Infino tables.
- The daemon's Prometheus metrics port (**8080**) is likewise opened with no
  authentication; it exposes pipeline rates, queue depths, and error counters.
- The OTel Collector's internal Prometheus port (**8888**) is opened the same
  way; it exposes the collector's own ingest/export counters.
- NATS (4222) is not published to the host in the reference compose; it is
  reachable from any container on the compose network, and that network has
  no auth by default.
- The Infino API key travels as the `INFINO_KEY` environment variable (never
  baked into the image). Keep `.env` (which holds it) private.
- If you must expose the OTLP ports beyond a trusted network, put them behind
  an authentication layer (reverse proxy / service mesh / mTLS) — the
  components themselves provide no such controls.
- If you decide to add TLS to the included OTel Collector, please review
  the OTel Collector [TLS Documentation](https://github.com/open-telemetry/opentelemetry-collector/blob/main/config/configtls/README.md).
  The OTel Collector configuration is stored in `otel/otel-collector-config.yaml`
  and TLS certificates may be mounted by modifying `./docker-compose.yml`.
  

## Container details

- **`nats`** — official `nats:2-alpine` image (major-pinned floating tag; no
  minor pin). JetStream enabled, durable store on the `nats-data` volume,
  static config from `nats/nats-server.conf` (`max_payload: 32MB`).
  Healthcheck via the 8222 monitoring port (not published).
- **`infino-otel`** — `python:3.14-slim`. The image
  build asserts that protobuf selects the C++ (upb) implementation — a
  pure-Python protobuf implementation  would cost ~10x on the decode path. The
  healthcheck verifies the daemon's `/metrics` endpoint.
- **`collector`** — custom image built by `otel/Dockerfile.collector` with
  the Collector Builder (ocb): OTLP receivers, batch processor, and the NATS
  exporter compiled in; fully static binary on a distroless base.
- **`nats-exporter`** — official `natsio/prometheus-nats-exporter` image;
  polls NATS `/varz` and serves it as Prometheus metrics for the Grafana
  dashboard's NATS row.
- **Volumes:** `infino-otel` → `/data` (local Infino database); `nats-data`
  → `/data` in the NATS container (JetStream store). Both survive restarts
  and image rebuilds.
- **`schema-check`** — one-shot container from the `infino-otel:dev` image
  (`infino-otel-schema migrate`); migrates existing tables to the daemon's
  schema (lossless changes only) and exits. The daemon starts only if it
  exits 0.
- **Graceful shutdown:** `docker stop` sends SIGTERM; the daemon flushes
  pending batches and drains in-flight appends before exiting. A fatal
  backend error (dead transcode worker) exits non-zero so the container
  restarts and JetStream redelivers the un-acked messages.

## Development

Please review [DESIGN.md](docs/DESIGN.md) for the full architecture, work packages, and
schema generation details, and [AGENTS.md](AGENTS.md) for a guide to working
in this codebase.

```sh
# Create a venv and install the project + test deps (this also provides the
# `infino` SDK that tools/verify_infino.py needs):
python3 -m venv .venv
.venv/bin/pip install -e ".[dev]"

# Quick loop (NATS-gated integration tests auto-skip without a NATS server):
tools/run_tests.sh fast

# Whole suite, zero skips. If no nats-server is on PATH and NATS_SERVER_URL
# is unset, the script starts a throwaway NATS container and removes it
# when done:
tools/run_tests.sh full

# Regenerate schemas from the OTel proto definitions (after upgrading
# opentelemetry-proto):
.venv/bin/python tools/generate_schemas.py
```

**Which Python.** Any CPython ≥ 3.10 works (the image runs 3.14). The
system Python is the simplest choice — on Debian/Ubuntu install the
`python3-venv` package first, and if `python3` on your `PATH` is not the one
you want, name it explicitly (e.g. `/usr/bin/python3 -m venv .venv`). Two
pitfalls if you use **Homebrew on Linux**:

- Install Homebrew's `gcc` too (`brew install gcc`). Homebrew's Python uses
  Homebrew's own glibc loader, which looks for `libgcc_s.so.1` only under
  Homebrew's `gcc`; without it, `import infino` (a native extension) fails
  with `ImportError: libgcc_s.so.1: cannot open shared object file`.
  Pointing `LD_LIBRARY_PATH` at the system copy does not work — mixing system
  libraries with Homebrew's glibc crashes.
- A venv links to the interpreter it was created from, so a `brew upgrade`
  that removes that Python version breaks it (`run_tests.sh` reports the
  venv as broken). Recreate it: `python3 -m venv --clear .venv` and re-run
  the `pip install`.

The exit code of `run_tests.sh` is pytest's, so it chains: e.g.
`tools/run_tests.sh full && docker compose up -d --build`.

To run the NATS-gated tests without the script, start a throwaway server
and point the suite at it (the tests purge that server's `otel-stream`,
so never point it at a server you're using, e.g. your live compose stack):

```sh
docker run -d --name infino-otel-nats-test -p 4223:4222 nats:2-alpine -js
NATS_SERVER_URL=nats://127.0.0.1:4223 .venv/bin/python -m pytest tests/ -q
docker rm -f infino-otel-nats-test
```

