# AGENTS.md — guide for LLM agents working in this repo

## Project in one paragraph

`infino-otel` bridges OpenTelemetry telemetry (logs, metrics, traces) into
[Infino](https://infino.ai). A custom OTel Collector (NATS exporter compiled
in) publishes OTLP/Protobuf to NATS JetStream subjects `otel_logs` /
`otel_metrics` / `otel_spans` on a WorkQueue-retained stream; the
`infino-otel` daemon (one Python process) pulls each subject with a durable
pull consumer, decodes + transforms payloads in **forked transcode worker
processes**, batches rows, appends to per-signal Infino tables through a
**serial xmit chain** (one batch appending + one queued), and acks each
message only after its rows are durably appended (at-least-once, in-order per
signal).

Source: [`infino-ai/solutions` → `opentelemetry-infino-bridge/`](https://github.com/infino-ai/solutions/opentelemetry-infino-bridge) — this directory is a subdirectory of that repo; the git root is one level up (`solutions/`).

## Build & test

- Venv: `.venv` (project venv; the host may run a newer CPython than the
  image — the image is `python:3.14-slim`). Install: `pip install -e ".[dev]"`.
  Prefer the system Python; with Homebrew on Linux, `brew install gcc` is
  required (`import infino` fails on `libgcc_s.so.1` otherwise) and a brew
  upgrade can leave the venv's interpreter link dangling — recreate with
  `python3 -m venv --clear .venv`. See README, "Which Python".
- Tests: `tools/run_tests.sh fast` (NATS-gated tests auto-skip) or
  `tools/run_tests.sh full` (zero skips; the script starts and removes a
  throwaway NATS when `nats-server` is not on PATH and `NATS_SERVER_URL` is
  unset). Exit code is pytest's, so it chains (`run_tests.sh full && ...`).
  pytest `asyncio_mode=auto` is set in `pyproject.toml`.
- **NATS-gated tests** (`test_consumer.py`, the NATS test in
  `test_consumer_xmit.py`) auto-skip unless `nats-server` is
  on PATH or `NATS_SERVER_URL` is set. Manual pattern (without the script) —
  a throwaway server on 4223: `docker run -d --name infino-otel-nats-test
  -p 4223:4222 nats:2-alpine -js`, then `NATS_SERVER_URL=nats://127.0.0.1:4223
  .venv/bin/python -m pytest tests/ -q`, then `docker rm -f
  infino-otel-nats-test`. The tests
  purge that server's `otel-stream` — never point at the live stack's NATS.
- `tests/smoke_main.py` is a **manual** end-to-end script, not a pytest test
  (the filename does not match `test_*.py`, so pytest never collects or skips
  it). Run it against the throwaway server:
  `NATS_SERVER_URL=nats://127.0.0.1:4223 .venv/bin/python tests/smoke_main.py`.
- Forking in pytest emits a `DeprecationWarning: multi-threaded fork`
  (harmless: production forks before any thread exists, see invariant 7).
  It is suppressed in `tests/test_backend_fork.py` via a module-scoped
  `pytestmark` filter matched to that exact message — keep it surgical;
  do not widen it to blanket `DeprecationWarning` suppression.
- Full stack: `docker compose up -d --build`; generate load with
  `tools/gen_otel_stream.sh -s SIGNAL -c COUNT -r RATE` (run with `-h`
  for all options); monitor with `python3 tools/infino-otel-stat` on the
  host (or `infino-otel-stat` inside the image, where it reads the daemon's
  `localhost:8080` directly — no port mapping needed).
- **Do not start load tests or rebuild/restart the compose stack unless the
  user asks** — they frequently run their own against the live stack.

## Key invariants (do not break)

1. **Ack only after durability.** A NATS message is acked only after its rows
   are durably appended to Infino (at-least-once). Never ack before the
   commit; never drop a message that failed to append (leave it un-acked so
   JetStream redelivers it).
2. **Poison vs. infrastructure failures** (see `backend.py`):
   `TranscodeError` (undecodable payload) → ack + skip + count in
   `decode_errors` (it would loop forever otherwise). `TranscodeTimeout`,
   `WorkerDiedError`, `AppendError` → do **not** ack; `WorkerDiedError`
   makes the backend fatal → daemon exits non-zero → container restart →
   redelivery.
3. **One writer per Infino table.** Infino allows a single writer per table;
   appends are serialized per table by construction (single-thread append
   executor / serial xmit chain). Do not introduce concurrent appends to the
   same table.
4. **Serial xmit chain, 1-deep WIP.** Flushed batches flow through at most
   one in-flight + one queued batch, gated by a feed gate (before each
   batcher `add`) *and* a top-of-loop gate (before fetch). Per-signal
   client WIP ≤ 1 fetch chunk (≤ `FETCH_MAX_BYTES`) + 2 × `BATCH_MAX_BYTES`
   + the batcher's in-progress buffer. A new fetch chunk can fire many
   batcher flushes, so gating fetches alone does **not** bound the chain —
   the feed gate is load-bearing.
5. **Durable config: `max_ack_pending = FETCH_BATCH_SIZE + ACK_CHUNK_ROWS`
   (501024 at defaults) and `ack_wait = ACK_WAIT_S` (600 s).** `ACK_WAIT_S` is
   a code constant in `consumer.py`, not an env var. Changing
   `FETCH_BATCH_SIZE`, `ACK_CHUNK_ROWS`, or `ACK_WAIT_S` changes the desired
   durable config; the consumer detects the mismatch and **recreates the
   durable**, which redelivers the un-acked in-flight window once. That is
   by design, but don't change these casually. `ack_wait` must stay well
   above the worst-case fetch→ack time — too short and messages redeliver
   while still mid-pipeline, appending duplicate rows. Never "fix" a
   duplicate-row report by loosening the ack contract.
6. **WorkQueue retention.** The daemon requires `otel-stream` to use
   WorkQueue retention (it migrates a stale Limits stream by delete +
   recreate, dropping only in-flight un-acked messages). Don't switch the
   stream back to Limits: acked messages would accumulate forever and any
   durable recreation would re-ingest the whole backlog as duplicates.
7. **Fork backend must be built before the event loop** (in `main()`, before
   `asyncio.run`) — forking a threaded CPython process is unsafe; the NATS
   client, metrics HTTP server, and append executors all start threads once
   the loop runs.
8. **protobuf upb is mandatory** on the decode path (~10x slower without
   it). The Dockerfile asserts it at build time; keep that assert.
9. **Infino 503s are transient** (message contains `server returned 503`) →
   retry with backoff. **413s are permanent** for that batch → split it.
   412/ConflictError is not expected with one writer per table.
10. **The append watchdog is not a license to ack.** An append slower than
    `INFINO_TIMEOUT` (30 s, enforced in `consumer._append_with_watchdog`) is
    a *failure*: warn (one line, no traceback) and leave the messages
    un-acked. Enforce the timeout only at the consumer's single append choke
    point; the sink is sync and has no timeout of its own (nor does the
    Infino SDK).
11. **Never queue behind an abandoned append.** The timed-out append's thread
    keeps running (it cannot be cancelled). Its xmit task holds the chain's
    in-flight slot until that thread returns, so the signal pauses and
    JetStream holds the backlog; past `INFINO_WEDGE_TIMEOUT` (300 s) the
    consumer goes fatal and the daemon exits non-zero (hard exit if the
    thread is still blocked). `InProcessBackend.append` raises
    `AppendBusyError` rather than submit behind a running job. The
    executor's work queue is unbounded and pins each parked table — letting
    the chain advance on timeout leaked 66 GB in ~24 h (2026-11-17).

12. **Tables are never dropped; schema changes migrate losslessly or not at
    all.** A changed `schemas/*.py` reaches existing tables only through
    `schema_migrate.py`'s allow-list (int64 → timestamp(ns, UTC), add a
    nullable column, relax to nullable), run by the one-shot `schema-check`
    compose service and again in `main()` before the fork backend. Infino
    itself accepts lossy type changes and silently nulls or truncates data,
    so never widen the allow-list with a change that can lose a value, and
    never make the daemon drop, rename or recreate a table. Any unsafe
    difference → change nothing, exit 3.
13. **OTLP timestamps are `timestamp('ns', tz='UTC')`.** Every OTLP time is
    a `fixed64` `*_unix_nano`; the generator types columns from that suffix
    and fails on any time-like proto field outside the convention. Read them
    in Python via `cast(pa.int64())` (`.as_py()` refuses sub-µs values).

14. **No tight retry loops against Infino.** Infino is read-after-write
    asynchronous by design and is a shared cloud service: every retry path
    must back off exponentially, with jitter, and be bounded. A failed
    append holds the signal (`INFINO_FAILURE_BACKOFF`: 1 s doubling to
    60 s, reset on success); schema migration retries conflicts/503s on
    2 s → 60 s and then exits. Never add a retry that loops at a fixed
    short interval or forever.

## Verification (ground truth)

- **Lossless = exact Infino table-count deltas**, not stream sequence
  numbers. Stream seqs are lifetime counters; daemon restarts reset
  client-side counters. Query counts against a live stack inside the
  container: `docker compose exec -T infino-otel python3
  /app/tools/verify_infino.py --url /data/infino` (a second read-only
  process is safe).
- `tools/gen_otel_stream.sh`: `-c COUNT` is **per worker × 10 workers**
  (`-s logs -c 1000000 -r 0` = 10M records); `traces` sends 2 spans per
  count; un-paced trace generation is lossy inside telemetrygen (pace with `-r`).
- `infino-otel-stat`'s TIME column runs on container clock (can be hours
  behind host wall clock); the rates are still valid real-time deltas.

## Repo conventions

- **This directory is part of the `infino-ai/solutions` git repo** (git root
  is `solutions/`, one level up) — stage paths relative to that root and make
  careful, single-purpose edits.
- **Full test before any check-in.** Do not `git add` / `git commit` any
  change (code, config, docs) until `tools/run_tests.sh full` passes with
  **zero skips**. `full` also validates `nats/nats-server.conf` (parse-check,
  then a throwaway NATS started from the real config) and runs the NATS-gated
  integration tests that `fast` skips — that coverage is how config and
  consumer regressions are caught before they reach the live stack.
- **`.env` is private** (credentials). Never read, print, or commit it;
  `env-example` is the safe template. *Daemon* config is read in exactly one
  place:
  `src/infino_otel/config.py` — add new env vars there, with a default, and
  mirror them in `docker-compose.yml` / `env-example` / `Dockerfile` if they
  are operator-facing. (The standalone scripts in `tools/` read their own env
  vars; they are not part of the daemon package.)
- **Image pins are major-version only, deliberately** (`nats:2-alpine`,
  `python:3.14-slim`). Do not add minor/patch pins to the Dockerfiles; they
  fall behind.
- **Keep containers simple & repeatable**: official base images, no
  entrypoint scripts that render configs or supervise siblings, healthchecks
  that check one thing per container. (The pre-split single-image design is
  what this rule exists to prevent.)
- **Docs last, after validation**: update `README.md` / `docs/DESIGN.md` only
  once the code they describe is tested and locked in. Keep them in sync
  with `config.py` for every env var.
- New tunables get an env var with a sensible default (not a code constant).
  The one exception is `ACK_WAIT_S`: it is durable-config-coupled (invariant
  5) and deliberately not operator-tunable.
- Prefer tests between each step over big-bang validation; the
  fake-sink / fake-table patterns in `tests/` exist for exactly this.

## Layout cheat sheet

```
src/infino_otel/
  config.py       env config (single source of truth for all env vars)
  main.py         entrypoint: Infino + backend built BEFORE asyncio.run
  consumer.py     per-signal pull consumer; xmit chain; ack pacing (the heart)
  backend.py      Backend seam: InProcessBackend / ForkBackend (transcode)
  batcher.py      rows/bytes/idle batcher
  sink.py         InfinoSink: table mgmt, batched append, retry/413-split
  schema_migrate.py  existing tables → generated schemas (lossless only);
                  `infino-otel-schema check|migrate` CLI
  decode.py       OTLP proto → records        otlp.py: shared helpers
  transform/      records → flat rows (per signal)
  schemas/        generated pyarrow schemas (tools/generate_schemas.py)
  metrics.py      prometheus metrics
nats/nats-server.conf      static NATS config (max_payload 32MB, /data/jetstream)
healthcheck.py             container healthcheck for the daemon (hits /metrics)
otel/                          collector image (ocb)
tools/                         operator tools: infino-otel-stat (in the image),
                               gen_otel_stream.sh, verify_infino.py (in the
                               image), e2e_check.py (in the image);
                               dev/e2e: run_tests.sh, run_loss_test.sh,
                               drop_otel_test_db.py, generate_schemas.py,
                               inspect_stream.py
tests/                         pytest suite; NATS-gated tests auto-skip,
                               smoke_main.py is a manual script
```

Module docstrings in `consumer.py`, `backend.py`, and `main.py` document the
non-obvious contracts (pull consumption, ack pacing, xmit chain, fork
safety) — read them before touching those files, and keep them updated.
