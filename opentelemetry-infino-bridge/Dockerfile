#
# infino-otel: bridge OTel (logs/metrics/traces) into Infino via NATS JetStream.
#
# Base image: python:3.14-slim — a plain CPython runtime. This image runs
# only the daemon; NATS itself is a separate compose service (nats:2-alpine).
#
# protobuf: decode-path throughput depends on upb (the C++ protobuf
# implementation) being selected at install time. On a musl base (this
# image's predecessor was nats:2-alpine) pip silently fell back to the
# pure-Python implementation, which is ~10x slower on the OTLP wire decode.
# The assert below makes that failure mode a build failure.
#
FROM python:3.14-slim

# Override the OCI metadata inherited from the base image so `docker inspect`
# reflects this project, not the upstream.
LABEL org.opencontainers.image.title="infino-otel" \
      org.opencontainers.image.description="Bridge OTel logs, metrics, and traces into Infino via NATS JetStream" \
      org.opencontainers.image.url="https://github.com/infino-ai/otel/tree/main/opentelemetry-infino-bridge" \
      org.opencontainers.image.documentation="https://github.com/infino-ai/otel/tree/main/opentelemetry-infino-bridge" \
      org.opencontainers.image.source="https://github.com/infino-ai/otel/tree/main/opentelemetry-infino-bridge" \
      org.opencontainers.image.vendor="Infino" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="0.1.0"

# Install the daemon (src layout). Only pyproject.toml + src/ are needed for
# the pip install; the generated schemas are already committed under
# src/infino_otel/schemas/, and the operator tools in tools/ are copied in a
# later step.
COPY pyproject.toml /app/
COPY src /app/src
RUN python3 -m pip install --no-cache-dir /app
# Fail the build if protobuf fell back to the pure-Python implementation
# (no upb wheel available for this platform): the OTLP decode path would be
# an order of magnitude slower.
RUN python3 -c "from google.protobuf.internal import api_implementation as a; assert a.Type() != 'python', 'protobuf fell back to the pure-Python implementation; the upb C extension is required for decode throughput'"

# Container healthcheck (daemon /metrics only; NATS health belongs to its
# own compose service).
COPY healthcheck.py /healthcheck.py

# Operator tools (single scripts; verify_infino.py needs only the `infino`
# package the daemon already pulls in, e2e_check.py is stdlib-only). COPY
# preserves the exec bit, so `infino-otel-stat` is directly runnable
# in-container (e.g. for benchmarking
# without a host port mapping); verify_infino.py gives in-container row-count
# readback against the local-path database; e2e_check.py supplies the boundary
# counters that tools/run_loss_test.sh drives from the host.
COPY tools/infino-otel-stat /usr/local/bin/infino-otel-stat
COPY tools/verify_infino.py /app/tools/verify_infino.py
COPY tools/e2e_check.py /app/tools/e2e_check.py

# Runtime defaults. NATS_URL is set by docker-compose (nats://nats, the
# compose service name); standalone runs fall back to nats://localhost.
ENV PROMETHEUS_PORT=8080
ENV FETCH_BATCH_SIZE=1024
ENV FETCH_MAX_BYTES=32MiB
ENV FETCH_TIMEOUT_S=1.0
ENV BATCH_MAX_ROWS=300000
ENV BATCH_MAX_BYTES=128MiB
ENV BATCH_IDLE_TIMEOUT_S=1.0
ENV ACK_CHUNK_ROWS=500000
ENV SINK_MAX_BATCH_BYTES=64MiB
ENV SINK_MAX_BATCH_ROWS=300000
ENV POLL_INTERVAL_S=0.1
ENV BACKLOG_REFRESH_S=1.0
ENV MAX_DECODE_BYTES=32MiB
ENV TRANSCODE_WORKERS=4
ENV LOGS_TABLE=otel_logs
ENV METRICS_TABLE=otel_metrics
ENV TRACES_TABLE=otel_traces

# Infino connection (INFINO_URL, INFINO_KEY, INFINO_DATABASE) is deliberately
# NOT declared here: config parsing treats an empty value as unset, so the
# daemon fails fast at startup with a clear "INFINO_URL is required" error
# instead of a confusing later failure. Pass them via `docker run -e` /
# compose; never bake secrets into the image. INFINO_TIMEOUT and
# INFINO_WEDGE_TIMEOUT are omitted for a different reason: they are optional
# and config.py already defaults them (30 s / 300 s), so declaring them here
# would be a second copy to keep in sync.

# Infino durable storage (local-path backend: INFINO_URL=/data/infino).
VOLUME ["/data"]

# Healthy when the daemon serves /metrics. The daemon only reports healthy
# after connecting to NATS and ensuring the stream exists (see main.run), so
# dependents that also require the stream can gate on this healthcheck.
HEALTHCHECK --interval=10s --timeout=5s --start-period=30s --retries=3 \
  CMD ["python3", "/healthcheck.py"]

EXPOSE 8080

WORKDIR /app
# The daemon is the container's only process and runs as PID 1, so it
# receives SIGTERM directly (docker stop -> graceful shutdown).
ENTRYPOINT ["python3", "-m", "infino_otel.main"]
