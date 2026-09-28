#!/bin/sh
#
# Generate synthetic OTel telemetry with telemetrygen, targeting the OTel
# Collector's OTLP/gRPC port (default 127.0.0.1:4317).
#
# Exercises any of the three pipelines (logs / metrics / traces) end to end:
#     telemetrygen -> OTLP -> collector -> NATS JetStream -> daemon -> Infino
#
# Requires telemetrygen on PATH (or set GOBIN to its install dir):
#     go install github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen@latest
#
# Usage:
#     tools/gen_otel_stream.sh SIGNAL [COUNT] [RATE_PER_SEC] [ENDPOINT]
#
#   SIGNAL   logs | metrics | traces | all
#            (all = logs+metrics+traces generated concurrently, COUNT each)
#   COUNT    number of records per worker (default 100)
#   RATE     records per second (default 10.0) (set to 0 for no rate limit)
#   ENDPOINT OTLP/gRPC endpoint (default 127.0.0.1:4317)
#
# Examples:
#     tools/gen_otel_stream.sh logs 100 10.0
#     tools/gen_otel_stream.sh metrics 50 5.0
#     tools/gen_otel_stream.sh traces 25 5.0 127.0.0.1:4317
#     tools/gen_otel_stream.sh all 1000 0
#
# WARNING (traces): telemetrygen sends 2 spans per --traces count (one parent
# plus at least one child, enforced in its worker). At RATE 0 with large
# per-worker counts, telemetrygen's OTel-Go-SDK batch processor silently DROPS
# export batches (verified: 10 workers x 100k traces delivered only ~7%).
# For lossless trace loads, pace the generation, e.g.
#     tools/gen_otel_stream.sh traces 1000 200
# (200/s per worker verified lossless end to end).
#
set -eu

SIGNAL="${1:-logs}"
COUNT="${2:-100}"
RATE="${3:-10.0}"
ENDPOINT="${4:-127.0.0.1:4317}"
BATCH=100
[ $BATCH -gt $COUNT ] && BATCH=$COUNT
WORKERS=10

# Locate telemetrygen.
if command -v telemetrygen >/dev/null 2>&1; then
    TG=telemetrygen
elif [ -n "${GOBIN:-}" ] && [ -x "$GOBIN/telemetrygen" ]; then
    TG="$GOBIN/telemetrygen"
else
    echo "ERROR: telemetrygen not found on PATH or in \$GOBIN." >&2
    echo "Install it with:" >&2
    echo "  go install github.com/open-telemetry/opentelemetry-collector-contrib/cmd/telemetrygen@latest" >&2
    exit 1
fi

# telemetrygen uses a different count flag per signal: --logs / --metrics / --traces.
case "$SIGNAL" in
    logs)    COUNT_FLAG=--logs ;;
    metrics) COUNT_FLAG=--metrics ;;
    traces)  COUNT_FLAG=--traces ;;
    all)
        # Three concurrent telemetrygen runs (one per signal), so all three
        # pipelines (logs/metrics/traces) are exercised in parallel.
        echo "Generating $COUNT each of logs/metrics/traces with $WORKERS workers per signal at $RATE/s -> $ENDPOINT"
        "$TG" logs \
            --otlp-insecure --otlp-endpoint "$ENDPOINT" \
            --logs "$COUNT" --rate "$RATE" --batch-size "$BATCH" --workers "$WORKERS" \
            --telemetry-attributes 'service.name="e2e-telemetrygen"' &
        P_LOGS=$!
        "$TG" metrics \
            --otlp-insecure --otlp-endpoint "$ENDPOINT" \
            --metrics "$COUNT" --rate "$RATE" --batch-size "$BATCH" --workers "$WORKERS" \
            --telemetry-attributes 'service.name="e2e-telemetrygen"' &
        P_METRICS=$!
        "$TG" traces \
            --otlp-insecure --otlp-endpoint "$ENDPOINT" \
            --traces "$COUNT" --rate "$RATE" --batch-size "$BATCH" --workers "$WORKERS" \
            --telemetry-attributes 'service.name="e2e-telemetrygen"' &
        P_TRACES=$!
        RC=0
        wait "$P_LOGS" || RC=1
        wait "$P_METRICS" || RC=1
        wait "$P_TRACES" || RC=1
        [ "$RC" -eq 0 ] || exit "$RC"
        echo "Done: sent $COUNT each of logs/metrics/traces."
        exit 0
        ;;
    *)
        echo "ERROR: unknown signal '$SIGNAL' (expected logs|metrics|traces|all)" >&2
        exit 1
        ;;
esac

echo "Generating $COUNT $SIGNAL with $WORKERS workers at $RATE/s -> $ENDPOINT"
"$TG" "$SIGNAL" \
    --otlp-insecure \
    --otlp-endpoint "$ENDPOINT" \
    "$COUNT_FLAG" "$COUNT" \
    --rate "$RATE" \
    --batch-size "$BATCH" \
    --workers "$WORKERS" \
    --telemetry-attributes 'service.name="e2e-telemetrygen"'

echo "Done: sent $COUNT $SIGNAL."
