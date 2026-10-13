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
# Run with no arguments (or -h) for full usage.
#
set -eu

usage() {
    cat <<'EOF'
Usage: gen_otel_stream.sh -s SIGNAL [options]

Generate synthetic OTel telemetry via telemetrygen for load testing.

Options:
  -s SIGNAL    Signal to generate: logs | metrics | traces | all
               (all = logs+metrics+traces concurrently)
  -c COUNT     Number of records per worker (default: 100)
  -r RATE      Records per second per worker (default: 10.0; 0 = unlimited)
  -e ENDPOINT  OTLP/gRPC endpoint (default: 127.0.0.1:4317)
  -b BATCH     Batch size sent to telemetrygen (default: min(100, COUNT))
  -w WORKERS   Number of telemetrygen workers (default: 10)
  -h           Show this help

Notes:
  COUNT is per-worker; total records = COUNT x WORKERS.
  Traces: telemetrygen sends 2 spans per --traces count (one parent + child).
  Un-paced trace generation (rate 0, large counts) is lossy inside
  telemetrygen's batch processor. Pace traces, e.g. -r 200.

Examples:
  # 100 logs per worker x 10 workers at 10/s:
  gen_otel_stream.sh -s logs

  # 1000 metrics per worker at 5/s:
  gen_otel_stream.sh -s metrics -c 1000 -r 5.0

  # 25 traces per worker (50 spans each) at 5/s:
  gen_otel_stream.sh -s traces -c 25 -r 5.0

  # 1M logs total (100k per worker), no rate limit:
  gen_otel_stream.sh -s logs -c 100000 -r 0

  # All three signals concurrently, 1000 each, no rate limit:
  gen_otel_stream.sh -s all -c 1000 -r 0

  # Custom endpoint and 20 workers:
  gen_otel_stream.sh -s logs -e 10.0.0.5:4317 -w 20
EOF
}

SIGNAL=""
COUNT=100
RATE=10.0
ENDPOINT="127.0.0.1:4317"
BATCH=0
WORKERS=10

while getopts ":s:c:r:e:b:w:h" opt; do
    case "$opt" in
        s) SIGNAL="$OPTARG" ;;
        c) COUNT="$OPTARG" ;;
        r) RATE="$OPTARG" ;;
        e) ENDPOINT="$OPTARG" ;;
        b) BATCH="$OPTARG" ;;
        w) WORKERS="$OPTARG" ;;
        h) usage; exit 0 ;;
        :) echo "ERROR: -$OPTARG requires an argument" >&2; exit 1 ;;
        *) echo "ERROR: unknown option -$OPTARG" >&2; usage >&2; exit 1 ;;
    esac
done

if [ -z "$SIGNAL" ]; then
    echo "ERROR: -s SIGNAL is required (logs|metrics|traces|all)" >&2
    echo "" >&2
    usage >&2
    exit 1
fi

# Clamp batch to count if not explicitly set.
if [ "$BATCH" -eq 0 ] || [ "$BATCH" -gt "$COUNT" ]; then
    BATCH=$COUNT
fi

# Validate signal.
case "$SIGNAL" in
    logs|metrics|traces|all) ;;
    *)
        echo "ERROR: unknown signal '$SIGNAL' (expected logs|metrics|traces|all)" >&2
        exit 1
        ;;
esac

# Validate numeric params.
case "$COUNT" in
    ''|*[!0-9]*) echo "ERROR: -c must be a positive integer, got '$COUNT'" >&2; exit 1 ;;
esac
case "$WORKERS" in
    ''|*[!0-9]*) echo "ERROR: -w must be a positive integer, got '$WORKERS'" >&2; exit 1 ;;
esac
case "$BATCH" in
    ''|*[!0-9]*) echo "ERROR: -b must be a positive integer, got '$BATCH'" >&2; exit 1 ;;
esac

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
