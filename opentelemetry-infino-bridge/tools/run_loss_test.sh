#!/bin/sh
#
# run_loss_test.sh — iterative end-to-end loss-reproduction harness.
#
# Runs a bounded number of iterations of:
#
#     snapshot(baseline) -> generate load -> wait for drain -> snapshot(post)
#     -> reconcile
#
# Each iteration's reconcile counts rows at every pipeline boundary
# (see tools/e2e_check.py) and reports a PASS/WARN/FAIL verdict. If any
# iteration FAILs (a real loss localized to one hop) or the drain times out,
# the harness dumps a debug snapshot plus recent daemon logs to a file and
# stops. Intended to catch the ~57k-metrics-loss race condition.
#
# It runs on the HOST. Counter reads shell into the infino-otel container
# (tools/e2e_check.py); the load generator (tools/gen_otel_stream.sh) runs
# here. The baseline/post snapshots are written *inside* the container
# (tools/e2e_check.py snapshot --out) so reconcile can read them with @file
# without any argv word-splitting.
#
# The stack must already be up (docker compose up -d) and pointed at the
# Infino target you want to test (see .env). This WILL write real rows to
# Infino — use a throwaway database.
#
# Usage: run_loss_test.sh [options]
#   -s SIGNAL         logs | metrics | traces      (default: metrics)
#   -c COUNT          records per worker           (default: 100000)
#   -w WORKERS        telemetrygen workers         (default: 10)
#   -r RATE           records/sec/worker, 0=unlimited (default: 0)
#   -b BATCH          OTLP batch size              (default: 1000)
#   -i ITERS          number of iterations         (default: 5)
#   -t DRAIN_TIMEOUT  max seconds to wait for drain (default: 300)
#   -d SETTLE         settle seconds after drain before the post snapshot (default: 3)
#   -g GAP            idle seconds between iterations (default: 10)
#   -h                show this help
#
# Exit: 0 if every iteration is PASS/WARN; 1 on a FAIL, a drain timeout, or a
# hard error. So it chains: run_loss_test.sh ... && echo "clean".
#
# Note on `--intended`: for logs it is exactly COUNT x WORKERS; for traces it
# is 2 x COUNT x WORKERS (telemetrygen emits 2 spans per count); for metrics
# it is COUNT x WORKERS but is only a generator *sanity* bound (telemetrygen
# metric points may not 1:1 the --metrics count), so a generator WARN there
# does not stop the loop — only a FAIL does.

set -eu

SIGNAL="metrics"
COUNT=100000
WORKERS=10
RATE=0
BATCH=1000
ITERS=5
DRAIN=300
SETTLE=3
GAP=10

usage() { sed -n '2,40p' "$0" | sed 's/^# \{0,1\}//'; }

while getopts ":s:c:w:r:b:i:t:d:g:h" opt; do
    case "$opt" in
        s) SIGNAL="$OPTARG" ;;
        c) COUNT="$OPTARG" ;;
        w) WORKERS="$OPTARG" ;;
        r) RATE="$OPTARG" ;;
        b) BATCH="$OPTARG" ;;
        i) ITERS="$OPTARG" ;;
        t) DRAIN="$OPTARG" ;;
        d) SETTLE="$OPTARG" ;;
        g) GAP="$OPTARG" ;;
        h) usage; exit 0 ;;
        :) echo "ERROR: -$OPTARG requires an argument" >&2; exit 1 ;;
        *) echo "ERROR: unknown option -$OPTARG" >&2; usage >&2; exit 1 ;;
    esac
done

case "$SIGNAL" in
    logs|metrics|traces) ;;
    *) echo "ERROR: -s must be logs|metrics|traces (all is not supported here)" >&2; exit 1 ;;
esac

# Total intended rows for the isolation chain's generator sanity bound.
case "$SIGNAL" in
    traces) INTENDED=$((COUNT * WORKERS * 2)) ;;
    *)      INTENDED=$((COUNT * WORKERS)) ;;
esac

BASE="/tmp/e2e_base_${SIGNAL}.json"
POST="/tmp/e2e_post_${SIGNAL}.json"
LOG="/tmp/e2e_loss_${SIGNAL}.log"

# Run a subcommand of e2e_check.py inside the daemon container.
E2E() { docker compose exec -T infino-otel python3 /app/tools/e2e_check.py "$@"; }

echo "loss test: signal=$SIGNAL count=$COUNT workers=$WORKERS rate=$RATE batch=$BATCH"
echo "           iters=$ITERS drain=${DRAIN}s intended/iter=$INTENDED log=$LOG"

rc=0
iter=1
while [ "$iter" -le "$ITERS" ]; do
    echo ""
    echo "=== iteration $iter/$ITERS (send $INTENDED $SIGNAL) ==="

    E2E snapshot --json --out "$BASE" >/dev/null
    # telemetrygen logs verbosely to stderr; discard it and keep the script's
    # stdout ("Generating..."/"Done:"). A hard gen failure still aborts via set -e.
    tools/gen_otel_stream.sh -s "$SIGNAL" -c "$COUNT" -r "$RATE" -b "$BATCH" -w "$WORKERS" 2>/dev/null

    # --baseline anchors the drain on this iteration's load: wait-drain only
    # fires once otelcol sent has risen above the baseline (new load published)
    # AND stabilized (collector flushed), preventing a premature all-zero drain.
    if ! E2E wait-drain --timeout "$DRAIN" --signals "$SIGNAL" --baseline "@$BASE"; then
        echo "!! iteration $iter: DRAIN TIMEOUT; dumping"
        { E2E dump --signals "$SIGNAL"; docker compose logs --since 15m infino-otel; } \
            | tail -300 >>"$LOG"
        rc=1
        break
    fi

    sleep "$SETTLE"
    E2E snapshot --json --out "$POST" >/dev/null

    if E2E reconcile --baseline "@$BASE" --post "@$POST" \
            --signals "$SIGNAL" --intended "${SIGNAL}=${INTENDED}"; then
        echo "iteration $iter: OK (PASS/WARN)"
    else
        echo "!! iteration $iter: RECONCILE FAIL; dumping"
        { E2E dump --signals "$SIGNAL"; docker compose logs --since 15m infino-otel; } \
            | tail -300 >>"$LOG"
        rc=1
        break
    fi

    iter=$((iter + 1))
    [ "$iter" -le "$ITERS" ] && sleep "$GAP"
done

echo ""
if [ "$rc" -eq 0 ]; then
    echo "ALL $ITERS ITERATIONS OK for signal=$SIGNAL (no loss localized)"
else
    echo "STOPPED: a FAIL/timeout was found; debug captured in $LOG"
fi
exit "$rc"
