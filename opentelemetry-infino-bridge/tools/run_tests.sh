#!/bin/sh
#
# Run the infino-otel test suite.
#
#   fast    quick loop; NATS-gated integration tests auto-skip
#   full    whole suite, zero skips; the NATS config is syntax-checked and a
#           throwaway NATS server (running our real config) is started and
#           removed automatically when none is already available
#
# The exit code is pytest's, so `tools/run_tests.sh full && ...` chains.
#
# Requires the project venv (see README, Development):
#   python3 -m venv .venv && .venv/bin/pip install -e ".[dev]"
#
set -eu

NATS_CONTAINER=infino-otel-nats-test
NATS_PORT=4223

ROOT=$(cd "$(dirname "$0")/.." && pwd)
PY="$ROOT/.venv/bin/python"

usage() {
    cat <<'EOF'
Usage: run_tests.sh fast|full

Run the infino-otel test suite.

  fast    Quick loop: pytest only. The NATS-gated integration tests
          (test_consumer.py, the NATS test in test_consumer_xmit.py)
          auto-skip unless nats-server is on PATH or NATS_SERVER_URL
          is set.
  full    Whole suite, zero skips. The NATS config (nats/nats-server.conf)
          is first validated with `nats-server -t -c` and a failure aborts
          the run. NATS is then provided, in preference order:
            1. nats-server on PATH   (the test fixture manages it)
            2. NATS_SERVER_URL set   (you provide a disposable server)
            3. docker available      (a throwaway nats:2-alpine running our
                                      real config is started on 127.0.0.1:4223
                                      and removed when the run finishes)

WARNING: the NATS-gated tests purge the otel-stream and drop its durable
consumers. Never point NATS_SERVER_URL at a server in use (e.g. your
live compose stack's NATS).

Exit code is pytest's (0 = all collected tests passed).
EOF
}

MODE=${1:-}
case $MODE in
    fast|full)
        ;;
    -h|--help)
        usage
        exit 0
        ;;
    "")
        usage
        exit 2
        ;;
    *)
        echo "run_tests.sh: unknown mode: $MODE" >&2
        usage >&2
        exit 2
        ;;
esac

if [ -L "$PY" ] && [ ! -e "$PY" ]; then
    # The venv exists but the interpreter it was created from is gone
    # (typically a Homebrew upgrade removed that Python version).
    # Follow the symlink chain by hand (portable: no GNU readlink -m).
    target=$PY
    while [ -L "$target" ]; do
        link=$(readlink "$target")
        case $link in
            /*) target=$link ;;
            *) target=$(dirname "$target")/$link ;;
        esac
    done
    echo "run_tests.sh: project venv at $ROOT/.venv is broken: its interpreter" >&2
    echo "  $target no longer exists." >&2
    echo "Recreate it (see README, Development, \"Which Python\"):" >&2
    echo "  cd $ROOT" >&2
    echo "  python3 -m venv --clear .venv" >&2
    echo '  .venv/bin/pip install -e ".[dev]"' >&2
    exit 1
fi
if [ ! -x "$PY" ]; then
    echo "run_tests.sh: project venv not found at $ROOT/.venv" >&2
    echo "Create it once (see README, Development):" >&2
    echo "  cd $ROOT" >&2
    echo "  python3 -m venv .venv" >&2
    echo '  .venv/bin/pip install -e ".[dev]"' >&2
    exit 1
fi

STARTED_NATS=0
cleanup() {
    if [ "$STARTED_NATS" = 1 ]; then
        echo "run_tests.sh: removing throwaway NATS container"
        docker rm -f "$NATS_CONTAINER" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

# Wait until $1:$2 accepts TCP connections, or $3 seconds pass.
wait_port() {
    "$PY" - "$1" "$2" "$3" <<'PYEOF'
import socket, sys, time
host, port, deadline = sys.argv[1], int(sys.argv[2]), time.time() + float(sys.argv[3])
while True:
    try:
        with socket.create_connection((host, port), timeout=0.25):
            sys.exit(0)
    except OSError:
        if time.time() > deadline:
            sys.exit(1)
        time.sleep(0.2)
PYEOF
}

# Validate nats/nats-server.conf with `nats-server -t -c` (parse-only; the
# server does not start and no store is touched). Uses the local nats-server
# binary if present, else the same nats:2-alpine image the compose service
# runs, so the field names are checked against a real NATS. This is the gate
# that catches a bad config (e.g. a misspelled JetStream field like
# `max_disk`) before it takes the whole stack down.
#   return 0 = valid, 1 = invalid, 2 = skipped (no tooling available)
check_nats_config() {
    local conf="$ROOT/nats/nats-server.conf"
    if command -v nats-server >/dev/null 2>&1; then
        nats-server -t -c "$conf"
        return $?
    fi
    if command -v docker >/dev/null 2>&1; then
        docker run --rm \
            -v "$conf:/etc/nats-server.conf:ro" \
            nats:2-alpine -t -c /etc/nats-server.conf
        return $?
    fi
    echo "run_tests.sh: nats config check skipped (no nats-server on PATH, no docker)"
    return 2
}

if [ "$MODE" = full ]; then
    # Gate the whole run on a valid NATS config: a bad field here has taken
    # down the live stack before, so fail before we provision anything.
    check_nats_config || {
        rc=$?
        if [ "$rc" = 1 ]; then
            echo "run_tests.sh: nats/nats-server.conf is invalid; fix it and re-run" >&2
            exit 1
        fi
        # rc = 2: no local tooling to validate with (e.g. NATS_SERVER_URL with
        # neither nats-server nor docker available) — note it and move on.
    }
    if command -v nats-server >/dev/null 2>&1; then
        echo "run_tests.sh: nats-server on PATH; the test fixture manages it"
    elif [ -n "${NATS_SERVER_URL:-}" ]; then
        echo "run_tests.sh: using NATS_SERVER_URL=$NATS_SERVER_URL"
        echo "run_tests.sh: note: the tests purge its otel-stream (must be disposable)"
        # Pre-flight probe: nats-py retries a dead server forever, so a
        # mis-pointed URL would hang the suite. Fail fast instead.
        HOSTPORT=${NATS_SERVER_URL#nats://}
        HOSTPORT=${HOSTPORT%%/*}
        case $HOSTPORT in
            *:*) NH=${HOSTPORT%%:*}; NP=${HOSTPORT##*:} ;;
            *)   NH=$HOSTPORT; NP=4222 ;;
        esac
        if ! wait_port "$NH" "$NP" 5; then
            echo "run_tests.sh: NATS_SERVER_URL points at $NH:$NP but it is not reachable" >&2
            exit 1
        fi
    else
        command -v docker >/dev/null 2>&1 || {
            echo "run_tests.sh: full mode needs nats-server on PATH, NATS_SERVER_URL, or docker" >&2
            exit 1
        }
        if wait_port 127.0.0.1 "$NATS_PORT" 0.5; then
            echo "run_tests.sh: 127.0.0.1:$NATS_PORT is already in use; stop it or set NATS_SERVER_URL" >&2
            exit 1
        fi
        echo "run_tests.sh: starting throwaway NATS (nats:2-alpine, our real config) on 127.0.0.1:$NATS_PORT"
        docker rm -f "$NATS_CONTAINER" >/dev/null 2>&1 || true  # stale from a crashed run
        # Exercise the actual nats/nats-server.conf (JetStream, max_payload,
        # max_file, store_dir), not a bare `-js` server, so the full suite
        # validates the config end to end, not just its syntax.
        docker run -d --name "$NATS_CONTAINER" -p "$NATS_PORT:4222" \
            -v "$ROOT/nats/nats-server.conf:/etc/nats-server.conf:ro" \
            nats:2-alpine -c /etc/nats-server.conf >/dev/null
        STARTED_NATS=1
        # The tests' module-level skipif reads NATS_SERVER_URL at import time,
        # so it must be exported before pytest starts.
        export NATS_SERVER_URL=nats://127.0.0.1:$NATS_PORT
        if ! wait_port 127.0.0.1 "$NATS_PORT" 30; then
            echo "run_tests.sh: NATS did not come up on 127.0.0.1:$NATS_PORT" >&2
            docker logs "$NATS_CONTAINER" >&2 || true
            exit 1
        fi
    fi
else
    echo "run_tests.sh: fast mode (NATS-gated tests auto-skip unless a server is available)"
fi

cd "$ROOT"
OUT=$(mktemp)
set +e
"$PY" -m pytest tests/ -q >"$OUT" 2>&1
RC=$?
set -e
cat "$OUT"
# Backstop: 'full' must run every collected test. A skip here means the
# NATS gate was not satisfied (e.g. a future change to the fixture's
# detection) — the run is still reported by its real exit code, but the
# warning makes a silent non-full run impossible to miss.
if [ "$MODE" = full ] && grep -q ' skipped' "$OUT"; then
    echo "run_tests.sh: WARNING: 'full' finished with skipped tests; NATS was not picked up" >&2
fi
rm -f "$OUT"
exit "$RC"
