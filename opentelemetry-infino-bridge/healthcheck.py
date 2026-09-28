#!/usr/bin/env python3
"""Container healthcheck (referenced by the Dockerfile HEALTHCHECK).

Healthy when the daemon's Prometheus /metrics endpoint answers. NATS health
is not this container's concern — NATS is a separate compose service with
its own healthcheck.

Exits 0 when healthy, non-zero (with a reason on stderr) otherwise.
"""
import os
import sys
import urllib.request


def main() -> int:
    prom_port = os.environ.get("PROMETHEUS_PORT", "8080")
    try:
        # 5 s matches the Dockerfile HEALTHCHECK --timeout; under a
        # GIL-heavy load the handler thread can need a moment to get the
        # lock, and a short timeout here would both drop the connection
        # early and risk a spurious unhealthy mark.
        urllib.request.urlopen(
            f"http://127.0.0.1:{prom_port}/metrics", timeout=5
        )
    except Exception as e:
        return _fail(f"daemon /metrics failed: {e}")

    return 0


def _fail(reason: str) -> int:
    print(f"unhealthy: {reason}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
