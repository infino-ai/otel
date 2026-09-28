#!/usr/bin/env python3
"""verify_infino: row-count readback for the infino-otel Infino tables.

Connects to the Infino database the daemon writes to and prints the row count
of each table — the lossless-verification ground truth (exact count deltas
against the generated record counts). A second read-only process on a
local-path database is safe while the daemon is writing; on Infino Cloud it
is just an extra read.

The connection arguments mirror the daemon's env vars, so the same database
the daemon targets can be verified with no extra configuration:

    --url       Infino database URL           (default: $INFINO_URL, required)
    --database  database name, appended to --url if the URL has no path
                                (default: $INFINO_DATABASE)
    --key       Infino Cloud API key          (default: $INFINO_KEY)
    --tables    tables to count (default: otel_logs otel_metrics otel_traces)

Usage:
    python3 tools/verify_infino.py [--url URL] [--database DB] [--key KEY]
                                   [--tables TABLE [TABLE ...]]

    # in the compose container (local-path database at /data/infino):
    docker compose exec -T infino-otel python3 /app/tools/verify_infino.py \
        --url /data/infino

Exits 0 if every requested table exists, 1 if any is missing or the
connection fails.
"""

from __future__ import annotations

import argparse
import os
import re
import sys
from urllib.parse import urlparse

TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
DEFAULT_TABLES = ("otel_logs", "otel_metrics", "otel_traces")


def connect_uri(url: str, database: str | None) -> str:
    """Build the URI passed to infino.connect.

    Same rule as the daemon (config.Config.infino_connect_uri): if a database
    name is given and the URL has no path component, append it.
    """
    if database:
        parsed = urlparse(url)
        if not parsed.path or parsed.path == "/":
            return f"{url.rstrip('/')}/{database}"
    return url


def table_count(db, table: str) -> int:
    rows = db.query_sql(f"SELECT COUNT(*) AS c FROM {table}").to_pydict()
    return int(rows["c"][0])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="verify_infino",
        description="Row-count readback for the infino-otel Infino tables.",
    )
    parser.add_argument(
        "--url", default=os.environ.get("INFINO_URL"),
        help="Infino database URL (default: $INFINO_URL)",
    )
    parser.add_argument(
        "--database", default=os.environ.get("INFINO_DATABASE"),
        help="database name appended to --url if the URL has no path "
             "(default: $INFINO_DATABASE)",
    )
    parser.add_argument(
        "--key", default=os.environ.get("INFINO_KEY"),
        help="Infino Cloud API key (default: $INFINO_KEY)",
    )
    parser.add_argument(
        "--tables", nargs="+", default=list(DEFAULT_TABLES),
        metavar="TABLE",
        help=f"tables to count (default: {' '.join(DEFAULT_TABLES)})",
    )
    args = parser.parse_args(argv)

    if not args.url:
        parser.error("--url (or $INFINO_URL) is required")
    for t in args.tables:
        if not TABLE_RE.match(t):
            parser.error(f"invalid table name: {t!r}")

    # Deferred so --help works without the infino package installed.
    import infino

    try:
        db = infino.connect(connect_uri(args.url, args.database),
                            api_key=args.key or None)
        existing = set(db.list_tables())
    except Exception as e:
        print(f"ERROR: cannot connect to Infino: {e}", file=sys.stderr)
        return 1

    missing = [t for t in args.tables if t not in existing]
    for t in args.tables:
        if t in existing:
            print(f"{t:<16} {table_count(db, t)}")
        else:
            print(f"{t:<16} MISSING")
    if missing:
        print(f"\nmissing tables: {', '.join(missing)}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
