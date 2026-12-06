"""Reconcile existing Infino tables with the bridge's generated schemas.

A table keeps the schema it was created with, so when a new bridge version
changes ``schemas/*.py`` (e.g. the OTLP time columns moving from ``int64`` to
``timestamp('ns', tz='UTC')``) an existing table no longer matches what the
daemon writes and every append would be refused. This module compares each
existing table's schema document (``Connection.schema``) column by column
against the expected schema and classifies every difference:

* **safe** — lossless, applied in place by a single schema patch:
    - ``i64`` → ``timestamp_ns`` (UTC): same 64-bit values, reinterpreted as
      ns since the epoch (the OTLP ``*_unix_nano`` columns)
    - a column missing from the table → added as nullable (existing rows
      read as null), with its full-text index
    - a non-nullable table column the bridge may write nulls to → relaxed
      to nullable
* **unsafe** — anything else (a narrowing or re-typing, a changed index, an
  extra non-nullable table column the bridge cannot fill, or a table missing
  most of the expected columns: not a bridge table, e.g. a mistyped
  ``*_TABLE`` name, so nothing is grafted onto it). Infino itself
  accepts lossy type changes and silently nulls or truncates the data, so
  the allow-list above is the only guard. Nothing is changed in *any*
  table when *any* table has an unsafe difference: the operator decides.

Never drops, retires, renames, or re-types outside the allow-list.

Tolerated without change: table columns the bridge does not write (if
nullable), column order, and a table column that is nullable where the
bridge's schema says non-nullable (an in-place type conversion makes the
column nullable, and it cannot be made non-nullable again while the table
holds rows; the bridge never writes nulls to it, so this is harmless).

The expected schema document is obtained from Infino itself (by creating the
table in a throwaway ``memory://`` connection), so type names and index
settings are exactly what the engine would store, with no hand-kept mapping.

Run by the daemon at startup (``main``, before the event loop) and as a
one-shot compose service ahead of it (``infino-otel-schema migrate``), so an
unsafe difference fails ``docker compose up`` visibly instead of hiding in a
restart loop. ``infino-otel-schema check`` is the read-only report.
"""

from __future__ import annotations

import argparse
import logging
import random
import sys
import time
import uuid
from dataclasses import dataclass, field

import infino
import pyarrow as pa

from .sink import _is_transient_503

logger = logging.getLogger(__name__)

# Exit codes of the CLI (and the daemon, for EXIT_UNSAFE).
EXIT_OK = 0
EXIT_PENDING = 1  # `check` only: safe changes would be applied by `migrate`
EXIT_CONFIG = 2
EXIT_UNSAFE = 3

# Retry schedule (seconds, ±20% jitter) for transient refusals: a stale
# schema version (ConflictError: Infino Cloud serves reads with a lag) or a
# transient 503. Exponential and short-lived (~2 min in all), never a tight
# or perpetual loop: after the last attempt the error propagates — the
# one-shot exits, the daemon exits and Docker's own restart backoff
# (100 ms doubling to 1 min) spaces any further attempts.
_BACKOFF_S = (2.0, 4.0, 8.0, 16.0, 32.0, 60.0)

# Lossless in-place type changes: (table type, tz) → (expected type, tz).
_SAFE_CONVERSIONS = {
    (("i64", None), ("timestamp_ns", "UTC")),
}


class SchemaMismatchError(RuntimeError):
    """A table differs from the expected schema in a way that is not safe to
    migrate automatically (or a migration did not take effect)."""


@dataclass(frozen=True)
class Change:
    """One column-level difference between a table and the expected schema.

    ``patch`` is the field patch that fixes it; ``None`` means unsafe.
    """

    column: str
    detail: str
    patch: dict | None

    @property
    def safe(self) -> bool:
        return self.patch is not None


@dataclass
class TableDiff:
    table: str
    changes: list[Change] = field(default_factory=list)

    @property
    def safe(self) -> list[Change]:
        return [c for c in self.changes if c.safe]

    @property
    def unsafe(self) -> list[Change]:
        return [c for c in self.changes if not c.safe]

    def format(self) -> str:
        if not self.changes:
            return f"table {self.table!r}: matches the expected schema"
        lines = [f"table {self.table!r}: {len(self.changes)} difference(s)"]
        for c in self.changes:
            tag = "safe" if c.safe else "UNSAFE"
            lines.append(f"  {c.column}: {c.detail}  [{tag}]")
        return "\n".join(lines)


def _type_str(f: dict) -> str:
    return f"{f['type']}({f['tz']})" if f.get("tz") else f["type"]


def _index_kind(f: dict) -> str | None:
    return (f.get("index") or {}).get("kind")


def expected_fields(schema: pa.Schema, index_spec: infino.IndexSpec) -> list[dict]:
    """The schema document fields Infino would store for a new table."""
    mem = infino.connect("memory://")
    name = f"expected_{uuid.uuid4().hex}"
    mem.create_table(name, schema, index_spec)
    try:
        return mem.schema(name)["fields"]
    finally:
        mem.drop_table(name)


def diff_fields(table: str, actual: list[dict], expected: list[dict]) -> TableDiff:
    """Compare a table's schema-document fields with the expected ones."""
    diff = TableDiff(table)
    have = {f["name"]: f for f in actual}
    want = {f["name"]: f for f in expected}

    for name, e in want.items():
        a = have.get(name)
        if a is None:
            patch = {k: v for k, v in e.items() if k != "id"}
            patch["nullable"] = True  # existing rows have no value
            diff.changes.append(Change(name, f"missing -> add {_type_str(e)}", patch))
            continue
        patch: dict = {"name": name}
        safe: list[str] = []  # descriptions of the differences patch fixes
        unsafe: list[str] = []
        a_type = (a["type"], a.get("tz"))
        e_type = (e["type"], e.get("tz"))
        if a_type != e_type:
            what = f"{_type_str(a)} -> {_type_str(e)}"
            if "converting_from" in a:
                # A column mid-conversion cannot change type again.
                src = a["converting_from"].get("type")
                unsafe.append(f"{what} (still converting from {src})")
            elif (a_type, e_type) in _SAFE_CONVERSIONS:
                # Converting makes the column nullable as a side effect.
                patch.update({"type": e["type"], "tz": e.get("tz")})
                safe.append(what)
            else:
                unsafe.append(f"{what} (lossy or unsupported type change)")
        if e["nullable"] and not a["nullable"] and "type" not in patch:
            patch["nullable"] = True
            safe.append("non-nullable -> nullable")
        if _index_kind(a) != _index_kind(e):
            unsafe.append(
                f"index {_index_kind(a) or 'none'} -> {_index_kind(e) or 'none'} "
                "(an existing column's index cannot change)"
            )
        if unsafe:
            diff.changes.append(Change(name, "; ".join(safe + unsafe), None))
        elif safe:
            diff.changes.append(Change(name, "; ".join(safe), patch))

    for name, a in have.items():
        if name not in want and not a["nullable"]:
            diff.changes.append(Change(
                name, "non-nullable column the bridge does not write", None
            ))

    # Adding a missing column is safe for a bridge table one release
    # behind, not for a table that was never the bridge's (e.g. a mistyped
    # *_TABLE name): grafting the whole schema onto someone else's table is
    # not a migration. Most of the expected columns must already exist.
    missing = [n for n in want if n not in have]
    if len(missing) * 2 > len(want):
        diff.changes = [
            Change(c.column, c.detail, None) if c.column in missing else c
            for c in diff.changes
        ]
        diff.changes.append(Change(
            "*", f"{len(missing)} of {len(want)} expected columns missing: "
            "not a table this bridge wrote (check the *_TABLE settings)", None,
        ))
    return diff


def _backoff_delay(attempt: int) -> float:
    """Delay before retry ``attempt`` (0-based), jittered so the one-shot
    and the daemon (or several bridges) never retry in lockstep."""
    return _BACKOFF_S[min(attempt, len(_BACKOFF_S) - 1)] * random.uniform(0.8, 1.2)


def _retry_503(what: str, fn):
    """Call ``fn()``, retrying transient 503s on the backoff schedule."""
    for attempt in range(len(_BACKOFF_S) + 1):
        try:
            return fn()
        except Exception as e:
            if not _is_transient_503(e) or attempt == len(_BACKOFF_S):
                raise
            delay = _backoff_delay(attempt)
            logger.warning(
                "schema %s: transient 503 (attempt %d/%d); retrying in %.1fs",
                what, attempt + 1, len(_BACKOFF_S), delay,
            )
            time.sleep(delay)
    raise AssertionError("unreachable")


def reconcile(
    db: infino.Connection,
    tables: dict[str, tuple[pa.Schema, infino.IndexSpec]],
    *,
    apply: bool,
) -> list[TableDiff]:
    """Diff every existing table in ``tables``; with ``apply``, migrate.

    ``tables`` maps table name → (expected schema, index spec). Tables that
    do not exist yet are skipped (the daemon creates them). Raises
    :class:`SchemaMismatchError` — before changing anything — if any table
    has an unsafe difference, or if an applied migration did not take.
    """
    existing = set(_retry_503("list_tables", db.list_tables))
    diffs: list[tuple[TableDiff, list[dict], int]] = []
    for name, (schema, index_spec) in tables.items():
        if name not in existing:
            continue
        doc = _retry_503(f"read of {name!r}", lambda: db.schema(name))
        expected = expected_fields(schema, index_spec)
        diffs.append((diff_fields(name, doc["fields"], expected), expected, doc["schema_id"]))

    unsafe = [d for d, _, _ in diffs if d.unsafe]
    if unsafe:
        raise SchemaMismatchError(
            "existing Infino table(s) differ from the bridge's schema in ways "
            "that cannot be migrated safely; nothing was changed:\n"
            + "\n".join(d.format() for d in unsafe)
        )
    if not apply:
        return [d for d, _, _ in diffs]

    return [
        _migrate_table(db, d, expected, schema_id) for d, expected, schema_id in diffs
    ]


def _migrate_table(
    db: infino.Connection, d: TableDiff, expected: list[dict], schema_id: int
) -> TableDiff:
    """Apply ``d``'s safe changes as one compare-and-set patch.

    Infino Cloud is read-after-write asynchronous: for a while after a
    change it can still serve the previous schema version (seen live on a
    7M-row table, right after the one-shot migrated it and the daemon
    re-checked). A patch built from that stale read carries a stale
    ``expected_schema_id`` and is refused with ``ConflictError`` — "re-read
    and resubmit". A transient 503 on the patch is ambiguous (it may have
    been applied). Both are retried on the backoff schedule, each retry
    re-reading and re-diffing first, so an already-applied migration ends
    as "nothing to do" rather than being applied twice.
    """
    for attempt in range(len(_BACKOFF_S) + 1):
        if attempt:
            time.sleep(_backoff_delay(attempt - 1))
            doc = _retry_503(f"read of {d.table!r}", lambda: db.schema(d.table))
            schema_id = doc["schema_id"]
            d = diff_fields(d.table, doc["fields"], expected)
            if d.unsafe:
                raise SchemaMismatchError(
                    "table changed while migrating; nothing more was changed:\n"
                    + d.format()
                )
        if not d.safe:
            return d
        logger.warning("schema migration: %s", d.format())
        try:
            # Verify against the document the patch returns (the schema
            # after it), not a fresh read, which may still be stale.
            doc_after = db.schema(
                d.table,
                patch={"fields": [c.patch for c in d.safe]},
                expected_schema_id=schema_id,
            )
        except Exception as e:
            retryable = isinstance(e, infino.ConflictError) or _is_transient_503(e)
            if not retryable or attempt == len(_BACKOFF_S):
                raise
            logger.warning(
                "schema migration of %r: %s (attempt %d/%d); re-reading and "
                "retrying", d.table, e, attempt + 1, len(_BACKOFF_S),
            )
            continue
        after = diff_fields(d.table, doc_after["fields"], expected)
        if after.changes:
            raise SchemaMismatchError(
                f"schema migration of {d.table!r} did not take effect:\n"
                + after.format()
            )
        logger.warning("schema migration: table %r migrated", d.table)
        return d
    raise AssertionError("unreachable")


# ---------------------------------------------------------------------------
# CLI: infino-otel-schema {check,migrate}
# ---------------------------------------------------------------------------


def _configured_tables(cfg) -> dict[str, tuple[pa.Schema, infino.IndexSpec]]:
    from .schemas import SCHEMAS

    return {
        cfg.logs_table: SCHEMAS["logs"],
        cfg.metrics_table: SCHEMAS["metrics"],
        cfg.traces_table: SCHEMAS["traces"],
    }


def cli(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="infino-otel-schema",
        description=(
            "Compare the bridge's Infino tables with its schema. 'check' "
            "only reports; 'migrate' applies the safe, lossless changes "
            "(what the daemon does at startup). Exit codes: 0 up to date, "
            "1 safe changes pending (check), 2 configuration error, "
            "3 unsafe difference (nothing changed)."
        ),
    )
    parser.add_argument("command", choices=["check", "migrate"])
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    from .config import load_config

    try:
        cfg = load_config()
    except ValueError as e:
        logger.error("configuration error: %s", e)
        return EXIT_CONFIG
    uri = cfg.infino_connect_uri()
    db = infino.connect(uri, api_key=cfg.infino_key)
    try:
        db.list_tables()
    except KeyError:
        logger.info("database %s does not exist yet; the daemon creates it", uri)
        return EXIT_OK
    try:
        diffs = reconcile(db, _configured_tables(cfg), apply=args.command == "migrate")
    except SchemaMismatchError as e:
        logger.error("%s", e)
        return EXIT_UNSAFE
    for d in diffs:
        if args.command == "check" or not d.changes:
            logger.info("%s", d.format())  # (migrate logged its changes)
    if args.command == "check" and any(d.safe for d in diffs):
        logger.info("safe changes pending; 'migrate' (or a daemon start) applies them")
        return EXIT_PENDING
    return EXIT_OK


def main() -> None:
    sys.exit(cli())


if __name__ == "__main__":
    main()
