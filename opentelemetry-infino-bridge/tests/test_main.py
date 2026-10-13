"""Tests for main.py helpers (database bootstrap + shutdown plumbing)."""

from __future__ import annotations

import logging
import sys
import tempfile
from pathlib import Path

import infino
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel.main import (  # noqa: E402
    _close_nats_quietly,
    _ensure_database,
    _make_nats_error_cb,
)


def test_ensure_database_creates_missing():
    p = Path(tempfile.mkdtemp()) / "newdb"
    db = infino.connect(str(p))
    _ensure_database(db, str(p))  # no exception
    assert p.exists()


def test_ensure_database_idempotent():
    p = Path(tempfile.mkdtemp()) / "db"
    db = infino.connect(str(p))
    _ensure_database(db, str(p))
    _ensure_database(db, str(p))  # second call: no exception


def test_ensure_database_existing_does_not_call_create():
    # On a hosted target create_database() raises if the DB already exists,
    # so _ensure_database must probe existence first and skip the create.
    # A FakeDb whose list_tables() succeeds simulates an existing database;
    # create_database() is wired to fail if it is ever called.
    class FakeDb:
        def __init__(self):
            self.create_called = False

        def list_tables(self):
            return []

        def create_database(self):
            self.create_called = True
            raise infino.InfinoError("database already exists")

    db = FakeDb()
    _ensure_database(db, "https://host/existing")  # no exception
    assert db.create_called is False


def test_ensure_database_missing_calls_create():
    # list_tables() raises KeyError (missing DB) -> create_database() is called.
    class FakeDb:
        def __init__(self):
            self.create_called = False

        def list_tables(self):
            raise KeyError("list_tables: database 'host/missing' does not exist")

        def create_database(self):
            self.create_called = True

    db = FakeDb()
    _ensure_database(db, "https://host/missing")  # no exception
    assert db.create_called is True


def test_ensure_database_failure_wrapped():
    # list_tables() succeeds (DB exists) but we simulate a create failure by
    # having list_tables raise a non-KeyError (e.g. auth) -> wrapped RuntimeError.
    class FakeDb:
        def list_tables(self):
            raise PermissionError("server returned 403: forbidden")

        def create_database(self):
            raise AssertionError("should not be reached")

    with pytest.raises(RuntimeError, match="could not create Infino database"):
        _ensure_database(FakeDb(), "https://host/baddb")


# ---------------------------------------------------------------------------
# Graceful shutdown plumbing (no live NATS needed)
# ---------------------------------------------------------------------------


async def test_nats_error_cb_one_line_while_running(caplog):
    # Mid-run hiccups (EOF on a drop, failed reconnects) are recovered by
    # the client's own machinery: one ERROR line with the cause named, and
    # never a backtrace.
    cb = _make_nats_error_cb(lambda: False)
    with caplog.at_level(logging.DEBUG, logger="infino_otel.main"):
        await cb(ConnectionResetError("Connection lost"))
    recs = [r for r in caplog.records if "encountered error" in r.getMessage()]
    assert len(recs) == 1
    assert recs[0].levelno == logging.ERROR
    assert "Connection lost" in recs[0].getMessage()
    assert recs[0].exc_info is None


async def test_nats_error_cb_downgraded_during_shutdown(caplog):
    # Once we are exiting, the peer may go away first (stack restart):
    # expected noise — one INFO line, no ERROR, no backtrace.
    cb = _make_nats_error_cb(lambda: True)
    with caplog.at_level(logging.DEBUG, logger="infino_otel.main"):
        await cb(ConnectionRefusedError(111, "Connect call failed"))
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
    recs = [r for r in caplog.records if "during shutdown" in r.getMessage()]
    assert len(recs) == 1
    assert recs[0].levelno == logging.INFO
    assert "Connect call failed" in recs[0].getMessage()
    assert recs[0].exc_info is None


class _StubNC:
    """Minimal stand-in for the NATS client: records close(), can fail."""

    def __init__(self, close_exc: Exception | None = None) -> None:
        self.close_exc = close_exc
        self.closed = False

    async def close(self) -> None:
        self.closed = True
        if self.close_exc is not None:
            raise self.close_exc


async def test_close_nats_quietly_swallows_dead_transport(caplog):
    # The observed shutdown crash: nc.close() raises ConnectionResetError
    # when the server went away first (compose stops containers in
    # parallel). Nothing is lost (un-acked messages redeliver), so the
    # helper must swallow it with one INFO line instead of unwinding the
    # shutdown path with a traceback and a non-zero exit.
    nc = _StubNC(close_exc=ConnectionResetError("Connection lost"))
    with caplog.at_level(logging.DEBUG, logger="infino_otel.main"):
        await _close_nats_quietly(nc)  # must not raise
    recs = [r for r in caplog.records if "already gone" in r.getMessage()]
    assert len(recs) == 1
    assert recs[0].levelno == logging.INFO


async def test_close_nats_quietly_clean_close(caplog):
    nc = _StubNC()
    with caplog.at_level(logging.DEBUG, logger="infino_otel.main"):
        await _close_nats_quietly(nc)
    assert nc.closed is True
    assert not [r for r in caplog.records if r.levelno >= logging.WARNING]
