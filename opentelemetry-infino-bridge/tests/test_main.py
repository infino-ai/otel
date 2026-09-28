"""Tests for main.py helpers (database bootstrap)."""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

import infino
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from infino_otel.main import _ensure_database  # noqa: E402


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
