"""Production refuses to start on a missing database file (wrong volume mount) unless
ALLOW_NEW_DATABASE is set; existing files, development and non-SQLite URLs are unaffected.

Run:  python -m pytest tests/ -q
"""
import os
import sqlite3
import subprocess
import sys
import tempfile

import pytest
from sqlalchemy.engine import make_url

pytest.importorskip("flask_sqlalchemy")

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from services.db_guard import missing_database_error, sqlite_file_path  # noqa: E402


def test_sqlite_file_path():
    assert sqlite_file_path(make_url("sqlite:////app/data/portfolio.db")) == "/app/data/portfolio.db"
    assert sqlite_file_path(make_url("sqlite://")) is None
    assert sqlite_file_path(make_url("sqlite:///:memory:")) is None
    assert sqlite_file_path(make_url("postgresql://u:p@host/db")) is None


def test_missing_file_blocks_production_only():
    folder = tempfile.mkdtemp()
    path = os.path.join(folder, "portfolio.db")
    err = missing_database_error(path, production=True, allow_new=False)
    assert err and path in err and "is empty" in err and "ALLOW_NEW_DATABASE" in err
    assert missing_database_error(path, production=False, allow_new=False) is None
    assert missing_database_error(path, production=True, allow_new=True) is None


def test_message_lists_what_is_there():
    folder = tempfile.mkdtemp()
    open(os.path.join(folder, "portfolio.db.bak"), "w").close()
    err = missing_database_error(os.path.join(folder, "portfolio.db"), production=True, allow_new=False)
    assert "portfolio.db.bak" in err
    err = missing_database_error(os.path.join(folder, "nope", "portfolio.db"), production=True, allow_new=False)
    assert "does not exist" in err


def test_existing_file_passes():
    path = os.path.join(tempfile.mkdtemp(), "portfolio.db")
    sqlite3.connect(path).close()
    assert missing_database_error(path, production=True, allow_new=False) is None


def _start(db_path, **env):
    full = {k: v for k, v in os.environ.items() if k != "ALLOW_NEW_DATABASE"}
    full.update(SECRET_KEY="x", DATABASE_URL=f"sqlite:///{db_path}", FLASK_ENV="production", **env)
    return subprocess.run([sys.executable, "-c", "import app"], cwd=ROOT, env=full,
                          capture_output=True, text=True, timeout=120)


def test_app_start_in_production():
    path = os.path.join(tempfile.mkdtemp(), "portfolio.db")
    r = _start(path)
    assert r.returncode != 0 and "Refusing to start" in r.stderr
    assert not os.path.exists(path)                      # nothing created

    r = _start(path, ALLOW_NEW_DATABASE="1")             # first install
    assert r.returncode == 0, r.stderr[-2000:]
    assert os.path.exists(path)

    r = _start(path)                                     # later restarts need no flag
    assert r.returncode == 0, r.stderr[-2000:]
