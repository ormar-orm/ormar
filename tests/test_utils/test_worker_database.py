"""
Databases of the pytest-xdist workers. The server is replaced by an engine that
records the statements, so every backend is checked on every run.
"""

from pathlib import Path
from typing import Any

import pytest
import sqlalchemy

from tests import worker_database
from tests.worker_database import worker_name, worker_url

SERVER_URLS = {
    "postgresql": "postgresql://user:p%40ss@localhost:5432/suite",
    "mysql": "mysql://user:p%40ss@127.0.0.1:3306/suite",
}


@pytest.fixture
def sent(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """
    :param monkeypatch: pytest fixture
    :type monkeypatch: MonkeyPatch
    :return: statements sent to the server, filled while the test runs
    :rtype: list[str]
    """
    statements: list[str] = []
    create_engine = sqlalchemy.create_engine

    def recording_engine(url: sqlalchemy.URL, **options: Any) -> sqlalchemy.Engine:
        """
        :return: engine with the dialect of the url, connected to SQLite
        :rtype: sqlalchemy.Engine
        """
        engine = create_engine("sqlite://")
        engine.dialect.name = url.get_backend_name()

        @sqlalchemy.event.listens_for(engine, "before_cursor_execute", retval=True)
        def record(
            connection: Any, cursor: Any, statement: str, parameters: Any, *_: Any
        ) -> tuple[str, Any]:
            """Record the statement and run a harmless one."""
            statements.append(statement)
            return "SELECT 1", parameters

        return engine

    monkeypatch.setattr(worker_database.sqlalchemy, "create_engine", recording_engine)
    return statements


@pytest.mark.parametrize("worker, name", [("", "hr"), ("gw1", "hr_gw1")])
def test_worker_name(worker: str, name: str) -> None:
    assert worker_name(name="hr", worker=worker) == name


@pytest.mark.parametrize(
    "url, expected",
    [
        ("sqlite:///test.db", "sqlite:///test_gw1.db"),
        ("sqlite:///testsuite", "sqlite:///testsuite_gw1"),
        ("sqlite:////tmp/a/test.db", "sqlite:////tmp/a/test_gw1.db"),
        (SERVER_URLS["postgresql"], f"{SERVER_URLS['postgresql']}_gw1"),
        (SERVER_URLS["mysql"], f"{SERVER_URLS['mysql']}_gw1"),
    ],
)
def test_worker_url(url: str, expected: str) -> None:
    assert worker_url(url=url, worker="gw1") == expected
    assert worker_url(url=url, worker="") == url


@pytest.mark.parametrize("worker", ["", "gw1"])
def test_sqlite_worker_database(worker: str, tmp_path: Path, sent: list[str]) -> None:
    run_file = tmp_path / "suite.db"
    worker_file = tmp_path / "suite_gw1.db"
    for path in (run_file, worker_file):
        path.write_text("left by an earlier run")
    with worker_database.worker_database(url=f"sqlite:///{run_file}", worker=worker):
        assert worker_file.exists() is (worker == "")
        worker_file.touch()
    assert (run_file.exists(), worker_file.exists()) == (True, worker == "")
    assert sent == []


@pytest.mark.parametrize("backend", SERVER_URLS)
def test_server_worker_database(backend: str, sent: list[str]) -> None:
    disconnect = [
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
        " WHERE datname = 'suite_gw1'"
    ] * (backend == "postgresql")
    drop = [*disconnect, "DROP DATABASE IF EXISTS suite_gw1"]
    with worker_database.worker_database(url=SERVER_URLS[backend], worker="gw1"):
        assert sent == [*drop, "CREATE DATABASE suite_gw1"]
        sent.clear()
    assert sent == drop


@pytest.mark.parametrize("backend", SERVER_URLS)
def test_plain_run_sends_nothing(backend: str, sent: list[str]) -> None:
    with worker_database.worker_database(url=SERVER_URLS[backend], worker=""):
        assert sent == []
    assert sent == []
