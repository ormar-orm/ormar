"""
Statements an outermost transaction sends to begin and to give its connection
back, for each backend's rules, on a fake connection that records them. Runs
without a database, so every backend's branch is checked on every run; the
behaviour against the real servers is in ``test_mysql_transactions.py`` and
``test_connection.py``.
"""

import asyncio
from types import SimpleNamespace
from typing import Any, Dict, List

import pytest

from ormar.databases.connection import DatabaseConnection
from ormar.databases.native.adapters.base import execute_mutex

MYSQL = "mysql+asyncmy://user:pass@127.0.0.1:1/db"
SQLITE = "sqlite+aiosqlite:///db.sqlite"
POSTGRES = "postgresql+asyncpg://user:pass@127.0.0.1:1/db"


class FakeCursor:
    def __init__(self, driver: "FakeDriver") -> None:
        self.driver = driver

    async def __aenter__(self) -> "FakeCursor":
        return self

    async def __aexit__(self, *args: Any) -> None:
        return None

    async def execute(self, query: str) -> None:
        if self.driver.error is not None:
            raise self.driver.error
        self.driver.sent.append(query)


class FakeDriver:
    def __init__(self, sent: List[str]) -> None:
        self.sent = sent
        self.error: Any = None

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)


class FakeAdaptedConnection:
    def __init__(self) -> None:
        self._execute_mutex = asyncio.Lock()


class FakeRaw:
    def __init__(self, driver: FakeDriver) -> None:
        self.driver_connection = driver
        self.dbapi_connection = FakeAdaptedConnection()


class FakeSyncConnection:
    def __init__(self, raw: FakeRaw) -> None:
        self._dbapi_connection: Any = raw


class FakeDialect:
    default_isolation_level = "SERVER DEFAULT"


class FakeConnection:
    """The parts of ``AsyncConnection`` a transaction uses, recording statements."""

    def __init__(self) -> None:
        self.sent: List[str] = []
        self.options: Dict[str, Any] = {}
        self.dialect = FakeDialect()
        self.driver = FakeDriver(self.sent)
        self.raw = FakeRaw(self.driver)
        self.sync_connection = FakeSyncConnection(self.raw)
        self.invalidated = False
        self.closed = False

    @property
    def lock(self) -> asyncio.Lock:
        return self.raw.dbapi_connection._execute_mutex

    async def execution_options(self, **options: Any) -> "FakeConnection":
        self.options.update(options)
        return self

    async def begin(self) -> str:
        return "transaction"

    async def exec_driver_sql(self, sql: str) -> None:
        self.sent.append(sql)

    async def invalidate(self) -> None:
        self.invalidated = True
        self.sync_connection._dbapi_connection = None

    async def close(self) -> None:
        self.sent.append("close, locked" if self.lock.locked() else "close")
        self.closed = True


class FakeTransaction:
    """Records the end of the transaction on the connection's statements."""

    def __init__(self, connection: FakeConnection) -> None:
        self.connection = connection

    async def commit(self) -> None:
        self.end("COMMIT")

    async def rollback(self) -> None:
        self.end("ROLLBACK")

    def end(self, statement: str) -> None:
        locked = self.connection.lock.locked()
        self.connection.sent.append(f"{statement}, locked" if locked else statement)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url, options, sent, isolation",
    [
        (MYSQL, {}, ["SET autocommit=0"], None),
        (MYSQL, {"isolation_level": "AUTOCOMMIT"}, ["SET autocommit=0"], None),
        (MYSQL, {"isolation_level": "READ COMMITTED"}, [], None),
        (SQLITE, {}, ["BEGIN"], None),
        (SQLITE, {"isolation_level": "SERIALIZABLE"}, ["BEGIN"], None),
        (POSTGRES, {}, [], None),
        (POSTGRES, {"isolation_level": "AUTOCOMMIT"}, [], "SERVER DEFAULT"),
    ],
)
async def test_begin_transaction(url, options, sent, isolation):
    connection = FakeConnection()
    database = DatabaseConnection(url, **options)
    assert await database.begin_transaction(connection) == "transaction"
    assert connection.sent == sent
    assert connection.options.get("isolation_level") == isolation


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "ended, sent",
    [
        (True, ["SET autocommit=1", "close"]),
        # failed to start, to commit or to roll back
        (False, ["ROLLBACK", "SET autocommit=1", "close"]),
    ],
)
async def test_release_restores_autocommit_on_mysql(ended, sent):
    connection = FakeConnection()
    database = DatabaseConnection(MYSQL)
    await database.release_transaction_connection(
        connection=connection, ended=ended, raise_errors=True
    )
    assert connection.sent == sent
    assert connection.closed and not connection.invalidated


@pytest.mark.asyncio
@pytest.mark.parametrize("url", [SQLITE, POSTGRES])
async def test_release_without_autocommit_switch_only_closes(url):
    connection = FakeConnection()
    database = DatabaseConnection(url)
    await database.release_transaction_connection(
        connection=connection, ended=False, raise_errors=True
    )
    assert connection.sent == ["close"]


@pytest.mark.asyncio
async def test_release_skips_invalidated_connection():
    connection = FakeConnection()
    await connection.invalidate()
    await DatabaseConnection(MYSQL).release_transaction_connection(
        connection=connection, ended=True, raise_errors=True
    )
    assert connection.sent == ["close"]


@pytest.mark.asyncio
@pytest.mark.parametrize("raise_errors", [True, False])
async def test_failed_restore_invalidates_connection(raise_errors):
    connection = FakeConnection()
    connection.driver.error = ConnectionError("lost")
    database = DatabaseConnection(MYSQL)
    if raise_errors:
        with pytest.raises(ConnectionError):
            await database.release_transaction_connection(
                connection=connection, ended=True, raise_errors=True
            )
    else:
        await database.release_transaction_connection(
            connection=connection, ended=True, raise_errors=False
        )
    assert connection.invalidated and connection.closed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url, commit, sent",
    [
        (MYSQL, True, ["COMMIT, locked", "SET autocommit=1", "close, locked"]),
        (MYSQL, False, ["ROLLBACK, locked", "SET autocommit=1", "close, locked"]),
        (SQLITE, True, ["COMMIT, locked", "close, locked"]),
        (POSTGRES, False, ["ROLLBACK, locked", "close, locked"]),
    ],
)
async def test_finish_ends_and_releases_under_the_lock(url, commit, sent):
    connection = FakeConnection()
    await DatabaseConnection(url).finish_transaction(
        connection=connection,
        transaction=FakeTransaction(connection),
        commit=commit,
        raise_errors=True,
    )
    assert connection.sent == sent
    assert not connection.invalidated


class RollbackWithWaitingStatement(FakeTransaction):
    """Rolls back while a task sharing the connection waits for its lock."""

    def __init__(self, connection: FakeConnection) -> None:
        super().__init__(connection)
        self.statement_ran_after: List[str] = []
        self.statement: Any = None

    async def rollback(self) -> None:
        self.statement = asyncio.create_task(self.run_statement())
        await asyncio.sleep(0)
        self.end("ROLLBACK")

    async def run_statement(self) -> None:
        async with self.connection.lock:
            self.statement_ran_after.append(self.connection.sent[-1])


@pytest.mark.asyncio
@pytest.mark.parametrize("url", [MYSQL, SQLITE, POSTGRES])
async def test_finish_drops_connection_a_statement_waits_for(url):
    connection = FakeConnection()
    transaction = RollbackWithWaitingStatement(connection)
    await DatabaseConnection(url).finish_transaction(
        connection=connection, transaction=transaction, commit=False, raise_errors=True
    )
    await transaction.statement
    assert connection.invalidated and connection.closed
    assert transaction.statement_ran_after == ["close, locked"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url, sent",
    [
        (MYSQL, ["ROLLBACK", "SET autocommit=1", "close, locked"]),
        (POSTGRES, ["close, locked"]),
    ],
)
async def test_finish_cancelled_waiting_for_the_lock_releases_after_it(url, sent):
    connection = FakeConnection()
    finish = asyncio.create_task(
        DatabaseConnection(url).finish_transaction(
            connection=connection,
            transaction=FakeTransaction(connection),
            commit=True,
            raise_errors=True,
        )
    )
    async with connection.lock:
        await asyncio.sleep(0)
        finish.cancel()
        await asyncio.sleep(0)
        assert connection.sent == []
    with pytest.raises(asyncio.CancelledError):
        await finish
    assert connection.sent == sent
    assert not connection.invalidated


@pytest.mark.asyncio
async def test_finish_ends_invalidated_connection_without_the_lock():
    connection = FakeConnection()
    lock = connection.lock
    await connection.invalidate()
    await DatabaseConnection(MYSQL).finish_transaction(
        connection=connection,
        transaction=FakeTransaction(connection),
        commit=False,
        raise_errors=True,
    )
    assert connection.sent == ["ROLLBACK", "close"]
    assert not lock.locked()


class DriverWithoutLock:
    """A driver connection SQLAlchemy keeps no execution lock for."""


def test_driver_without_sqlalchemy_lock_gets_one_lock_per_connection():
    raw = SimpleNamespace(
        dbapi_connection=object(), driver_connection=DriverWithoutLock()
    )
    other = SimpleNamespace(
        dbapi_connection=object(), driver_connection=DriverWithoutLock()
    )
    lock = execute_mutex(raw=raw)
    assert isinstance(lock, asyncio.Lock)
    assert execute_mutex(raw=raw) is lock
    assert execute_mutex(raw=other) is not lock
