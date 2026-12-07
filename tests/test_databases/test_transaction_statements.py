"""
Statements an outermost transaction sends to begin and to give its connection
back, for each backend's rules, on a fake connection that records them. Runs
without a database, so every backend's branch is checked on every run; the
behaviour against the real servers is in ``test_mysql_transactions.py`` and
``test_connection.py``.
"""

import asyncio
from types import SimpleNamespace
from typing import Any, Awaitable, Callable, Dict, List, Optional

import pytest
import sqlalchemy as sa

from ormar.databases.connection import PENDING_RELEASES, DatabaseConnection
from ormar.databases.native.adapters.base import execute_mutex, statements_waiting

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
        return FakeCursor(driver=self)


class FakeAdaptedConnection:
    def __init__(self) -> None:
        self._execute_mutex = asyncio.Lock()


class FakeRecord:
    """The pool's record of the connection, recording its invalidation."""

    def __init__(self, sent: List[str]) -> None:
        self.sent = sent

    def invalidate(self) -> None:
        self.sent.append("pooled connection invalidated")


class FakeRaw:
    def __init__(self, driver: FakeDriver) -> None:
        self.driver_connection = driver
        self.dbapi_connection = FakeAdaptedConnection()
        self._connection_record = FakeRecord(sent=driver.sent)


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
        self.driver = FakeDriver(sent=self.sent)
        self.raw = FakeRaw(driver=self.driver)
        self.sync_connection = FakeSyncConnection(raw=self.raw)
        self.invalidated = False
        self.closed = False
        # runs while the pool resets the connection on close
        self.on_close: Optional[Callable[[], Awaitable[None]]] = None
        self.close_error: Optional[Exception] = None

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
        if self.on_close is not None:
            await self.on_close()
        if self.close_error is not None:
            raise self.close_error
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
    database = DatabaseConnection(url=url, **options)
    assert await database.begin_transaction(connection=connection) == "transaction"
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
    database = DatabaseConnection(url=MYSQL)
    await database.release_transaction_connection(
        connection=connection, ended=ended, raise_errors=True
    )
    assert connection.sent == sent
    assert connection.closed and not connection.invalidated


@pytest.mark.asyncio
@pytest.mark.parametrize("url", [SQLITE, POSTGRES])
async def test_release_without_autocommit_switch_only_closes(url):
    connection = FakeConnection()
    database = DatabaseConnection(url=url)
    await database.release_transaction_connection(
        connection=connection, ended=False, raise_errors=True
    )
    assert connection.sent == ["close"]


@pytest.mark.asyncio
async def test_release_skips_invalidated_connection():
    connection = FakeConnection()
    await connection.invalidate()
    await DatabaseConnection(url=MYSQL).release_transaction_connection(
        connection=connection, ended=True, raise_errors=True
    )
    assert connection.sent == ["close"]


@pytest.mark.asyncio
@pytest.mark.parametrize("raise_errors", [True, False])
async def test_failed_restore_invalidates_connection(raise_errors):
    connection = FakeConnection()
    connection.driver.error = ConnectionError("lost")
    database = DatabaseConnection(url=MYSQL)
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
    await DatabaseConnection(url=url).finish_transaction(
        connection=connection,
        transaction=FakeTransaction(connection=connection),
        commit=commit,
        raise_errors=True,
    )
    assert connection.sent == sent
    assert not connection.invalidated


class RollbackWithWaitingStatement(FakeTransaction):
    """Rolls back while a task sharing the connection waits for its lock."""

    def __init__(self, connection: FakeConnection) -> None:
        super().__init__(connection=connection)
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
    transaction = RollbackWithWaitingStatement(connection=connection)
    await DatabaseConnection(url=url).finish_transaction(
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
        DatabaseConnection(url=url).finish_transaction(
            connection=connection,
            transaction=FakeTransaction(connection=connection),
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
    await DatabaseConnection(url=MYSQL).finish_transaction(
        connection=connection,
        transaction=FakeTransaction(connection=connection),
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


@pytest.mark.asyncio
async def test_finish_cancelled_again_while_waiting_still_releases():
    connection = FakeConnection()
    finish = asyncio.create_task(
        DatabaseConnection(url=MYSQL).finish_transaction(
            connection=connection,
            transaction=FakeTransaction(connection=connection),
            commit=True,
            raise_errors=True,
        )
    )
    async with connection.lock:
        await asyncio.sleep(0)
        # a cancel scope cancels the wait for the release too
        for _ in range(2):
            finish.cancel()
            await asyncio.sleep(0)
        with pytest.raises(asyncio.CancelledError):
            await finish
        assert connection.sent == []
    await asyncio.gather(*PENDING_RELEASES)
    assert connection.sent == ["ROLLBACK", "SET autocommit=1", "close, locked"]
    assert not PENDING_RELEASES


@pytest.mark.asyncio
@pytest.mark.parametrize("url", [MYSQL, SQLITE, POSTGRES])
async def test_statement_waiting_since_the_pool_reset_drops_pooled_connection(url):
    connection = FakeConnection()
    statements = []

    async def statement() -> None:
        async with connection.lock:
            pass

    async def let_statement_reach_the_lock() -> None:
        statements.append(asyncio.create_task(statement()))
        await asyncio.sleep(0)

    connection.on_close = let_statement_reach_the_lock
    await DatabaseConnection(url=url).finish_transaction(
        connection=connection,
        transaction=FakeTransaction(connection=connection),
        commit=False,
        raise_errors=True,
    )
    await statements[0]
    assert connection.sent[-2:] == ["close, locked", "pooled connection invalidated"]
    assert not connection.invalidated


def test_lock_without_waiters_attribute_counts_as_waited_for():
    lock = asyncio.Lock()
    assert not statements_waiting(mutex=lock)
    del lock._waiters
    with pytest.warns(RuntimeWarning, match="_waiters"):
        assert statements_waiting(mutex=lock)


class DriverWithoutWeakReferences:
    """A driver connection that cannot be referenced weakly, like asyncmy's."""

    __slots__ = ()


def test_driver_without_weak_references_gets_a_lock_of_its_own():
    raw = SimpleNamespace(
        dbapi_connection=object(), driver_connection=DriverWithoutWeakReferences()
    )
    lock = execute_mutex(raw=raw)
    assert isinstance(lock, asyncio.Lock)
    assert execute_mutex(raw=raw) is not lock


def test_lock_of_connection_back_in_the_pool_is_not_handed_out():
    # a statement that waited while its transaction's connection went back
    # to the pool must not get a lock of its own and run on it
    raw = SimpleNamespace(dbapi_connection=None, driver_connection=None)
    with pytest.raises(sa.exc.ResourceClosedError):
        execute_mutex(raw=raw)


async def finish_cancelled_while_waiting(connection, cancels):
    """Cancel ``finish_transaction`` while a statement holds the lock."""
    finish = asyncio.create_task(
        DatabaseConnection(url=POSTGRES).finish_transaction(
            connection=connection,
            transaction=FakeTransaction(connection=connection),
            commit=True,
            raise_errors=True,
        )
    )
    async with connection.lock:
        await asyncio.sleep(0)
        for _ in range(cancels):
            finish.cancel()
            await asyncio.sleep(0)
    with pytest.raises(asyncio.CancelledError):
        await finish
    await asyncio.gather(*PENDING_RELEASES)


@pytest.mark.asyncio
@pytest.mark.parametrize("cancels", [1, 2])
async def test_failed_release_after_cancel_is_logged_not_raised(cancels, caplog):
    connection = FakeConnection()
    connection.close_error = RuntimeError("close failed")
    await finish_cancelled_while_waiting(connection=connection, cancels=cancels)
    assert "close failed" in caplog.text
    assert not PENDING_RELEASES
