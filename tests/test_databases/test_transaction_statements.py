"""
Statements an outermost transaction sends to begin and to give its connection
back, for each backend's rules, on a fake connection that records them. Runs
without a database, so every backend's branch is checked on every run; the
behaviour against the real servers is in ``test_mysql_transactions.py`` and
``test_connection.py``.
"""

from typing import Any, Dict, List

import pytest

from ormar.databases.connection import DatabaseConnection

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

    async def execute(self, sql: str) -> None:
        if self.driver.error is not None:
            raise self.driver.error
        self.driver.sent.append(sql)


class FakeDriver:
    def __init__(self, sent: List[str], in_transaction: bool) -> None:
        self.sent = sent
        self.in_transaction = in_transaction
        self.error: Any = None

    def get_transaction_status(self) -> bool:
        return self.in_transaction

    def cursor(self) -> FakeCursor:
        return FakeCursor(self)


class FakeRaw:
    def __init__(self, driver: FakeDriver) -> None:
        self.driver_connection = driver
        self.dbapi_connection = object()


class FakeDialect:
    default_isolation_level = "SERVER DEFAULT"


class FakeConnection:
    """The parts of ``AsyncConnection`` a transaction uses, recording statements."""

    def __init__(self, in_transaction: bool = False) -> None:
        self.sent: List[str] = []
        self.options: Dict[str, Any] = {}
        self.dialect = FakeDialect()
        self.driver = FakeDriver(self.sent, in_transaction)
        self.invalidated = False
        self.closed = False

    async def execution_options(self, **options: Any) -> "FakeConnection":
        self.options.update(options)
        return self

    async def begin(self) -> str:
        return "transaction"

    async def exec_driver_sql(self, sql: str) -> None:
        self.sent.append(sql)

    async def get_raw_connection(self) -> FakeRaw:
        return FakeRaw(self.driver)

    async def invalidate(self) -> None:
        self.invalidated = True

    async def close(self) -> None:
        self.closed = True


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
    "ended, in_transaction, sent",
    [
        (True, False, ["SET autocommit=1"]),
        # a task sharing the connection wrote after the COMMIT / ROLLBACK
        (True, True, ["ROLLBACK", "SET autocommit=1"]),
        # failed to start, to commit or to roll back
        (False, False, ["ROLLBACK", "SET autocommit=1"]),
    ],
)
async def test_release_restores_autocommit_on_mysql(ended, in_transaction, sent):
    connection = FakeConnection(in_transaction=in_transaction)
    database = DatabaseConnection(MYSQL)
    await database.release_transaction_connection(
        connection, ended=ended, raise_errors=True
    )
    assert connection.sent == sent
    assert connection.closed and not connection.invalidated


@pytest.mark.asyncio
@pytest.mark.parametrize("url", [SQLITE, POSTGRES])
async def test_release_without_autocommit_switch_only_closes(url):
    connection = FakeConnection(in_transaction=True)
    database = DatabaseConnection(url)
    await database.release_transaction_connection(
        connection, ended=False, raise_errors=True
    )
    assert connection.sent == []
    assert connection.closed


@pytest.mark.asyncio
async def test_release_skips_invalidated_connection():
    connection = FakeConnection()
    connection.invalidated = True
    await DatabaseConnection(MYSQL).release_transaction_connection(
        connection, ended=True, raise_errors=True
    )
    assert connection.sent == []
    assert connection.closed


@pytest.mark.asyncio
@pytest.mark.parametrize("raise_errors", [True, False])
async def test_failed_restore_invalidates_connection(raise_errors):
    connection = FakeConnection()
    connection.driver.error = ConnectionError("lost")
    database = DatabaseConnection(MYSQL)
    if raise_errors:
        with pytest.raises(ConnectionError):
            await database.release_transaction_connection(
                connection, ended=True, raise_errors=True
            )
    else:
        await database.release_transaction_connection(
            connection, ended=True, raise_errors=False
        )
    assert connection.invalidated and connection.closed
