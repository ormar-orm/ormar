"""
A connection returned to the pool is rolled back only when the dialect rules
say it may hold an open transaction (``lazy_pool_reset``). On MySQL that saves
the ``ROLLBACK`` round trip after every standalone query.
"""

import pytest
from sqlalchemy.pool import PoolResetState
from sqlalchemy.pool.base import reset_none, reset_rollback

import ormar
from ormar.databases.connection import DatabaseConnection
from ormar.databases.dialects import (
    DialectRules,
    MysqlRules,
    PostgresRules,
    SqliteRules,
)
from tests.lifespan import init_tests
from tests.settings import ASYNC_DATABASE_URL, DATABASE_URL, create_config

base_ormar_config = create_config()


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pool_reset_notes")

    id: int = ormar.Integer(primary_key=True)
    text: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)

MYSQL_URL = "mysql+asyncmy://user:pass@127.0.0.1:1/db"
is_mysql = pytest.mark.skipif(
    not DATABASE_URL.startswith("mysql"), reason="MySQL resets lazily"
)


class FakeDriver:
    def __init__(self, autocommit: bool, in_transaction: bool) -> None:
        self.autocommit = autocommit
        self.in_transaction = in_transaction

    def get_autocommit(self) -> bool:
        return self.autocommit

    def get_transaction_status(self) -> bool:
        return self.in_transaction


class FakeAdaptedConnection:
    def __init__(self, driver_connection: object) -> None:
        self.driver_connection = driver_connection
        self.rollbacks = 0

    def rollback(self) -> None:
        self.rollbacks += 1


def test_only_mysql_resets_lazily():
    assert MysqlRules(backend_name="mysql").lazy_pool_reset
    assert MysqlRules(backend_name="mariadb").lazy_pool_reset
    assert not SqliteRules(backend_name="sqlite").lazy_pool_reset
    assert not PostgresRules(backend_name="postgresql").lazy_pool_reset
    rules = DialectRules(backend_name="oracle")
    assert not rules.lazy_pool_reset
    assert rules.needs_rollback_on_return(dbapi_connection=object())


@pytest.mark.parametrize(
    "autocommit, in_transaction, needs_rollback",
    [
        (True, False, False),
        (True, True, True),
        (False, False, True),
        (False, True, True),
    ],
)
def test_mysql_rolls_back_unless_idle_in_autocommit(
    autocommit, in_transaction, needs_rollback
):
    rules = MysqlRules(backend_name="mysql")
    connection = FakeAdaptedConnection(
        FakeDriver(autocommit=autocommit, in_transaction=in_transaction)
    )
    assert rules.needs_rollback_on_return(dbapi_connection=connection) is (
        needs_rollback
    )


def test_mysql_rolls_back_without_driver_status():
    rules = MysqlRules(backend_name="mysql")
    assert rules.needs_rollback_on_return(
        dbapi_connection=FakeAdaptedConnection(object())
    )


@pytest.mark.parametrize(
    "state, in_transaction, rollbacks",
    [
        (PoolResetState(False, False, True), True, 1),
        (PoolResetState(False, False, True), False, 0),
        # the transaction was already closed by SQLAlchemy
        (PoolResetState(True, False, True), True, 0),
        # the connection is terminated, not reused
        (PoolResetState(False, True, False), True, 0),
    ],
)
def test_reset_listener(state, in_transaction, rollbacks):
    database = DatabaseConnection(MYSQL_URL)
    connection = FakeAdaptedConnection(
        FakeDriver(autocommit=True, in_transaction=in_transaction)
    )
    database._reset_returned_connection(connection, None, state)
    assert connection.rollbacks == rollbacks


@pytest.mark.asyncio
async def test_mysql_engine_replaces_pool_rollback():
    database = DatabaseConnection(MYSQL_URL, min_connections=0)
    await database.connect()
    try:
        pool = database.engine.pool
        assert pool._reset_on_return is reset_none
        assert len(pool.dispatch.reset) == 1
    finally:
        await database.disconnect()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url, options",
    [
        (MYSQL_URL, {"pool_reset_on_return": "rollback"}),
        ("sqlite+aiosqlite:///pool_reset.db", {}),
    ],
)
async def test_engine_keeps_pool_rollback(url, options):
    database = DatabaseConnection(url, min_connections=0, **options)
    await database.connect()
    try:
        pool = database.engine.pool
        assert pool._reset_on_return is reset_rollback
        assert len(pool.dispatch.reset) == 0
    finally:
        await database.disconnect()


@is_mysql
@pytest.mark.asyncio
async def test_standalone_queries_return_without_rollback(
    monkeypatch,
):  # pragma: no cover
    database = base_ormar_config.database
    async with database:
        if database.native_backend is None:
            # SQLAlchemy rolls back the transaction it began on its own path
            pytest.skip("only natively executed queries skip the rollback")
        async with database.connection() as conn:
            raw = await conn.get_raw_connection()
            connection_class = type(raw.dbapi_connection)
        rollbacks = []
        original = connection_class.rollback

        def spy(self):
            rollbacks.append(self)
            original(self)

        monkeypatch.setattr(connection_class, "rollback", spy)
        note = await Note.objects.create(text="a")
        assert (await Note.objects.get(id=note.id)).text == "a"
        assert await Note.objects.count() == 1
        await Note.objects.delete(each=True)
        assert rollbacks == []

        with pytest.raises(RuntimeError):
            async with database.transaction():
                await Note.objects.create(text="b")
                raise RuntimeError("boom")
        assert rollbacks
        assert await Note.objects.count() == 0


@is_mysql
@pytest.mark.asyncio
async def test_open_transaction_is_rolled_back_on_return():  # pragma: no cover
    database = DatabaseConnection(ASYNC_DATABASE_URL, pool_size=1, max_overflow=0)
    async with database:
        async with database.connection() as conn:
            raw = await conn.get_raw_connection()
            driver = raw.driver_connection
            async with driver.cursor() as cursor:
                await cursor.execute("START TRANSACTION")
                await cursor.execute(
                    "INSERT INTO pool_reset_notes (text) VALUES ('leaked')"
                )
            assert driver.get_transaction_status()

        async with database.connection() as conn:
            raw = await conn.get_raw_connection()
            assert raw.driver_connection is driver
            assert not driver.get_transaction_status()
            async with driver.cursor() as cursor:
                await cursor.execute("SELECT COUNT(*) FROM pool_reset_notes")
                assert (await cursor.fetchone())[0] == 0
