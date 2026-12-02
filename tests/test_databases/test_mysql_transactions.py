"""
On MySQL the engine runs in AUTOCOMMIT and a transaction opens with an explicit
``BEGIN``: the connection stays in autocommit, so the transaction costs
``BEGIN`` and ``COMMIT`` (or ``ROLLBACK``) and no switching of the session's
autocommit and isolation level. A user-set ``isolation_level`` keeps the
engine out of AUTOCOMMIT and SQLAlchemy's own transaction.

The statements a connection sent are read from the server's per session
``Com_*`` counters, all queries run on the one pooled connection.
"""

from contextlib import asynccontextmanager
from typing import AsyncIterator, Dict, Optional

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection

import ormar
from ormar.databases.connection import DatabaseConnection
from tests.lifespan import init_tests
from tests.settings import ASYNC_DATABASE_URL, DATABASE_URL, create_config

pytestmark = pytest.mark.skipif(
    not DATABASE_URL.startswith("mysql"), reason="MySQL transactions"
)

# no rollback of returned connections, which drivers other than asyncmy send
# after every query, so the counters show only the transaction statements
base_ormar_config = create_config(
    pool_size=1, max_overflow=0, pool_reset_on_return=None
)


class Ledger(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mysql_tx_ledgers")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)

COUNTERS = (
    "Com_begin",
    "Com_commit",
    "Com_rollback",
    "Com_set_option",
    "Com_savepoint",
    "Com_release_savepoint",
    "Com_rollback_to_savepoint",
)


class Rollback(Exception):
    pass


async def session_counters(database: DatabaseConnection) -> Dict[str, int]:
    """
    Read the counters on the driver connection: a statement run through
    SQLAlchemy begins its transaction, which ends with a ``ROLLBACK``.
    """
    names = ", ".join(f"'{name}'" for name in COUNTERS)
    async with database.engine.connect() as conn:
        raw = await conn.get_raw_connection()
        assert raw.driver_connection is not None
        async with raw.driver_connection.cursor() as cursor:
            await cursor.execute(
                f"SHOW SESSION STATUS WHERE Variable_name IN ({names})"
            )
            return {name: int(value) for name, value in await cursor.fetchall()}


@asynccontextmanager
async def statements_sent(database: DatabaseConnection) -> AsyncIterator[dict]:
    """Counts of the transaction statements sent in the block, zeros left out."""
    sent: Dict[str, int] = {}
    before = await session_counters(database)
    yield sent
    after = await session_counters(database)
    for name in COUNTERS:
        if after[name] != before[name]:
            sent[name] = after[name] - before[name]


async def autocommit(conn: AsyncConnection) -> Optional[int]:
    return (await conn.exec_driver_sql("SELECT @@autocommit")).scalar()


async def names() -> list:
    return sorted(ledger.name for ledger in await Ledger.objects.all())


async def names_seen_elsewhere() -> list:
    async with base_ormar_config.engine.connect() as conn:
        result = await conn.execute(sa.select(Ledger.ormar_config.table.c.name))
        return sorted(row[0] for row in result)


@pytest_asyncio.fixture()
async def database():
    async with base_ormar_config.database as database:
        await Ledger.objects.delete(each=True)
        yield database


@pytest.mark.asyncio
async def test_commit_sends_begin_and_commit(database):
    async with statements_sent(database) as sent:
        async with database.transaction():
            await Ledger.objects.create(name="kept")
    assert sent == {"Com_begin": 1, "Com_commit": 1}
    assert await names() == ["kept"]


@pytest.mark.asyncio
async def test_rollback_sends_begin_and_rollback(database):
    async with statements_sent(database) as sent:
        with pytest.raises(Rollback):
            async with database.transaction():
                await Ledger.objects.create(name="dropped")
                raise Rollback()
    assert sent == {"Com_begin": 1, "Com_rollback": 1}
    assert await names() == []


@pytest.mark.asyncio
async def test_nested_transactions_use_savepoints(database):
    async with statements_sent(database) as sent:
        async with database.transaction():
            await Ledger.objects.create(name="outer")
            async with database.transaction():
                await Ledger.objects.create(name="released")
            with pytest.raises(Rollback):
                async with database.transaction():
                    await Ledger.objects.create(name="rolled back")
                    raise Rollback()
    assert sent == {
        "Com_begin": 1,
        "Com_savepoint": 2,
        "Com_release_savepoint": 1,
        "Com_rollback_to_savepoint": 1,
        "Com_commit": 1,
    }
    assert await names() == ["outer", "released"]


@pytest.mark.asyncio
async def test_rolled_back_outer_transaction_drops_released_savepoint(database):
    with pytest.raises(Rollback):
        async with database.transaction():
            async with database.transaction():
                await Ledger.objects.create(name="released")
            raise Rollback()
    assert await names() == []


@pytest.mark.asyncio
async def test_transaction_is_isolated_while_in_autocommit(database):
    async with database.transaction():
        await Ledger.objects.create(name="pending")
        assert await autocommit(database.get_transaction_connection()) == 1
        assert await names_seen_elsewhere() == []
    assert await names_seen_elsewhere() == ["pending"]


@pytest.mark.asyncio
async def test_connection_is_in_autocommit_after_transactions(database):
    async with database.transaction():
        await Ledger.objects.create(name="committed")
    with pytest.raises(Rollback):
        async with database.transaction():
            raise Rollback()
    async with database.engine.connect() as conn:
        assert await autocommit(conn) == 1
    async with statements_sent(database) as sent:
        await Ledger.objects.create(name="standalone")
    # SQLAlchemy without native execution ends its own transaction with a
    # ROLLBACK, which the autocommit connection ignores
    assert not {"Com_begin", "Com_commit", "Com_set_option"} & set(sent)
    assert await names_seen_elsewhere() == ["committed", "standalone"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("database")
async def test_user_isolation_level_keeps_sqlalchemy_transaction():
    table = Ledger.ormar_config.table
    database = DatabaseConnection(
        ASYNC_DATABASE_URL, isolation_level="READ COMMITTED", pool_size=1
    )
    async with database:
        assert not database.explicit_begin
        async with statements_sent(database) as sent:
            async with database.transaction():
                conn = database.get_transaction_connection()
                await conn.execute(table.insert().values(name="committed"))
                assert await autocommit(conn) == 0
                isolation = "SELECT @@transaction_isolation"
                level = (await conn.exec_driver_sql(isolation)).scalar()
                assert level == "READ-COMMITTED"
        assert "Com_begin" not in sent
        with pytest.raises(Rollback):
            async with database.transaction():
                conn = database.get_transaction_connection()
                await conn.execute(table.insert().values(name="rolled back"))
                async with database.transaction():
                    await conn.execute(table.insert().values(name="savepoint"))
                raise Rollback()
    assert await names_seen_elsewhere() == ["committed"]


@pytest.mark.asyncio
async def test_transaction_on_killed_connection_returns_it(database):
    async with database.engine.connect() as conn:
        thread = (await conn.exec_driver_sql("SELECT CONNECTION_ID()")).scalar()
    async with base_ormar_config.engine.connect() as conn:
        await conn.exec_driver_sql(f"KILL {thread}")
    with pytest.raises(sa.exc.OperationalError):
        async with database.transaction():
            pass  # pragma: no cover
    assert database.get_transaction_connection() is None
    assert database.engine.pool.checkedout() == 0  # type: ignore[attr-defined]
    await Ledger.objects.create(name="after")
    assert await names() == ["after"]
