"""
On MySQL the engine runs in AUTOCOMMIT and a transaction switches the driver
connection with ``SET autocommit=0`` and back with ``SET autocommit=1``: a
transaction costs these two statements and ``COMMIT`` (or ``ROLLBACK``),
without SQLAlchemy's isolation level switch. With autocommit off for the whole
transaction, statements after an implicit commit (DDL, ``TRUNCATE``) still run
in a transaction that a rollback undoes. A user-set ``isolation_level`` keeps
the engine out of AUTOCOMMIT and SQLAlchemy's own transaction.

The statements a connection sent are read from the server's per session
``Com_*`` counters, all queries run on the one pooled connection.
"""

import asyncio
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Dict, Optional

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncTransaction

import ormar
from ormar.databases.connection import DatabaseConnection
from tests.lifespan import init_tests
from tests.settings import ASYNC_DATABASE_URL, DATABASE_URL, MYSQL_DRIVER, create_config

pytestmark = pytest.mark.skipif(
    not DATABASE_URL.startswith("mysql"), reason="MySQL transactions"
)

# drivers other than asyncmy roll back every returned connection, which would
# show in the counters; asyncmy keeps its pool reset, which has to see the
# connection idle after a transaction
POOL_OPTIONS: Dict[str, Any] = (
    {} if MYSQL_DRIVER == "asyncmy" else {"pool_reset_on_return": None}
)
base_ormar_config = create_config(pool_size=1, max_overflow=0, **POOL_OPTIONS)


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
TRUNCATE = "TRUNCATE TABLE mysql_tx_ledgers"


class Rollback(Exception):
    pass


async def on_driver(database: DatabaseConnection, sql: str) -> list:
    """
    Run a statement on the pooled driver connection: one run through
    SQLAlchemy begins its transaction, which ends with a ``ROLLBACK``.
    """
    async with database.engine.connect() as conn:
        raw = await conn.get_raw_connection()
        assert raw.driver_connection is not None
        async with raw.driver_connection.cursor() as cursor:
            await cursor.execute(sql)
            return list(await cursor.fetchall())


async def pooled_autocommit(database: DatabaseConnection) -> int:
    assert database.engine.pool.checkedout() == 0  # type: ignore[attr-defined]
    return (await on_driver(database, "SELECT @@autocommit"))[0][0]


@asynccontextmanager
async def statements_sent(database: DatabaseConnection) -> AsyncIterator[dict]:
    """Counts of the transaction statements sent in the block, zeros left out."""
    names = ", ".join(f"'{name}'" for name in COUNTERS)
    show = f"SHOW SESSION STATUS WHERE Variable_name IN ({names})"
    sent: Dict[str, int] = {}
    before = dict(await on_driver(database, show))
    yield sent
    after = dict(await on_driver(database, show))
    for name in COUNTERS:
        if after[name] != before[name]:
            sent[name] = int(after[name]) - int(before[name])


async def autocommit(conn: AsyncConnection) -> Optional[int]:
    return (await conn.exec_driver_sql("SELECT @@autocommit")).scalar()


async def names() -> list:
    return sorted(ledger.name for ledger in await Ledger.objects.all())


async def names_seen_elsewhere() -> list:
    async with base_ormar_config.engine.connect() as conn:
        result = await conn.execute(sa.select(Ledger.ormar_config.table.c.name))
        return sorted(row[0] for row in result)


async def kill(thread: int) -> None:
    async with base_ormar_config.engine.connect() as conn:
        await conn.exec_driver_sql(f"KILL {thread}")


@pytest_asyncio.fixture()
async def database():
    async with base_ormar_config.database as database:
        await Ledger.objects.delete(each=True)
        yield database


@pytest.mark.asyncio
async def test_commit_switches_autocommit_off_and_on(database):
    async with statements_sent(database) as sent:
        async with database.transaction():
            await Ledger.objects.create(name="kept")
    assert sent == {"Com_set_option": 2, "Com_commit": 1}
    assert await names() == ["kept"]
    assert await pooled_autocommit(database) == 1


@pytest.mark.asyncio
async def test_rollback_switches_autocommit_off_and_on(database):
    async with statements_sent(database) as sent:
        with pytest.raises(Rollback):
            async with database.transaction():
                await Ledger.objects.create(name="dropped")
                raise Rollback()
    assert sent == {"Com_set_option": 2, "Com_rollback": 1}
    assert await names() == []
    assert await pooled_autocommit(database) == 1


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
        "Com_set_option": 2,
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
async def test_transaction_runs_with_autocommit_off(database):
    async with database.transaction():
        await Ledger.objects.create(name="pending")
        assert await autocommit(database.get_transaction_connection()) == 0
        assert await names_seen_elsewhere() == []
    assert await names_seen_elsewhere() == ["pending"]


@pytest.mark.asyncio
async def test_rollback_after_truncate_undoes_later_writes(database):
    await Ledger.objects.create(name="before")
    with pytest.raises(Rollback):
        async with database.transaction():
            await Ledger.objects.create(name="truncated")
            await database.get_transaction_connection().exec_driver_sql(TRUNCATE)
            await Ledger.objects.create(name="after truncate")
            raise Rollback()
    assert await names() == []
    assert await pooled_autocommit(database) == 1


@pytest.mark.asyncio
async def test_rollback_after_ddl_undoes_later_writes(database):
    with pytest.raises(Rollback):
        async with database.transaction():
            await Ledger.objects.create(name="committed by ddl")
            conn = database.get_transaction_connection()
            await conn.exec_driver_sql("CREATE TABLE mysql_tx_scratch (id INT)")
            await conn.exec_driver_sql("DROP TABLE mysql_tx_scratch")
            await Ledger.objects.create(name="after ddl")
            raise Rollback()
    assert await names() == ["committed by ddl"]
    assert await pooled_autocommit(database) == 1


@pytest.mark.asyncio
async def test_savepoints_after_implicit_commit(database):
    async with database.transaction():
        await database.get_transaction_connection().exec_driver_sql(TRUNCATE)
        async with database.transaction():
            await Ledger.objects.create(name="released")
        with pytest.raises(Rollback):
            async with database.transaction():
                await Ledger.objects.create(name="rolled back")
                raise Rollback()
    assert await names() == ["released"]
    with pytest.raises(Rollback):
        async with database.transaction():
            await database.get_transaction_connection().exec_driver_sql(TRUNCATE)
            async with database.transaction():
                await Ledger.objects.create(name="released, outer rolled back")
            raise Rollback()
    assert await names() == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("database")
async def test_force_rollback_undoes_writes_after_truncate():
    await Ledger.objects.create(name="truncated")
    table = Ledger.ormar_config.table
    database = DatabaseConnection(
        ASYNC_DATABASE_URL, force_rollback=True, pool_size=1, max_overflow=0
    )
    async with database:
        conn = database.get_transaction_connection()
        await conn.exec_driver_sql(TRUNCATE)
        await conn.execute(table.insert().values(name="after truncate"))
        async with database.transaction():
            await conn.execute(table.insert().values(name="savepoint"))
        assert await autocommit(conn) == 0
    assert await names_seen_elsewhere() == []


@pytest.mark.asyncio
async def test_connection_is_in_autocommit_after_transactions(database):
    async with database.transaction():
        await Ledger.objects.create(name="committed")
    assert await pooled_autocommit(database) == 1
    with pytest.raises(Rollback):
        async with database.transaction():
            raise Rollback()
    assert await pooled_autocommit(database) == 1
    async with database.transaction(force_rollback=True):
        await Ledger.objects.create(name="forced rollback")
    assert await pooled_autocommit(database) == 1
    async with statements_sent(database) as sent:
        await Ledger.objects.create(name="standalone")
    # SQLAlchemy without native execution ends its own transaction with a
    # ROLLBACK, which the autocommit connection ignores
    assert not {"Com_begin", "Com_commit", "Com_set_option"} & set(sent)
    assert await names_seen_elsewhere() == ["committed", "standalone"]


@pytest.mark.asyncio
async def test_cancelled_transaction_restores_autocommit(database):
    started = asyncio.Event()

    async def wait_in_transaction():
        async with database.transaction():
            await Ledger.objects.create(name="cancelled")
            started.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(wait_in_transaction())
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await pooled_autocommit(database) == 1
    assert await names() == []


@pytest.mark.asyncio
async def test_failed_commit_drops_the_connection(database):
    with pytest.raises(sa.exc.OperationalError):
        async with database.transaction():
            await Ledger.objects.create(name="lost")
            conn = database.get_transaction_connection()
            await kill((await conn.exec_driver_sql("SELECT CONNECTION_ID()")).scalar())
    assert database.get_transaction_connection() is None
    assert await pooled_autocommit(database) == 1
    assert await names() == []


@pytest.mark.asyncio
async def test_failed_autocommit_restore_drops_the_connection(database, monkeypatch):
    commit = AsyncTransaction.commit
    threads = []

    async def commit_then_lose_connection(transaction):
        await commit(transaction)
        await kill(threads[0])

    with pytest.raises(database.dialect.loaded_dbapi.OperationalError):
        async with database.transaction():
            conn = database.get_transaction_connection()
            thread = await conn.exec_driver_sql("SELECT CONNECTION_ID()")
            threads.append(thread.scalar())
            await Ledger.objects.create(name="committed")
            monkeypatch.setattr(AsyncTransaction, "commit", commit_then_lose_connection)
    monkeypatch.undo()
    assert await pooled_autocommit(database) == 1
    # the connection left with autocommit off was not returned to the pool
    assert (await on_driver(database, "SELECT CONNECTION_ID()"))[0][0] != threads[0]
    assert await names() == ["committed"]


@pytest.mark.asyncio
async def test_transaction_on_killed_connection_returns_it(database):
    await kill((await on_driver(database, "SELECT CONNECTION_ID()"))[0][0])
    with pytest.raises(sa.exc.OperationalError):
        await database.transaction().__aenter__()
    assert database.get_transaction_connection() is None
    assert await pooled_autocommit(database) == 1
    await Ledger.objects.create(name="after")
    assert await names() == ["after"]


@pytest.mark.asyncio
@pytest.mark.usefixtures("database")
async def test_user_autocommit_isolation_level_switches_autocommit():
    database = DatabaseConnection(
        ASYNC_DATABASE_URL,
        isolation_level="AUTOCOMMIT",
        pool_size=1,
        max_overflow=0,
        **POOL_OPTIONS,
    )
    table = Ledger.ormar_config.table
    async with database:
        assert database.autocommit_switch
        async with statements_sent(database) as sent:
            with pytest.raises(Rollback):
                async with database.transaction():
                    conn = database.get_transaction_connection()
                    await conn.execute(table.insert().values(name="rolled back"))
                    raise Rollback()
        assert sent == {"Com_set_option": 2, "Com_rollback": 1}
        assert await pooled_autocommit(database) == 1
    assert await names_seen_elsewhere() == []


@pytest.mark.asyncio
@pytest.mark.usefixtures("database")
async def test_user_isolation_level_keeps_sqlalchemy_transaction():
    table = Ledger.ormar_config.table
    database = DatabaseConnection(
        ASYNC_DATABASE_URL, isolation_level="READ COMMITTED", pool_size=1
    )
    async with database:
        assert not database.autocommit_switch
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
async def test_write_queued_behind_rollback_fails(database, monkeypatch):
    rolling_back = asyncio.Event()
    rollback = AsyncTransaction.rollback

    async def let_sibling_queue_then_roll_back(transaction):
        rolling_back.set()
        await asyncio.sleep(0)
        await rollback(transaction)

    async def sibling():
        await rolling_back.wait()
        await Ledger.objects.create(name="after rollback")

    monkeypatch.setattr(AsyncTransaction, "rollback", let_sibling_queue_then_roll_back)
    with pytest.raises(Rollback):
        async with database.transaction():
            sibling_task = asyncio.create_task(sibling())
            raise Rollback()
    monkeypatch.undo()
    with pytest.raises(sa.exc.SQLAlchemyError):
        await sibling_task
    assert await pooled_autocommit(database) == 1
    assert await names() == []
