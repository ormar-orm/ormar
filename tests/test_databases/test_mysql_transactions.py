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
from unittest.mock import MagicMock

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncTransaction

import ormar
from ormar.databases import connection as connection_module
from ormar.databases.connection import DatabaseConnection
from ormar.databases.native.adapters.base import execute_mutex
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
    broken_mutex = MagicMock()
    broken_mutex.__aenter__.side_effect = RuntimeError("restore failed")
    original_execute_mutex = connection_module.execute_mutex
    execute_mutex_calls = 0

    def fail_autocommit_restore(raw):
        nonlocal execute_mutex_calls
        execute_mutex_calls += 1
        if execute_mutex_calls == 1:
            return original_execute_mutex(raw)
        return broken_mutex

    thread = (await on_driver(database, "SELECT CONNECTION_ID()"))[0][0]
    with pytest.raises(RuntimeError, match="restore failed"):
        async with database.transaction():
            monkeypatch.setattr(
                connection_module, "execute_mutex", fail_autocommit_restore
            )
            await Ledger.objects.create(name="committed")
    monkeypatch.undo()
    assert await pooled_autocommit(database) == 1
    # the connection left with autocommit off was not returned to the pool
    assert (await on_driver(database, "SELECT CONNECTION_ID()"))[0][0] != thread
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
async def test_write_after_rollback_by_sharing_task_is_rolled_back(
    database, monkeypatch
):
    rolled_back = asyncio.Event()
    written = asyncio.Event()
    rollback = AsyncTransaction.rollback
    release = database.release_transaction_connection

    async def rollback_then_let_sibling_write(transaction):
        await rollback(transaction)
        rolled_back.set()

    async def release_after_sibling_write(connection, *, ended, raise_errors):
        await written.wait()
        await release(connection, ended=ended, raise_errors=raise_errors)

    async def sibling():
        await rolled_back.wait()
        try:
            await Ledger.objects.create(name="after rollback")
        finally:
            written.set()

    async def failing():
        raise Rollback()

    monkeypatch.setattr(AsyncTransaction, "rollback", rollback_then_let_sibling_write)
    monkeypatch.setattr(
        database, "release_transaction_connection", release_after_sibling_write
    )
    with pytest.raises(Rollback):
        async with database.transaction():
            await asyncio.gather(failing(), sibling())
    monkeypatch.undo()
    assert await pooled_autocommit(database) == 1
    assert await names() == []


@pytest.mark.parametrize("rollback", (False, True), ids=("commit", "rollback"))
@pytest.mark.asyncio
async def test_transaction_completion_waits_for_native_statement_lock(
    database, monkeypatch, rollback
):
    transaction = database.transaction()
    await transaction.__aenter__()
    connection = database.get_transaction_connection()
    assert connection is not None
    raw = await connection.get_raw_connection()

    completion_started = asyncio.Event()
    method_name = "rollback" if rollback else "commit"
    original = getattr(AsyncTransaction, method_name)

    async def record_completion(current: AsyncTransaction) -> None:
        completion_started.set()
        await original(current)

    monkeypatch.setattr(AsyncTransaction, method_name, record_completion)
    exit_args = (Rollback, Rollback(), None) if rollback else (None, None, None)
    async with execute_mutex(raw):
        completion = asyncio.create_task(transaction.__aexit__(*exit_args))
        await asyncio.sleep(0.01)
        completed_while_locked = completion_started.is_set()

    await completion
    assert not completed_while_locked
