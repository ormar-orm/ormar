"""
Queries outside of a transaction take a pool connection without an SQLAlchemy
connection when their native statements commit on their own; one is opened
around it only when a statement needs it.
"""

import asyncio
import contextlib
import dataclasses
from typing import Any, AsyncIterator, Dict, cast

import pytest
import pytest_asyncio
import sqlalchemy as sa
from sqlalchemy import event, exc
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.pool import QueuePool
from sqlalchemy.util import await_only

import ormar
from ormar.databases.connection import DatabaseConnection
from ormar.databases.native.adapters import ADAPTERS
from tests.lifespan import init_tests
from tests.settings import ASYNC_DATABASE_URL, DATABASE_URL, create_config

base_ormar_config = create_config()
database = base_ormar_config.database
IS_POSTGRES = DATABASE_URL.startswith("postgresql")
IS_SQLITE = DATABASE_URL.startswith("sqlite")
# a level other than AUTOCOMMIT the backend accepts
ISOLATION_LEVEL = "SERIALIZABLE" if IS_SQLITE else "READ COMMITTED"


class Gadget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pooled_gadgets")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)


def pool() -> QueuePool:
    return cast(QueuePool, database.engine.sync_engine.pool)


def pool_queries(configured: DatabaseConnection) -> None:
    # off by default on SQLite only, where it works the same
    assert configured.native_backend is not None
    configured.native_backend = dataclasses.replace(
        configured.native_backend, pooled_queries=True
    )


@pytest_asyncio.fixture
async def gadgets() -> AsyncIterator[None]:
    async with database:
        pool_queries(configured=database)
        await Gadget.objects.delete(each=True)
        await Gadget.objects.create(id=1, name="first")
        yield
        assert pool().checkedout() == 0


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
async def test_native_query_runs_without_sqlalchemy_connection() -> None:
    async with database.get_query_executor() as executor:
        rows = await executor.fetch_all(query=Gadget.ormar_config.table.select())
        assert executor._connection is None
    assert [row["name"] for row in rows] == ["first"]
    assert await Gadget.objects.get(id=1) == Gadget(id=1, name="first")


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
async def test_statement_through_sqlalchemy_opens_a_connection() -> None:
    async with database.get_query_executor() as executor:
        value = await executor.fetch_val(query=sa.text("SELECT 7"))
        assert executor._connection is not None
    assert value == 7
    # the statement autocommitted
    async with database.get_query_executor() as executor:
        await executor.execute(query=sa.text("UPDATE pooled_gadgets SET name = 'raw'"))
    assert (await Gadget.objects.get(id=1)).name == "raw"


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
async def test_driver_error_is_translated() -> None:
    with pytest.raises(exc.IntegrityError):
        await Gadget.objects.create(id=1, name="duplicate")
    assert await Gadget.objects.count() == 1


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
async def test_interrupted_statement_invalidates_the_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert database.native_backend is not None
    adapter = database.native_backend.adapter
    raws = []

    async def interrupted(raw: Any, *args: Any, **kwargs: Any) -> None:
        raws.append(raw)
        raise asyncio.CancelledError()

    monkeypatch.setattr(adapter, "fetch_all", interrupted)
    with pytest.raises(asyncio.CancelledError):
        await Gadget.objects.all()
    monkeypatch.undo()
    (raw,) = raws
    assert not raw.is_valid
    assert await Gadget.objects.count() == 1


@pytest.mark.asyncio
async def test_failed_checkout_raises_sqlalchemy_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    failing = DatabaseConnection(ASYNC_DATABASE_URL, min_connections=0)
    async with failing:
        pool_queries(configured=failing)
        dialect = failing.engine.dialect

        def refuse(*args: Any, **kwargs: Any) -> None:
            raise dialect.loaded_dbapi.OperationalError("server is down")

        monkeypatch.setattr(type(dialect), "connect", refuse)
        with pytest.raises(exc.OperationalError, match="server is down"):
            await failing.get_query_executor().__aenter__()


@pytest.mark.parametrize(
    "options, pooled",
    [
        # SQLite waits for the rollback of every returned connection
        ({}, not IS_SQLITE),
        ({"native_execution": False}, False),
        # MySQL then waits for it too
        ({"pool_reset_on_return": "rollback"}, IS_POSTGRES),
        ({"isolation_level": ISOLATION_LEVEL}, IS_POSTGRES),
        ({"isolation_level": "AUTOCOMMIT"}, not IS_SQLITE),
        ({"execution_options": {"isolation_level": ISOLATION_LEVEL}}, IS_POSTGRES),
    ],
    ids=[
        "default",
        "sqlalchemy-path",
        "pool-rollback",
        "isolation-level",
        "autocommit",
        "isolation-level-execution-option",
    ],
)
@pytest.mark.asyncio
async def test_which_setups_check_out_on_their_own(
    options: Dict[str, Any], pooled: bool
) -> None:
    configured = DatabaseConnection(ASYNC_DATABASE_URL, min_connections=0, **options)
    async with configured:
        async with configured.get_query_executor() as executor:
            await executor.fetch_val(query=sa.select(sa.literal(1)))
            assert (executor._connection is None) is pooled


def test_only_asyncpg_statements_autocommit_outside_a_transaction() -> None:
    assert {
        name: adapter.autocommits_outside_transaction
        for name, adapter in ADAPTERS.items()
    } == {"asyncpg": True, "asyncmy": False, "aiosqlite": False}


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
async def test_write_with_isolation_level_execution_option_is_committed() -> None:
    configured = DatabaseConnection(
        ASYNC_DATABASE_URL,
        min_connections=0,
        execution_options={"isolation_level": ISOLATION_LEVEL},
    )
    async with configured:
        async with configured.get_query_executor() as executor:
            await executor.execute(
                query=Gadget.ormar_config.table.insert().values(id=2, name="second")
            )
    # read on another pool
    assert await Gadget.objects.count() == 2


def connected(calls: list) -> Any:
    def on_engine_connect(connection: Any) -> None:
        calls.append(connection)

    return on_engine_connect


async def query_with_listener(target: Any, before_connect: bool) -> None:
    calls: list = []
    listener = connected(calls=calls)
    configured = DatabaseConnection(ASYNC_DATABASE_URL, min_connections=0)
    if before_connect:
        event.listen(target, "engine_connect", listener)
    try:
        async with configured:
            if not before_connect:
                target = target or configured.engine.sync_engine
                event.listen(target, "engine_connect", listener)
            pool_queries(configured=configured)
            async with configured.get_query_executor() as executor:
                await executor.fetch_val(query=sa.select(sa.literal(1)))
                assert executor._connection is not None
                assert calls[-1] is executor._connection.sync_connection
    finally:
        event.remove(target, "engine_connect", listener)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "target, before_connect",
    [
        (None, False),
        (Engine, True),
        (Engine, False),
        (Connection, True),
        (Connection, False),
    ],
    ids=[
        "engine-after-connect",
        "class-before-connect",
        "class-after-connect",
        "connection-class-before-connect",
        "connection-class-after-connect",
    ],
)
async def test_engine_connect_listener_keeps_the_sqlalchemy_connection(
    target: Any, before_connect: bool
) -> None:
    await query_with_listener(target=target, before_connect=before_connect)


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
@pytest.mark.parametrize("name", ["reset", "checkin", "close"])
async def test_listener_of_a_returned_connection_keeps_the_sqlalchemy_one(
    name: str,
) -> None:
    def on_return(*args: Any) -> None:
        """May query the server, e.g. to close the cursors of the session."""

    event.listen(database.engine.sync_engine, name, on_return)
    async with database.get_query_executor() as executor:
        assert executor._connection is not None


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
@pytest.mark.parametrize("native", [True, False], ids=["native", "text"])
async def test_iterate_outside_a_transaction(native: bool) -> None:
    table = Gadget.ormar_config.table
    query = table.select() if native else sa.text("SELECT id, name FROM pooled_gadgets")

    async def names() -> list:
        async with database.get_query_executor() as executor:
            return [row["name"] async for row in executor.iterate(query=query)]

    cursor_needs_a_transaction: Any = (
        pytest.raises(exc.DBAPIError, match="outside of a transaction")
        if IS_POSTGRES
        else contextlib.nullcontext()
    )
    with cursor_needs_a_transaction:
        assert await names() == ["first"]


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["interrupted", "overflow", "text"])
async def test_cancelled_release_gives_the_connection_back(
    monkeypatch: pytest.MonkeyPatch, state: str
) -> None:
    releasing = asyncio.Event()

    def slow(close: Any) -> Any:
        def slow_close() -> None:
            releasing.set()
            await_only(asyncio.sleep(0.05))
            close()

        return slow_close

    async def query() -> None:
        async with database.get_query_executor() as executor:
            closed: Any = executor._raw
            if state == "interrupted":
                await executor._invalidate()
            elif state == "overflow":
                # the pool keeps none of its connections
                monkeypatch.setattr(pool(), "overflow", lambda: 1)
            else:
                await executor.fetch_val(query=sa.text("SELECT 1"))
                assert executor._connection is not None
                closed = executor._connection.sync_connection
            closed.close = slow(close=closed.close)

    task = asyncio.create_task(query())
    await asyncio.wait_for(releasing.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    await asyncio.sleep(0.2)
    assert pool().checkedout() == 0


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
@pytest.mark.parametrize("native", [True, False], ids=["native", "text"])
async def test_executor_used_after_its_block_is_closed(native: bool) -> None:
    async with database.get_query_executor() as executor:
        pass
    query = sa.select(sa.literal(1)) if native else sa.text("SELECT 1")
    with pytest.raises(exc.ResourceClosedError):
        await executor.fetch_val(query=query)


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
async def test_concurrent_statements_open_one_sqlalchemy_connection() -> None:
    async with database.get_query_executor() as executor:
        connections = await asyncio.gather(
            *(executor._sa_connection() for _ in range(5))
        )
    assert len(set(map(id, connections))) == 1


@pytest.mark.usefixtures("gadgets")
@pytest.mark.asyncio
async def test_interrupted_after_a_statement_through_sqlalchemy() -> None:
    async with database.get_query_executor() as executor:
        await executor.fetch_val(query=sa.text("SELECT 1"))
        await executor._invalidate()
        assert executor._connection is not None
        assert executor._connection.invalidated
    assert await Gadget.objects.count() == 1
