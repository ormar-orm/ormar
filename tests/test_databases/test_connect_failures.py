"""
``connect()`` either connects or leaves nothing behind: a failing or stalled
connection of the pool opened up front, or a cancelled ``connect()``, leaves
the database disconnected with no connection checked out, so a retry connects.
"""

import asyncio
from typing import Any, List, cast

import pytest
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import QueuePool
from sqlalchemy.util import await_only

import ormar.databases.connection as connection_module
from ormar.databases.connection import DatabaseConnection
from tests.settings import ASYNC_DATABASE_URL

POOL_SIZE = 3


class ConnectFailure:
    """
    Replaces the dialect's ``connect`` so its ``failing_call``-th call fails
    (``mode="raise"``) or never answers (``mode="stall"``), as a connection
    the server or a proxy drops or holds; every other call connects. With
    ``mode="stall-until-cancelled"`` its cancellation ends in a driver error,
    as asyncmy's does.
    """

    def __init__(self, mode: str, failing_call: int) -> None:
        self.mode = mode
        self.failing_call = failing_call
        self.calls = 0
        self.pools: List[Any] = []

    def patch(self, monkeypatch: pytest.MonkeyPatch) -> None:
        dialect_class = type(make_url(ASYNC_DATABASE_URL).get_dialect()())
        original = dialect_class.connect
        failure = self

        def connect(dialect: Any, *args: Any, **kwargs: Any) -> Any:
            failure.calls += 1
            if failure.calls != failure.failing_call:
                return original(dialect, *args, **kwargs)
            if failure.mode != "raise":
                try:
                    await_only(asyncio.Event().wait())
                except asyncio.CancelledError:
                    if failure.mode == "stall":
                        raise
                    raise OSError("Cancelled during execution") from None
            raise ConnectionError("rejected SSL upgrade")

        monkeypatch.setattr(dialect_class, "connect", connect)


def pool_of(engine: AsyncEngine) -> QueuePool:
    return cast(QueuePool, engine.sync_engine.pool)


async def connect_with(failure: ConnectFailure, database: DatabaseConnection) -> Any:
    if failure.mode == "stall":
        return await asyncio.wait_for(database.connect(), timeout=0.5)
    return await database.connect()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "mode, error, message",
    [
        ("raise", ConnectionError, "rejected SSL upgrade"),
        ("stall", TimeoutError, "^$"),
    ],
    ids=["failing-connection", "cancelled-while-a-connection-stalls"],
)
@pytest.mark.parametrize("failing_call", [1, 2, POOL_SIZE])
async def test_failed_connect_leaves_nothing_open(
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    error: type,
    message: str,
    failing_call: int,
) -> None:
    failure = ConnectFailure(mode=mode, failing_call=failing_call)
    failure.patch(monkeypatch=monkeypatch)
    database = DatabaseConnection(ASYNC_DATABASE_URL, pool_size=POOL_SIZE)
    engines: List[AsyncEngine] = []

    def recording_create_async_engine(*args: Any, **kwargs: Any) -> AsyncEngine:
        engines.append(create_async_engine(*args, **kwargs))
        return engines[-1]

    monkeypatch.setattr(
        connection_module, "create_async_engine", recording_create_async_engine
    )
    with pytest.raises(error, match=message):
        await connect_with(failure=failure, database=database)
    assert not database.is_connected
    assert database.native_backend is None
    assert [pool_of(engine=engine).checkedout() for engine in engines] == [0] * len(
        engines
    )
    # a disconnect of the failed database does nothing
    await database.disconnect()

    monkeypatch.undo()
    async with database:
        assert pool_of(engine=database.engine).checkedin() == POOL_SIZE
        assert pool_of(engine=database.engine).checkedout() == 0


@pytest.mark.asyncio
async def test_failed_force_rollback_begin_leaves_nothing_open(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def failing_begin(*args: Any, **kwargs: Any) -> None:
        raise ConnectionError("lost while beginning")

    database = DatabaseConnection(
        ASYNC_DATABASE_URL, force_rollback=True, pool_size=POOL_SIZE
    )
    monkeypatch.setattr(database, "begin_transaction", failing_begin)
    with pytest.raises(ConnectionError, match="lost while beginning"):
        await database.connect()
    assert not database.is_connected
    assert database.get_transaction_connection() is None

    monkeypatch.undo()
    async with database:
        assert database.get_transaction_connection() is not None
    assert database.get_transaction_connection() is None


@pytest.mark.asyncio
async def test_failed_force_rollback_end_disconnects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    database = DatabaseConnection(
        ASYNC_DATABASE_URL, force_rollback=True, pool_size=POOL_SIZE
    )
    await database.connect()
    engine = database.engine
    transaction = database._global_transaction
    assert transaction is not None
    rollback = transaction.__aexit__

    async def failing_rollback(*args: Any) -> None:
        await rollback(*args)
        raise ConnectionError("lost while rolling back")

    monkeypatch.setattr(transaction, "__aexit__", failing_rollback)
    with pytest.raises(ConnectionError, match="lost while rolling back"):
        await database.disconnect()
    assert not database.is_connected
    assert pool_of(engine=engine).checkedin() == 0
    async with database:
        assert database.engine is not engine


@pytest.mark.asyncio
async def test_concurrent_connects_open_one_pool() -> None:
    database = DatabaseConnection(ASYNC_DATABASE_URL, pool_size=POOL_SIZE)
    engines = []

    async def connect() -> None:
        await database.connect()
        engines.append(database.engine)

    try:
        await asyncio.gather(connect(), connect())
        assert engines[0] is engines[1]
        assert pool_of(engine=database.engine).checkedin() == POOL_SIZE
    finally:
        await database.disconnect()


def test_connect_lock_works_in_each_event_loop() -> None:
    database = DatabaseConnection(ASYNC_DATABASE_URL, pool_size=POOL_SIZE)

    async def contended_connect() -> bool:
        await asyncio.gather(database.connect(), database.connect())
        connected = database.is_connected
        await database.disconnect()
        return connected

    assert [asyncio.run(contended_connect()) for _ in range(2)] == [True, True]


@pytest.mark.asyncio
@pytest.mark.parametrize("force_rollback", [False, True])
@pytest.mark.parametrize("mode", ["stall", "stall-until-cancelled"])
async def test_disconnect_stops_a_connect_that_stalls(
    monkeypatch: pytest.MonkeyPatch, mode: str, force_rollback: bool
) -> None:
    # the second connection never answers, the first one is open meanwhile
    failure = ConnectFailure(mode=mode, failing_call=2)
    failure.patch(monkeypatch=monkeypatch)
    database = DatabaseConnection(
        ASYNC_DATABASE_URL, pool_size=POOL_SIZE, force_rollback=force_rollback
    )
    connecting = asyncio.create_task(database.connect())
    while failure.calls < 2:
        await asyncio.sleep(0.01)
    engine = database.engine
    await asyncio.wait_for(database.disconnect(), timeout=5)
    with pytest.raises(ConnectionError, match="disconnect\\(\\) stopped connect"):
        await connecting
    assert not database.is_connected
    assert database.get_transaction_connection() is None
    assert pool_of(engine=engine).checkedout() == 0
    monkeypatch.undo()
    async with database:
        assert database.is_connected


@pytest.mark.asyncio
async def test_second_disconnect_stops_a_connect_that_ignored_the_first(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stalled = asyncio.Event()

    async def ignores_one_cancellation() -> None:
        stalled.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await asyncio.Event().wait()

    database = DatabaseConnection(ASYNC_DATABASE_URL, pool_size=POOL_SIZE)
    monkeypatch.setattr(database, "_open_min_connections", ignores_one_cancellation)
    connecting = asyncio.create_task(database.connect())
    await stalled.wait()
    with pytest.raises(TimeoutError):
        await asyncio.wait_for(database.disconnect(), timeout=0.2)
    await asyncio.wait_for(database.disconnect(), timeout=5)
    with pytest.raises(ConnectionError, match="disconnect\\(\\) stopped connect"):
        await connecting
    assert not database.is_connected


@pytest.mark.asyncio
async def test_stopped_connect_of_a_task_cancelled_before(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stalled = asyncio.Event()

    async def stall() -> None:
        stalled.set()
        await asyncio.Event().wait()

    database = DatabaseConnection(ASYNC_DATABASE_URL, pool_size=POOL_SIZE)
    monkeypatch.setattr(database, "_open_min_connections", stall)

    async def connect_after_a_handled_cancellation() -> None:
        # as a TaskGroup that failed leaves its task up to Python 3.12
        asyncio.current_task().cancel()  # type: ignore[union-attr]
        with pytest.raises(asyncio.CancelledError):
            await asyncio.sleep(0)
        await database.connect()

    connecting = asyncio.create_task(connect_after_a_handled_cancellation())
    await stalled.wait()
    await asyncio.wait_for(database.disconnect(), timeout=5)
    with pytest.raises(ConnectionError, match="disconnect\\(\\) stopped connect"):
        await connecting
