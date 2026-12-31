"""
``iterate()`` outside a transaction reads from a pool of its own
(``iterate_pool_size`` connections plus as many overflow ones), so queries in
the loop body, on the main pool, never wait for connections the loops hold. A
nested ``iterate()`` in a loop body takes a second connection of that pool and
times out when the loops hold all of it. SQLite, which reads the rows at once
outside a transaction, streams here too.
"""

import asyncio
import contextlib
from typing import Any, Callable, Dict, List, Optional, Tuple, Type

import pytest
import sqlalchemy
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncEngine

import ormar
from ormar import DatabaseConnection
from tests.lifespan import init_tests
from tests.settings import ASYNC_DATABASE_URL, create_config
from tests.test_databases.test_native_execution import sqlalchemy_path

base_ormar_config = create_config()
ROWS = 5


class Tune(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="iterate_pool_tunes")

    id: int = ormar.Integer(primary_key=True)


create_test_database = init_tests(base_ormar_config)


async def seed() -> None:
    async with base_ormar_config.database:
        await Tune.objects.delete(each=True)
        await Tune.objects.bulk_create(
            [Tune(id=tune_id) for tune_id in range(1, ROWS + 1)]
        )


def tunes_on(database: DatabaseConnection) -> Type[ormar.Model]:
    """The tunes table as a model of another database connection."""

    class PooledTune(ormar.Model):
        ormar_config = ormar.OrmarConfig(
            database=database,
            metadata=sqlalchemy.MetaData(),
            tablename="iterate_pool_tunes",
        )

        id: int = ormar.Integer(primary_key=True)

    return PooledTune


def on_pool_wait(engine: AsyncEngine, callback: Callable[[], None]) -> None:
    """Call back whenever a task starts to wait for a connection of a full pool."""
    queue: Any = engine.pool._pool  # type: ignore[attr-defined]
    get = queue.get

    def announcing_get(block: bool = True, timeout: Optional[float] = None) -> Any:
        if block:
            callback()
        return get(block, timeout)

    queue.get = announcing_get


async def run_loops(
    model: Type[ormar.Model], loops: int, nested: bool
) -> Tuple[int, Dict[str, int]]:
    """
    Start the loops and let each enter its body or start to wait for a
    connection, then run one query in every body. The loops that entered keep
    their connections until all their queries ended, so no query gets a
    connection another loop gave back. Fails at once when the loops took
    connections of the main pool although there is a pool for them.
    """
    database = model.ormar_config.database
    settled = asyncio.Semaphore(0)
    go = asyncio.Event()
    all_queried = asyncio.Event()
    entered = queried = at_once = 0

    async def loop() -> None:
        nonlocal entered, queried
        async for _ in model.objects.iterate():
            entered += 1
            settled.release()
            await go.wait()
            try:
                if nested:
                    assert len([tune async for tune in model.objects.iterate()]) == ROWS
                else:
                    assert await model.objects.count() == ROWS
            finally:
                queried += 1
                if queried == at_once:
                    all_queried.set()
                await all_queried.wait()
            return

    async def outcome() -> str:
        try:
            await loop()
        except Exception as error:
            return type(error).__name__
        return "ok"

    for engine in filter(None, (database.engine, database.iterate_engine)):
        on_pool_wait(engine=engine, callback=settled.release)
    async with asyncio.TaskGroup() as group:
        tasks = [group.create_task(outcome()) for _ in range(loops)]
        for _ in range(loops):
            await settled.acquire()
        on_main_pool = database.engine.pool.checkedout()  # type: ignore[attr-defined]
        assert database.iterate_engine is None or on_main_pool == 0
        at_once = entered
        go.set()
    names = [task.result() for task in tasks]
    return at_once, {name: names.count(name) for name in sorted(set(names))}


# pool_size, iterate_pool_size (None: default), loops, nested
# -> (loops in their body at once, outcomes), SQLite (no iterate pool) aside
CASES = {
    "pool-1-one-loop": ((1, None, 1, False), (1, {"ok": 1})),
    "pool-1-two-loops": ((1, None, 2, False), (2, {"ok": 2})),
    "pool-2-two-loops": ((2, None, 2, False), (2, {"ok": 2})),
    "pool-2-ten-loops": ((2, None, 10, False), (10, {"ok": 10})),
    "default-iterate-pool-holds-ten": ((2, None, 12, False), (10, {"ok": 12})),
    "nested-with-room": ((1, 1, 1, True), (1, {"ok": 1})),
    "nested-iterate-pool-full": ((1, 1, 2, True), (2, {"TimeoutError": 2})),
    # iterate_pool_size=0: iterate() reads on the main pool
    "no-iterate-pool-pool-1-one-loop": ((1, 0, 1, False), (1, {"TimeoutError": 1})),
    "no-iterate-pool-pool-2-one-loop": ((2, 0, 1, False), (1, {"ok": 1})),
}


@pytest.fixture(params=["native", "sqlalchemy"])
def execution_path(request: pytest.FixtureRequest) -> Any:
    return request.param


@pytest.mark.asyncio
@pytest.mark.parametrize("name", list(CASES))
async def test_iterate_pool(
    execution_path: str, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    (pool_size, iterate_pool_size, loops, nested), expected = CASES[name]
    options: Dict[str, Any] = dict(
        pool_size=pool_size,
        max_overflow=0,
        # short only where the wait cannot end otherwise
        pool_timeout=0.2 if "TimeoutError" in expected[1] else 30,
        min_connections=0,
    )
    if iterate_pool_size is not None:
        options["iterate_pool_size"] = iterate_pool_size
    database = DatabaseConnection(ASYNC_DATABASE_URL, **options)
    monkeypatch.setattr(database.rules, "buffered_iterate", False)
    model = tunes_on(database=database)
    await seed()
    async with database:
        assert (database.iterate_engine is None) == (iterate_pool_size == 0)
        context = (
            sqlalchemy_path(database)
            if execution_path == "sqlalchemy"
            else contextlib.nullcontext()
        )
        with context:
            async with asyncio.timeout(60):  # a hang fails instead of blocking
                result = await run_loops(model=model, loops=loops, nested=nested)
    assert result == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "listened, sees_iterate",
    [("iterate_engine", True), ("engine", False)],
    ids=["iterate-engine", "main-engine"],
)
async def test_iterate_runs_on_the_iterate_engine(
    listened: str, sees_iterate: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    database = DatabaseConnection(
        ASYNC_DATABASE_URL, native_execution=False, min_connections=0
    )
    monkeypatch.setattr(database.rules, "buffered_iterate", False)
    model = tunes_on(database=database)
    statements: List[str] = []

    def record(
        connection: Any,
        cursor: Any,
        statement: str,
        parameters: Any,
        context: Any,
        executemany: bool,
    ) -> None:
        statements.append(statement.split()[0].upper())

    await seed()
    async with database:
        engine = getattr(database, listened)
        event.listen(engine.sync_engine, "before_cursor_execute", record)
        assert len([tune async for tune in model.objects.iterate()]) == ROWS
    assert ("SELECT" in statements) is sees_iterate
