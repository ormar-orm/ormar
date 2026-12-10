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
from typing import Any, Dict, List, Tuple, Type

import pytest
import sqlalchemy
from sqlalchemy import event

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


async def run_loops(
    model: Type[ormar.Model], loops: int, nested: bool
) -> Tuple[int, Dict[str, int]]:
    """
    Start the loops, let as many enter their body at once as can (a loop
    waiting for a connection does not), then run one query in every body.
    """
    entered = asyncio.Semaphore(0)
    go = asyncio.Event()

    async def loop() -> None:
        async for _ in model.objects.iterate():
            entered.release()
            await go.wait()
            if nested:
                assert len([tune async for tune in model.objects.iterate()]) == ROWS
            else:
                assert await model.objects.count() == ROWS
            return

    tasks = [asyncio.create_task(loop()) for _ in range(loops)]
    at_once = 0
    with contextlib.suppress(TimeoutError):
        for _ in range(loops):
            await asyncio.wait_for(entered.acquire(), 0.5)
            at_once += 1
    go.set()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    names = [
        type(result).__name__ if isinstance(result, BaseException) else "ok"
        for result in results
    ]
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
        pool_size=pool_size, max_overflow=0, pool_timeout=2, min_connections=0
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
    database = DatabaseConnection(ASYNC_DATABASE_URL, native_execution=False)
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
