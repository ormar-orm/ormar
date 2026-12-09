"""
MySQL streams an ``iterate()`` result off the connection as it is read. Another
statement on the same connection makes the driver drop the unread rows, so the
iterator raises ``IterateInterruptedError`` at its next row instead of ending
early. Other backends read every row in the same scenarios.
"""

import asyncio
import contextlib
from typing import Any, AsyncIterator, Callable, List, Tuple

import pytest
import pytest_asyncio

import ormar
from ormar.databases.native.adapters.base import ITERATE_BATCH_SIZE
from ormar.databases.query_executor import OPEN_STREAMS, QueryExecutor, cut_stream
from ormar.exceptions import IterateInterruptedError
from tests.lifespan import init_tests
from tests.settings import DATABASE_URL, create_config
from tests.test_databases.test_native_execution import sqlalchemy_path

base_ormar_config = create_config()
IS_MYSQL = DATABASE_URL.startswith("mysql")
IS_SQLITE = DATABASE_URL.startswith("sqlite")
BACKEND = DATABASE_URL.split(":")[0]
ROWS = 2 * ITERATE_BATCH_SIZE + 50


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="open_stream_tracks")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


create_test_database = init_tests(base_ormar_config)


async def loop(body: Callable[[Track], Any], limit: int = ROWS) -> int:
    seen = 0
    async for track in Track.objects.filter(id__lte=limit).order_by("id").iterate():
        seen += 1
        await body(track)
    return seen


async def update(track: Track) -> None:
    await track.update(name="updated")


async def update_each(limit: int = ROWS) -> int:
    return await loop(update, limit=limit)


async def update_short_result() -> int:
    return await update_each(limit=ITERATE_BATCH_SIZE // 2)


async def update_one_full_batch() -> int:
    return await update_each(limit=ITERATE_BATCH_SIZE)


async def update_two_full_batches() -> int:
    return await update_each(limit=2 * ITERATE_BATCH_SIZE)


async def read_all() -> int:
    seen = 0
    async for _ in Track.objects.iterate():
        seen += 1
        await asyncio.sleep(0)
    return seen


async def count_meanwhile() -> int:
    await asyncio.sleep(0)
    await asyncio.sleep(0)
    return await Track.objects.count()


def named(result: Any) -> Any:
    return type(result).__name__ if isinstance(result, Exception) else result


async def gather_count() -> List[Any]:
    results = await asyncio.gather(
        read_all(), count_meanwhile(), return_exceptions=True
    )
    return [named(result) for result in results]


async def nested_iterate() -> List[int]:
    inner: List[int] = []

    async def read_inner_once(track: Track) -> None:
        inner.extend([] if inner else [await read_all()])

    return [await loop(read_inner_once), *inner]


async def update_in_savepoint(track: Track) -> None:
    async with base_ormar_config.database.transaction():
        await track.update(name="savepoint")


async def savepoint_in_loop() -> int:
    return await loop(update_in_savepoint)


async def read_to_end_then_count() -> List[int]:
    return [await read_all(), await Track.objects.count()]


async def aclosing_break_then_count() -> int:
    async with contextlib.aclosing(Track.objects.iterate()) as tracks:
        async for _ in tracks:
            break
    return await Track.objects.count()


async def break_then_count() -> int:
    async for _ in Track.objects.iterate():
        break
    return await Track.objects.count()


async def exception_then_count() -> int:
    with contextlib.suppress(ValueError):
        async for _ in Track.objects.iterate():
            raise ValueError("loop body")
    return await Track.objects.count()


async def update_then_break() -> int:
    async for track in Track.objects.iterate():
        await track.update(name="updated")
        break
    return await Track.objects.count()


async def cancel_in_loop_then_count() -> int:
    entered = asyncio.Event()

    async def wait_in_loop() -> None:
        # closed by the cancellation itself, not later by the garbage collector
        async with contextlib.aclosing(Track.objects.iterate()) as tracks:
            async for _ in tracks:
                entered.set()
                await asyncio.Event().wait()

    task = asyncio.create_task(wait_in_loop())
    await entered.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    return await Track.objects.count()


INTERRUPTED = IterateInterruptedError.__name__
CLOSED = "OperationalError"
# outside a transaction, statements after a loop left with break or an
# exception still run on the connection of iterate(); aiosqlite through
# SQLAlchemy finds it closed (as before the stream guard)
LEFT_LOOP = {"break-then-count", "exception-then-count", "update-then-break"}
# scenario -> (result on MySQL, result on other backends)
SCENARIOS = {
    "update-in-loop": (update_each, INTERRUPTED, ROWS),
    "update-short-result": (update_short_result, 50, 50),
    "update-one-full-batch": (update_one_full_batch, 100, 100),
    # the end of the result is only read with the second batch, after the
    # first update cut the stream: nothing was lost, but the iterator cannot
    # tell
    "update-two-full-batches": (update_two_full_batches, INTERRUPTED, 200),
    "nested-iterate": (nested_iterate, INTERRUPTED, [ROWS, ROWS]),
    "savepoint-in-loop": (savepoint_in_loop, INTERRUPTED, ROWS),
    "read-to-end-then-count": (read_to_end_then_count, [ROWS, ROWS], [ROWS, ROWS]),
    "aclosing-break-then-count": (aclosing_break_then_count, ROWS, ROWS),
    "break-then-count": (break_then_count, ROWS, ROWS),
    "exception-then-count": (exception_then_count, ROWS, ROWS),
    "update-then-break": (update_then_break, ROWS, ROWS),
    "cancel-in-loop-then-count": (cancel_in_loop_then_count, ROWS, ROWS),
}


async def outcome(scenario: Callable[[], Any]) -> Any:
    results = await asyncio.gather(scenario(), return_exceptions=True)
    return named(results[0])


async def run_isolated(scenario: Callable[[], Any], in_transaction: bool) -> Any:
    database = base_ormar_config.database

    async def run() -> Any:
        if not in_transaction:
            return await outcome(scenario)
        async with database.transaction(force_rollback=True):
            return await outcome(scenario)

    # a task of its own: statements after a ``break`` outside a transaction
    # still run on the iterator's connection until it is closed
    return await asyncio.create_task(run())


@pytest.fixture(params=["native", "sqlalchemy"])
def execution_path(request: pytest.FixtureRequest) -> Any:
    database = base_ormar_config.database
    context = (
        sqlalchemy_path(database)
        if request.param == "sqlalchemy"
        else contextlib.nullcontext()
    )
    with context:
        yield request.param


@pytest_asyncio.fixture
async def tracks() -> AsyncIterator[None]:
    async with base_ormar_config.database:
        await Track.objects.delete(each=True)
        await Track.objects.bulk_create(
            [Track(id=i, name="track") for i in range(1, ROWS + 1)]
        )
        yield


@pytest.mark.usefixtures("tracks")
@pytest.mark.asyncio
@pytest.mark.parametrize("in_transaction", [False, True], ids=["no-tx", "tx"])
@pytest.mark.parametrize("name", list(SCENARIOS))
async def test_statement_during_iterate(
    execution_path: str, in_transaction: bool, name: str
) -> None:
    scenario, on_mysql, elsewhere = SCENARIOS[name]
    leaves_closed_connection = (
        IS_SQLITE
        and execution_path == "sqlalchemy"
        and not in_transaction
        and name in LEFT_LOOP
    )
    elsewhere = CLOSED if leaves_closed_connection else elsewhere
    result = await run_isolated(scenario=scenario, in_transaction=in_transaction)
    assert result == (on_mysql if IS_MYSQL else elsewhere)
    assert not OPEN_STREAMS


@pytest.mark.usefixtures("tracks")
@pytest.mark.asyncio
@pytest.mark.parametrize("in_transaction", [False, True], ids=["no-tx", "tx"])
async def test_concurrent_count_on_the_iterate_connection(
    execution_path: str, in_transaction: bool
) -> None:
    # outside a transaction count() takes a connection of its own; asyncpg
    # through SQLAlchemy refuses a statement while the stream reads (as before
    # the stream guard)
    on_postgres = [ROWS, "InterfaceError" if execution_path == "sqlalchemy" else ROWS]
    shared = {"mysql": [INTERRUPTED, ROWS], "postgresql": on_postgres}
    expected = shared.get(BACKEND, [ROWS, ROWS]) if in_transaction else [ROWS, ROWS]
    result = await run_isolated(scenario=gather_count, in_transaction=in_transaction)
    assert result == expected
    assert not OPEN_STREAMS


@pytest.mark.usefixtures("tracks")
@pytest.mark.asyncio
async def test_interrupted_loop_rolls_back_its_implicit_transaction() -> None:
    result = await run_isolated(scenario=update_each, in_transaction=False)
    updated = await Track.objects.filter(name="updated").count()
    assert (result, updated) == ((INTERRUPTED, 0) if IS_MYSQL else (ROWS, ROWS))


async def iterate_across_savepoint() -> int:
    async with contextlib.aclosing(Track.objects.iterate()) as tracks:
        async with base_ormar_config.database.transaction():
            await anext(tracks)
        return 1 + len([track async for track in tracks])


@pytest.mark.usefixtures("tracks")
@pytest.mark.asyncio
async def test_savepoint_exit_cuts_a_stream_started_inside(execution_path: str) -> None:
    result = await run_isolated(scenario=iterate_across_savepoint, in_transaction=True)
    assert result == (INTERRUPTED if IS_MYSQL else ROWS)
    assert not OPEN_STREAMS


FORCED = {
    "update-in-loop": (update_each, INTERRUPTED),
    "update-short-result": (update_short_result, 50),
    "read-to-end-then-count": (read_to_end_then_count, [ROWS, ROWS]),
    "aclosing-break-then-count": (aclosing_break_then_count, ROWS),
}


@pytest.mark.usefixtures("tracks")
@pytest.mark.asyncio
@pytest.mark.parametrize("name", list(FORCED))
async def test_guard_forced_on_any_backend(
    execution_path: str, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(base_ormar_config.database.rules, "unbuffered_streams", True)
    scenario, expected = FORCED[name]
    assert await run_isolated(scenario=scenario, in_transaction=True) == expected
    assert not OPEN_STREAMS


@pytest.mark.usefixtures("tracks")
@pytest.mark.asyncio
async def test_without_the_guard_every_row_is_read(
    execution_path: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(base_ormar_config.database.rules, "unbuffered_streams", False)
    result = await run_isolated(scenario=read_to_end_then_count, in_transaction=True)
    assert result == [ROWS, ROWS]


def full(start: int) -> List[int]:
    return list(range(start, start + ITERATE_BATCH_SIZE))


async def fake_batches(
    batches: List[List[int]], cut_before: int, connection: Any
) -> AsyncIterator[List[int]]:
    # cut_before == len(batches) cuts before the fetch that finds the end
    for index, batch in enumerate([*batches, []]):
        if index == cut_before:
            cut_stream(connection=connection)
        if batch:
            yield batch


async def read_guarded(
    batches: List[List[int]], cut_before: int, cut_at: int
) -> Tuple[List[int], bool]:
    connection = object()
    executor = QueryExecutor(connection=connection, unbuffered_streams=True)  # type: ignore[arg-type]
    token = object()
    OPEN_STREAMS[connection] = token  # type: ignore[index]
    seen: List[int] = []
    rows = executor._yield_rows(
        batches=fake_batches(
            batches=batches, cut_before=cut_before, connection=connection
        ),
        token=token,
    )
    try:
        async for row in rows:
            seen.append(row)
            if row == cut_at:
                cut_stream(connection=connection)  # type: ignore[arg-type]
    except IterateInterruptedError:
        return seen, True
    finally:
        executor._release_stream(token=token)
    return seen, False


THREE_FULL = [full(0), full(100), full(200)]
# batches, cut before fetch number, cut after yielding row, rows seen, raised
GUARD_CASES = {
    "empty": ([], -1, -1, [], False),
    "short": ([[1, 2]], -1, -1, [1, 2], False),
    "one-full-batch": ([full(0)], -1, -1, full(0), False),
    "full-then-short": ([full(0), [100]], -1, -1, full(0) + [100], False),
    "cut-before-first-fetch": ([full(0)], 0, -1, [], True),
    "cut-before-read-ahead": ([full(0), full(100), [200]], 1, -1, [], True),
    "cut-before-finding-the-end": ([full(0), full(100)], 2, -1, full(0), True),
    "cut-in-first-batch": ([full(0), full(100), [200]], -1, 0, [0], True),
    "cut-in-second-batch": ([*THREE_FULL, [300]], -1, 150, list(range(151)), True),
    "cut-after-end-read": ([full(0), [100]], -1, 0, full(0) + [100], False),
    "cut-in-last-full-batch": ([full(0), full(100)], -1, 150, list(range(200)), False),
    # the end is read with the batch after the next one: nothing would be
    # lost, but the iterator cannot tell
    "cut-before-last-full-batch": ([full(0), full(100)], -1, 50, list(range(51)), True),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("name", list(GUARD_CASES))
async def test_guard(name: str) -> None:
    batches, cut_before, cut_at, expected_rows, expected_raised = GUARD_CASES[name]
    seen, raised = await read_guarded(
        batches=batches, cut_before=cut_before, cut_at=cut_at
    )
    assert (seen, raised) == (expected_rows, expected_raised)
    assert not OPEN_STREAMS
