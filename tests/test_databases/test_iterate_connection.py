"""
``iterate()`` outside a transaction reads on a connection of its own, in a
transaction only it uses, and queries of the loop body run on other
connections and commit at once. A loop left early (``break``, an exception, an
iterator dropped unclosed) leaves nothing behind in the task, whenever and
wherever the iterator is closed. Inside a transaction iterate() and the loop
body share the transaction's connection.
"""

import asyncio
import contextlib
import gc
from typing import Any, AsyncIterator, Callable, Dict, List, Tuple

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import AsyncResult

import ormar
from ormar.databases.transaction import Transaction
from tests.lifespan import init_tests
from tests.settings import DATABASE_URL, create_config
from tests.test_databases.test_native_execution import sqlalchemy_path

base_ormar_config = create_config()
database = base_ormar_config.database
BACKEND = DATABASE_URL.split(":")[0]
ROWS = 250
INTERRUPTED = "IterateInterruptedError"


class Song(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="iterate_connection_songs")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


create_test_database = init_tests(base_ormar_config)


def named(result: Any) -> Any:
    return type(result).__name__ if isinstance(result, Exception) else result


async def settle() -> None:
    """Let the event loop close iterators dropped by the garbage collector."""
    gc.collect()
    for _ in range(5):
        await asyncio.sleep(0)


async def renamed(name: str) -> int:
    return await Song.objects.filter(name=name).count()


async def break_then_count() -> List[int]:
    async for _ in Song.objects.iterate():
        break
    at_once = await Song.objects.count()
    await settle()
    return [at_once, await Song.objects.count()]


async def exception_then_count() -> List[int]:
    counts = []
    try:
        async for _ in Song.objects.iterate():
            raise ValueError("loop body")
    except ValueError:
        counts.append(await Song.objects.count())
    await settle()
    return [*counts, await Song.objects.count()]


async def break_then_transaction() -> List[Any]:
    async for _ in Song.objects.iterate():
        break
    await settle()
    with contextlib.suppress(KeyError):
        async with database.transaction():
            await Song.objects.create(id=ROWS + 1, name="rolled back")
            raise KeyError("roll back")
    return [database.get_transaction_connection(), await renamed(name="rolled back")]


async def update_then_break() -> int:
    async for song in Song.objects.iterate():
        await song.update(name="updated")
        break
    await settle()
    return await renamed(name="updated")


async def update_then_exception() -> int:
    with contextlib.suppress(ValueError):
        async for song in Song.objects.iterate():
            await song.update(name="updated")
            raise ValueError("loop body")
    await settle()
    return await renamed(name="updated")


async def update_each() -> List[int]:
    seen = 0
    async for song in Song.objects.iterate():
        await song.update(name="updated")
        seen += 1
    return [seen, await renamed(name="updated")]


async def unclosed_then_count() -> List[int]:
    songs = Song.objects.iterate()
    await anext(songs)
    while_open = await Song.objects.count()
    await songs.aclose()
    return [while_open, await Song.objects.count()]


async def aclosing_break_then_count() -> int:
    async with contextlib.aclosing(Song.objects.iterate()) as songs:
        async for _ in songs:
            break
    return await Song.objects.count()


async def read_all() -> int:
    seen = 0
    async for _ in Song.objects.iterate():
        seen += 1
        await asyncio.sleep(0)
    return seen


async def nested_iterate() -> List[int]:
    outer = 0
    inner: List[int] = []
    async for _ in Song.objects.iterate():
        outer += 1
        if not inner:
            inner.append(await read_all())
    return [outer, *inner]


async def gather_two() -> List[Any]:
    results = await asyncio.gather(read_all(), read_all(), return_exceptions=True)
    return [named(result) for result in results]


async def body_sees_transaction() -> List[bool]:
    return [
        database.get_transaction_connection() is not None
        async for _ in Song.objects.filter(id=1).iterate()
    ]


async def cancel_then_count() -> int:
    entered = asyncio.Event()

    async def wait_in_loop() -> None:
        async for _ in Song.objects.iterate():
            entered.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(wait_in_loop())
    await entered.wait()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task
    await settle()
    return await Song.objects.count()


async def dropped_in_another_task() -> int:
    held: List[Any] = []

    async def start() -> None:
        songs = Song.objects.iterate()
        await anext(songs)
        held.append(songs)

    async def drop() -> None:
        held.clear()
        await settle()

    await start()
    await asyncio.create_task(drop())
    return await Song.objects.count()


# scenario -> (result outside a transaction, result inside one)
SCENARIOS = {
    "break-then-count": (break_then_count, [ROWS, ROWS], [ROWS, ROWS]),
    "exception-then-count": (exception_then_count, [ROWS, ROWS], [ROWS, ROWS]),
    "break-then-transaction": (break_then_transaction, [None, 0], None),
    "update-then-break": (update_then_break, 1, 1),
    "update-then-exception": (update_then_exception, 1, 1),
    "update-each": (update_each, [ROWS, ROWS], [ROWS, ROWS]),
    "unclosed-then-count": (unclosed_then_count, [ROWS, ROWS], [ROWS, ROWS]),
    "aclosing-break-then-count": (aclosing_break_then_count, ROWS, ROWS),
    "nested-iterate": (nested_iterate, [ROWS, ROWS], [ROWS, ROWS]),
    "gather-two": (gather_two, [ROWS, ROWS], [ROWS, ROWS]),
    "body-sees-transaction": (body_sees_transaction, [False], [True]),
    "cancel-then-count": (cancel_then_count, ROWS, ROWS),
    "dropped-in-another-task": (dropped_in_another_task, ROWS, ROWS),
}
# (backend, execution path) -> scenario -> result inside a transaction where
# it differs: MySQL drops the unread rows of a stream another statement runs
# next to (see test_mysql_open_stream.py); asyncpg through SQLAlchemy refuses
# a statement while another one streams on the connection
IN_TRANSACTION: Dict[Tuple[str, str], Dict[str, Any]] = {
    ("mysql", "native"): {
        "update-each": INTERRUPTED,
        "nested-iterate": INTERRUPTED,
        "gather-two": [INTERRUPTED, ROWS],
    },
    ("postgresql", "sqlalchemy"): {"gather-two": [ROWS, "InterfaceError"]},
}
IN_TRANSACTION["mysql", "sqlalchemy"] = IN_TRANSACTION["mysql", "native"]


async def run_isolated(scenario: Callable[[], Any], in_transaction: bool) -> Any:
    async def outcome() -> Any:
        results = await asyncio.gather(scenario(), return_exceptions=True)
        return named(results[0])

    async def run() -> Any:
        if in_transaction:
            async with database.transaction(force_rollback=True):
                return await outcome()
        result = await outcome()
        await settle()
        # nothing of the loop is left in the task
        assert database.get_transaction_connection() is None
        return result

    return await asyncio.create_task(run())


@pytest.fixture(params=["native", "sqlalchemy"])
def execution_path(request: pytest.FixtureRequest) -> Any:
    context = (
        sqlalchemy_path(database)
        if request.param == "sqlalchemy"
        else contextlib.nullcontext()
    )
    with context:
        yield request.param


@pytest_asyncio.fixture
async def songs() -> AsyncIterator[None]:
    async with database:
        await Song.objects.delete(each=True)
        await Song.objects.bulk_create(
            [Song(id=song_id, name="song") for song_id in range(1, ROWS + 1)]
        )
        yield


@pytest.mark.usefixtures("songs")
@pytest.mark.asyncio
@pytest.mark.parametrize("in_transaction", [False, True], ids=["no-tx", "tx"])
@pytest.mark.parametrize("name", list(SCENARIOS))
async def test_iterate_connection(
    execution_path: str, in_transaction: bool, name: str
) -> None:
    scenario, outside, inside = SCENARIOS[name]
    if in_transaction and inside is None:
        pytest.skip("opens its own transaction")
    if in_transaction:
        inside = IN_TRANSACTION.get((BACKEND, execution_path), {}).get(name, inside)
    result = await run_isolated(scenario=scenario, in_transaction=in_transaction)
    assert result == (inside if in_transaction else outside)


@pytest.mark.usefixtures("songs")
@pytest.mark.asyncio
async def test_private_transaction_leaves_the_task_alone() -> None:
    transaction = Transaction(database, engine=database.engine)
    async with transaction:
        assert database.get_transaction_connection() is None
        async with database.transaction() as outer:
            assert outer.connection is not transaction.connection
            assert database.get_transaction_connection() is outer.connection
    assert database.get_transaction_connection() is None


BUFFERED = ["break-then-count", "update-each", "nested-iterate", "update-then-break"]


@pytest.mark.usefixtures("songs")
@pytest.mark.asyncio
@pytest.mark.parametrize("name", BUFFERED)
async def test_buffered_iterate_on_any_backend(
    execution_path: str, name: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(database.rules, "buffered_iterate", True)
    scenario, outside, _ = SCENARIOS[name]
    assert await run_isolated(scenario=scenario, in_transaction=False) == outside


async def leave_with_break() -> None:
    async for _ in Song.objects.iterate():
        break


async def leave_with_exception() -> None:
    with contextlib.suppress(ValueError):
        async for _ in Song.objects.iterate():
            raise ValueError("loop body")


async def leave_with_cancel() -> None:
    in_loop = asyncio.Event()

    async def loop() -> None:
        async for _ in Song.objects.iterate():
            in_loop.set()
            await asyncio.Event().wait()

    task = asyncio.create_task(loop())
    await in_loop.wait()
    task.cancel()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def leave_closing_the_iterator() -> None:
    async with contextlib.aclosing(Song.objects.iterate()) as songs:
        async for _ in songs:
            break


@pytest.mark.usefixtures("songs")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "leave",
    [
        leave_with_break,
        leave_with_exception,
        leave_with_cancel,
        leave_closing_the_iterator,
    ],
)
async def test_loop_left_early_closes_the_sqlalchemy_result(
    leave: Callable[[], Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """An open result keeps a SQLite read lock, also after the transaction."""
    results: List[AsyncResult] = []
    init = AsyncResult.__init__

    def recording_init(self: AsyncResult, real_result: Any) -> None:
        init(self, real_result)
        results.append(self)

    monkeypatch.setattr(AsyncResult, "__init__", recording_init)
    with sqlalchemy_path(database):
        async with database.transaction():
            await leave()
            await settle()
    assert [result.closed for result in results] == [True]
