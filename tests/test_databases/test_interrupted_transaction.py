"""
A statement interrupted inside a transaction (cancelled, e.g. by a timeout the
code catches) closes the transaction's connection, so the transaction is rolled
back. Later statements of the transaction, a savepoint and its commit raise
``TransactionInterruptedError``, a ``PendingRollbackError``; leaving the block
with an error rolls back as before. A transaction cancelled while it begins closes
its connection too.
"""

import asyncio
from typing import Any, AsyncIterator, Awaitable, Callable

import pytest
import pytest_asyncio
from sqlalchemy import exc
from sqlalchemy.ext.asyncio import AsyncConnection

import ormar
from ormar.exceptions import TransactionInterruptedError
from tests.lifespan import init_tests
from tests.settings import DATABASE_URL, create_config

base_ormar_config = create_config()
database = base_ormar_config.database


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="interrupted_notes")

    id: int = ormar.Integer(primary_key=True)
    text: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)


class Rollback(Exception):
    pass


@pytest_asyncio.fixture
async def notes() -> AsyncIterator[None]:
    async with database:
        await Note.objects.delete(each=True)
        yield
        assert database.get_transaction_connection() is None
        assert database.engine.pool.checkedout() == 0  # type: ignore[attr-defined]
        assert await Note.objects.count() == 0


async def interrupt() -> None:
    """Leave the task's transaction as an interrupted statement does."""
    connection = database.get_transaction_connection()
    assert connection is not None
    await connection.invalidate()


async def count_notes() -> int:
    return await Note.objects.count()


async def iterate_notes() -> list:
    return [note async for note in Note.objects.iterate()]


async def open_savepoint() -> None:
    await database.transaction().__aenter__()


@pytest.mark.usefixtures("notes")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "statement",
    [count_notes, iterate_notes, open_savepoint],
    ids=["query", "iterate", "savepoint"],
)
async def test_statement_after_interruption_raises(
    statement: Callable[[], Awaitable[Any]],
) -> None:
    with pytest.raises(TransactionInterruptedError, match="was interrupted"):
        async with database.transaction():
            await Note.objects.create(text="lost")
            await interrupt()
            with pytest.raises(TransactionInterruptedError, match="was interrupted"):
                await statement()


@pytest.mark.usefixtures("notes")
@pytest.mark.asyncio
@pytest.mark.parametrize("nested", [False, True], ids=["transaction", "savepoint"])
async def test_commit_after_interruption_raises(nested: bool) -> None:
    with pytest.raises(TransactionInterruptedError) as raised:
        async with database.transaction():
            await Note.objects.create(text="lost")
            if nested:
                async with database.transaction():
                    await interrupt()
            else:
                await interrupt()
    assert isinstance(raised.value, exc.PendingRollbackError)
    assert "sqlalche.me" not in str(raised.value)


@pytest.mark.usefixtures("notes")
@pytest.mark.asyncio
async def test_error_after_interruption_is_raised() -> None:
    with pytest.raises(Rollback):
        async with database.transaction():
            await Note.objects.create(text="lost")
            await interrupt()
            raise Rollback()


@pytest.mark.usefixtures("notes")
@pytest.mark.asyncio
async def test_force_rollback_after_interruption_rolls_back() -> None:
    async with database.transaction(force_rollback=True):
        await Note.objects.create(text="lost")
        await interrupt()


@pytest.mark.asyncio
async def test_transaction_after_an_interrupted_begin_commits(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The server ran the BEGIN, the task was cancelled before it knew."""

    async def interrupted_begin(connection: AsyncConnection) -> None:
        if DATABASE_URL.startswith("postgresql"):
            raw = await connection.get_raw_connection()
            await raw.driver_connection.execute("BEGIN")  # type: ignore[union-attr]
        raise asyncio.CancelledError

    async with database:
        with monkeypatch.context() as patch:
            patch.setattr(database, "start_driver_transaction", interrupted_begin)
            with pytest.raises(asyncio.CancelledError):
                await database.transaction().__aenter__()
        async with database.transaction():
            await Note.objects.create(text="kept")
    # read on a new connection: the one that wrote it sees it uncommitted too
    async with database:
        assert await Note.objects.filter(text="kept").delete() == 1
