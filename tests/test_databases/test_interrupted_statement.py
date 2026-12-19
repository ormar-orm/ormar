"""
A statement cancelled on the server while it runs in a transaction (PostgreSQL
and MySQL; a cancelled SQLite statement keeps its thread and lock until it
ends) leaves the transaction interrupted on both execution paths.
"""

import asyncio
import contextlib

import pytest
import sqlalchemy as sa

import ormar
from ormar.exceptions import TransactionInterruptedError
from tests.lifespan import init_tests
from tests.settings import DATABASE_URL, create_config

pytestmark = pytest.mark.skipif(
    DATABASE_URL.startswith("sqlite"), reason="needs a server-side sleep"
)

base_ormar_config = create_config()
database = base_ormar_config.database
SLEEP = {"postgresql": sa.func.pg_sleep, "mysql": sa.func.sleep}


class Memo(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="interrupted_memos")

    id: int = ormar.Integer(primary_key=True)
    text: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)


async def sleep() -> None:
    query = sa.select(SLEEP[DATABASE_URL.split(":")[0]](1))
    async with database.get_query_executor() as executor:
        await executor.fetch_val(query=query)


@pytest.mark.asyncio
@pytest.mark.parametrize("native", [True, False], ids=["native", "sqlalchemy"])
async def test_cancelled_statement_interrupts_the_transaction(native: bool) -> None:
    async with database:
        backend = database.native_backend
        if not native:
            database.native_backend = None
        try:
            with pytest.raises(TransactionInterruptedError):
                async with database.transaction():
                    await Memo.objects.create(text="lost")
                    with contextlib.suppress(TimeoutError):
                        await asyncio.wait_for(sleep(), timeout=0.05)
                    await Memo.objects.count()
        finally:
            database.native_backend = backend
        assert await Memo.objects.count() == 0
