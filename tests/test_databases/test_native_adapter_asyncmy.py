import asyncio

import pytest
import pytest_asyncio
import sqlalchemy as sa

import ormar
from ormar.databases.connection import DatabaseConnection
from ormar.databases.native.adapters import select_adapter
from ormar.databases.native.adapters.asyncmy import AsyncmyAdapter
from ormar.databases.native.compiler import NativeCompiler
from tests.lifespan import init_tests
from tests.settings import (
    ASYNC_DATABASE_URL,
    DATABASE_URL,
    MYSQL_DRIVER,
    create_config,
)
from tests.test_databases import native_adapter_cases as cases

pytestmark = pytest.mark.skipif(
    not (DATABASE_URL.startswith("mysql") and MYSQL_DRIVER == "asyncmy"),
    reason="asyncmy adapter runs on MySQL with asyncmy",
)

# one pooled connection: the round trip test reads the per session counters
# of the connection its queries run on
base_ormar_config = create_config(pool_size=1, max_overflow=0)
items = cases.make_items_table(base_ormar_config.metadata)


class PoolNote(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pool_notes")

    id: int = ormar.Integer(primary_key=True)
    text: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def database():
    async with base_ormar_config.database as database:
        yield database


@pytest.fixture()
def adapter(database):
    adapter = select_adapter(database.engine.dialect)
    assert isinstance(adapter, AsyncmyAdapter)
    return adapter


@pytest.mark.asyncio
async def test_fetch_all_matches_sqlalchemy(database, adapter):
    await cases.check_fetch_all_matches_sqlalchemy(database, adapter, items)


@pytest.mark.asyncio
async def test_execute_insert_returns_pk(database, adapter):
    await cases.check_execute_insert_returns_pk(database, adapter, items)


@pytest.mark.asyncio
async def test_execute_insert_with_explicit_pk_returns_it(database, adapter):
    await cases.check_execute_insert_with_explicit_pk_returns_it(
        database, adapter, items
    )


@pytest.mark.asyncio
async def test_execute_update_returns_rowcount(database, adapter):
    await cases.check_execute_update_returns_rowcount(database, adapter, items)


@pytest.mark.asyncio
async def test_execute_many_updates_all_rows(database, adapter):
    await cases.check_execute_many_updates_all_rows(database, adapter, items)


@pytest.mark.asyncio
async def test_stream_yields_all_rows_in_order(database, adapter):
    await cases.check_stream_yields_all_rows_in_order(database, adapter, items)


@pytest.mark.asyncio
async def test_concurrent_statements_on_transaction_connection(database, adapter):
    await cases.check_concurrent_statements_on_transaction_connection(
        database, adapter, items
    )


@pytest.mark.asyncio
async def test_percent_in_values_and_like_matches_sqlalchemy(database, adapter):
    compiler = NativeCompiler(database.engine.dialect)
    async with database._autocommit_engine.connect() as conn:
        raw = await conn.get_raw_connection()
        await conn.execute(
            items.insert(), [{"name": "50%"}, {"name": "a%b"}, {"name": "plain"}]
        )
        statements = [
            items.select().where(items.c.name == "50%"),
            items.select()
            .where(items.c.name.contains("%", autoescape=True))
            .order_by(items.c.id),
            sa.select(sa.literal_column("'100%'").label("literal")),
        ]
        results = []
        for stmt in statements:
            native = await adapter.fetch_all(raw, compiler.bind(stmt))
            assert native == await cases.sqlalchemy_rows(conn, stmt)
            results.append(native)
    assert [row["name"] for row in results[0]] == ["50%"]
    assert [row["name"] for row in results[1]] == ["50%", "a%b"]
    assert results[2] == [{"literal": "100%"}]


@pytest.mark.asyncio
async def test_attribute_error_is_translated_as_disconnect(database, adapter):
    async with database._autocommit_engine.connect() as conn:
        raw = await conn.get_raw_connection()
        error = AttributeError("'NoneType' object has no attribute 'write'")
        assert isinstance(error, adapter.driver_errors)
        translated = adapter.translate_error(error, raw.dbapi_connection)
        assert isinstance(
            translated, database.engine.dialect.loaded_dbapi.InternalError
        )
        assert database.engine.dialect.is_disconnect(
            translated, raw.dbapi_connection, None
        )


async def server_counters(conn) -> dict:
    rows = await conn.exec_driver_sql(
        "SHOW SESSION STATUS WHERE Variable_name IN ('Com_select', 'Com_rollback')"
    )
    return {name: int(value) for name, value in rows}


@pytest.mark.asyncio
async def test_standalone_get_takes_one_round_trip(database):
    note = await PoolNote.objects.create(text="a")
    async with database.engine.connect() as conn:
        before = await server_counters(conn)
    for _ in range(5):
        assert (await PoolNote.objects.get(id=note.id)).text == "a"
    async with database.engine.connect() as conn:
        after = await server_counters(conn)
    # all queries run on the one pooled connection; the counter checkouts go
    # through SQLAlchemy, which rolls back the transaction it began on each of
    # them, after the first SHOW counted and after the second one
    assert after["Com_select"] - before["Com_select"] == 5
    assert after["Com_rollback"] - before["Com_rollback"] == 1


def single_connection_database() -> DatabaseConnection:
    return DatabaseConnection(ASYNC_DATABASE_URL, pool_size=1, max_overflow=0)


@pytest.mark.asyncio
async def test_open_transaction_is_rolled_back_on_return():
    async with single_connection_database() as database:
        # the AUTOCOMMIT connections standalone queries run on; the ones
        # ``database.connection()`` gives are not in autocommit, so they are
        # always rolled back
        async with database._autocommit_engine.connect() as conn:
            driver = (await conn.get_raw_connection()).driver_connection
            assert driver.get_autocommit()
            async with driver.cursor() as cursor:
                await cursor.execute("START TRANSACTION")
                await cursor.execute("INSERT INTO pool_notes (text) VALUES ('x')")
            assert driver.get_transaction_status()

        async with database._autocommit_engine.connect() as conn:
            assert (await conn.get_raw_connection()).driver_connection is driver
            assert not driver.get_transaction_status()
            async with driver.cursor() as cursor:
                await cursor.execute("SELECT COUNT(*) FROM pool_notes WHERE text = 'x'")
                assert (await cursor.fetchone())[0] == 0


@pytest.mark.asyncio
async def test_connection_cancelled_mid_query_is_not_reused():
    async with single_connection_database() as database:
        async with database._autocommit_engine.connect() as conn:
            driver = (await conn.get_raw_connection()).driver_connection
            cursor = driver.cursor()
            with pytest.raises(asyncio.TimeoutError):
                await asyncio.wait_for(cursor.execute("SELECT SLEEP(2)"), 0.1)
            # asyncmy closed the socket, its status flags still say idle
            assert not driver.connected
            assert driver.get_autocommit() and not driver.get_transaction_status()

        async with database._autocommit_engine.connect() as conn:
            assert (await conn.exec_driver_sql("SELECT 1")).scalar() == 1
            assert (await conn.get_raw_connection()).driver_connection is not driver
