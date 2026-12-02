import asyncio

import pytest
from sqlalchemy import event, text

import ormar
from ormar.databases.connection import DatabaseConnection
from ormar.databases.query_executor import QueryExecutor
from tests.lifespan import init_tests
from tests.settings import (
    ASYNC_DATABASE_URL,
    DATABASE_URL,
    MYSQL_DRIVER,
    create_config,
)

base_ormar_config = create_config()


class Team(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="teams")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)


def test_url_is_replaced_to_async_and_accessible():
    database = DatabaseConnection(ASYNC_DATABASE_URL)
    assert database.url == ASYNC_DATABASE_URL

    expected_drivers = {
        "mysql": f"mysql+{MYSQL_DRIVER}",
        "sqlite": "sqlite+aiosqlite",
        "postgresql": "postgresql+asyncpg",
    }

    dialect = DATABASE_URL.split(":")[0]
    assert dialect in expected_drivers
    assert expected_drivers[dialect] in database.url


@pytest.mark.asyncio
async def test_getting_raw_connection():
    database = DatabaseConnection(ASYNC_DATABASE_URL)
    async with database:
        async with database.connection() as conn:
            result = await conn.execute(text("SELECT 123"))
            async with database.transaction():
                async with database.connection() as conn2:
                    assert conn2 != conn
                async with database.connection() as conn3:
                    assert conn3 == conn2
                    async with database.connection() as conn4:
                        assert conn4 != conn
                        assert conn3 == conn4
            async with database.connection() as conn5:
                assert conn5 != conn4
                assert conn5 != conn
    assert result.fetchone()[0] == 123


@pytest.mark.asyncio
async def test_getting_commit_in_transaction():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True) as tran:
            assert tran._depth == 0
            async with base_ormar_config.database.transaction() as tran2:
                assert tran2._depth == 1
                await Team.objects.create(name="Red Team")
                await Team.objects.create(name="Blue Team")
                async with base_ormar_config.database.transaction() as tran3:
                    assert tran3._depth == 2
                    await Team.objects.create(name="Yellow Team")
                yellow = await Team.objects.get(name="Yellow Team")
                yellow.name = "Green Team"
                await yellow.update()

            teams = await Team.objects.all()
            assert len(teams) == 3
            assert {teams.name for teams in teams} == {
                "Red Team",
                "Blue Team",
                "Green Team",
            }


@pytest.mark.asyncio
async def test_exception_in_transaction_rollbacks():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            async with base_ormar_config.database.transaction():
                await Team.objects.create(name="Red Team")
                await Team.objects.create(name="Blue Team")
                try:
                    async with base_ormar_config.database.transaction() as tran2:
                        assert tran2._depth == 2
                        await Team.objects.create(name="Yellow Team")
                        raise ValueError("test")
                except ValueError:
                    pass

            teams = await Team.objects.all()
            assert len(teams) == 2
            assert {teams.name for teams in teams} == {
                "Red Team",
                "Blue Team",
            }


@pytest.mark.asyncio
async def test_parent_rollback_cascades_to_children():
    """Test that rolling back parent transaction also rolls back child transactions."""
    async with base_ormar_config.database:
        try:
            async with base_ormar_config.database.transaction() as parent:
                assert parent._depth == 0
                await Team.objects.create(name="Parent Team")

                async with base_ormar_config.database.transaction() as child1:
                    assert child1._depth == 1
                    await Team.objects.create(name="Child Team 1")

                async with base_ormar_config.database.transaction() as child2:
                    assert child2._depth == 1
                    await Team.objects.create(name="Child Team 2")

                    async with base_ormar_config.database.transaction() as grandchild:
                        assert grandchild._depth == 2
                        await Team.objects.create(name="Grandchild Team")

                raise ValueError("rollback parent")
        except ValueError:
            pass

        teams = await Team.objects.all()
        assert len(teams) == 0


@pytest.mark.asyncio
async def test_force_rollback_cascades():
    """Test that force_rollback also cascades to children."""
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(
            force_rollback=True
        ) as parent:
            assert parent._depth == 0
            await Team.objects.create(name="Parent Team")

            async with base_ormar_config.database.transaction() as child:
                assert child._depth == 1
                await Team.objects.create(name="Child Team")

        teams = await Team.objects.all()
        assert len(teams) == 0


@pytest.mark.asyncio
async def test_standalone_query_uses_autocommit():
    """Standalone CRUD must not wrap each statement in BEGIN/COMMIT, while
    statements inside ``database.transaction()`` must stay invisible to other
    connections until it commits (see discussion #1629).
    """
    seen_autocommit: list[bool] = []

    def capture(conn, cursor, statement, parameters, context, executemany):
        seen_autocommit.append(conn._is_autocommit_isolation())

    database = base_ormar_config.database
    async with database:
        # SQLAlchemy events only see statements on the SQLAlchemy path; the
        # native path's autocommit is covered in test_native_transactions.py.
        native_backend = database.native_backend
        database.native_backend = None
        event.listen(database.engine.sync_engine, "before_cursor_execute", capture)
        try:
            await Team.objects.create(name="Standalone")
            await Team.objects.get(name="Standalone")
        finally:
            event.remove(database.engine.sync_engine, "before_cursor_execute", capture)
            database.native_backend = native_backend

        async with database.transaction():
            await Team.objects.create(name="InsideTransaction")
            async with database.engine.connect() as other:
                visible = await other.scalar(
                    text("SELECT COUNT(*) FROM teams WHERE name = 'InsideTransaction'")
                )
        assert await Team.objects.filter(name="InsideTransaction").count() == 1

    assert seen_autocommit == [True, True]
    assert visible == 0


@pytest.mark.asyncio
async def test_bulk_update_is_atomic_under_autocommit():
    """``bulk_update`` must run inside a transaction so that if anything
    after the write raises, the write is rolled back.

    The mock below lets the real ``execute_many`` run first (so the rows
    actually get updated inside the open transaction) and only then raises.
    If the transaction wrapper around ``execute_many`` were removed,
    AUTOCOMMIT would already have persisted the renames and the post-update
    assertion would see ``renamed-*`` instead of the original names.
    """
    async with base_ormar_config.database:
        seeded = [await Team.objects.create(name=f"bulk-{n}") for n in "XYZ"]
        ids = [t.id for t in seeded]
        for idx, team in enumerate(seeded):
            team.name = f"renamed-{idx}"

        from ormar.databases.query_executor import QueryExecutor

        orig = QueryExecutor.execute_many

        async def execute_then_raise(self, query, values):
            await orig(self, query, values)
            raise RuntimeError("boom")

        QueryExecutor.execute_many = execute_then_raise  # type: ignore[assignment]
        try:
            with pytest.raises(RuntimeError, match="boom"):
                await Team.objects.bulk_update(seeded)
        finally:
            QueryExecutor.execute_many = orig  # type: ignore[assignment]

        reloaded = await Team.objects.filter(id__in=ids).all()
        assert {t.name for t in reloaded} == {"bulk-X", "bulk-Y", "bulk-Z"}


@pytest.mark.asyncio
async def test_min_connections_are_opened_on_connect():
    database = DatabaseConnection(ASYNC_DATABASE_URL, min_connections=3, pool_size=5)
    await database.connect()
    try:
        assert database.engine.pool.checkedin() == 3
        assert database.engine.pool.checkedout() == 0
    finally:
        await database.disconnect()


@pytest.mark.asyncio
async def test_min_connections_are_capped_at_pool_size():
    database = DatabaseConnection(ASYNC_DATABASE_URL, min_connections=8, pool_size=2)
    await database.connect()
    try:
        assert database.engine.pool.checkedin() == 2
    finally:
        await database.disconnect()


@pytest.mark.asyncio
async def test_min_connections_default_to_pool_size():
    database = DatabaseConnection(ASYNC_DATABASE_URL, pool_size=3)
    await database.connect()
    try:
        assert database.engine.pool.checkedin() == 3
    finally:
        await database.disconnect()


@pytest.mark.asyncio
async def test_pool_is_lazy_with_zero_min_connections():
    database = DatabaseConnection(ASYNC_DATABASE_URL, min_connections=0)
    await database.connect()
    try:
        assert database.engine.pool.checkedin() == 0
    finally:
        await database.disconnect()


@pytest.mark.asyncio
async def test_executor_reconnects_invalidated_connection():
    database = base_ormar_config.database
    async with database:
        async with database.engine.connect() as connection:
            await connection.invalidate()
            executor = QueryExecutor(connection, database.native_backend)
            rows = await executor.fetch_all(Team.ormar_config.table.select())
            assert isinstance(rows, list)


@pytest.mark.parametrize(
    "url, options, explicit_begin",
    [
        # the AUTOCOMMIT engine opens transactions with BEGIN
        ("mysql+asyncmy://user:pass@127.0.0.1:1/db", {}, True),
        ("sqlite+aiosqlite:///db.sqlite", {}, True),
        # a user-set isolation level keeps SQLAlchemy's transaction on MySQL,
        # SQLite needs BEGIN so a released savepoint does not commit
        (
            "mysql+asyncmy://user:pass@127.0.0.1:1/db",
            {"isolation_level": "READ COMMITTED"},
            False,
        ),
        ("sqlite+aiosqlite:///db.sqlite", {"isolation_level": "SERIALIZABLE"}, True),
        ("postgresql+asyncpg://user:pass@127.0.0.1:1/db", {}, False),
    ],
)
def test_explicit_begin(url, options, explicit_begin):
    assert DatabaseConnection(url, **options).explicit_begin is explicit_begin


class BeginFailed(Exception):
    pass


async def assert_no_transaction_left(database: DatabaseConnection) -> None:
    assert database.get_transaction_connection() is None
    assert database.engine.pool.checkedout() == 0  # type: ignore[attr-defined]
    teams = await Team.objects.count()
    async with database.transaction():
        await Team.objects.create(name="after")
    assert await Team.objects.count() == teams + 1
    await Team.objects.delete(name="after")


@pytest.mark.asyncio
async def test_transaction_that_fails_to_begin_returns_its_connection(monkeypatch):
    database = base_ormar_config.database

    async def fail(connection):
        raise BeginFailed()

    async with database:
        with monkeypatch.context() as patch:
            patch.setattr(database, "start_driver_transaction", fail)
            with pytest.raises(BeginFailed):
                async with database.transaction():
                    pass  # pragma: no cover
        await assert_no_transaction_left(database)


@pytest.mark.asyncio
async def test_transaction_cancelled_while_beginning_returns_its_connection(
    monkeypatch,
):
    database = base_ormar_config.database
    beginning = asyncio.Event()
    left_in_task = []

    async def hang(connection):
        beginning.set()
        await asyncio.Event().wait()

    async def enter():
        try:
            async with database.transaction():
                pass  # pragma: no cover
        except asyncio.CancelledError:
            left_in_task.append(database.get_transaction_connection())
            left_in_task.append(await Team.objects.count())
            raise

    async with database:
        with monkeypatch.context() as patch:
            patch.setattr(database, "start_driver_transaction", hang)
            task = asyncio.create_task(enter())
            await beginning.wait()
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert left_in_task == [None, await Team.objects.count()]
        await assert_no_transaction_left(database)
