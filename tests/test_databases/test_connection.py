import asyncio

import anyio
import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncTransaction

import ormar
from ormar.databases.connection import PENDING_RELEASES, DatabaseConnection
from ormar.databases.native.adapters.base import (
    established_raw_connection,
    execute_mutex,
    statements_waiting,
)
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
            result = await conn.execute(sa.text("SELECT 123"))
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
            assert (
                tran.connection
                is base_ormar_config.database.get_transaction_connection()
            )
            async with base_ormar_config.database.transaction() as tran2:
                assert tran2.connection is tran.connection
                await Team.objects.create(name="Red Team")
                await Team.objects.create(name="Blue Team")
                async with base_ormar_config.database.transaction() as tran3:
                    assert tran3.connection is tran.connection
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
                        assert (
                            tran2.connection
                            is base_ormar_config.database.get_transaction_connection()
                        )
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
                assert (
                    parent.connection
                    is base_ormar_config.database.get_transaction_connection()
                )
                await Team.objects.create(name="Parent Team")

                async with base_ormar_config.database.transaction() as child1:
                    assert child1.connection is parent.connection
                    await Team.objects.create(name="Child Team 1")

                async with base_ormar_config.database.transaction() as child2:
                    assert child2.connection is parent.connection
                    await Team.objects.create(name="Child Team 2")

                    async with base_ormar_config.database.transaction() as grandchild:
                        assert grandchild.connection is parent.connection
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
            assert (
                parent.connection
                is base_ormar_config.database.get_transaction_connection()
            )
            await Team.objects.create(name="Parent Team")

            async with base_ormar_config.database.transaction() as child:
                assert child.connection is parent.connection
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
        sa.event.listen(database.engine.sync_engine, "before_cursor_execute", capture)
        try:
            await Team.objects.create(name="Standalone")
            await Team.objects.get(name="Standalone")
        finally:
            sa.event.remove(
                database.engine.sync_engine, "before_cursor_execute", capture
            )
            database.native_backend = native_backend

        async with database.transaction():
            await Team.objects.create(name="InsideTransaction")
            async with database.engine.connect() as other:
                visible = await other.scalar(
                    sa.text(
                        "SELECT COUNT(*) FROM teams WHERE name = 'InsideTransaction'"
                    )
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


class BeginFailed(Exception):
    pass


MYSQL_URL = "mysql+asyncmy://user:pass@127.0.0.1:1/db"


@pytest.mark.parametrize(
    "url, options, autocommit_switch",
    [
        # MySQL transactions switch the AUTOCOMMIT engine's connection with
        # SET autocommit, also when the user asks for AUTOCOMMIT
        (MYSQL_URL, {}, True),
        (MYSQL_URL, {"isolation_level": "AUTOCOMMIT"}, True),
        (MYSQL_URL, {"isolation_level": "autocommit"}, True),
        # other isolation levels keep SQLAlchemy's transaction
        (MYSQL_URL, {"isolation_level": "READ COMMITTED"}, False),
        # SQLite sends BEGIN, PostgreSQL leaves an AUTOCOMMIT engine through
        # SQLAlchemy's isolation level switch
        ("sqlite+aiosqlite:///db.sqlite", {}, False),
        ("postgresql+asyncpg://user:pass@127.0.0.1:1/db", {}, False),
        (
            "postgresql+asyncpg://user:pass@127.0.0.1:1/db",
            {"isolation_level": "AUTOCOMMIT"},
            False,
        ),
    ],
)
def test_autocommit_switch(url, options, autocommit_switch):
    assert DatabaseConnection(url, **options).autocommit_switch is autocommit_switch


@pytest.mark.asyncio
async def test_transactions_on_user_autocommit_engine_roll_back():
    table = Team.ormar_config.table
    database = DatabaseConnection(ASYNC_DATABASE_URL, isolation_level="AUTOCOMMIT")
    async with database, base_ormar_config.database:
        before = await Team.objects.count()
        with pytest.raises(BeginFailed):
            async with database.transaction():
                conn = database.get_transaction_connection()
                await conn.execute(table.insert().values(name="rolled back"))
                async with database.transaction():
                    await conn.execute(table.insert().values(name="savepoint"))
                raise BeginFailed()
        assert await Team.objects.count() == before
        async with database.transaction():
            conn = database.get_transaction_connection()
            await conn.execute(table.insert().values(name="committed"))
            with pytest.raises(BeginFailed):
                async with database.transaction():
                    await conn.execute(table.insert().values(name="savepoint"))
                    raise BeginFailed()
        assert await Team.objects.count() == before + 1
        await Team.objects.delete(name="committed")


@pytest.mark.asyncio
@pytest.mark.parametrize("raise_errors", [True, False])
async def test_failed_autocommit_restore_still_releases(monkeypatch, raise_errors):
    database = DatabaseConnection(ASYNC_DATABASE_URL)

    async def fail(connection, rollback):
        raise BeginFailed()

    async with database:
        monkeypatch.setattr(database, "autocommit_switch", True)
        monkeypatch.setattr(database, "_restore_autocommit", fail)
        connection = await database.engine.connect().__aenter__()
        if raise_errors:
            with pytest.raises(BeginFailed):
                await database.release_transaction_connection(
                    connection, ended=True, raise_errors=True
                )
        else:
            await database.release_transaction_connection(
                connection, ended=False, raise_errors=False
            )
        assert connection.closed
        assert database.engine.pool.checkedout() == 0  # type: ignore[attr-defined]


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
                await database.transaction().__aenter__()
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
            await database.transaction().__aenter__()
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


@pytest.mark.asyncio
async def test_transaction_that_fails_to_commit_returns_its_connection(monkeypatch):
    database = base_ormar_config.database

    async def fail(transaction):
        raise BeginFailed()

    async with database:
        with monkeypatch.context() as patch:
            patch.setattr(AsyncTransaction, "commit", fail)
            with pytest.raises(BeginFailed):
                async with database.transaction():
                    await Team.objects.create(name="not committed")
        await assert_no_transaction_left(database)
        assert not await Team.objects.filter(name="not committed").exists()


class Rollback(Exception):
    pass


def slow_statement(dialect_name: str) -> sa.Select:
    """A select that runs for a while, natively where the driver allows."""
    numbers = sa.select(sa.literal(1).label("x")).cte("numbers", recursive=True)
    numbers = numbers.union_all(
        sa.select(numbers.c.x + 1).where(numbers.c.x < 1_000_000)
    )
    return {
        "mysql": sa.select(sa.func.sleep(0.3)),
        "postgresql": sa.select(sa.func.pg_sleep(0.3)),
        "sqlite": sa.select(sa.func.count()).select_from(numbers),
    }[dialect_name]


async def run_slow_statement(database: DatabaseConnection, started: asyncio.Event):
    """Run a slow statement, on the transaction's connection inside one."""
    async with database.get_query_executor() as executor:
        started.set()
        await executor.fetch_val(slow_statement(database.dialect.name))


@pytest.mark.asyncio
@pytest.mark.parametrize("commit", [True, False], ids=["commit", "rollback"])
async def test_transaction_ends_after_statement_of_task_sharing_it(commit):
    database = base_ormar_config.database
    started = asyncio.Event()
    async with database:
        async with database.transaction(force_rollback=not commit):
            await Team.objects.create(name="shared")
            sibling = asyncio.create_task(
                run_slow_statement(database=database, started=started)
            )
            # the sibling's statement runs on the connection when this resumes
            await started.wait()
        await sibling
        assert await Team.objects.filter(name="shared").count() == int(commit)
        await Team.objects.delete(name="shared")
        await assert_no_transaction_left(database)


@pytest.mark.asyncio
async def test_rollback_keeps_no_rows_of_tasks_sharing_the_transaction():
    database = base_ormar_config.database

    async def write(number: int) -> None:
        await Team.objects.create(name=f"writer {number}")
        await asyncio.sleep(0)
        await Team.objects.filter(name=f"writer {number}").count()
        if number == 10:
            raise Rollback()
        await Team.objects.create(name=f"writer {number} again")

    async with database:
        with pytest.raises(Rollback):
            async with database.transaction():
                writers = [asyncio.create_task(write(number)) for number in range(40)]
                await asyncio.gather(*writers)
        # the other writers go on after the first error
        await asyncio.gather(*writers, return_exceptions=True)
        assert not await Team.objects.filter(name__startswith="writer").exists()
        await assert_no_transaction_left(database)


@pytest.mark.asyncio
async def test_timeout_in_transaction_raises_timeout_error():
    database = base_ormar_config.database
    async with database:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(None) as timeout:
                async with database.transaction():
                    await Team.objects.create(name="timed out")
                    # counted from here, so a slow insert does not use it up
                    timeout.reschedule(asyncio.get_running_loop().time() + 0.05)
                    await run_slow_statement(database=database, started=asyncio.Event())
        assert not await Team.objects.filter(name="timed out").exists()
        await assert_no_transaction_left(database)


@pytest.mark.asyncio
async def test_error_in_transaction_with_invalidated_connection_is_raised():
    database = base_ormar_config.database
    async with database:
        with pytest.raises(Rollback):
            async with database.transaction():
                await Team.objects.create(name="invalidated")
                await database.get_transaction_connection().invalidate()
                raise Rollback()
        assert not await Team.objects.filter(name="invalidated").exists()
        await assert_no_transaction_left(database)


@pytest.mark.asyncio
async def test_cancel_scope_while_transaction_waits_for_statement_releases_it():
    database = base_ormar_config.database
    held = asyncio.Event()

    async def run_statement_until_cancelled(scope: anyio.CancelScope) -> None:
        # holds the lock like a running statement until the end of the
        # transaction waits for it, then cancels the scope
        raw = established_raw_connection(
            connection=database.get_transaction_connection()
        )
        mutex = execute_mutex(raw=raw)
        async with mutex:
            held.set()
            while not statements_waiting(mutex=mutex):
                await asyncio.sleep(0)
            scope.cancel()

    async with database:
        # an anyio cancel scope (FastAPI timeouts) cancels every later await
        # too, including the wait for the release
        with anyio.CancelScope() as scope:
            async with database.transaction():
                await Team.objects.create(name="cancelled")
                sibling = asyncio.create_task(
                    run_statement_until_cancelled(scope=scope)
                )
                await held.wait()
        assert scope.cancelled_caught
        await asyncio.gather(sibling, *PENDING_RELEASES)
        assert not await Team.objects.filter(name="cancelled").exists()
        await assert_no_transaction_left(database)


@pytest.mark.asyncio
@pytest.mark.parametrize("commit", [True, False], ids=["commit", "rollback"])
async def test_statement_reaching_connection_during_pool_reset_fails(commit):
    database = base_ormar_config.database
    resetting = asyncio.Event()

    def let_sibling_run(dbapi_connection, connection_record, reset_state):
        if not resetting.is_set():
            resetting.set()
            sa.util.await_only(asyncio.sleep(0))

    async def sibling():
        await resetting.wait()
        await Team.objects.create(name="during reset")

    async with database:
        async with database.transaction(force_rollback=not commit):
            await Team.objects.create(name="shared")
            sibling_task = asyncio.create_task(sibling())
            await asyncio.sleep(0)
            sa.event.listen(database.engine.sync_engine, "reset", let_sibling_run)
        sa.event.remove(database.engine.sync_engine, "reset", let_sibling_run)
        with pytest.raises(sa.exc.SQLAlchemyError):
            await sibling_task
        assert not await Team.objects.filter(name="during reset").exists()
        assert await Team.objects.filter(name="shared").count() == int(commit)
        await Team.objects.delete(name="shared")
        await assert_no_transaction_left(database)
