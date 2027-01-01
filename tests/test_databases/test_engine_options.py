"""
Engine options: set in the constructor or with ``configure()`` before
``connect()``, and pools without a size (``NullPool``, ``StaticPool``, a
``pool`` instance, SQLite ``:memory:``) that take no ``pool_size``.
"""

from typing import Any, Dict, Optional, cast

import pytest
import sqlalchemy as sa
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import (
    AsyncAdaptedQueuePool,
    NullPool,
    QueuePool,
    StaticPool,
)

from ormar.databases.connection import DatabaseConnection
from ormar.databases.engine_settings import has_pool_size
from tests.settings import ASYNC_DATABASE_URL

POSTGRES = "postgresql+asyncpg://user:pass@localhost/db"
SQLITE_MEMORY = "sqlite+aiosqlite://"


def pool_of(engine: AsyncEngine) -> QueuePool:
    return cast(QueuePool, engine.sync_engine.pool)


async def select_one(database: DatabaseConnection) -> Optional[Any]:
    async with database.get_query_executor() as executor:
        return await executor.fetch_val(query=sa.select(sa.literal(1)))


@pytest.mark.parametrize(
    "url, options, sized",
    [
        (POSTGRES, {}, True),
        ("sqlite+aiosqlite:///file.db", {}, True),
        (SQLITE_MEMORY, {}, False),
        ("sqlite+aiosqlite:///:memory:", {}, False),
        (POSTGRES, {"poolclass": NullPool}, False),
        (POSTGRES, {"poolclass": StaticPool}, False),
        (POSTGRES, {"poolclass": AsyncAdaptedQueuePool}, True),
        (POSTGRES, {"pool": object()}, False),
        # as in SQLAlchemy, None is no pool
        (POSTGRES, {"pool": None}, True),
        ("postgresql+nosuchdriver://user:pass@localhost/db", {}, True),
    ],
)
def test_has_pool_size(url: str, options: Dict[str, Any], sized: bool) -> None:
    assert has_pool_size(url=url, options=options) is sized


@pytest.mark.parametrize(
    "options, engine_options, min_connections",
    [
        ({}, {"pool_size": 10, "max_overflow": 10}, 10),
        ({"pool_size": 3}, {"pool_size": 3, "max_overflow": 10}, 3),
        ({"pool_size": 3, "min_connections": 8}, {"pool_size": 3}, 3),
        ({"min_connections": 2}, {"pool_size": 10}, 2),
        ({"poolclass": NullPool}, {"poolclass": NullPool}, 0),
        ({"poolclass": NullPool, "min_connections": 5}, {"poolclass": NullPool}, 0),
    ],
)
def test_pool_options_are_resolved(
    options: Dict[str, Any], engine_options: Dict[str, Any], min_connections: int
) -> None:
    settings = DatabaseConnection(POSTGRES, **options)._settings
    assert engine_options.items() <= settings.engine_options.items()
    assert settings.min_connections == min_connections
    if "poolclass" in options:
        assert "pool_size" not in settings.engine_options
        assert settings.iterate_options is None


@pytest.mark.asyncio
@pytest.mark.parametrize("poolclass", [NullPool, StaticPool])
async def test_pool_without_size(poolclass: type) -> None:
    database = DatabaseConnection(ASYNC_DATABASE_URL, poolclass=poolclass)
    async with database:
        assert isinstance(database.engine.sync_engine.pool, poolclass)
        assert database.iterate_engine is None
        assert await select_one(database=database) == 1


@pytest.mark.asyncio
async def test_pool_instance() -> None:
    owner = create_async_engine(ASYNC_DATABASE_URL, poolclass=NullPool)
    pool = owner.sync_engine.pool
    try:
        database = DatabaseConnection(ASYNC_DATABASE_URL, pool=pool)
        async with database:
            assert database.engine.sync_engine.pool is pool
            assert database.iterate_engine is None
            assert await select_one(database=database) == 1
    finally:
        await owner.dispose()


@pytest.mark.asyncio
async def test_sqlite_memory_url_connects() -> None:
    async with DatabaseConnection(SQLITE_MEMORY) as database:
        assert isinstance(database.engine.sync_engine.pool, StaticPool)
        assert await select_one(database=database) == 1


@pytest.mark.asyncio
async def test_configure_before_connect() -> None:
    database = DatabaseConnection(ASYNC_DATABASE_URL, pool_size=5)
    database.configure(pool_size=2, max_overflow=0, pool_timeout=3)
    async with database:
        pool = pool_of(engine=database.engine)
        assert (pool.size(), pool._max_overflow, pool._timeout) == (2, 0, 3)
        # min_connections follows the configured pool size
        assert pool.checkedin() == 2


@pytest.mark.asyncio
async def test_configure_while_connected_raises() -> None:
    async with DatabaseConnection(ASYNC_DATABASE_URL, min_connections=0) as database:
        with pytest.raises(RuntimeError, match="before connect"):
            database.configure(pool_size=2)
        assert pool_of(engine=database.engine).size() == 10
    database.configure(pool_size=2)
    async with database:
        assert pool_of(engine=database.engine).size() == 2


def test_configure_resolves_ormar_options() -> None:
    database = DatabaseConnection(POSTGRES)
    database.configure(isolation_level="AUTOCOMMIT", min_connections=1)
    assert database._settings.engine_in_autocommit
    assert database._settings.min_connections == 1


@pytest.mark.asyncio
async def test_options_edited_before_connect_apply() -> None:
    database = DatabaseConnection(ASYNC_DATABASE_URL)
    # an earlier workaround edited the options directly
    database._options.update(pool_size=2, max_overflow=0)
    async with database:
        pool = pool_of(engine=database.engine)
        assert (pool.size(), pool.checkedin()) == (2, 2)


def test_pool_instance_keeps_its_own_reset() -> None:
    database = DatabaseConnection(
        "mysql+asyncmy://user:pass@localhost/db", pool=object()
    )
    assert database._settings.lazy_reset_adapter is None
    assert "pool_reset_on_return" not in database._settings.engine_options


def test_pool_none_keeps_the_lazy_reset() -> None:
    database = DatabaseConnection("mysql+asyncmy://user:pass@localhost/db", pool=None)
    assert database._settings.lazy_reset_adapter is not None


@pytest.mark.parametrize(
    "options",
    [
        {"native_execution": False, "max_overflow": 1, "min_connections": "3"},
        {"unset": ["pool_size"], "poolclass": "NullPool"},
        {"pool_size": 7, "url": POSTGRES},
    ],
    ids=["min-connections", "poolclass", "url"],
)
def test_configure_that_fails_changes_nothing(options: Dict[str, Any]) -> None:
    database = DatabaseConnection(POSTGRES, pool_size=3)
    settings = database._settings
    with pytest.raises(TypeError):
        database.configure(**options)
    assert database._options == {"pool_size": 3}
    assert database._native_execution is True
    assert database._settings is settings


@pytest.mark.asyncio
async def test_configure_native_execution() -> None:
    database = DatabaseConnection(ASYNC_DATABASE_URL, min_connections=0)
    database.configure(native_execution=False)
    async with database:
        assert database.native_backend is None
        assert await select_one(database=database) == 1


def test_configure_unset_removes_an_option() -> None:
    database = DatabaseConnection(POSTGRES, pool_size=3, max_overflow=1)
    database.configure(unset=["pool_size"], max_overflow=2)
    assert "pool_size" not in database._options
    assert database._settings.engine_options["pool_size"] == 10
    assert database._settings.engine_options["max_overflow"] == 2


@pytest.mark.parametrize(
    "option", ["pool_reset_on_return", "json_serializer", "isolation_level"]
)
def test_configure_none_is_a_value_as_in_the_constructor(option: str) -> None:
    options: Dict[str, Any] = {option: None}
    configured = DatabaseConnection(POSTGRES)
    configured.configure(**options)
    constructed = DatabaseConnection(POSTGRES, **options)
    assert configured._settings == constructed._settings
    assert option in configured._options


def test_database_of_a_dialect_not_installed_is_created() -> None:
    database = DatabaseConnection("postgresql+nosuchdriver://user:pass@localhost/db")
    assert database._settings.engine_options["pool_size"] == 10


@pytest.mark.parametrize(
    "unset, error",
    [
        ("pool_size", TypeError),
        (["pool_sise"], ValueError),
        (["max_overflow"], ValueError),
    ],
    ids=["string", "misspelled", "not-set"],
)
def test_configure_unset_rejects_mistakes(unset: Any, error: type) -> None:
    database = DatabaseConnection(POSTGRES, pool_size=3)
    with pytest.raises(error):
        database.configure(unset=unset)
    assert database._options["pool_size"] == 3


def test_configure_unset_native_execution_restores_the_default() -> None:
    database = DatabaseConnection(POSTGRES, native_execution=False)
    database.configure(unset=["native_execution"])
    assert database._native_execution is True
