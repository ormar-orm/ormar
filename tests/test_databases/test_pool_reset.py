"""
With asyncmy and native execution a connection returned to the pool is rolled
back only when the adapter says it may not be idle, which saves the
``ROLLBACK`` round trip after every standalone query. Every other setup keeps
the pool's own rollback. The asyncmy side runs in
``test_native_adapter_asyncmy.py``.
"""

import pytest
from sqlalchemy.pool import PoolResetState
from sqlalchemy.pool.base import reset_commit, reset_none, reset_rollback

from ormar.databases.connection import DatabaseConnection
from ormar.databases.native.adapters import DriverAdapter
from ormar.databases.native.adapters.asyncmy import AsyncmyAdapter

ASYNCMY_URL = "mysql+asyncmy://user:pass@127.0.0.1:1/db"


class FakeConnection:
    def __init__(self) -> None:
        self.rollbacks = 0

    def rollback(self) -> None:
        self.rollbacks += 1


def adapter_answering(answer: bool) -> type:
    class Adapter(DriverAdapter):
        @staticmethod
        def needs_rollback_on_return(dbapi_connection):
            return answer

    return Adapter


def test_adapters_roll_back_every_connection_by_default():
    assert not DriverAdapter.lazy_pool_reset
    assert DriverAdapter.needs_rollback_on_return(object())


@pytest.mark.parametrize(
    "state, answer, rollbacks",
    [
        (PoolResetState(False, False, True), True, 1),
        (PoolResetState(False, False, True), False, 0),
        # the transaction was already closed by SQLAlchemy
        (PoolResetState(True, False, True), True, 0),
        # the connection is terminated, not reused
        (PoolResetState(False, True, False), True, 0),
    ],
)
def test_reset_listener(state, answer, rollbacks):
    connection = FakeConnection()
    adapter_answering(answer).reset_returned_connection(connection, None, state)
    assert connection.rollbacks == rollbacks


async def pool_reset(url: str, **options) -> tuple:
    database = DatabaseConnection(url, min_connections=0, **options)
    await database.connect()
    try:
        pool = database.engine.pool
        return pool._reset_on_return, len(pool.dispatch.reset)
    finally:
        await database.disconnect()


@pytest.mark.asyncio
async def test_asyncmy_native_engine_replaces_pool_rollback():
    assert await pool_reset(ASYNCMY_URL) == (reset_none, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url, options, reset",
    [
        (ASYNCMY_URL, {"pool_reset_on_return": "rollback"}, reset_rollback),
        (ASYNCMY_URL, {"pool_reset_on_return": "commit"}, reset_commit),
        (ASYNCMY_URL, {"pool_reset_on_return": None}, reset_none),
        (ASYNCMY_URL, {"native_execution": False}, reset_rollback),
        ("mysql+aiomysql://user:pass@127.0.0.1:1/db", {}, reset_rollback),
        ("sqlite+aiosqlite:///pool_reset.db", {}, reset_rollback),
    ],
)
async def test_engine_keeps_pool_reset(url, options, reset):
    assert await pool_reset(url, **options) == (reset, 0)


@pytest.mark.asyncio
async def test_connection_returned_after_configure_resets_as_its_engine(monkeypatch):
    monkeypatch.setattr(
        AsyncmyAdapter, "needs_rollback_on_return", staticmethod(lambda conn: True)
    )
    database = DatabaseConnection(ASYNCMY_URL, min_connections=0)
    await database.connect()
    pool = database.engine.pool
    await database.disconnect()
    database.configure(native_execution=False)
    connection = FakeConnection()
    pool.dispatch.reset(connection, None, PoolResetState(False, False, True))
    assert connection.rollbacks == 1
