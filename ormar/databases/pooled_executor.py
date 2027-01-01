"""
PooledQueryExecutor module - runs the queries outside of a transaction on a
pool connection, without an SQLAlchemy connection around it.
"""

import asyncio
from types import TracebackType
from typing import Optional, Type, cast

from sqlalchemy import exc
from sqlalchemy.engine import Connection, Engine
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.pool import PoolProxiedConnection, QueuePool
from sqlalchemy.util import greenlet_spawn

from ormar.databases.native.backend import NativeBackend
from ormar.databases.query_executor import QueryExecutor


def checkout_raw_connection(engine: Engine) -> PoolProxiedConnection:
    """
    Check a connection out of the engine's pool, raising the error opening an
    SQLAlchemy connection raises when the driver cannot connect
    (``sqlalchemy.exc.OperationalError`` and the like).

    Example::

        raw = await greenlet_spawn(checkout_raw_connection, engine=engine.sync_engine)
        engine.pool.checkedout()  # 1
        await greenlet_spawn(raw.close)
        engine.pool.checkedout()  # 0

        bad = create_async_engine("sqlite+aiosqlite:////no/such/dir/db.sqlite")
        await greenlet_spawn(checkout_raw_connection, engine=bad.sync_engine)
        # raises sqlalchemy.exc.OperationalError

    :param engine: engine of the pool
    :type engine: Engine
    :return: pool connection
    :rtype: PoolProxiedConnection
    """
    try:
        return engine.raw_connection()
    except engine.dialect.loaded_dbapi.Error as error:
        # private SQLAlchemy API, the one ``Connection()`` raises with; guarded
        # in test_sqlalchemy_internals.py, check it on SQLAlchemy upgrades
        Connection._handle_dbapi_exception_noconnection(
            e=error, dialect=engine.dialect, engine=engine
        )


class PooledQueryExecutor(QueryExecutor):
    """
    Executes queries outside of a transaction on a connection checked out of
    the pool for the ``async with`` block. Opening an SQLAlchemy connection per
    query costs more than most native queries (about 40 µs of CPU), so one is
    opened around the pool connection only when a statement needs it: one run
    through SQLAlchemy, ``iterate()`` or a driver error to translate.

    Example::

        async with PooledQueryExecutor(
            engine=database._autocommit_engine,
            native=database.native_backend,
            unbuffered_streams=False,
        ) as executor:
            await executor.fetch_all(query=select(albums.c.id, albums.c.name))
            # [{"id": 1, "name": "Rock"}], run natively, no SQLAlchemy connection
            await executor.fetch_all(query=text("SELECT name FROM albums"))
            # [{"name": "Rock"}], through SQLAlchemy: the connection is opened now
    """

    def __init__(
        self, engine: AsyncEngine, native: NativeBackend, unbuffered_streams: bool
    ) -> None:
        """
        :param engine: engine to check out from (the AUTOCOMMIT view)
        :type engine: AsyncEngine
        :param native: native backend of the database
        :type native: NativeBackend
        :param unbuffered_streams: as in ``QueryExecutor``
        :type unbuffered_streams: bool
        """
        super().__init__(
            connection=None, native=native, unbuffered_streams=unbuffered_streams
        )
        self._engine = engine
        self._interrupted = False
        # statements of several tasks may need the first connection at once
        self._opening = asyncio.Lock()

    async def __aenter__(self) -> "PooledQueryExecutor":
        self._raw = await greenlet_spawn(
            checkout_raw_connection, engine=self._engine.sync_engine
        )
        return self

    async def __aexit__(
        self,
        exc_type: Optional[Type[BaseException]],
        exc_value: Optional[BaseException],
        traceback: Optional[TracebackType],
    ) -> None:
        """
        Give the connection back to the pool. When that may wait for the
        server, a cancellation does not stop it, as in SQLAlchemy's ``async
        with engine.connect()``: on some SQLAlchemy versions the pool would
        never get the slot back. After native statements alone nothing waits
        (see ``NativeBackend.pooled_queries``), and the shield, a task of its
        own, would cost most of what the missing SQLAlchemy connection saves.
        """
        if self._connection is not None:
            await self._connection.__aexit__(exc_type, exc_value, traceback)
        elif self._interrupted or self._pool_overflows():
            await asyncio.shield(asyncio.ensure_future(greenlet_spawn(self._raw.close)))
        else:
            await greenlet_spawn(self._raw.close)

    def _pool_overflows(self) -> bool:
        """
        Tell if more connections are open than the pool keeps, so the returned
        one may be closed, which waits for the server.

        Example::

            # pool_size=1, max_overflow=1
            async with database.get_query_executor() as first:
                first._pool_overflows()  # False
                async with database.get_query_executor() as second:
                    second._pool_overflows()  # True

        :return: the pool holds overflow connections
        :rtype: bool
        """
        return cast(QueuePool, self._engine.sync_engine.pool).overflow() > 0

    async def _sa_connection(self) -> AsyncConnection:
        """
        Return the SQLAlchemy connection of the executor, opened around the
        checked out pool connection on first use.

        Example::

            async with database.get_query_executor() as executor:
                executor._connection  # None
                first = await executor._sa_connection()  # AsyncConnection
                await executor._sa_connection() is first  # True, opened once

        :raises ResourceClosedError: when the pool connection was given back
        :return: SQLAlchemy connection
        :rtype: AsyncConnection
        """
        async with self._opening:
            if self._connection is None:
                if self._raw.dbapi_connection is None:
                    raise exc.ResourceClosedError("This Connection is closed")
                sync_connection = await greenlet_spawn(
                    Connection, engine=self._engine.sync_engine, connection=self._raw
                )
                self._connection = AsyncConnection(
                    async_engine=self._engine, sync_connection=sync_connection
                )
        return self._connection

    async def _invalidate(self) -> None:
        """
        Close the connection a statement was interrupted on, so it never
        returns to the pool.

        :return: None
        :rtype: None
        """
        self._interrupted = True
        if self._connection is None:
            await greenlet_spawn(self._raw.invalidate)
        else:
            await super()._invalidate()
