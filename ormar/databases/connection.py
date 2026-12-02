"""
DatabaseConnection module - provides async database connection management.
"""

import asyncio
from contextlib import AsyncExitStack, asynccontextmanager
from contextvars import ContextVar
from typing import Any, AsyncIterator, Optional, Type

from sqlalchemy import event
from sqlalchemy.engine import make_url
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, create_async_engine
from sqlalchemy.pool import PoolResetState

from ormar.databases.dialects import DialectRules, rules_for
from ormar.databases.native.adapters import ADAPTERS, DriverAdapter, select_adapter
from ormar.databases.native.backend import NativeBackend
from ormar.databases.native.compiler import NativeCompiler
from ormar.databases.query_executor import QueryExecutor
from ormar.databases.transaction import Transaction
from ormar.fields.parsers import deserialize_json_column, serialize_json_column

_transaction_connection: ContextVar[Optional[AsyncConnection]] = ContextVar(
    "_transaction_connection", default=None
)


class DatabaseConnection:
    """
    Wrapper around SQLAlchemy AsyncEngine that provides a databases-compatible API.
    """

    def __init__(self, url: str, native_execution: bool = True, **options: Any) -> None:
        """
        Initialize database connection.

        :param url: Database URL with an async driver (e.g., postgresql+asyncpg://)
        :param native_execution: run statements directly on the driver for
            asyncpg, asyncmy and aiosqlite instead of through SQLAlchemy's
            execution layer
        :param options: Additional engine options passed to
            ``create_async_engine``; ``pool_size`` defaults to 10 and
            ``max_overflow`` to 10. ``min_connections`` (default
            ``pool_size``) opens that many pooled connections on
            ``connect()`` (at most ``pool_size``), so the first concurrent
            queries do not wait for new connections; 0 keeps the pool lazy.
            ``json_serializer`` and ``json_deserializer`` of JSON columns
            default to orjson.
        """
        self._force_rollback = options.pop("force_rollback", False)
        self._url = url
        # Set reasonable pool defaults if not provided; overflow connections are
        # closed on checkin, so pool_size should cover the usual concurrency
        if "pool_size" not in options:
            options["pool_size"] = 10
        if "max_overflow" not in options:
            options["max_overflow"] = 10
        options.setdefault("json_serializer", serialize_json_column)
        options.setdefault("json_deserializer", deserialize_json_column)
        self._min_connections = options.pop("min_connections", options["pool_size"])
        self._options = options
        self._engine: Optional[AsyncEngine] = None
        self._autocommit_engine: Optional[AsyncEngine] = None
        self.rules: DialectRules = rules_for(
            backend_name=make_url(url).get_backend_name()
        )
        self._autocommit_by_default = (
            "isolation_level" not in options and self.rules.autocommit_engine
        )
        #: transactions open with an explicit ``BEGIN``, which on the
        #: AUTOCOMMIT engine starts one at the server's isolation level while
        #: the connection stays in autocommit, instead of switching the
        #: connection out of autocommit and back (four more statements on
        #: MySQL); with a user-set isolation level only the rules ask for it
        self.explicit_begin = self.rules.explicit_begin or self._autocommit_by_default
        # With a native driver that can tell an idle connection apart, the
        # pool's rollback of every returned connection is replaced by one
        # that skips idle connections (see ``_reset_returned_connection``).
        adapter_cls = ADAPTERS.get(make_url(url).get_driver_name())
        self._lazy_reset_adapter: Optional[Type[DriverAdapter]] = (
            adapter_cls
            if native_execution
            and adapter_cls is not None
            and adapter_cls.lazy_pool_reset
            and "pool_reset_on_return" not in options
            else None
        )

        self._global_transaction: Optional[Transaction] = None
        self._native_execution = native_execution
        self.native_backend: Optional[NativeBackend] = None

    async def connect(self) -> None:
        """Connect to the database by creating the async engine."""
        if self._engine is None:
            engine_options = dict(self._options)
            if self._autocommit_by_default:
                engine_options["isolation_level"] = "AUTOCOMMIT"
            if self._lazy_reset_adapter is not None:
                engine_options["pool_reset_on_return"] = None
            self._engine = create_async_engine(self._url, **engine_options)
            if self._lazy_reset_adapter is not None:
                event.listen(
                    self._engine.sync_engine, "reset", self._reset_returned_connection
                )
            # Engine (or a view of the same engine/pool) in AUTOCOMMIT mode.
            # Standalone queries use this to avoid a BEGIN/COMMIT round-trip
            # per call, matching legacy `databases`-library semantics. Explicit
            # Transactions keep using ``self._engine`` so BEGIN / SAVEPOINT
            # still work.
            self._autocommit_engine = (
                self._engine
                if self._autocommit_by_default
                else self._engine.execution_options(isolation_level="AUTOCOMMIT")
            )

            self.native_backend = build_native_backend(
                dialect=self._engine.dialect, enabled=self._native_execution
            )

            # Set up SQLite foreign keys pragma if using SQLite
            if self.rules.foreign_keys_pragma:  # pragma: nocover

                @event.listens_for(self._engine.sync_engine, "connect")
                def set_sqlite_pragma(dbapi_conn: Any, connection_record: Any) -> None:
                    cursor = dbapi_conn.cursor()
                    cursor.execute("PRAGMA foreign_keys=ON")
                    cursor.close()

            await self._open_min_connections()

            if self._force_rollback:
                assert self._global_transaction is None
                self._global_transaction = Transaction(
                    self, force_rollback=self._force_rollback
                )
                await self._global_transaction.__aenter__()

    def _reset_returned_connection(
        self,
        dbapi_connection: Any,
        connection_record: Any,
        reset_state: PoolResetState,
    ) -> None:
        """
        Pool ``reset`` listener that replaces the pool's rollback on return
        when the native adapter has ``lazy_pool_reset``. It rolls back the
        same connections the pool would, except the ones the adapter knows
        are idle::

            await Album.objects.get(id=1)  # asyncmy: no ROLLBACK after the SELECT

        :param dbapi_connection: SQLAlchemy's adapted DBAPI connection
        :type dbapi_connection: Any
        :param connection_record: pool record of the connection
        :type connection_record: Any
        :param reset_state: why and how the connection is reset
        :type reset_state: PoolResetState
        """
        # Same conditions as the pool's own rollback: a connection that cannot
        # be used from here is terminated instead, and one whose transaction
        # SQLAlchemy just closed needs no second rollback.
        if not reset_state.asyncio_safe or reset_state.transaction_was_reset:
            return
        assert self._lazy_reset_adapter is not None
        if self._lazy_reset_adapter.needs_rollback_on_return(dbapi_connection):
            dbapi_connection.rollback()

    async def _open_min_connections(self) -> None:
        """
        Open ``min_connections`` pooled connections at once and return them to
        the pool, capped at the pool size (connections beyond it are closed
        when returned).
        """
        assert self._engine is not None
        count = min(self._min_connections, self._options["pool_size"])
        if count > 0:
            async with AsyncExitStack() as stack:
                await asyncio.gather(
                    *(
                        stack.enter_async_context(self._engine.connect())
                        for _ in range(count)
                    )
                )

    async def disconnect(self) -> None:
        """
        Disconnect from the database and dispose of the engine.
        In case of force_rollback, also roll back the global transaction.
        """
        if self._engine is not None:
            if self._force_rollback:
                assert self._global_transaction is not None
                await self._global_transaction.__aexit__()
                self._global_transaction = None

            await self._engine.dispose()
            self._engine = None
            self._autocommit_engine = None
            self.native_backend = None

    @property
    def is_connected(self) -> bool:
        """Check if the engine is connected."""
        return self._engine is not None

    @property
    def engine(self) -> AsyncEngine:
        """Get the async engine."""
        assert self._engine is not None, "DatabaseConnection not connected"
        return self._engine

    @property
    def dialect(self) -> Any:
        """Get the database dialect."""
        return self.engine.dialect

    @property
    def url(self) -> str:
        """Get the database URL."""
        return self._url

    @asynccontextmanager
    async def connection(self) -> AsyncIterator[AsyncConnection]:
        """
        Get a connection from the pool.
        If inside a transaction, returns the transaction connection.
        """
        trans_conn = _transaction_connection.get()
        if trans_conn is not None:
            yield trans_conn
        else:
            async with self.engine.connect() as conn:
                await self.restore_transaction_isolation(conn)
                yield conn

    async def restore_transaction_isolation(self, conn: AsyncConnection) -> None:
        """
        Switch a connection checked out by ``connection()`` to the server's
        default isolation level when the engine runs in AUTOCOMMIT, so it is
        not in autocommit, like a connection of an engine without it. The pool
        resets it back to AUTOCOMMIT on checkin.

        :param conn: connection checked out from the main engine
        :type conn: AsyncConnection
        """
        if self._autocommit_by_default:  # pragma: no cover
            await conn.execution_options(
                isolation_level=conn.dialect.default_isolation_level
            )

    def transaction(self, force_rollback: bool = False) -> Transaction:
        """
        Create a transaction context manager.

        :param force_rollback: If True, always rollback (used for testing)
        """
        return Transaction(self, force_rollback=force_rollback)

    @asynccontextmanager
    async def get_query_executor(
        self, *, transactional: bool = False
    ) -> AsyncIterator[QueryExecutor]:
        """
        Get connection, reusing transaction connection if in transaction.

        :param transactional: If True, open an explicit transaction for the
            scope of the executor. Use for server-side cursors (``iterate``)
            and multi-row ``execute_many`` batches, which need a real
            transaction either because AUTOCOMMIT would commit each row
            separately or because the driver (asyncpg) requires a
            transaction for streaming.
        :type transactional: bool
        :return: QueryExecutor wrapping a connection
        :rtype: QueryExecutor
        """
        trans_conn = self.get_transaction_connection()
        if trans_conn is not None:
            # Inside a transaction - reuse the transaction's connection
            yield QueryExecutor(connection=trans_conn, native=self.native_backend)
        elif transactional:
            async with self.transaction():
                conn = self.get_transaction_connection()
                assert conn is not None
                yield QueryExecutor(connection=conn, native=self.native_backend)
        else:
            # Outside transaction: use AUTOCOMMIT view so each statement
            # commits at the driver level with no extra BEGIN/COMMIT
            # round-trip.
            assert self._autocommit_engine is not None
            async with self._autocommit_engine.connect() as conn:
                yield QueryExecutor(connection=conn, native=self.native_backend)

    @property
    def atomic_execute_many(self) -> bool:
        """
        Whether ``execute_many`` outside a transaction is atomic on its own
        (native asyncpg), so a single batch needs no explicit transaction.

        ``bulk_create`` uses it to skip ``BEGIN``/``COMMIT`` around a lone
        ``executemany``: on asyncpg a failing row already leaves no rows
        inserted. Other drivers give no such guarantee, so a batch there
        still runs in a transaction.

        :return: True when a lone batch needs no transaction
        :rtype: bool
        """
        return (
            self.native_backend is not None
            and self.native_backend.adapter.atomic_execute_many
        )

    async def start_driver_transaction(self, connection: AsyncConnection) -> None:
        """
        Make sure the driver-level transaction is open on a connection
        SQLAlchemy began a transaction on, so natively executed statements
        run inside it.

        :param connection: connection with a begun transaction
        :type connection: AsyncConnection
        """
        if self.native_backend is not None:
            await self.native_backend.adapter.start_transaction(
                sa_connection=connection
            )

    def get_transaction_connection(self) -> Optional[AsyncConnection]:
        """Get the current transaction connection if in a transaction."""
        return _transaction_connection.get()

    def set_transaction_connection(self, conn: Optional[AsyncConnection]) -> None:
        """Set the current transaction connection."""
        _transaction_connection.set(conn)

    async def __aenter__(self) -> "DatabaseConnection":
        """Async context manager entry - connect to a database."""
        await self.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Async context manager exit - disconnect from database."""
        await self.disconnect()


def build_native_backend(dialect: Dialect, enabled: bool) -> Optional[NativeBackend]:
    """
    Build the native backend for the dialect's driver.

    :param dialect: dialect of the connected database
    :type dialect: Dialect
    :param enabled: whether native execution is enabled
    :type enabled: bool
    :return: native backend, or None when disabled or the driver has no adapter
    :rtype: Optional[NativeBackend]
    """
    adapter = select_adapter(dialect=dialect) if enabled else None
    if adapter is None:
        return None
    return NativeBackend(
        dialect=dialect, adapter=adapter, compiler=NativeCompiler(dialect=dialect)
    )
