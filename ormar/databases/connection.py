"""
DatabaseConnection module - provides async database connection management.
"""

import asyncio
import logging
from contextlib import AsyncExitStack, aclosing, asynccontextmanager, nullcontext
from contextvars import ContextVar
from typing import (
    Any,
    AsyncContextManager,
    AsyncGenerator,
    AsyncIterator,
    Iterable,
    List,
    Mapping,
    Optional,
    Set,
)

from sqlalchemy import event
from sqlalchemy.engine import make_url
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.ext.asyncio import (
    AsyncConnection,
    AsyncEngine,
    AsyncTransaction,
    create_async_engine,
)
from sqlalchemy.pool import PoolResetState
from sqlalchemy.sql import Executable
from sqlalchemy.util import greenlet_spawn

from ormar.databases.dialects import DialectRules, rules_for
from ormar.databases.engine_settings import EngineSettings
from ormar.databases.native.adapters import select_adapter
from ormar.databases.native.adapters.base import (
    established_raw_connection,
    execute_mutex,
    statements_waiting,
)
from ormar.databases.native.backend import NativeBackend
from ormar.databases.native.compiler import NativeCompiler
from ormar.databases.query_executor import QueryExecutor
from ormar.databases.transaction import Transaction, ensure_usable

_transaction_connection: ContextVar[Optional[AsyncConnection]] = ContextVar(
    "_transaction_connection", default=None
)

logger = logging.getLogger(__name__)

# releases of transactions cancelled while waiting for their connection's
# lock (see ``DatabaseConnection.finish_transaction``) and disposals of
# engines of a failed connect() or disconnect(), referenced until done
PENDING_RELEASES: Set["asyncio.Future[None]"] = set()


class DatabaseConnection:
    """
    Wrapper around SQLAlchemy AsyncEngine that provides a databases-compatible API.
    """

    def __init__(self, url: str, native_execution: bool = True, **options: Any) -> None:
        """
        Initialize database connection. Nothing connects yet: the options are
        resolved here (and again by ``configure()``) and the engines are
        created by ``connect()``.

        Example::

            database = DatabaseConnection(
                "sqlite+aiosqlite:///db.sqlite", pool_size=5, min_connections=2
            )
            await database.connect()
            database.engine.pool.size()  # 5
            database.engine.pool.checkedin()  # 2, opened up front

        :param url: Database URL with an async driver (e.g., postgresql+asyncpg://)
        :type url: str
        :param native_execution: run statements directly on the driver for
            asyncpg, asyncmy and aiosqlite instead of through SQLAlchemy's
            execution layer
        :type native_execution: bool
        :param options: Additional engine options passed to
            ``create_async_engine``, also settable later with ``configure()``.
            A pool with a size (the default ``QueuePool``) gets
            ``pool_size=10`` and ``max_overflow=10`` unless given.
            ``min_connections`` (default ``pool_size``) opens that many pooled
            connections on ``connect()`` (at most ``pool_size``), so the first
            concurrent queries do not wait for new connections; 0 keeps the
            pool lazy. ``iterate_pool_size`` (default 5) sizes the pool
            ``iterate()`` reads from outside a transaction, and its overflow;
            0 makes ``iterate()`` read on the main pool. A pool without a size
            (``poolclass=NullPool``, ``StaticPool``, SQLite ``:memory:``) or a
            ``pool`` instance opens nothing up front and has no ``iterate()``
            pool. ``json_serializer`` and ``json_deserializer`` of JSON
            columns default to meteorjson.
        :type options: Any
        """
        self._url = url
        self._options = options
        self._engine: Optional[AsyncEngine] = None
        self._autocommit_engine: Optional[AsyncEngine] = None
        self._iterate_engine: Optional[AsyncEngine] = None
        self.rules: DialectRules = rules_for(
            backend_name=make_url(url).get_backend_name()
        )
        self._global_transaction: Optional[Transaction] = None
        self._connect_lock: Optional[asyncio.Lock] = None
        self._connect_lock_loop: Optional[asyncio.AbstractEventLoop] = None
        self._creation: Optional["asyncio.Future[None]"] = None
        self._native_execution = native_execution
        self.native_backend: Optional[NativeBackend] = None
        self._settings = self._resolve_settings()

    def configure(self, *, unset: Iterable[str] = (), **options: Any) -> None:
        """
        Set options of the engine before ``connect()``, the same ones the
        constructor takes, e.g. when the instance is created at import and the
        pool is sized per process.

        Options given again replace the earlier values; ``None`` is a value,
        as in the constructor (e.g. ``pool_reset_on_return=None``). Options
        named in ``unset`` are removed first, so their defaults apply again
        (``native_execution`` goes back to True).

        Example::

            database = DatabaseConnection("sqlite+aiosqlite:///db.sqlite")
            database.configure(pool_size=2, max_overflow=2)
            await database.connect()
            database.engine.pool.size()  # 2
            database.configure(pool_size=3)  # RuntimeError, connected

            await database.disconnect()
            database.configure(unset=["pool_size"])
            await database.connect()
            database.engine.pool.size()  # 10, the default again

            database.configure(unset="pool_size")  # TypeError
            database.configure(unset=["timeout"])  # ValueError, not set

        :param unset: names of options to remove
        :type unset: Iterable[str]
        :param options: engine and ormar options, as in the constructor, and
            ``native_execution``
        :type options: Any
        :raises RuntimeError: when the database is connected
        :raises TypeError: when ``unset`` is a string
        :raises ValueError: when ``unset`` names an option that is not set
        :return: None
        :rtype: None
        """
        if self.is_connected:
            raise RuntimeError(
                "configure() takes effect when the engine is created: call it "
                "before connect(), or disconnect() first"
            )
        if isinstance(unset, str):
            raise TypeError(
                f"unset takes option names, e.g. unset=[{unset!r}], not a string"
            )
        unset = set(unset)
        unknown = unset - set(self._options) - {"native_execution"}
        if unknown:
            raise ValueError(f"unset names options that are not set: {sorted(unknown)}")
        if "native_execution" in unset:
            self._native_execution = True
        if "native_execution" in options:
            self._native_execution = options.pop("native_execution")
        for name in unset - {"native_execution"}:
            del self._options[name]
        self._options.update(options)
        self._settings = self._resolve_settings()

    def _resolve_settings(self) -> EngineSettings:
        """
        Resolve the current options for the engines, see
        ``EngineSettings.resolve``.

        Example::

            database = DatabaseConnection("sqlite+aiosqlite:///db.sqlite")
            database._resolve_settings().min_connections  # 10

        :return: resolved settings
        :rtype: EngineSettings
        """
        return EngineSettings.resolve(
            url=self._url,
            options=self._options,
            native_execution=self._native_execution,
            rules=self.rules,
        )

    @property
    def autocommit_switch(self) -> bool:
        """
        Transactions switch the driver connection's autocommit off and on
        again with ``SET autocommit`` (see ``begin_transaction``). True when
        the dialect needs it and the engine runs in AUTOCOMMIT.

        Example::

            DatabaseConnection("mysql+asyncmy://u:p@localhost/db").autocommit_switch
            # True
            DatabaseConnection(
                "mysql+asyncmy://u:p@localhost/db", isolation_level="READ COMMITTED"
            ).autocommit_switch  # False
            DatabaseConnection(
                "postgresql+asyncpg://u:p@localhost/db"
            ).autocommit_switch
            # False

        :return: whether transactions switch autocommit with ``SET autocommit``
        :rtype: bool
        """
        return self._settings.autocommit_switch

    async def connect(self) -> None:
        """
        Connect to the database by creating the async engine.

        Either the database ends up connected or nothing of the attempt is
        left: when opening the connections up front fails, or ``connect()`` is
        cancelled (e.g. by a startup timeout), the engines are disposed and
        the error is raised, so a retry connects again. A ``disconnect()``
        meanwhile stops it: ``connect()`` then raises ``ConnectionError``.

        Example::

            database = DatabaseConnection("sqlite+aiosqlite:///db.sqlite")
            await database.connect()
            database.is_connected  # True

            # nothing listens on port 1
            database = DatabaseConnection("postgresql+asyncpg://u:p@127.0.0.1:1/x")
            await database.connect()  # raises ConnectionRefusedError
            database.is_connected  # False, a later connect() starts over

        :raises ConnectionError: when ``disconnect()`` stopped the connect
        :return: None
        :rtype: None
        """
        # a second connect() while the first one opens the pool waits for it
        async with self._lock_for_running_loop():
            if self._engine is None:
                # in a task of its own, which disconnect() cancels
                creation = asyncio.ensure_future(self._create_engines())
                self._creation = creation
                try:
                    await creation
                    if self._settings.force_rollback:
                        # in the caller's task, whose queries join it
                        self._global_transaction = Transaction(
                            self, force_rollback=True
                        )
                        await self._global_transaction.__aenter__()
                except BaseException as error:
                    await self._dispose_shielded(engines=self._forget_engines())
                    current = asyncio.current_task()
                    # cancelling(): a driver may turn the cancellation into an
                    # error of its own, so the task does not end as cancelled
                    if creation.cancelling() and not (current and current.cancelling()):
                        raise ConnectionError(
                            "disconnect() stopped connect() while it opened the pool"
                        ) from error
                    raise
                finally:
                    self._creation = None

    async def _create_engines(self) -> None:
        """
        Resolve the engine settings (options set with ``configure()``
        included), create the engines (main, autocommit view and the
        ``iterate()`` pool where the dialect needs one), build the native
        backend and open ``min_connections`` pooled connections. ``connect()``
        runs it in a task of its own, so ``disconnect()`` can cancel it.

        Example::

            database = DatabaseConnection("sqlite+aiosqlite:///db.sqlite")
            await database._create_engines()
            database._engine  # AsyncEngine
            database._autocommit_engine is database._engine  # True on SQLite
            database._iterate_engine  # None, SQLite reads its rows at once
            database.native_backend  # NativeBackend with the aiosqlite adapter

        :return: None
        :rtype: None
        """
        # options edited since (``_options``) apply too
        settings = self._settings = self._resolve_settings()
        self._engine = create_async_engine(self._url, **settings.engine_options)
        if settings.iterate_options is not None:
            self._iterate_engine = create_async_engine(
                self._url, **settings.iterate_options
            )
        if settings.lazy_reset_adapter is not None:
            for engine in filter(None, (self._engine, self._iterate_engine)):
                event.listen(
                    engine.sync_engine, "reset", self._reset_returned_connection
                )
        # Engine (or a view of the same engine/pool) in AUTOCOMMIT mode.
        # Standalone queries use this to avoid a BEGIN/COMMIT round-trip
        # per call, matching legacy `databases`-library semantics. Explicit
        # Transactions keep using ``self._engine`` so BEGIN / SAVEPOINT
        # still work.
        self._autocommit_engine = (
            self._engine
            if settings.autocommit_by_default
            else self._engine.execution_options(isolation_level="AUTOCOMMIT")
        )

        self.native_backend = build_native_backend(
            dialect=self._engine.dialect, enabled=self._native_execution
        )

        # Set up SQLite foreign keys pragma if using SQLite
        if self.rules.foreign_keys_pragma:  # pragma: nocover

            @event.listens_for(self._engine.sync_engine, "connect")
            def set_sqlite_pragma(dbapi_conn: Any, connection_record: Any) -> None:
                """
                Turn on foreign key checks on every new SQLite connection,
                which SQLite leaves off by default.

                Example::

                    async with database.engine.connect() as conn:
                        await conn.execute(text("PRAGMA foreign_keys"))  # 1

                :param dbapi_conn: new DBAPI connection
                :type dbapi_conn: Any
                :param connection_record: pool record of the connection
                :type connection_record: Any
                """
                cursor = dbapi_conn.cursor()
                cursor.execute("PRAGMA foreign_keys=ON")
                cursor.close()

        await self._open_min_connections()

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
        adapter = self._settings.lazy_reset_adapter
        assert adapter is not None
        if adapter.needs_rollback_on_return(dbapi_connection):
            dbapi_connection.rollback()

    async def _open_min_connections(self) -> None:
        """
        Open ``min_connections`` pooled connections at once and return them to
        the pool, capped at the pool size (connections beyond it are closed
        when returned).

        When one of them fails, the others are cancelled and every opened one
        is returned before its error is raised, so none stays checked out.

        Example::

            database = DatabaseConnection(
                "sqlite+aiosqlite:///db.sqlite", pool_size=3, min_connections=2
            )
            await database.connect()  # calls _open_min_connections()
            database.engine.pool.checkedin()  # 2

        :return: None
        :rtype: None
        """
        assert self._engine is not None
        count = self._settings.min_connections
        if count > 0:
            async with AsyncExitStack() as stack:
                try:
                    async with asyncio.TaskGroup() as group:
                        for _ in range(count):
                            group.create_task(
                                stack.enter_async_context(self._engine.connect())
                            )
                except BaseExceptionGroup as failed:
                    # a connection error, not the cancellation, when the
                    # caller is cancelled while a connect fails (TaskGroup)
                    raise failed.exceptions[0] from None

    async def disconnect(self) -> None:
        """
        Disconnect from the database and dispose of the engine.
        In case of force_rollback, also roll back the global transaction.
        """
        # stops a connect() that is opening the pool (it may wait for a
        # connection that never answers), then waits for it to clean up
        if self._creation is not None:
            self._creation.cancel()
        async with self._lock_for_running_loop():
            if self._engine is not None:
                try:
                    if self._settings.force_rollback:
                        assert self._global_transaction is not None
                        await self._global_transaction.__aexit__()
                finally:
                    # also when the rollback fails, so connect() starts over
                    await self._dispose_shielded(engines=self._forget_engines())

    def _lock_for_running_loop(self) -> asyncio.Lock:
        """
        Return the lock ``connect()`` and ``disconnect()`` run under, one per
        event loop: an asyncio lock used in one loop fails in another, and a
        database created at import is often used by several (``asyncio.run``
        called again, a loop per test).

        Example::

            async def lock():
                return database._lock_for_running_loop()


            asyncio.run(lock()) is asyncio.run(lock())  # False, a lock per loop
            # within one loop every call returns the same lock

        :return: lock of the running event loop
        :rtype: asyncio.Lock
        """
        loop = asyncio.get_running_loop()
        if self._connect_lock is None or self._connect_lock_loop is not loop:
            self._connect_lock = asyncio.Lock()
            self._connect_lock_loop = loop
        return self._connect_lock

    def _forget_engines(self) -> List[AsyncEngine]:
        """
        Forget the engines, so the database reads as disconnected at once.
        The caller disposes of the returned engines (see ``_dispose_shielded``).

        Example::

            engine = database.engine  # connected, SQLite
            database._forget_engines() == [engine]  # True
            database.is_connected  # False

        :return: the engines to dispose of
        :rtype: List[AsyncEngine]
        """
        engines = [
            engine
            for engine in (self._engine, self._iterate_engine)
            if engine is not None
        ]
        self._engine = None
        self._iterate_engine = None
        self._autocommit_engine = None
        self._global_transaction = None
        self.native_backend = None
        return engines

    async def _dispose_shielded(self, engines: List[AsyncEngine]) -> None:
        """
        Dispose of forgotten engines in a task a cancellation of the caller
        does not stop, so their pooled connections are closed.

        Example::

            database = DatabaseConnection(
                "sqlite+aiosqlite:///db.sqlite", pool_size=3, min_connections=2
            )
            await database.connect()
            engine = database.engine
            engine.pool.checkedin()  # 2
            await database._dispose_shielded(engines=database._forget_engines())
            engine.pool.checkedin()  # 0

        :param engines: engines to dispose of
        :type engines: List[AsyncEngine]
        """
        disposal = asyncio.ensure_future(dispose_engines(engines=engines))
        PENDING_RELEASES.add(disposal)
        disposal.add_done_callback(PENDING_RELEASES.discard)
        await asyncio.shield(disposal)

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
    def iterate_engine(self) -> Optional[AsyncEngine]:
        """
        Engine of the pool ``iterate()`` reads from outside a transaction, or
        None when it reads on ``engine`` (SQLite, ``iterate_pool_size=0``, not
        connected). Event listeners of ``engine``
        do not apply to it, attach them to both.
        """
        return self._iterate_engine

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
        Switch a freshly checked out connection to the server's default isolation
        level when the engine runs in AUTOCOMMIT, so explicit transactions get
        a real BEGIN / COMMIT. The pool resets it back to AUTOCOMMIT on checkin.

        :param conn: connection checked out from the main engine
        :type conn: AsyncConnection
        """
        if self._settings.autocommit_by_default:  # pragma: no cover
            await conn.execution_options(
                isolation_level=conn.dialect.default_isolation_level
            )

    async def begin_transaction(self, connection: AsyncConnection) -> AsyncTransaction:
        """
        Begin a transaction on a connection checked out from the main engine
        for an outermost ``Transaction``.

        A connection of an AUTOCOMMIT engine (the default on SQLite and MySQL,
        or ``isolation_level="AUTOCOMMIT"``) has to leave autocommit, or
        statements commit on their own and a rollback undoes nothing:

        * SQLite sends ``BEGIN`` with any isolation level, or
          ``RELEASE SAVEPOINT`` with no outer transaction commits;
        * MySQL switches the driver connection with ``SET autocommit=0`` and
          back in ``release_transaction_connection``, two statements instead
          of SQLAlchemy's isolation level switch, which also sets the
          isolation level and commits, and rolls back on return. Statements
          after an implicit commit (DDL, ``TRUNCATE``) still run in a
          transaction;
        * other backends switch the connection to the server's default
          isolation level, which the pool resets on checkin.

        :param connection: connection checked out from the main engine
        :type connection: AsyncConnection
        :return: the begun transaction
        :rtype: AsyncTransaction
        """
        settings = self._settings
        leaves_autocommit = self.rules.explicit_begin or settings.autocommit_switch
        if settings.engine_in_autocommit and not leaves_autocommit:
            await connection.execution_options(
                isolation_level=connection.dialect.default_isolation_level
            )
        transaction = await connection.begin()
        # Issued after conn.begin() to avoid conflicting with SQLAlchemy's
        # autobegin.
        if self.rules.explicit_begin:
            await connection.exec_driver_sql("BEGIN")
        elif settings.autocommit_switch:
            await connection.exec_driver_sql("SET autocommit=0")
        # Natively executed statements bypass SQLAlchemy, whose asyncpg
        # adapter only starts the transaction on its own first statement.
        await self.start_driver_transaction(connection=connection)
        return transaction

    async def finish_transaction(
        self,
        connection: AsyncConnection,
        transaction: AsyncTransaction,
        *,
        commit: bool,
        raise_errors: bool,
    ) -> None:
        """
        Commit or roll back the transaction of an outermost ``Transaction``
        and give its connection back to the pool (see
        ``release_transaction_connection``).

        Tasks sharing the transaction (``asyncio.gather`` in it) run their
        statements on the same connection, one at a time under the
        connection's execution lock. The ``COMMIT`` or ``ROLLBACK`` and the
        release take that lock too, so they never overlap a running
        statement, and no statement runs between the end of the transaction
        and the release, where it would not belong to any transaction.
        Statements still waiting for the lock fail on the dropped connection::

            async with database.transaction():
                await asyncio.gather(failing(), writer())
            # failing() raised: ROLLBACK, writer()'s next statement fails

        A connection invalidated in the transaction (e.g. a cancelled
        statement) runs no statement any more, so it is ended without the
        lock. A task cancelled while it waits for the lock still gives the
        connection back once the running statement is done, also when it is
        cancelled again meanwhile (an anyio cancel scope).

        A ``"commit"`` or ``"rollback"`` event listener of the engine must not
        run SQL on the connection, it would wait for the lock held here
        forever.

        :param connection: connection the transaction runs on
        :type connection: AsyncConnection
        :param transaction: the outermost transaction
        :type transaction: AsyncTransaction
        :param commit: commit the transaction, otherwise roll it back
        :type commit: bool
        :param raise_errors: raise an error of the release; False while
            another error is raised, which it would replace
        :type raise_errors: bool
        """
        raw = established_raw_connection(connection=connection)
        lock = nullcontext() if raw is None else execute_mutex(raw=raw)
        released = False
        try:
            async with lock:
                ended = False
                try:
                    if commit:
                        await transaction.commit()
                    else:
                        await transaction.rollback()
                    ended = True
                finally:
                    released = True
                    await self.release_transaction_connection(
                        connection=connection,
                        ended=ended,
                        raise_errors=raise_errors and ended,
                    )
        finally:
            if not released:
                # cancelled while a statement of a task sharing the
                # transaction held the lock: release once it is done, in a
                # task, as a cancel scope cancels every await of this one
                release = asyncio.ensure_future(
                    self._release_after_lock(connection=connection, lock=lock)
                )
                PENDING_RELEASES.add(release)
                release.add_done_callback(PENDING_RELEASES.discard)
                await asyncio.shield(release)

    async def _release_after_lock(
        self, connection: AsyncConnection, lock: AsyncContextManager[Any]
    ) -> None:
        """
        Release the connection of a transaction that did not end, once the
        statement holding the connection's lock is done. An error of the
        release is logged, not raised.

        :param connection: connection the transaction ran on
        :type connection: AsyncConnection
        :param lock: execution lock of the connection
        :type lock: AsyncContextManager[Any]
        """
        try:
            async with lock:
                await self.release_transaction_connection(
                    connection=connection, ended=False, raise_errors=False
                )
        except Exception:
            # the task's cancellation is raised, an error here would replace
            # it or, after a second cancel, never be retrieved
            logger.exception("Releasing the connection of a cancelled transaction")

    async def release_transaction_connection(
        self, connection: AsyncConnection, *, ended: bool, raise_errors: bool
    ) -> None:
        """
        Give the connection of an outermost ``Transaction`` back to the pool,
        on MySQL back in autocommit first. A connection whose autocommit could
        not be switched back is invalidated, so the pool never hands it out
        with autocommit off. So is a connection that statements of other
        tasks wait for (see ``finish_transaction``), so they fail instead of
        running on a pooled connection.

        :param connection: connection the transaction ran on
        :type connection: AsyncConnection
        :param ended: the transaction was committed or rolled back; if not
            (it failed to start, to commit or to roll back) it is rolled back
            first, as ``SET autocommit=1`` would commit it
        :type ended: bool
        :param raise_errors: raise an error of switching autocommit back;
            False while another error is raised, which it would replace
        :type raise_errors: bool
        """
        try:
            if self._settings.autocommit_switch and not connection.invalidated:
                await self._restore_autocommit(
                    connection=connection, rollback=not ended
                )
        except Exception:
            if raise_errors:
                raise
        finally:
            raw = established_raw_connection(connection=connection)
            if raw is not None and statements_waiting(mutex=execute_mutex(raw=raw)):
                await connection.invalidate()
                raw = None
            if raw is None:
                await connection.close()
            else:
                await self._close_dropping_late_statements(
                    connection=connection, raw=raw
                )

    async def _close_dropping_late_statements(
        self, connection: AsyncConnection, raw: Any
    ) -> None:
        """
        Close a connection, then invalidate its pooled connection if
        statements of other tasks started waiting for its lock meanwhile:
        the pool reset (aiomysql's ``ROLLBACK``) lets other tasks run, and
        their statements would otherwise run on the pooled connection
        outside of any transaction once the lock is released.

        :param connection: connection the transaction ran on
        :type connection: AsyncConnection
        :param raw: its pooled raw connection
        :type raw: Any
        """
        mutex = execute_mutex(raw=raw)
        record = raw._connection_record
        await connection.close()
        if statements_waiting(mutex=mutex):
            # the connection is back in the pool already: a checkout in the
            # moment the record closes it gets an error, accepted for this
            # rare case
            await greenlet_spawn(record.invalidate)

    async def _restore_autocommit(
        self, connection: AsyncConnection, *, rollback: bool
    ) -> None:
        """
        Send ``SET autocommit=1`` on the driver connection, outside of
        SQLAlchemy, which would begin a transaction for it and end that one
        with a ``ROLLBACK``. The reply refreshes asyncmy's status flags, so
        the pool reset sees the connection idle (see
        ``_reset_returned_connection``).

        :param connection: valid connection the transaction ran on
        :type connection: AsyncConnection
        :param rollback: send ``ROLLBACK`` first, for a transaction that may
            still be open
        :type rollback: bool
        """
        try:
            raw = established_raw_connection(connection=connection)
            assert raw is not None
            async with raw.driver_connection.cursor() as cursor:
                if rollback:
                    await cursor.execute(query="ROLLBACK")
                await cursor.execute(query="SET autocommit=1")
        except BaseException:
            await connection.invalidate()
            raise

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
            scope of the executor. Use for multi-row ``execute_many``
            batches, which AUTOCOMMIT would commit row by row.
        :type transactional: bool
        :return: QueryExecutor wrapping a connection
        :rtype: QueryExecutor
        """
        trans_conn = self.get_transaction_connection()
        if trans_conn is not None:
            # Inside a transaction - reuse the transaction's connection
            ensure_usable(connection=trans_conn)
            yield QueryExecutor(
                connection=trans_conn,
                native=self.native_backend,
                unbuffered_streams=self.rules.unbuffered_streams,
            )
        elif transactional:
            async with self.transaction():
                conn = self.get_transaction_connection()
                assert conn is not None
                yield QueryExecutor(
                    connection=conn,
                    native=self.native_backend,
                    unbuffered_streams=self.rules.unbuffered_streams,
                )
        else:
            # Outside transaction: use AUTOCOMMIT view so each statement
            # commits at the driver level with no extra BEGIN/COMMIT
            # round-trip.
            assert self._autocommit_engine is not None
            async with self._autocommit_engine.connect() as conn:
                yield QueryExecutor(
                    connection=conn,
                    native=self.native_backend,
                    unbuffered_streams=self.rules.unbuffered_streams,
                )

    async def iterate(
        self, query: Executable, params: Optional[Mapping[str, Any]] = None
    ) -> AsyncGenerator[Any, None]:
        """
        Yield the rows of a query as the caller asks for them.

        Inside a transaction the rows stream on its connection. Outside one
        they stream in a transaction of their own, on a connection of the
        iterate pool, that other queries of the task do not join; on SQLite,
        where an open read blocks writes of other connections, they are read
        at once instead.

        :param query: SQLAlchemy query expression
        :type query: Executable
        :param params: values for named bind parameters of the query, by name
        :type params: Optional[Mapping[str, Any]]
        :return: rows keyed by result label
        :rtype: AsyncGenerator[Any, None]
        """
        async with AsyncExitStack() as stack:
            connection = self.get_transaction_connection()
            if connection is None:
                if self.rules.buffered_iterate:
                    async with self.get_query_executor() as executor:
                        rows = await executor.fetch_all(query=query, params=params)
                    for row in rows:
                        yield row
                    return
                # a transaction the queries of the loop body do not join
                transaction = await stack.enter_async_context(
                    Transaction(self, engine=self._iterate_engine or self.engine)
                )
                connection = transaction.connection
            else:
                ensure_usable(connection=connection)
            executor = QueryExecutor(
                connection=connection,
                native=self.native_backend,
                unbuffered_streams=self.rules.unbuffered_streams,
            )
            # closed before its transaction ends, not later by the garbage
            # collector on a connection back in the pool
            stream = await stack.enter_async_context(
                aclosing(executor.iterate(query=query, params=params))
            )
            async for row in stream:
                yield row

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


async def dispose_engines(engines: List[AsyncEngine]) -> None:
    """
    Dispose of engines, closing their pooled connections. Runs as the task
    ``DatabaseConnection._dispose_shielded`` shields from cancellation.

    Example::

        database = DatabaseConnection(
            "sqlite+aiosqlite:///db.sqlite", pool_size=3, min_connections=2
        )
        await database.connect()
        engine = database.engine
        engine.pool.checkedin()  # 2
        await dispose_engines(engines=[engine])
        engine.pool.checkedin()  # 0

    :param engines: engines to dispose of
    :type engines: List[AsyncEngine]
    :return: None
    :rtype: None
    """
    for engine in engines:
        await engine.dispose()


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
