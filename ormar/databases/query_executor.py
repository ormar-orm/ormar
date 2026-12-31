"""
QueryExecutor module - executes database queries natively on the driver when a
native backend is available, otherwise through the SQLAlchemy async API.
"""

import contextlib
import functools
from typing import (
    Any,
    AsyncGenerator,
    AsyncIterator,
    Awaitable,
    Callable,
    Dict,
    List,
    Mapping,
    NoReturn,
    Optional,
    Sequence,
    TypeVar,
    Union,
    cast,
)

from sqlalchemy import exc, text, util
from sqlalchemy.engine import Connection, CursorResult, Engine
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine
from sqlalchemy.pool import PoolProxiedConnection
from sqlalchemy.sql import Executable
from sqlalchemy.sql.compiler import SQLCompiler
from sqlalchemy.util import greenlet_spawn

from ormar.databases.native.adapters.base import (
    ITERATE_BATCH_SIZE,
    established_raw_connection,
)
from ormar.databases.native.backend import NativeBackend
from ormar.databases.native.compiler import (
    BoundBatch,
    BoundStatement,
    is_plannable,
    pk_param_key,
)
from ormar.databases.native.errors import raise_translated
from ormar.exceptions import IterateInterruptedError

Payload = TypeVar("Payload", BoundStatement, BoundBatch)
Result = TypeVar("Result")

# MySQL connections with an iterate() result still being read, each with the
# token of the iterator reading it (see ``QueryExecutor._yield_rows``)
OPEN_STREAMS: Dict[AsyncConnection, object] = {}


def cut_stream(connection: AsyncConnection) -> None:
    """Cut the iterate() stream open on a connection a statement runs on."""
    OPEN_STREAMS.pop(connection, None)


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


class QueryExecutor:
    """
    Executes database queries. With a native backend, statements run directly on
    the driver connection underneath the SQLAlchemy connection; statements the
    backend cannot run (and every statement without a backend) go through the
    SQLAlchemy async API. Provides a databases-compatible interface.
    """

    def __init__(
        self,
        connection: Optional[AsyncConnection],
        native: Optional[NativeBackend] = None,
        unbuffered_streams: bool = False,
        raw: Any = None,
        engine: Optional[AsyncEngine] = None,
    ) -> None:
        """
        Initialize query executor, either on an SQLAlchemy connection
        (transactions, drivers without pooled queries) or on a pool
        connection checked out on its own (built by ``checkout``).

        Example::

            async with database.engine.connect() as conn:
                executor = QueryExecutor(
                    connection=conn, native=database.native_backend
                )
                await executor.fetch_all(query=text("SELECT 1 AS one"))
                # [{"one": 1}]

        :param connection: SQLAlchemy async connection, or None for a pool
            connection checked out on its own (see ``checkout``)
        :type connection: Optional[AsyncConnection]
        :param native: native backend of the database, if the driver has one
        :type native: Optional[NativeBackend]
        :param unbuffered_streams: other statements on the connection drop the
            unread rows of an ``iterate()`` result (MySQL)
        :type unbuffered_streams: bool
        :param raw: the pool connection checked out on its own
        :type raw: Any
        :param engine: engine an SQLAlchemy connection is opened on around
            ``raw`` when a statement needs one
        :type engine: Optional[AsyncEngine]
        """
        self._connection = connection
        self._native = native
        self._unbuffered_streams = unbuffered_streams
        self._raw: Any = raw
        self._engine = engine

    @classmethod
    async def checkout(
        cls,
        engine: AsyncEngine,
        native: NativeBackend,
        unbuffered_streams: bool,
    ) -> "QueryExecutor":
        """
        Check a connection out of the engine's pool without an SQLAlchemy
        connection, for statements run natively outside of a transaction.
        An SQLAlchemy connection is opened around it only when a statement
        needs one (a statement run through SQLAlchemy, a driver error to
        translate, an interrupted statement); ``release()`` gives it back.

        Opening an SQLAlchemy connection per query costs more than most
        native queries (about 40 µs of CPU), and its engine-level events
        (``engine_connect``) are the only thing it adds to them.

        Example::

            executor = await QueryExecutor.checkout(
                engine=database._autocommit_engine,
                native=database.native_backend,
                unbuffered_streams=False,
            )
            await executor.fetch_all(query=select(albums.c.id, albums.c.name))
            # [{"id": 1, "name": "Rock"}], run natively, no SQLAlchemy connection
            await executor.fetch_all(query=text("SELECT name FROM albums"))
            # [{"name": "Rock"}], through SQLAlchemy: the connection is opened now
            await executor.release()

        :param engine: engine to check out from (the AUTOCOMMIT view)
        :type engine: AsyncEngine
        :param native: native backend of the database
        :type native: NativeBackend
        :param unbuffered_streams: as in the constructor
        :type unbuffered_streams: bool
        :return: executor on the checked out connection
        :rtype: QueryExecutor
        """
        raw = await greenlet_spawn(checkout_raw_connection, engine=engine.sync_engine)
        return cls(
            connection=None,
            native=native,
            unbuffered_streams=unbuffered_streams,
            raw=raw,
            engine=engine,
        )

    async def release(self) -> None:
        """
        Give a connection taken by ``checkout`` back to the pool, closing the
        SQLAlchemy connection opened around it if a statement needed one.

        Example::

            executor = await QueryExecutor.checkout(
                engine=engine, native=native, unbuffered_streams=False
            )
            engine.pool.checkedout()  # 1
            await executor.release()
            engine.pool.checkedout()  # 0

        :return: None
        :rtype: None
        """
        if self._connection is not None:
            await self._connection.close()
        else:
            await greenlet_spawn(self._raw.close)

    async def _sa_connection(self) -> AsyncConnection:
        """
        Return the SQLAlchemy connection of the executor, opened around the
        checked out pool connection on first use.

        Example::

            executor = await QueryExecutor.checkout(
                engine=engine, native=native, unbuffered_streams=False
            )
            executor._connection  # None
            first = await executor._sa_connection()  # AsyncConnection
            await executor._sa_connection() is first  # True, opened once

        :return: SQLAlchemy connection
        :rtype: AsyncConnection
        """
        if self._connection is None:
            assert self._engine is not None
            sync_connection = await greenlet_spawn(
                Connection, engine=self._engine.sync_engine, connection=self._raw
            )
            self._connection = AsyncConnection(
                async_engine=self._engine, sync_connection=sync_connection
            )
        return self._connection

    async def fetch_all(
        self,
        query: Executable,
        params: Optional[Mapping[str, Any]] = None,
        as_tuples: bool = False,
    ) -> List[Any]:
        """
        Execute a query and fetch all rows.

        Rows are mappings keyed by result label (and by the selected column
        objects); with ``as_tuples`` they are tuples of values in select order
        instead::

            await executor.fetch_all(select(users.c.id, users.c.name))
            # -> [{"id": 1, "name": "a"}]
            await executor.fetch_all(select(users.c.id, users.c.name), as_tuples=True)
            # -> [(1, "a")]

        :param query: SQLAlchemy query expression
        :type query: Executable
        :param params: values for named bind parameters of the query, by name;
            a cached query template passes its slot values here
        :type params: Optional[Mapping[str, Any]]
        :param as_tuples: return tuples of values in select order
        :type as_tuples: bool
        :return: rows as mappings keyed by result label, or tuples
        :rtype: List[Any]
        """
        bound = self._bind(query=query, params=params)
        if bound is not None:
            return await self._fetch_native(bound=bound, as_tuples=as_tuples)
        result = await self._execute(statement=query, parameters=params)
        if as_tuples:
            return [tuple(row) for row in result.all()]
        return list(result.mappings().all())

    async def fetch_one(
        self,
        query: Executable,
        params: Optional[Mapping[str, Any]] = None,
        as_tuples: bool = False,
    ) -> Optional[Any]:
        """
        Execute a query and fetch one row.

        :param query: SQLAlchemy query expression
        :type query: Executable
        :param params: values for named bind parameters of the query, by name;
            a cached query template passes its slot values here
        :type params: Optional[Mapping[str, Any]]
        :param as_tuples: return a tuple of values in select order instead of
            a mapping keyed by result label
        :type as_tuples: bool
        :return: single row (mapping or tuple) or None when there is no row
        :rtype: Optional[Any]
        """
        bound = self._bind(query=query, params=params)
        if bound is not None:
            rows = await self._fetch_native(bound=bound, as_tuples=as_tuples)
            return rows[0] if rows else None
        result = await self._execute(statement=query, parameters=params)
        if as_tuples:
            row = result.first()
            return tuple(row) if row is not None else None
        return result.mappings().first()

    async def fetch_val(
        self,
        query: Executable,
        column: int = 0,
        params: Optional[Mapping[str, Any]] = None,
    ) -> Optional[Any]:
        """
        Execute a query and fetch a single scalar value.

        :param query: SQLAlchemy query expression
        :param column: position of the column in the select to fetch (default 0)
        :param params: values for named bind parameters of the query, by name;
            a cached query template passes its slot values here
        :return: value of the column in the first row, None when there are no rows
        """
        row = await self.fetch_one(query=query, params=params, as_tuples=True)
        return row[column] if row is not None else None

    async def execute(
        self, query: Executable, params: Optional[Mapping[str, Any]] = None
    ) -> Any:
        """
        Execute a query (INSERT, UPDATE, DELETE).

        :param query: SQLAlchemy query expression
        :param params: values for named bind parameters of the query
        :return: For INSERT, the inserted primary key or ``None`` if the backend
            cannot return one (e.g. Oracle MySQL inserting into a
            non-AUTO_INCREMENT pk with a server default — no RETURNING support).
            For UPDATE/DELETE, the row count.
        """
        bound = self._bind(query=query, params=params)
        if bound is not None:
            assert self._native is not None
            return await self._run(
                method=self._native.adapter.execute, payload=bound, args=bound.args
            )

        result = await self._execute(statement=query, parameters=params)

        # For INSERT queries, try to get the inserted primary key via the
        # dialect's best-available mechanism (RETURNING on PostgreSQL / SQLite
        # 3.35+ / MariaDB 10.5+, LAST_INSERT_ID() on MySQL AUTO_INCREMENT).
        # Do NOT fall back to rowcount here: rowcount is not a pk, and
        # returning it would silently corrupt `Model.pk` in `save()`.
        if result.context and result.context.isinsert:
            # a primary key bound by name (insert templates bind it as
            # ``ormar_v{i}``) is returned as bound: SQLAlchemy only looks the
            # inserted key up under the column key, so it would miss it
            compiled = cast(SQLCompiler, result.context.compiled)
            key = pk_param_key(compiled=compiled) if params else None
            if key is not None and params and params.get(key) is not None:
                return params[key]
            if result.inserted_primary_key:
                pk_value = result.inserted_primary_key[0]
                if pk_value is not None:
                    return pk_value

            if hasattr(result, "lastrowid") and result.lastrowid:  # pragma: no cover
                return result.lastrowid

            return None  # pragma: no cover

        return result.rowcount if result.rowcount is not None else 0

    async def execute_many(
        self, query: Union[Executable, str], values: Sequence[Mapping[str, Any]]
    ) -> None:
        """
        Execute a query multiple times with different parameter sets.

        :param query: SQLAlchemy query expression or SQL string
        :param values: Sequence of parameter mappings
        """
        # SQLAlchemy runs a statement given no parameter sets once; leave
        # that case to it so both paths behave the same.
        if self._native is not None and values and is_plannable(stmt=query):
            batch = self._native.compiler.bind_many(stmt=query, rows=values)
            if not batch.plan.fallback:
                await self._run(
                    method=self._native.adapter.execute_many,
                    payload=batch,
                    args=batch.args_list,
                )
                return
        exec_query = text(text=query) if isinstance(query, str) else query
        # an empty list is deprecated in SQLAlchemy 2.1, None runs it once too
        await self._execute(statement=exec_query, parameters=list(values) or None)

    async def iterate(
        self, query: Executable, params: Optional[Mapping[str, Any]] = None
    ) -> AsyncGenerator[Any, None]:
        """
        Execute a query and iterate over results.

        :param query: SQLAlchemy query expression
        :param params: values for named bind parameters of the query, by name;
            a cached query template passes its slot values here
        :return: Async iterator of rows, accessible by result label
        """
        bound = self._bind(query=query, params=params)
        token = object()
        # ormar iterates only on connections of a transaction, never on a
        # checked out pool connection
        connection = self._connection
        assert connection is not None
        if self._unbuffered_streams:
            # held before the statement runs, so a statement that runs after
            # it on another task always cuts it
            OPEN_STREAMS[connection] = token
        try:
            if bound is None:
                result = await connection.stream(statement=query, parameters=params)
                # used as a context manager, SQLAlchemy's stream closes the
                # result only when the loop reads it to the end; after a break
                # or an error the open cursor would keep a SQLite read lock,
                # also after the commit and the disconnect, until gc
                try:
                    if not self._unbuffered_streams:
                        # SQLAlchemy grows its fetch size up to 1000 rows
                        async for row in result.mappings():
                            yield row
                        return
                    # an async generator, typed as an iterator by SQLAlchemy
                    batches = cast(
                        AsyncGenerator[Sequence[Any], None],
                        result.mappings().partitions(ITERATE_BATCH_SIZE),
                    )
                    rows = self._yield_rows(batches=batches, token=token)
                    async with (
                        contextlib.aclosing(batches),
                        contextlib.aclosing(rows),
                    ):
                        async for row in rows:
                            yield row
                finally:
                    await result.close()
                return
            assert self._native is not None
            raw = await self._raw_connection()
            stream = self._native.adapter.stream(
                raw=raw, bound=bound, batch_size=ITERATE_BATCH_SIZE
            )
            rows = self._yield_rows(batches=stream, token=token)
            async with contextlib.aclosing(stream), contextlib.aclosing(rows):
                try:
                    async for row in rows:
                        yield row
                except self._native.adapter.driver_errors as error:
                    await self._translate(error=error, sql=bound.sql, args=bound.args)
                except GeneratorExit:
                    raise
                except BaseException as error:
                    await self._reraise_interrupted(error=error)
        finally:
            self._release_stream(token=token)

    async def _yield_rows(
        self, batches: AsyncIterator[Sequence[Any]], token: object
    ) -> AsyncGenerator[Any, None]:
        """
        Yield the rows of streamed batches.

        On MySQL any other statement on the connection drops the unread rows of
        the stream and removes its token from ``OPEN_STREAMS``; the iterator then
        raises ``IterateInterruptedError`` at its next row. The next batch is read
        before a full one is yielded, so the stream is released, and statements
        are safe, as soon as a short batch shows the end of the result was read.

        :param batches: batches of rows, one per round trip
        :type batches: AsyncIterator[Sequence[Any]]
        :param token: token the stream is held with on MySQL
        :type token: object
        :return: rows of the batches
        :rtype: AsyncGenerator[Any, None]
        """
        if not self._unbuffered_streams:
            async for batch in batches:
                for row in batch:
                    yield row
            return
        batch = await anext(batches, [])
        while True:
            following = (
                await anext(batches, []) if len(batch) == ITERATE_BATCH_SIZE else []
            )
            self._raise_if_cut(token=token)
            if len(following) < ITERATE_BATCH_SIZE:
                break
            for row in batch:
                yield row
                self._raise_if_cut(token=token)
            batch = following
        self._release_stream(token=token)
        for row in (*batch, *following):
            yield row

    def _raise_if_cut(self, token: object) -> None:
        """Raise when a statement cut the stream of the token."""
        assert self._connection is not None
        if OPEN_STREAMS.get(self._connection) is not token:
            raise IterateInterruptedError(
                "Another statement ran on this MySQL connection while iterate() "
                "was reading its rows, so MySQL dropped the rest of the result. "
                "That statement has already run. Read the rows with all() (or in "
                "pages with limit/offset) before running queries for them."
            )

    def _release_stream(self, token: object) -> None:
        """Forget the stream of the token, if the connection still holds it."""
        assert self._connection is not None
        if OPEN_STREAMS.get(self._connection) is token:
            del OPEN_STREAMS[self._connection]

    async def _execute(
        self, statement: Executable, parameters: Any
    ) -> CursorResult[Any]:
        """Run a statement through SQLAlchemy."""
        connection = await self._sa_connection()
        cut_stream(connection=connection)
        return await connection.execute(statement=statement, parameters=parameters)

    async def _fetch_native(
        self, bound: BoundStatement, as_tuples: bool = False
    ) -> List[Any]:
        """
        Fetch all rows of a bound statement on the driver.

        :param bound: bound statement
        :type bound: BoundStatement
        :param as_tuples: return tuples of values in select order
        :type as_tuples: bool
        :return: rows keyed by result label, or tuples
        :rtype: List[Any]
        """
        assert self._native is not None
        method = self._native.adapter.fetch_all
        if as_tuples:
            method = functools.partial(method, as_tuples=True)
        return await self._run(method=method, payload=bound, args=bound.args)

    def _bind(
        self, query: Executable, params: Optional[Mapping[str, Any]] = None
    ) -> Optional[BoundStatement]:
        """
        Bind the query for native execution.

        :param query: SQLAlchemy query expression
        :param params: values for named bind parameters of the query, by name;
            a cached query template passes its slot values here
        :return: bound statement, or None when it must run through SQLAlchemy
        """
        if self._native is None or not is_plannable(stmt=query):
            return None
        bound = self._native.compiler.bind(stmt=query, params=params)
        return None if bound.plan.fallback else bound

    async def _raw_connection(self) -> Any:
        """
        Return the pooled raw connection under the SQLAlchemy connection.

        :return: pooled raw connection
        """
        if self._raw is None:
            assert self._connection is not None
            # only a lazy, not yet connected connection needs SQLAlchemy's
            # greenlet
            raw = established_raw_connection(connection=self._connection)
            if raw is None:
                raw = await self._connection.get_raw_connection()
            self._raw = raw
        return self._raw

    async def _run(
        self,
        method: Callable[[Any, Payload], Awaitable[Result]],
        payload: Payload,
        args: Sequence[Any],
    ) -> Result:
        """
        Run an adapter method, translating driver errors to SQLAlchemy ones.

        :param method: adapter method to run
        :param payload: bound statement or batch
        :param args: driver arguments, reported in a translated error
        :return: result of the adapter method
        """
        assert self._native is not None
        raw = await self._raw_connection()
        if self._connection is not None:
            cut_stream(connection=self._connection)
        try:
            return await method(raw, payload)
        except self._native.adapter.driver_errors as error:
            await self._translate(
                error=error,
                sql=payload.sql,
                args=args,
                ismulti=isinstance(payload, BoundBatch),
            )
        except BaseException as error:
            await self._reraise_interrupted(error=error)

    async def _reraise_interrupted(self, error: BaseException) -> NoReturn:
        """
        Re-raise an exception from a native call, first invalidating the
        connection when the call was interrupted (task cancellation,
        KeyboardInterrupt, ...), as SQLAlchemy does, so a connection left
        mid-statement never returns to the pool.

        A call that waited for the connection of a transaction that ended
        meanwhile (see ``DatabaseConnection.finish_transaction``) finds it
        given back to the pool and raises ``ResourceClosedError``, as a
        statement on a closed connection does.

        :param error: exception raised during the call
        """
        if util.is_exit_exception(e=error):
            if self._connection is None:
                await greenlet_spawn(self._raw.invalidate)
            else:
                await self._connection.invalidate()
        elif self._connection is not None and self._connection.closed:
            raise exc.ResourceClosedError("This Connection is closed") from error
        raise error

    async def _translate(
        self,
        error: BaseException,
        sql: str,
        args: Sequence[Any],
        ismulti: bool = False,
    ) -> NoReturn:
        """
        Re-raise a driver error as the matching SQLAlchemy exception.

        :param error: exception raised by the driver
        :param sql: executed SQL
        :param args: driver arguments
        :param ismulti: whether the statement ran once per row of a batch
        """
        assert self._native is not None
        await raise_translated(
            error=error,
            backend=self._native,
            sa_connection=await self._sa_connection(),
            sql=sql,
            args=args,
            ismulti=ismulti,
        )
