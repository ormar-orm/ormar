"""
Transaction module - provides transaction management with savepoint support.
"""

from types import TracebackType
from typing import TYPE_CHECKING, Optional, Type

from sqlalchemy import util
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncTransaction

from ormar.databases.query_executor import cut_stream
from ormar.exceptions import TransactionInterruptedError

if TYPE_CHECKING:  # pragma: no cover
    from ormar.databases.connection import DatabaseConnection


INTERRUPTED = (
    "A statement of this transaction was interrupted (cancelled or timed out) or "
    "lost its connection, so its connection was closed and the transaction was "
    "rolled back. Leave the transaction block and run its work again in a new "
    "transaction."
)


def ensure_usable(connection: AsyncConnection) -> None:
    """
    Raise ``TransactionInterruptedError`` for the connection of a transaction
    one of whose statements was interrupted or lost the connection, which
    closed the connection and rolled the transaction back. Statements and
    savepoints check it before they run on the transaction's connection.

    Example::

        async with database.transaction():
            connection = database.get_transaction_connection()
            ensure_usable(connection=connection)  # None, usable
            await connection.invalidate()  # what an interrupted statement does
            ensure_usable(connection=connection)  # TransactionInterruptedError

        # what users see (PostgreSQL, MySQL: the server stops the statement)
        async with database.transaction():
            await Album.objects.create(name="Lost")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(slow_query(), timeout=1)
            await Album.objects.count()  # TransactionInterruptedError
        # "Lost" was rolled back

    :param connection: connection of the task's transaction
    :type connection: AsyncConnection
    :raises TransactionInterruptedError: when the connection was invalidated
    :return: None
    :rtype: None
    """
    if connection.invalidated:
        raise TransactionInterruptedError(INTERRUPTED)


class Transaction:
    """
    Transaction context manager with support for nested transactions via savepoints.
    """

    def __init__(
        self,
        database: "DatabaseConnection",
        force_rollback: bool = False,
        engine: Optional[AsyncEngine] = None,
    ) -> None:
        """
        Initialize transaction.

        :param database: DatabaseConnection instance
        :param force_rollback: If True, always rollback (used for testing)
        :param engine: engine of a transaction only its opener uses, on a
            connection of its own: queries of the task do not join it and a
            transaction opened in the task is not its savepoint. Without it
            the transaction is the task's, on the main engine, or a savepoint
            of the task's transaction
        """
        self._database = database
        self._force_rollback = force_rollback
        self._engine = engine
        self._connection: Optional[AsyncConnection] = None
        self._transaction: Optional[AsyncTransaction] = None
        self._nested = False

    @property
    def connection(self) -> AsyncConnection:
        """Connection of the entered transaction."""
        assert self._connection is not None
        return self._connection

    async def __aenter__(self) -> "Transaction":
        """Enter transaction context."""
        outer = (
            None
            if self._engine is not None
            else self._database.get_transaction_connection()
        )
        self._nested = outer is not None

        # If this is the outermost transaction, get a new connection from the
        # main engine, so ``connection.begin()`` and the nested
        # ``begin_nested()`` savepoints below both work.
        if outer is None:
            engine = self._engine or self._database.engine
            connection = await engine.connect().__aenter__()
            try:
                transaction = await self._database.begin_transaction(connection)
            except BaseException as error:
                if util.is_exit_exception(e=error):
                    # the server may have run the BEGIN the task was cancelled
                    # in: a transaction left open in the pool would swallow
                    # the next one, which would commit nothing
                    await connection.invalidate()
                # __aexit__ does not run when __aenter__ fails (a dead pooled
                # connection, a cancelled task): give the connection back
                # before the task's queries could pick it up
                await self._database.release_transaction_connection(
                    connection=connection, ended=False, raise_errors=False
                )
                raise
            self._connection = connection
            self._transaction = transaction
            if self._engine is None:
                self._database.set_transaction_connection(connection)
        else:
            # Nested transaction - use savepoint
            ensure_usable(connection=outer)
            self._connection = outer
            cut_stream(connection=outer)
            self._transaction = await outer.begin_nested()

        return self

    async def __aexit__(
        self,
        exc_type: Optional[Type[BaseException]] = None,
        exc_value: Optional[BaseException] = None,
        traceback: Optional[TracebackType] = None,
    ) -> None:
        """Exit transaction context."""
        assert self._connection is not None and self._transaction is not None
        commit = exc_type is None and not self._force_rollback
        # a lost transaction cannot commit: it is rolled back and released,
        # then the commit fails
        interrupted = commit and self._connection.invalidated
        if interrupted:
            commit = False
        if self._nested:
            cut_stream(connection=self._connection)
            if commit:
                await self._transaction.commit()
            else:
                await self._transaction.rollback()
        else:
            try:
                await self._database.finish_transaction(
                    connection=self._connection,
                    transaction=self._transaction,
                    commit=commit,
                    raise_errors=exc_type is None,
                )
            finally:
                if self._engine is None:
                    self._database.set_transaction_connection(None)
        if interrupted:
            raise TransactionInterruptedError(INTERRUPTED)
