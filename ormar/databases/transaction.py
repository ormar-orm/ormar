"""
Transaction module - provides transaction management with savepoint support.
"""

from types import TracebackType
from typing import TYPE_CHECKING, Optional, Type

from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine, AsyncTransaction

from ormar.databases.query_executor import cut_stream

if TYPE_CHECKING:  # pragma: no cover
    from ormar.databases.connection import DatabaseConnection


class Transaction:
    """
    Transaction context manager with support for nested transactions via savepoints.
    """

    def __init__(
        self,
        database: "DatabaseConnection",
        force_rollback: bool = False,
        publish: bool = True,
        engine: Optional[AsyncEngine] = None,
    ) -> None:
        """
        Initialize transaction.

        :param database: DatabaseConnection instance
        :param force_rollback: If True, always rollback (used for testing)
        :param publish: queries of the task run in the transaction and a
            transaction opened in it is a savepoint; without it the transaction
            only serves the executor it is opened for, on its own connection
        :param engine: engine of the connection of an outermost transaction,
            default the main engine of the database
        """
        self._database = database
        self._force_rollback = force_rollback
        self._publish = publish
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
        outer = self._database.get_transaction_connection() if self._publish else None
        self._nested = outer is not None

        # If this is the outermost transaction, get a new connection from the
        # main engine, so ``connection.begin()`` and the nested
        # ``begin_nested()`` savepoints below both work.
        if outer is None:
            engine = self._engine or self._database.engine
            connection = await engine.connect().__aenter__()
            try:
                transaction = await self._database.begin_transaction(connection)
            except BaseException:
                # __aexit__ does not run when __aenter__ fails (a dead pooled
                # connection, a cancelled task): give the connection back
                # before the task's queries could pick it up
                await self._database.release_transaction_connection(
                    connection=connection, ended=False, raise_errors=False
                )
                raise
            self._connection = connection
            self._transaction = transaction
            if self._publish:
                self._database.set_transaction_connection(connection)
        else:
            # Nested transaction - use savepoint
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
        if self._nested:
            cut_stream(connection=self._connection)
            if commit:
                await self._transaction.commit()
            else:
                await self._transaction.rollback()
            return
        try:
            await self._database.finish_transaction(
                connection=self._connection,
                transaction=self._transaction,
                commit=commit,
                raise_errors=exc_type is None,
            )
        finally:
            if self._publish:
                self._database.set_transaction_connection(None)
