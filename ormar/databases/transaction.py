"""
Transaction module - provides transaction management with savepoint support.
"""

from contextvars import ContextVar
from types import TracebackType
from typing import TYPE_CHECKING, Optional, Type

from sqlalchemy.ext.asyncio import AsyncConnection, AsyncTransaction

from ormar.databases.query_executor import cut_stream

if TYPE_CHECKING:  # pragma: no cover
    from ormar.databases.connection import DatabaseConnection

_transaction_depth: ContextVar[int] = ContextVar("_transaction_depth", default=0)


class Transaction:
    """
    Transaction context manager with support for nested transactions via savepoints.
    """

    def __init__(
        self,
        database: "DatabaseConnection",
        force_rollback: bool = False,
    ) -> None:
        """
        Initialize transaction.

        :param database: DatabaseConnection instance
        :param force_rollback: If True, always rollback (used for testing)
        """
        self._database = database
        self._force_rollback = force_rollback
        self._connection: Optional[AsyncConnection] = None
        self._transaction: Optional[AsyncTransaction] = None
        self._depth: int = 0

    async def __aenter__(self) -> "Transaction":
        """Enter transaction context."""
        self._depth = _transaction_depth.get()

        # If this is the outermost transaction, get a new connection from the
        # main engine, so ``connection.begin()`` and the nested
        # ``begin_nested()`` savepoints below both work.
        if self._depth == 0:
            connection = await self._database.engine.connect().__aenter__()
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
            self._database.set_transaction_connection(connection)
        else:
            # Nested transaction - use savepoint
            self._connection = self._database.get_transaction_connection()
            assert self._connection is not None
            cut_stream(connection=self._connection)
            self._transaction = await self._connection.begin_nested()

        _transaction_depth.set(self._depth + 1)

        return self

    async def __aexit__(
        self,
        exc_type: Optional[Type[BaseException]] = None,
        exc_value: Optional[BaseException] = None,
        traceback: Optional[TracebackType] = None,
    ) -> None:
        """Exit transaction context."""
        assert self._connection is not None and self._transaction is not None
        _transaction_depth.set(self._depth)
        commit = exc_type is None and not self._force_rollback
        if self._depth > 0:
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
            self._database.set_transaction_connection(None)
