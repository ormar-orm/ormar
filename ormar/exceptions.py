"""
Gathers all exceptions thrown by ormar.
"""

from sqlalchemy import exc


class AsyncOrmException(Exception):
    """
    Base ormar Exception
    """

    pass


class ModelDefinitionError(AsyncOrmException):
    """
    Raised for errors related to the model definition itself:

    * defining a Field without required parameters
    * defining a model with more than one primary_key
    * defining a model without primary_key
    """

    pass


class ReadOnlyModelError(ModelDefinitionError):
    """
    Raised when writing to a read-only model, e.g. one mapped to a database
    view (``OrmarConfig(view=True)``).
    """

    pass


class ModelError(AsyncOrmException):
    """
    Raised for initialization of model with non-existing field keyword.
    """

    pass


class NoMatch(AsyncOrmException):
    """
    Raised for database queries that has no matching result (empty result).
    """

    pass


class MultipleMatches(AsyncOrmException):
    """
    Raised for database queries that should return one row (i.e. get, first etc.)
    but has multiple matching results in response.
    """

    pass


class QueryDefinitionError(AsyncOrmException):
    """
    Raised for errors in query definition:

    * using contains or icontains filter with instance of the Model
    * using Queryset.update() without filter and setting each flag to True
    * using Queryset.delete() without filter and setting each flag to True
    """

    pass


class RelationshipInstanceError(AsyncOrmException, ValueError):
    pass


class ModelPersistenceError(AsyncOrmException):
    """
    Raised for update of models without primary_key set (cannot retrieve from db)
    or for saving a model with relation to unsaved model (cannot extract fk value).
    """

    pass


class SignalDefinitionError(AsyncOrmException):
    """
    Raised when non callable receiver is passed as signal callback.
    """

    pass


class IterateInterruptedError(AsyncOrmException):
    """
    Raised by ``QuerySet.iterate()`` on MySQL when another statement on its
    connection dropped the rows it had not read yet.
    """

    pass


class TransactionInterruptedError(AsyncOrmException, exc.PendingRollbackError):
    """
    Raised by a statement or the commit of a transaction after one of its
    statements was interrupted (cancelled, e.g. by a timeout the code caught)
    or lost its connection: the connection was closed, so the transaction was
    rolled back. A
    ``sqlalchemy.exc.PendingRollbackError``, which SQLAlchemy raises there.
    Leave the transaction block and run its work again in a new transaction.

    Example::

        try:
            async with database.transaction():
                await Album.objects.create(name="Lost")
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(slow_query(), timeout=1)
                await Album.objects.count()  # raises TransactionInterruptedError
        except TransactionInterruptedError:
            ...  # "Lost" was rolled back, retry in a new transaction
    """

    # SQLAlchemy's error code links to its own explanation of the error
    code = None


class ModelListEmptyError(AsyncOrmException):
    """
    Raised for objects is empty when bulk_update
    """

    pass
