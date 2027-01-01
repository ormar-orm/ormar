# Transactions

Database transactions are supported through ormar's `DatabaseConnection` class, which internally uses SQLAlchemy async to manage transactions with context variables and savepoints.

## Basic usage

To use transactions use `database.transaction()` as async context manager:

```python
async with database.transaction():
    # everything called here will be one transaction
    await Model1().save()
    await Model2().save()
    # if any exception occurs, all changes will be rolled back
    # if successful, changes will be committed automatically
```

!!!note
    Note that it has to be the same `database` that the one used in Model's `ormar_config` object.

To avoid passing `database` instance around in your code you can extract the instance from each `Model`.
Database provided during declaration of `ormar.Model` is available through `ormar_config.database` and can
be reached from both class and instance.

```python
import sqlalchemy
import ormar
from ormar import DatabaseConnection


base_ormar_config = ormar.OrmarConfig(
    metadata=sqlalchemy.MetaData(),
    database=DatabaseConnection("sqlite+aiosqlite:///db.sqlite"),
)


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=255)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=255)
    author: Optional[Author] = ormar.ForeignKey(Author)


# database is accessible from class
database = Author.ormar_config.database

# as well as from instance
author = Author(name="Stephen King")
database = author.ormar_config.database

# Example: Using transaction to ensure atomicity
async def create_author_with_book():
    async with database:
        async with database.transaction():
            author = await Author.objects.create(name="Stephen King")
            book = await Book.objects.create(
                title="The Shining",
                author=author
            )
            # Both author and book are created in one transaction
            # If book creation fails, author creation is rolled back
```

## Nested Transactions

Transaction blocks are managed as task-local state using context variables. Nested transactions
are fully supported and are implemented using SQLAlchemy savepoints.

```python
async def create_multiple_authors_with_books():
    async with database:
        # Outer transaction
        async with database.transaction():
            author1 = await Author.objects.create(name="Stephen King")

            # Nested transaction (uses savepoint)
            try:
                async with database.transaction():
                    book1 = await Book.objects.create(
                        title="The Shining",
                        author=author1
                    )
                    # Simulate an error
                    raise ValueError("Something went wrong!")
            except ValueError:
                # Inner transaction is rolled back to savepoint
                # author1 is still in the outer transaction
                pass

            # Continue with outer transaction
            author2 = await Author.objects.create(name="J.K. Rowling")
            book2 = await Book.objects.create(
                title="Harry Potter",
                author=author2
            )
            # author1, author2, and book2 are committed
            # book1 was rolled back
```

!!!note
    Inside a transaction the queries of an `iterate()` loop run on the transaction's connection, the one the loop is still reading.
    On MySQL that makes the loop raise `IterateInterruptedError`.
    Outside a transaction they run on other connections and commit at once.
    See [iterate](queries/read.md#iterate).

!!!warning
    With `asyncpg`, tasks sharing a transaction must not run statements while an
    `iterate()` of the transaction streams through SQLAlchemy, e.g. `asyncio.gather()`
    of two `iterate()` loops, or of a loop and a `count()`.
    SQLAlchemy reads the rows of a stream without holding the connection, so asyncpg
    raises `InterfaceError: another operation is in progress`.
    A stream goes through SQLAlchemy with `native_execution=False`, and also with native
    execution for statements ormar cannot run natively: raw `text()` queries without
    result columns, plain SQL strings and selects with duplicate result labels.
    Statements in the loop body of the same task are fine.
    Other streams hold the connection only while they fetch a batch, and the
    statements of other tasks run between the batches.

## Force Rollback for Testing

Transactions can be extremely useful during testing when you can apply force rollback
and you do not have to clean the data after each test. The `force_rollback=True` parameter
will rollback the transaction even if it completes successfully.

```python
import pytest

@pytest.mark.asyncio
async def test_author_creation():
    async with database:
        async with database.transaction(force_rollback=True):
            # Create test data
            author = await Author.objects.create(name="Test Author")
            book = await Book.objects.create(
                title="Test Book",
                author=author
            )

            # Verify the data was created
            assert await Author.objects.count() == 1
            assert await Book.objects.count() == 1

            # After the transaction exits, everything is rolled back
            # No cleanup needed!

        # Verify data was rolled back
        assert await Author.objects.count() == 0
        assert await Book.objects.count() == 0
```

## Complete Example with Error Handling

Here's a comprehensive example showing transaction usage with error handling:

```python
import sqlalchemy
import ormar
from ormar import DatabaseConnection


DATABASE_URL = "sqlite+aiosqlite:///db.sqlite"

base_ormar_config = ormar.OrmarConfig(
    metadata=sqlalchemy.MetaData(),
    database=DatabaseConnection(DATABASE_URL),
)


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=255)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=255)
    author: Optional[Author] = ormar.ForeignKey(Author)


async def create_author_and_books_transactional(author_name: str, book_titles: list[str]):
    """
    Create an author and multiple books in a single transaction.
    If any book fails to create, the entire operation is rolled back.
    """
    database = Author.ormar_config.database

    async with database:
        try:
            async with database.transaction():
                # Create author
                author = await Author.objects.create(name=author_name)

                # Create all books
                for title in book_titles:
                    await Book.objects.create(title=title, author=author)

                print(f"Successfully created {author_name} with {len(book_titles)} books")
                return author

        except Exception as e:
            # Transaction is automatically rolled back on exception
            print(f"Failed to create author and books: {e}")
            # Author and all books are rolled back
            raise


# Usage example
async def main():
    database = Author.ormar_config.database

    async with database:
        # Create tables
        sync_engine = sqlalchemy.create_engine(
            DATABASE_URL.replace('+aiosqlite', '')
        )
        base_ormar_config.metadata.create_all(sync_engine)

        # Example 1: Successful transaction
        await create_author_and_books_transactional(
            "Stephen King",
            ["The Shining", "It", "The Stand"]
        )

        # Example 2: Failed transaction (will rollback)
        try:
            await create_author_and_books_transactional(
                "Test Author",
                ["Book 1", None, "Book 3"]  # None will cause an error
            )
        except Exception:
            print("Transaction rolled back as expected")

        # Verify: Only Stephen King and his books exist
        authors = await Author.objects.all()
        print(f"Total authors: {len(authors)}")  # Should be 1

        books = await Book.objects.all()
        print(f"Total books: {len(books)}")  # Should be 3


if __name__ == "__main__":
    import asyncio
    asyncio.run(main())
```

## Row locks with select_for_update

`select_for_update()` locks the rows a query reads until the transaction ends
(`SELECT ... FOR UPDATE OF <table>`), so concurrent transactions can't change them
in between your read and your write.

```python
async with database.transaction():
    account = await Account.objects.select_for_update().get(id=1)
    account.balance -= 100
    await account.update()
```

Options (off by default):

* `nowait=True` - raise a database error at once instead of waiting for rows locked by
  another transaction.
* `skip_locked=True` - skip rows locked by others, e.g. for job queues:
  `select_for_update(skip_locked=True).order_by("id").limit(10).all()`.
  `nowait` and `skip_locked` can't be combined.
* `read=True` - a shared lock (`FOR SHARE`).
* `no_key=True` - PostgreSQL's weaker `FOR NO KEY UPDATE` / `FOR KEY SHARE`, which don't
  block inserts of rows referencing the locked ones. MySQL ignores it.
* `of=[...]` - relations whose rows are locked too, see [below](#locking-related-rows).

### Locking related rows

`of` names relations whose rows are locked together with the rows of the queried model.
It takes relation names or field accessors (`Track.album.artist`), one or a list of them.
Only the named relations are locked, so name every step of a path you want locked.

```python
async with database.transaction():
    track = await Track.objects.select_for_update(of=["album", "album__artist"]).get(id=1)
# SELECT ... FROM tracks
# JOIN albums AS <a>_albums ON <a>_albums.id = tracks.album
# JOIN artists AS <b>_artists ON <b>_artists.id = <a>_albums.artist
# WHERE tracks.id = 1 ... FOR UPDATE OF tracks, <a>_albums, <b>_artists
```

`of=["album__artist"]` alone locks the artist and the track, not the album.
The rows of the queried model are always locked, `of` does not name them.
The relations are loaded like with `select_related()`.

They are joined with an inner join, as PostgreSQL cannot lock the nullable side of an outer join.
An inner join leaves out a row without a related one, so each step of a path has to be a foreign key that always has one:

* required in the model and in the database (`nullable=False` without `sql_nullable=True`),
* with a database constraint, so not with `db_constraint=False` and not declared on a [view](models/views.md).

Other relations, also reverse and many to many ones, raise `QueryDefinitionError`.

!!!warning
    On PostgreSQL a row can be missing from the result after waiting for a lock.
    If the other transaction changed the foreign key of the row, PostgreSQL compares the new key with the related row it read before the wait, and leaves the row out.
    `get()` then raises `NoMatch` for a row that exists.
    Run the query again in this case, or lock in two steps: the row with `select_for_update()`, then its related row with a query of its own.

Rows written while the database did not check foreign keys (`PRAGMA foreign_keys=OFF`, MySQL's `foreign_key_checks=0`) can point to a missing related row.
Such rows are left out too.

With `skip_locked=True` a row is skipped also when one of its related rows named in `of` is locked by another transaction.

Things to know:

* It raises `QueryDefinitionError` outside a transaction, and with `count()`, `exists()`
  and the aggregates (lock with `get_or_none()` or `limit(1).values_list("id")` instead).
  Tests using `force_rollback` run inside a transaction, so the lock works there.
* Only rows of the queried model and of the relations named in `of` are locked, not
  the other joined `select_related` ones. Rows loaded with `prefetch_related` are not
  locked, and a `Prefetch` queryset can't use it.
* A second `select_for_update()` replaces the options of the first one, `of` included.
* `update()` and `delete()` ignore it, as the `UPDATE` / `DELETE` itself locks the rows.
* With `skip_locked`, `select_related` and `limit()` the limit is applied before the
  locked rows are skipped, so fewer rows can come back; for queues query without
  `select_related` or use `limit(..., limit_raw_sql=True)`.
* SQLite has no row locks, the query runs without them. MariaDB and MySQL 5.7
  have no `OF`, they lock all the joined rows, also the steps of a path not named in `of`.
* Lock rows in a consistent `order_by()` to avoid deadlocks. On MySQL (REPEATABLE READ)
  `select_for_update().get_or_create()` of a missing row takes gap locks, so two racing
  calls can deadlock instead of one raising `IntegrityError`.

## SQLAlchemy core statements in a transaction

Statements run with `database.get_query_executor()` inside `database.transaction()` use
the transaction's connection, so they are committed or rolled back together with
ormar's queries:

```python
async with database.transaction():
    async with database.get_query_executor() as executor:
        balance = await executor.fetch_val(
            sa.select(accounts.c.balance)
            .where(accounts.c.id == account_id)
            .with_for_update()
        )
    await Account.objects.filter(id=account_id).update(balance=balance - amount)
```

See [SQLAlchemy core statements](queries/sqlalchemy-core.md).

## Tasks sharing a transaction

Tasks started inside `database.transaction()`, e.g. with `asyncio.gather()`, share its connection.
Their statements run on it one at a time.
The transaction ends only after the statement that runs when the block exits.

```python
async with database.transaction():
    await asyncio.gather(
        Author.objects.create(name="Stephen King"),
        Author.objects.create(name="J.K. Rowling"),
    )
# both authors are committed together
```

`asyncio.gather()` raises the first error at once and leaves the other tasks running.
The transaction is rolled back, and their next statements fail with an error instead of writing outside of it.
An `asyncio.TaskGroup` cancels the other tasks and waits for them before the block exits.

```python
async with database.transaction():
    await asyncio.gather(fails(), writes_more())
# fails() raised: the transaction is rolled back,
# the next statement of writes_more() raises an error,
# e.g. ResourceClosedError
```

!!!warning
    A `"commit"` or `"rollback"` event listener of the engine must not run SQL on the
    transaction's connection: the commit holds the connection, so the listener's statement
    would wait for it forever.

!!!note
    `iterate()` outside a transaction runs on `database.iterate_engine`, a second engine
    with its own pool, not on `database.engine`.
    Attach engine event listeners to both, see [Database Connection](models/index.md#database-connection).

## Interrupted statements

A statement cancelled while it runs, e.g. by a timeout, closes the connection of its transaction.
So does a statement that loses its connection.
The database rolls the transaction back, so everything written in it is lost.
When the code catches the cancellation and stays in the block, the next statement raises `TransactionInterruptedError`.
So does the commit when the block exits, and a savepoint opened after it.

```python
from ormar.exceptions import TransactionInterruptedError

async with database.transaction():
    await Author.objects.create(name="Stephen King")
    try:
        await asyncio.wait_for(slow_report(), timeout=1)
    except TimeoutError:
        pass
    await Author.objects.count()  # raises TransactionInterruptedError
# Stephen King is not saved
```

Leave the block and run the work again in a new transaction.
`TransactionInterruptedError` is a `sqlalchemy.exc.PendingRollbackError`, the error SQLAlchemy raises there.
A block left with an error, the cancellation itself included, rolls back as before.

Tasks sharing the transaction, e.g. with `asyncio.gather()`, see this error only for statements they start after the interruption.
A task whose statement already waits for the connection when another task's statement is cancelled gets the driver's error instead, e.g. `InterfaceError`.

## Transaction Context Management

Ormar manages transactions using context variables, which means:

1. **Thread-safe**: Each async task has its own transaction context
2. **Automatic connection reuse**: Within a transaction, all queries use the same database connection
3. **Savepoint support**: Nested transactions create savepoints automatically
4. **Rollback on exception**: If an exception occurs, the transaction is automatically rolled back
5. **Automatic commit**: If the transaction block completes successfully, changes are committed

## Best Practices

1. **Keep transactions short**: Long-running transactions can cause lock contention
2. **Don't mix transaction and non-transaction operations**: Once in a transaction, all operations should be part of it
3. **Use force_rollback for tests**: Avoid test data pollution by rolling back test transactions
4. **Handle exceptions appropriately**: Let exceptions propagate to trigger rollback, or catch and handle them within the transaction
5. **Use nested transactions for partial rollbacks**: When you need fine-grained control over what gets rolled back
