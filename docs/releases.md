# Release notes

## 0.35.0

### ✨ Breaking changes

* `in` filters take a collection of values: `filter(name__in=None)`, which found no rows, and `filter(name__in="abc")`, which looked for the single characters, raise `QueryDefinitionError`. The values are read when the filter is created, so changing the list later does not change the filter. ([#2131](https://github.com/ormar-orm/ormar/pull/2131))

* `gt`, `gte`, `lt` and `lte` filters on an `ormar.Enum` field given a raw value, e.g. `size__gt=1`, compare with what the column stores for that member, like for the member itself. That is its name, or its value as text with `store_values=True`, and PostgreSQL follows the order of the members; only an `int` enum with `store_values=True` is stored and compared as numbers. MySQL compared the position of the member, SQLite returned every row for `gt` and `gte` and none for `lt` and `lte`, PostgreSQL raised an error. ([#2131](https://github.com/ormar-orm/ormar/pull/2131))

* `not_in`, `range`, `regex` and `iregex` at the end of a filter key are operators now. A field with such a name is filtered with an explicit operator: `filter(range__exact=5)`, `filter(sensor__range__exact=5)`, also in `get_or_create(range__exact=5)`. Without it the filter raises `QueryDefinitionError`. `Model.relation.range` is the method, so such a field of a related model is not reached through the accessor; a field of the model itself, `Model.range`, still is. ([#2136](https://github.com/ormar-orm/ormar/pull/2136))

* `contains` on an `ormar.JSON` field is JSON containment instead of `LIKE` on the JSON text, which worked on SQLite and MySQL only. `tags__contains="live"` finds an array with the item `"live"`, no longer every text with these letters in it. For the text search filter an expression, `filter(F("tags").contains("liv"))`, or use `icontains`. ([#2137](https://github.com/ormar-orm/ormar/pull/2137))

* `contained_by` at the end of a filter key is an operator now. A field with such a name is filtered with `contained_by__exact`. ([#2137](https://github.com/ormar-orm/ormar/pull/2137))

### 🆕 Features

* A filter on an `ormar.Enum` field takes a member, its name or its value: `filter(size=1)`, `filter(size__in=["SMALL", 2])`, also in `When()` conditions and for a relation to a model whose key is an enum. A raw value found no rows on SQLite, failed on PostgreSQL (`operator does not exist`) and was compared with the position of the member on MySQL. ([#2131](https://github.com/ormar-orm/ormar/pull/2131))

* Subqueries in filters: `__in` takes a queryset (`filter(author__in=Author.objects.filter(name__startswith="A"))`, `filter(title__in=Author.objects.fields("name"))`), and `ormar.Exists(queryset)` with `ormar.OuterRef("field")` filters by a correlated `EXISTS`, negated by `exclude()` or `~`; a reverse relation of an instance (`author.books.filter(...)`) is taken as a queryset too. See [subqueries](queries/filter-and-sort.md#subqueries). ([#2135](https://github.com/ormar-orm/ormar/pull/2135))

* New lookups `not_in` (`score__not_in=[1, 2]`, also with a queryset), `range` (`score__range=(1, 5)`, both ends included), `regex` and `iregex`, also as methods of the field accessors: `Model.score.not_in([1, 2])`, `Model.score.range(1, 5)`, `Model.name.regex("^The")`. Expressions have `not_in()`: `F("score").not_in([1, 2])`. See [regular expressions](queries/filter-and-sort.md#regular-expressions). ([#2136](https://github.com/ormar-orm/ormar/pull/2136))

* Filters read parts of date, time and datetime fields: `year`, `month`, `day`, `week_day` (1 is Sunday), `iso_week_day` (1 is Monday), `hour`, `minute`, `second` and `date`, alone or with an operator: `released__year=1990`, `released__month__in=[6, 7]`. `=`, `gt`, `gte`, `lt` and `lte` of `year` and `=` of `date` compare the column itself, so its index can be used. See [date parts](queries/filter-and-sort.md#date-parts). ([#2136](https://github.com/ormar-orm/ormar/pull/2136))

* JSON containment filters on `ormar.JSON` fields: `info__contains={"genre": "rock"}` finds the rows whose JSON contains the value, `info__contained_by={"genre": "rock", "year": 1990}` the ones contained in it, also as `Model.info.contains(...)` and `Model.info.contained_by(...)`. They use `jsonb @>` on PostgreSQL, `JSON_CONTAINS` on MySQL, which searches nested arrays too, and a function ormar registers on SQLite. See [JSON containment](queries/filter-and-sort.md#json-containment). ([#2137](https://github.com/ormar-orm/ormar/pull/2137))

### 🐛 Fixes

* `filter(author__in=[ann, bob])`, also in `exclude()`, `Model.field.in_()` and `When()` conditions, binds the keys the relation stores; it raised a driver error, and on MySQL found no rows. ([#2131](https://github.com/ormar-orm/ormar/pull/2131))
* `in` takes a generator, a set and a dictionary view; they could raise `TypeError: 'generator' object is not subscriptable`. ([#2131](https://github.com/ormar-orm/ormar/pull/2131))
* `update_or_create()`, `load()`, the relation methods and `pk=` work for models whose key field, or the field they are looked up by, is named like an operator, e.g. `gt` or `in`. ([#2136](https://github.com/ormar-orm/ormar/pull/2136))
* A queryset given as a filter value, e.g. `filter(author__in=Author.objects.filter(...))`, hung forever: querysets were iterable through their slicing. `list(queryset)` and `x in queryset` now raise `TypeError`. ([#2135](https://github.com/ormar-orm/ormar/pull/2135))
* The values of an `in` list were all bound with the type of the first one, and the statement kept for a list of one type was used for lists of every type. On PostgreSQL `filter(price__in=[2, 1.5])` missed 1.5, and `filter(score__in=[2, 1.5])` or `[1.5]` after `[2]` on an integer field found the rows with 1; SQLite raised an error for `[2, Decimal("1.5")]`. Mixed numbers are now bound with the widest of their types, and the order of the list does not matter. ([#2136](https://github.com/ormar-orm/ormar/pull/2136))
* A queryset given to `Prefetch` can be filtered by a value of an `ormar.JSON` field; it raised `CompileError`. ([#2137](https://github.com/ormar-orm/ormar/pull/2137))

## 0.34.0

### ✨ Breaking changes

* **`values()` and `values_list()` return the fields in the order of `fields`** ([#2120](https://github.com/ormar-orm/ormar/pull/2120))

    `values_list(["session", "seconds"])` returned the columns in the order the model declares them, so `for session, seconds in rows` silently swapped the values; `values()` gave its keys in that order too. The values now come in the order of `fields`, as the docstring said, annotations named in `fields` included (they always came last). A dict of fields gives the order of its keys, a set keeps the model's order, and columns not named, like the through model columns of a many-to-many path, come after the named ones. Without `fields` the values follow the `fields()` calls of the queryset the same way, so `fields(["pages", "title"]).values_list()` gives `(pages, title)` too; with neither the order is unchanged. Code that unpacked the tuples in the model's order has to unpack them in the order of `fields`, or read `values()` by key. See [values_list](queries/raw-data.md#values_list).

    ```python
    await Entry.objects.values_list(["session", "seconds"])
    # [(1, -200)], was [(-200, 1)]
    ```

* **`sum()` of no rows is zero** ([#2121](https://github.com/ormar-orm/ormar/pull/2121))

    `sum()` returned `None` when no row matched, or when the column held only `NULL`, so `total + 1` failed at run time. It now returns zero of the field's type: `0` for an `Integer` field, `0.0` for a `Float` and `Decimal("0")` for a `Decimal`, also per column of `sum([...])`. Code that tested the result for `None` has to test for zero. `avg()`, `min()` and `max()` of no rows are still `None`, and so is `ormar.Sum` in `annotate()`. See [sum](queries/aggregations.md#value-types).

* **`avg()` and `ormar.Avg` are a `float` for integer and float fields, a `Decimal` for decimal fields** ([#2121](https://github.com/ormar-orm/ormar/pull/2121))

    `avg()` returned a `float` on SQLite and a `Decimal` on PostgreSQL and MySQL; `ormar.Avg` in `annotate()` was always a `Decimal`, cut to 10 decimal places on SQLite and PostgreSQL, and a `float` for a `Float` field on MySQL. Both now follow the field: a `float` for an `Integer` or `Float` field, a `Decimal` with the precision the database computes for a `Decimal` field. Arithmetic on `ormar.Avg` of an integer or float field, e.g. `Avg("items__qty") * 2`, is a `float` on every database too. As a float, the average of a `BigInteger` field beyond 2**53 loses precision. Code that did `Decimal` arithmetic on the average of an integer field, e.g. `avg.quantize(...)`, has to wrap it in `Decimal(str(avg))`; code that wrapped it in `float()` keeps working.

* **`min()` and `max()` return the field's type on every database** ([#2121](https://github.com/ormar-orm/ormar/pull/2121))

    The value is read with the type of the field's column. A `UUID` field gives a `UUID` instead of its stored string, an `Enum` field the enum member instead of its value, a `Boolean` field a `bool` instead of `0`/`1`, a `Time` field a `time` (a `timedelta` on MySQL, a string on SQLite), a `Decimal` field on SQLite a `Decimal` instead of a `float` or `int`, a `Date` or `DateTime` field on SQLite a `date` / `datetime` instead of a string, and an encrypted field the decrypted value instead of the ciphertext. Compare with values of the field's type, e.g. `max("ref") == uuid.UUID(...)`.

### 🆕 Features

* `sum()`, `avg()`, `min()` and `max()`, also on a relation (`author.books.sum(...)`), take field accessors: `await Book.objects.sum(Book.pages)`. Only with an accessor the result is typed as the field for mypy and pyright: `int` for `sum(Book.pages)`, `Optional[date]` for `max(Book.published)`, `Optional[float]` for `avg()` of an integer or float field. A name given as a string, a list of columns and `min()` / `max()` of a required `str` field stay typed `Any`. ([#2121](https://github.com/ormar-orm/ormar/pull/2121))

### 🐛 Fixes

* An `iterate()` loop left early in a transaction (`break`, an exception, a task cancelled in the loop body) with `native_execution=False` left its result open. On SQLite with Python 3.12 and 3.13 the open cursor kept a read lock, also after the commit and `disconnect()`, so other connections failed to write with `database is locked` until the garbage collector ran. The result is now closed with the loop. ([#2200](https://github.com/ormar-orm/ormar/pull/2200))
* `pk` in `values()`, `values_list()` and `fields()`, alone or after a relation (`author__pk`), names the primary key; `values_list(["pk", "title"])` dropped it and returned only the titles. ([#2120](https://github.com/ormar-orm/ormar/pull/2120))
* `pk` works in `exclude_fields()` too, alone or after a relation: `exclude_fields("pk").values()` leaves the primary key out of the result; it was ignored. Models still load their primary key, as for any excluded key field. ([#2120](https://github.com/ormar-orm/ormar/pull/2120))
* PostgreSQL: a transaction could end without an error and save nothing. When a task was cancelled, e.g. by a timeout or a closed request, in the moment its transaction began, the connection went back to the pool with that transaction still open on the server. The next transaction on that connection became a part of the open one: its commit committed nothing, and its rows stayed locked. A connection whose transaction failed to begin is now closed. This also covers a connection the server had closed, e.g. in a restart: every later transaction on it raised `InterfaceError: connection is closed`. Versions 0.31.0 to 0.33.0 with native execution (the default) are affected. ([#2202](https://github.com/ormar-orm/ormar/pull/2202))
* `sum()` returns the type of the field on every database: a sum of an `Integer` field was a `Decimal` on MySQL, of a `BigInteger` field a `Decimal` on PostgreSQL and MySQL, and of a `Decimal` field a `float` on SQLite. ([#2121](https://github.com/ormar-orm/ormar/pull/2121))
* `sum()`, `avg()`, `min()` and `max()` of an empty list of columns raise `QueryDefinitionError`; they raised `IndexError`. ([#2121](https://github.com/ormar-orm/ormar/pull/2121))
* After a statement inside a transaction was cancelled, e.g. by a `wait_for` timeout the code caught, or lost its connection, the transaction's connection was closed and the transaction rolled back, but its next statements and the commit raised SQLAlchemy's `PendingRollbackError` asking to call `rollback()`, which the code cannot do. They now raise `TransactionInterruptedError` (still a `PendingRollbackError`), which says the transaction was rolled back and has to be run again; the commit at the end of the block rolls back and gives the connection back first. See [Interrupted statements](transactions.md#interrupted-statements). ([#2127](https://github.com/ormar-orm/ormar/pull/2127))
* `sum()`, `avg()`, `min()` and `max()` of a column left out by `fields()` or `exclude_fields()`, e.g. `exclude_fields("pages").sum("pages")`, raised a database error ("no such column"). The aggregated columns are read whatever fields the queryset selects. ([#2121](https://github.com/ormar-orm/ormar/pull/2121))
* A `connect()` that failed or was cancelled while it opened the pool, e.g. by a startup timeout while the server did not answer one connection, left the database half connected: `is_connected` was `True`, a retry did nothing, `force_rollback` had no transaction, so writes were committed, and `disconnect()` raised `AssertionError`. When one connection failed, the others it had opened stayed checked out until the garbage collector closed them. Now the database stays disconnected, every connection the attempt opened is closed and the first error is raised, so a retry connects. A `disconnect()` whose `force_rollback` rollback fails also leaves the database disconnected now, two `connect()` calls at once open one pool instead of two, and a `disconnect()` during a `connect()` stops it (the `connect()` raises `ConnectionError`) instead of disposing of a pool that is still being opened. See [Database connection](models/index.md) for a shorter connect timeout. ([#2122](https://github.com/ormar-orm/ormar/pull/2122))

### 💬 Other

* [Transactions](transactions.md) describe why tasks sharing a transaction cannot run statements while an `iterate()` streams through SQLAlchemy on `asyncpg` (`InterfaceError: another operation is in progress`): SQLAlchemy fetches the rows of a stream without the connection's lock, also its first row while the statement starts, so ormar cannot serialise them without a lock of its own on every statement. Streams go through SQLAlchemy with `native_execution=False`, and with native execution for statements ormar cannot run natively (raw `text()` without result columns, plain SQL strings, duplicate result labels). ([#2123](https://github.com/ormar-orm/ormar/pull/2123))

## 0.33.0

Highlights:

* **Fields with a literal default are `NOT NULL`**: `ormar.Boolean(default=False)` no longer takes `None`, in Python and in the database, as announced in 0.31.0. Existing tables need a migration. [#2111](https://github.com/ormar-orm/ormar/pull/2111)
* **`Literal` annotations work**: `Literal["user", "admin"]` on string and integer fields is validated, listed in the OpenAPI schema and checked by the database. [#2114](https://github.com/ormar-orm/ormar/pull/2114)
* **A warning when an annotation and a field disagree**: `Optional[int]` on a column that is `NOT NULL`, or `int` on a nullable one. [#2113](https://github.com/ormar-orm/ormar/pull/2113)
* **Indexes**: partial indexes from one condition with `where=`, index methods (`gin`, `gist`, `brin`, `fulltext`), `nulls_not_distinct`, and `case_insensitive` for chosen columns. Inherited indexes keep all their options. [#2107](https://github.com/ormar-orm/ormar/pull/2107), [#2115](https://github.com/ormar-orm/ormar/pull/2115)
* **Loading and pickling keep your data**: `load()`, `load_all()` and `pickle.loads()` restore models as they are in the database or were pickled, without validating them again. Unpickling lists of related models is 20-40% faster. [#2110](https://github.com/ormar-orm/ormar/pull/2110), [#2178](https://github.com/ormar-orm/ormar/pull/2178), [#2185](https://github.com/ormar-orm/ormar/pull/2185), [#2187](https://github.com/ormar-orm/ormar/pull/2187)
* **Keys and links of relations**: `item.box = "1"` is converted to the type of the key, and `save_related()` keeps the values written by `add()`. [#2195](https://github.com/ormar-orm/ormar/pull/2195), [#2197](https://github.com/ormar-orm/ormar/pull/2197)
* **Old API removed**: ormar's `dict()`, `json()` and `construct()`, deprecated since 0.20; `copy()` raises an error that points to `model_copy()`. [#2181](https://github.com/ormar-orm/ormar/pull/2181)

```python
class User(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="users",
        constraints=[
            ormar.IndexColumns("email", unique=True, where="deleted_at IS NULL")
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    email: str = ormar.String(max_length=200)
    role: Literal["user", "admin"] = ormar.String(max_length=10, default="user")
    deleted_at: Optional[datetime] = ormar.DateTime(nullable=True)
```

Please read the **Breaking changes** before upgrading. The most important one: Alembic will want to make columns with a literal default `NOT NULL`, so fill in their `NULL`s first, or keep the old behaviour with `not_null_defaults=False` in `OrmarConfig`.

### ✨ Breaking changes

* **Fields with a literal default are NOT NULL** (announced in 0.31.0) ([#2111](https://github.com/ormar-orm/ormar/pull/2111))

    `not_null_defaults` now defaults to `True`. A field with a simple literal `default` (`bool`, `int`, `float`, `Decimal`, or `str` on a `String` field) and no explicit `nullable` gets a `NOT NULL DEFAULT ...` column and a non-`Optional` pydantic type. `None` is rejected on init, on assignment, in `update()` and `QuerySet.update(rank=None)`, and in FastAPI requests, and the OpenAPI schema of the field is no longer nullable. Alembic autogenerate emits `alter_column(..., nullable=False)` for existing columns: backfill their `NULL`s first, see [NOT NULL literal defaults](models/migrations.md#not-null-literal-defaults-not_null_defaults). Keep the old behaviour with `nullable=True` on the field or `not_null_defaults=False` in `OrmarConfig`; an explicit `not_null_defaults=None` now means `True`. The `DeprecationWarning` of 0.31 and 0.32 is gone, and so are its classes `OrmarDefaultChangeSince031` and `OrmarDeprecationWarning` in `ormar.warnings`: remove them from your warning filters.

    The annotation is not read: `x: Optional[int] = ormar.Integer(default=0)` becomes `NOT NULL` too, pass `nullable=True` to keep it nullable. With an explicit `sql_nullable=True` the column stays nullable and only the pydantic type becomes non-`Optional`.

    Backfill before or together with the deploy. Rows that still hold `NULL` can be read: the field gives `None` in every query, in `load()` and `load_all()`, also on models with validators, which don't get to see it. Creating a model from such a row's `model_dump()` raises `ValidationError`.

    ```python
    is_active: bool = ormar.Boolean(default=False)  # is_active BOOLEAN DEFAULT false NOT NULL
    User(is_active=None)  # ValidationError
    ```

* **Validators of related models no longer run on `pickle.loads()`** ([#2178](https://github.com/ormar-orm/ormar/pull/2178))

    A pickled model itself was always restored as it was pickled, without validation, but its related models were built and validated again. A validator that changes its value, e.g. one that hashes or adds a suffix, changed it once more on every load, and one that refuses `None` failed on a column that was not loaded. Now related models, saved or not, are restored as they were pickled too. `model_post_init()` still runs for them. Their values are not converted or refused either: `Book.model_construct(id=1, year="7")` keeps the string. A required foreign key to a parent not saved yet that `model_dump()` left out to break a cycle reads `None`, as a nullable one does; it raised `ValidationError`. Models with a custom `__init__()`, `model_dump()`, field serializer, computed field or `extra="allow"`, or with a field that is not an ormar field, is shown as a base64 string or has its own pydantic type, or with both validators and private attributes, are still built and validated, as their dump may differ from what they hold.

* A `Literal` annotation on a `String`, `Text` or integer field whose values do not fit it (e.g. `x: Literal[1] = ormar.String(max_length=5)`, `Literal[True]` on an `Integer`, or a value longer than `max_length`), or whose values leave out the field's `default` or `server_default`, raises `ModelDefinitionError`; it was silently replaced with the field type. Fix the annotation or the field. A `Literal` on other field types (`Boolean`, `Float`, `Enum`, dates, `JSON`, ...) is still ignored. ([#2114](https://github.com/ormar-orm/ormar/pull/2114))
* The `CHECK` constraints ormar adds to columns have names: `ck_<table>_<column>_in` for int enums stored by value, `ck_<table>_<column>_unsigned` for unsigned integers. The names are final: a `ck` naming convention on the metadata does not reformat them (before, such a convention raised `InvalidRequestError` at definition for unsigned and int enum fields), and names longer than the database's identifier limit are truncated with a hash suffix. Existing databases keep the names the database gave those checks (e.g. `thing_u_check` on PostgreSQL), so a later `op.drop_constraint(...)` has to use the old name; Alembic does not compare `CHECK` constraints. ([#2194](https://github.com/ormar-orm/ormar/pull/2194))
* The `CHECK` of an int enum stored by value belongs to the table, no longer to the column type. A migration that uses the type in `op.add_column()` has to add the constraint itself, and a foreign key to such a column gets no `CHECK` of its own. ([#2194](https://github.com/ormar-orm/ormar/pull/2194))
* The `ormar` versions of `dict()`, `json()` and `construct()`, deprecated since 0.20, and `ormar.warnings.OrmarDeprecatedSince020` are removed. Calls reach the deprecated methods of pydantic, which give the same results as `model_dump()`, `model_dump_json()` and `model_construct()`, with pydantic's warning. Parameters that only ormar has, e.g. `album.dict(exclude_primary_keys=True)`, raise `TypeError`, and so does `album.json(indent=2)`, where `indent` was ignored. See the [migration guide](migration.md#deprecated-methods). ([#2181](https://github.com/ormar-orm/ormar/pull/2181))
* `copy()`, deprecated in pydantic, raises `TypeError`, use `model_copy()`. It left out the relations and the save state, so the copy failed when it was changed or saved, and with relations also in `model_dump()`. The same goes for `copy(include=...)` and `copy(exclude=...)` of a plain pydantic model that holds an ormar model. ([#2181](https://github.com/ormar-orm/ormar/pull/2181))
* An `IndexColumns(..., unique=True)` inherited from a parent model (abstract or not) is unique again. The copy dropped `unique` and every dialect argument (`postgresql_where` too), so the child table got a plain index. `create_all()` or a migration of such a table now fails if it already holds duplicates; remove them first. An inherited `IndexColumns(..., unique=True, postgresql_where=...)` on SQLite or MySQL, which ignore `postgresql_where`, now becomes unique over all rows, so inserts it accepted before can raise `IntegrityError`; use `where=` for a portable condition (MySQL rejects a unique `where=` index at definition). ([#2107](https://github.com/ormar-orm/ormar/pull/2107))
* A `UniqueColumns` inherited from a parent model (abstract or not) keeps its dialect arguments, `info`, `comment`, `deferrable` and `initially`; the copy dropped them, so the child table got a plain unique key. An option that was ignored before now takes effect in the child table ([#2115](https://github.com/ormar-orm/ormar/pull/2115)):
    * `deferrable` and `initially`: SQLite and MySQL have no deferrable unique keys, so `CREATE TABLE` fails there. On PostgreSQL an upsert with this key as its `conflict_target` fails.
    * `postgresql_nulls_not_distinct`: the key allows one `NULL` only, and creating it on a table that holds more fails.
    * `sqlite_on_conflict`: SQLite resolves a duplicate as the option says, e.g. `"IGNORE"` skips the row, and `create()` then raises `ModelPersistenceError` instead of `IntegrityError`, as it gets no key back.
* `mysql_prefix`, `mysql_length`, `mysql_using` and `mysql_with_parser` of an `IndexColumns` reach the index on MySQL, and their `mariadb_*` forms on MariaDB; SQLAlchemy ignored them because `IndexColumns` is a subclass of `Index`. An index with `unique=True` and `mysql_length=5` is now unique on the first 5 characters only, so values that differ later raise `IntegrityError`; remove `mysql_length` to keep the whole value unique. ([#2115](https://github.com/ormar-orm/ormar/pull/2115))

### 🆕 Features

* **`Literal` annotations are kept and checked in the database** ([#2114](https://github.com/ormar-orm/ormar/pull/2114), [#1579](https://github.com/ormar-orm/ormar/issues/1579))

    `mode: Literal["user", "admin"] = ormar.String(max_length=10)` validates the value against the literals and adds `CHECK (mode IN ('user', 'admin'))` to the column; a `Literal` of ints works on `Integer`, `SmallInteger` and `BigInteger`, and `Optional[Literal[...]]` on nullable fields. The annotation used to be silently replaced with `str`. Rows are read as they are, as fast as before: a value outside of the `Literal`, stored before the `CHECK` existed, is returned by queries, `load()` and `load_all()`; only models with validators (or other options that need every row validated) refuse it. `pickle.loads()` refuses it in a related model that is built from its dump, e.g. one with a `field_serializer`. The OpenAPI schema lists the values as an `enum`, and mypy accepts the annotation (the field stubs return the annotated type). Alembic autogenerate does not detect `CHECK` changes, see [Literal values](fields/field-types.md#literal-values). Thanks to @MaximSrour for the request and the first version in #1580.

* **Warning when an annotation disagrees with the field's nullability** ([#2113](https://github.com/ormar-orm/ormar/pull/2113))

    The annotation of a field does not decide if it is nullable, the field parameters do. A model whose fields are annotated `Optional[T]` / `T | None` but are `NOT NULL`, or annotated `T` but are nullable (e.g. `author: Author = ormar.ForeignKey(Author)`, or a callable default without `nullable=False`), now emits one `OrmarAnnotationNullabilityWarning` (a `UserWarning`, exported from `ormar`) listing them. Nothing else changes. Make them agree by changing the annotation or by passing `nullable=`; a field whose only default is a `server_default` is not reported. Projects that run with `filterwarnings = error` (e.g. in pytest) fail at import for such models until the annotations agree or the warning is filtered. See [the annotation does not set nullability](fields/common-parameters.md#the-annotation-does-not-set-nullability).

* **Partial indexes with `IndexColumns(where=)`** ([#2107](https://github.com/ormar-orm/ormar/pull/2107))

    `ormar.IndexColumns("code_hash", unique=True, where="used_at IS NULL")` builds a partial index on PostgreSQL and SQLite from one condition, raw SQL or a SQLAlchemy expression. Before, the condition had to be passed per dialect (`postgresql_where`), and without `sqlite_where` SQLite silently got a unique index over all rows. MySQL has no partial indexes: a unique index with `where` raises `ModelDefinitionError` there, a non-unique one becomes a plain index. See [partial index](models/index.md#partial-index).

* **Index methods with `IndexColumns(method=)`** ([#2115](https://github.com/ormar-orm/ormar/pull/2115))

    `ormar.IndexColumns("published", method="brin")` builds the index with `gin`, `gist` or `brin` on PostgreSQL and `fulltext` builds a `FULLTEXT` index on MySQL and MariaDB. A method the backend of the model does not have raises `ModelDefinitionError`; pass the dialect argument (`postgresql_using="brin"`) to get the method on its backend and a plain index elsewhere. Operator classes go in `postgresql_ops`. See [index method](models/index.md#index-method).

* **`nulls_not_distinct` for unique indexes and `UniqueColumns`** ([#2115](https://github.com/ormar-orm/ormar/pull/2115))

    `ormar.IndexColumns("email", unique=True, nulls_not_distinct=True)` and `ormar.UniqueColumns("club", "nickname", nulls_not_distinct=True)` allow one `NULL` only, with `NULLS NOT DISTINCT` on PostgreSQL 15+. SQLite and MySQL have no such option, so the model raises `ModelDefinitionError` there. See [NULLs in unique indexes](models/index.md#nulls-in-unique-indexes).

* `IndexColumns(..., case_insensitive=["title"])` lowers only the listed columns, e.g. `ON books (child, lower(title))`; `True` still lowers all of them. ([#2107](https://github.com/ormar-orm/ormar/pull/2107))

### 🐛 Fixes

* A key of one column given for a relation is converted to the type of that column, as keys of several columns are: `Item(box="1")`, `item.box = "1"`, `item.boxes.add("1")` and JSON input take `1` for an integer key, a date key takes `"2026-12-30"`. Only a string for a `UUID` key was converted, others raised `RelationshipInstanceError`. A value that does not fit still raises it, also a wrong string for a `UUID` key. The error is a `ValueError` too now, so in a FastAPI request a wrong key gives a 422 response, not 500, and `model_validate()` raises `ValidationError`. ([#2195](https://github.com/ormar-orm/ormar/pull/2195))
* `save_related()` keeps the through model values written by `add()` for a model that was put into the list before, e.g. `post.tags = [news]` and then `await post.tags.add(news, sort=5)`. It wrote the values `news` was loaded with over them, and linked `news` again when the link was deleted in the meantime. ([#2197](https://github.com/ormar-orm/ormar/pull/2197))
* A nullable field with `overwrite_pydantic_type` accepts `None`: the overwritten type was not made `Optional`, so `None` raised `ValidationError` (also after a dump and init). This includes fields that are nullable without `nullable=True`, because of a default function or a `server_default`; their JSON schema allows `null` now too. Pass `nullable=False` to keep `None` out. ([#2193](https://github.com/ormar-orm/ormar/pull/2193))
* `table.to_metadata()` and Alembic autogenerate no longer repeat the `CHECK` of an int enum stored by value, and the migration rendered for such a column runs: it failed on the missing `enum_class`. ([#2194](https://github.com/ormar-orm/ormar/pull/2194))
* An encrypted field follows `sql_nullable`, as other fields do: with `nullable=True, sql_nullable=False` its column is `NOT NULL`, and with `nullable=False, sql_nullable=True` it is nullable. The column used `nullable` and ignored `sql_nullable`; Alembic autogenerate shows the change for existing tables. ([#2191](https://github.com/ormar-orm/ormar/pull/2191))
* `load_all(exclude=...)` with an excluded field of a related model that is not nullable, e.g. a literal default under `not_null_defaults=True`, no longer raises `ValidationError`. The related models are attached as the query loaded them instead of being dumped and validated again, so the excluded field reads `None`, as with `exclude_fields()`. ([#2110](https://github.com/ormar-orm/ormar/pull/2110))

    Behaviour change: related models are no longer validated again, as with `get()`, and they keep `saved=True` and the fields set by the load. The reloaded model is marked as saved too, as after `load()`, unless an excluded field with `nullable=False` kept a value of its own; then it keeps the save status it had. `save_related(follow=True)` right after `load_all()` no longer rewrites them, nor re-creates a many to many link deleted in the meantime. A related model reloaded with `exclude="relation__field"` remembers the columns it was loaded without, so its `update()` no longer writes `NULL` into them, nor does `save_related(save_all=True)` into the columns of a through model (the exception named in 0.32.1), and a child removed by hand from a list after `load_all()` is unlinked by `save_related()`; both were forgotten. `load_all(exclude="books")` followed by `save_related(follow=True)` no longer clears the foreign key of the books listed before. `load_all()` of a model with many children is also about 25% faster.

* With `partial_updates=True`, a value assigned to a field with `nullable=False` before `load_all(exclude="pages")` is written by the next `update()`. The model kept the value but forgot that it was changed, so once another field was changed too `update()` skipped it. ([#2110](https://github.com/ormar-orm/ormar/pull/2110))
* `pickle.loads()` of a model with a related model loaded without a not nullable column, e.g. `Book.objects.select_related("author").exclude_fields("author__rank")`, raised `ValidationError`. The column now stays unloaded, so `update()` skips it. Pickles made by 0.32 load too. ([#2178](https://github.com/ormar-orm/ormar/pull/2178))
* `pickle.loads()` raised `ValidationError: Field required` when `model_dump()` left out a required foreign key to break a cycle, e.g. for `Author.objects.select_related("books__reviews")` with a required `Review.author`. The foreign key now reads as a key-only model, as a nullable one does. ([#2178](https://github.com/ormar-orm/ormar/pull/2178))
* A related model with no fields besides its primary key and foreign keys became key-only after unpickling, so `save_related()` skipped it and its changes were lost. ([#2178](https://github.com/ormar-orm/ormar/pull/2178))
* When a list held the same row twice, the unpickled model forgot its left out foreign keys and which columns were not loaded, and `update()` wrote `NULL` to them. It now keeps those of the first of the two. ([#2178](https://github.com/ormar-orm/ormar/pull/2178))
* A key-only related model with a field set on it, e.g. `book.author.name = "Ann"` for a book loaded without its author, was unpickled as a full model with defaults in the other fields, and `save_related(save_all=True)` wrote them over the row. It stays key-only. ([#2178](https://github.com/ormar-orm/ormar/pull/2178))
* A related model with a string in a `JSON` column can be unpickled. ([#2178](https://github.com/ormar-orm/ormar/pull/2178))
* Pickling a model takes the values of its `JSON` fields that are not encrypted from the model, not from what a `field_serializer` makes of them, which the next `update()` stored. In a related model that is built from its dump, e.g. one with a `field_serializer`, the string `"5"` also became the number `5`, and `"q"` raised `ValidationError`. There a serializer that gives an equal value, e.g. `1` for `True`, still goes unnoticed. A pickle made by 0.32 or older of a model with a serializer that makes text now loads that text in its related models too, so make these pickles again. ([#2185](https://github.com/ormar-orm/ormar/pull/2185))
* Saving any model without a required related model names what is missing: `You cannot save review model without by set!` instead of `You cannot save author model without id set!`. ([#2178](https://github.com/ormar-orm/ormar/pull/2178))
* On pydantic 2.11 and 2.12 a related model given by its key works when its class has a private attribute, e.g. `Track(album=5).album` with `_cache: dict = PrivateAttr(default_factory=dict)` in `Album`. It raised `AttributeError: 'ModelPrivateAttr' object has no attribute 'default_factory_takes_validated_data'`. ([#2183](https://github.com/ormar-orm/ormar/pull/2183))
* A model built with `model_construct()` can be pickled when its class has a `model_post_init()` and no private attributes. `pickle.dumps()` raised `AttributeError: __pydantic_private__`. ([#2183](https://github.com/ormar-orm/ormar/pull/2183))
* `create()` and `bulk_create()` with `on_conflict="update"` and a `conflict_target` that is a partial unique index failed with "no unique or exclusion constraint matching the ON CONFLICT specification" (PostgreSQL) or "ON CONFLICT clause does not match" (SQLite). The index condition is now added to `ON CONFLICT`, for `where` and for `postgresql_where` / `sqlite_where`. A full unique key on the target columns (primary key, `UniqueColumns`, a unique field or a unique index without `where`) wins over a partial index, so no condition is added; several partial unique indexes on the target columns raise `QueryDefinitionError`. ([#2107](https://github.com/ormar-orm/ormar/pull/2107))
* A case-insensitive `IndexColumns` declared on a parent model (abstract or not), and any expression index (`func.lower(column(...))`, `text(...)`), can be inherited; it raised `ModelDefinitionError` ("column names that are not in the model fields"). ([#2107](https://github.com/ormar-orm/ormar/pull/2107))
* A many to many field of an abstract model can use a `through` model with `IndexColumns`: the link table of each child gets its own index. Defining the child raised `ArgumentError`. ([#2107](https://github.com/ormar-orm/ormar/pull/2107))
* A through model used before the many to many relation that adds its foreign keys is defined, e.g. by creating an instance or by a query, knows these foreign keys afterwards. They were missing in its dumps, in `extract_related_names()` and in the rows it loaded, and `bulk_create()` wrote `NULL` to them. ([#2186](https://github.com/ormar-orm/ormar/pull/2186))
* Two `IndexColumns` on the same columns, e.g. a full and a partial one, can be inherited, also with explicit names: the second generated name gets a number (`ix_codes_code_2`). Both had the same name, so creating the table failed. ([#2107](https://github.com/ormar-orm/ormar/pull/2107))
* `sqlite_where` of an `IndexColumns` takes a string, as `postgresql_where` does; creating the table raised `AttributeError`. ([#2107](https://github.com/ormar-orm/ormar/pull/2107))
* A many to many field of an abstract model can use a `through` model with fields of its own, e.g. `post.tags.add(tag, position=2)`. The link models of the children had only the key: `add()` silently stored `NULL` in the nullable fields and failed for the required ones. Links written by such models have to be filled in by hand. ([#2184](https://github.com/ormar-orm/ormar/pull/2184))
* A `NULL` in a field with `nullable=False`, e.g. with `sql_nullable=True` or in rows older than the constraint, reads `None` everywhere. `load()`, `load_all()`, through models, unpickled related models and models with validators raised `ValidationError`, while a query of a model without validators gave `None`. Validators don't get to see such a `None`. ([#2187](https://github.com/ormar-orm/ormar/pull/2187))
* `load()` and `load_all()` set the model's own values as a query does, without validating a second time what a query takes as it is: a value a query accepts no longer raises, a JSON string such as `"5"` stays a string instead of becoming a number, and `field_serializer` output no longer ends up in the reloaded model. A `__setattr__` overridden on the model is no longer called for these values. ([#2187](https://github.com/ormar-orm/ormar/pull/2187))
* `load()` of a related model known only by a `to_field` key, e.g. `copy.book.load()` with `book = ForeignKey(Book, to_field="code")`, loads its foreign keys too. They read `None` and the next `update()` cleared them in the database. It also raised `KeyError` for a model with a many to many relation. ([#2187](https://github.com/ormar-orm/ormar/pull/2187))

### ⚡ Performance

* `pickle.loads()` of a model with related models is faster, by 20-40% for lists of related models (an author with 200 books, 1000 reviews below them). ([#2178](https://github.com/ormar-orm/ormar/pull/2178))

## 0.32.1

This release fixes three bugs that silently wrote wrong data to the database, please upgrade:

* A child could lose its foreign key when its parent's **primary key holds a foreign key** and the parent was freed before the child was saved. Versions 0.31.0 and 0.32.0 are affected. [#2176](https://github.com/ormar-orm/ormar/pull/2176)
* `save_related(save_all=True)` cleared the columns of a **through model** that the query left out with `fields()` or `exclude_fields()`. [#2175](https://github.com/ormar-orm/ormar/pull/2175)
* One model given to **two foreign keys** of a new model, `Book(author=a, editor=a)`, had its JSON fields turned into text, which the next write stored. Versions 0.23.0 to 0.32.0 are affected. [#2179](https://github.com/ormar-orm/ormar/pull/2179)

### ✨ Breaking changes

* Validators on a relation field, and `after` and `wrap` model validators of the related model, see its JSON fields decoded, not as text. A `before` validator that called `json.loads()` on such a field has to drop that call. ([#2179](https://github.com/ormar-orm/ormar/pull/2179))
* A child whose parent was freed after the parent's key changed is written with the parent's new key, so the write fails with an `IntegrityError` when no row has that key. This concerns parents whose primary key holds a foreign key, when that key changed through the related model (`other_user.ledgers = [ledger]` or `user.id = 2`). Before, `entry.update()` silently wrote the old key or `NULL`. A child whose parent is still alive already behaved this way. Save the parent under its new key first. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* Writing a model after it moved to another related model from that model's list (`other_user.ledgers = [ledger]`, with `user` in the primary key of `Ledger`) raises an `IntegrityError` when another row already has the new key. `update()`, `upsert()`, `bulk_update()` and `save_related()` overwrote that other row before. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* The hash of a model follows its primary key also when a foreign key in it changes through the related model. As for any other change of a primary key, a model put into a set or used as a dictionary key before is not found there after: `ledgers = {ledger}; user.id = 2; ledger in ledgers` is `False` now, it was `True`. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))

### 🐛 Fixes

* **A child no longer loses its foreign key when its parent's primary key holds a foreign key** ([#2176](https://github.com/ormar-orm/ormar/pull/2176))

    ```python
    # the primary key of Ledger is (user, year), user is a foreign key
    ledger = await Ledger.objects.select_related("entries").get()
    entry = ledger.entries[0]
    del ledger
    entry.ledger  # Ledger(user=1, year=7), key-only (could be None)
    await entry.update()  # keeps the foreign key (could write NULL)
    ```

    Once the parent was freed, `entry.ledger` could read `None`, and `update()`, `upsert()`, `bulk_update()`, `bulk_create()` and `save_related()` then wrote `NULL` to the foreign key. It depended on Python's string hashing, so it could change with every start of the process. Versions 0.31.0 and 0.32.0 are affected, for parents that were loaded with `select_related()` or built together with their children. If you use such models, check their children for foreign keys that are unexpectedly `NULL`.

* A child also keeps the current key of such a parent after the parent moved to another related model (`other_user.ledgers = [ledger]`) or the key of the related model changed (`user.id = 2`). It kept the old key. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* A model moved to another related model from that model's list, `other_user.ledgers = [ledger]`, finds its own row again when the foreign key is part of its primary key: `update()`, `upsert()`, `bulk_update()` and `save_related()` write the row under its new key, `delete()` deletes it, and `load()` and `load_all()` read it. They looked for a row with the new key. When there was none, the writes and `delete()` changed nothing without an error and the loads raised `NoMatch`. When there was one, it was another row: `delete()` deleted that row and `load()` read it. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* A model whose primary key holds a foreign key can be used after the related model is freed. With `ledger = user.ledgers[0]; del user`, reading `ledger.pk`, comparing or copying the ledger, setting its fields (`ledger.user = None` too), `update()`, `upsert()`, `delete()`, `load()` and `load_all()` raised `ReferenceError`. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* A model whose primary key holds a foreign key is found in lists and sets by an equal model (`Ledger(user=1, year=7) in user.ledgers`) also when it was built with `model_construct()` or moved from the list of another related model. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* `model_construct()` fills a plain field that shares its column with a foreign key from that foreign key, as `__init__` does, so `pk` is complete: `Player.model_construct(id=3, team=team)` with `tenant_id` shared by the key and `team` left `tenant_id` as `None`. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* `save_related()` no longer writes `NULL` over a through model column that was not loaded, e.g. after `Post.objects.select_related("tags").exclude_fields("posttag__sort")` with `save_all=True`; the row keeps its value. A tag loaded that way and put into the list of another post is linked with the default of the column. For a not nullable column both raised `ValidationError`. Related models reloaded by `load_all(exclude=...)` are the exception: they forget which columns were left out, so `save_related(save_all=True)` after it still writes `NULL`. ([#2175](https://github.com/ormar-orm/ormar/pull/2175))
* A model given to two foreign keys of a new model (`Book(author=a, editor=a)`) keeps its JSON fields as they are. Before, `a.meta` turned from `{"k": 1}` into the string `'{"k":1}'` (and `None` into `'null'`), and the next write such as `a.update()` stored that string in the row. Versions 0.23.0 to 0.32.0 are affected; in 0.23.0 to 0.26.x one foreign key was enough. To find damaged rows, look for JSON columns that hold a string: `json_type(meta) = 'text'` on SQLite, `json_typeof(meta) = 'string'` on PostgreSQL, `JSON_TYPE(meta) = 'STRING'` on MySQL (rows where you stored a plain string on purpose match too). ([#2179](https://github.com/ormar-orm/ormar/pull/2179))

### ⚡ Performance

* Building a model from a related instance with JSON fields is about 17% faster. ([#2179](https://github.com/ormar-orm/ormar/pull/2179))
* Reading `pk` of a model whose primary key holds a foreign key takes about half the time. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* Assigning a list of children that belong to another parent (`album.tracks = tracks`) is 10–20% faster, and about 6 times faster when their previous parents were freed. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))
* Moving models whose primary key holds the foreign key is slower, as their keys, hashes and lists are now updated: `other_user.ledgers = ledgers` takes about 3 µs more per ledger, and `user.id = 2` about 3 µs per ledger the user lists. ([#2176](https://github.com/ormar-orm/ormar/pull/2176))

## 0.32.0

Highlights:

* **JSON columns use meteorjson instead of orjson**: every orjson release ormar allowed has an unpatched vulnerability, one of them critical. ormar no longer installs orjson (see **Dependencies**). [#2169](https://github.com/ormar-orm/ormar/pull/2169)
* **Relation lists edited by hand are saved**: `save_related()` writes children removed from, put into or assigned to a relation list, and links many to many children given only by their key. [#2108](https://github.com/ormar-orm/ormar/pull/2108), [#2109](https://github.com/ormar-orm/ormar/pull/2109), [#2124](https://github.com/ormar-orm/ormar/pull/2124), [#2129](https://github.com/ormar-orm/ormar/pull/2129), [#2158](https://github.com/ormar-orm/ormar/pull/2158)
* **No `NULL` over columns that were not loaded**: `update()`, `upsert()`, `save_related()` and `bulk_update()` of a model loaded with `fields()` or `exclude_fields()` write only the columns it holds. [#2140](https://github.com/ormar-orm/ormar/pull/2140), [#2117](https://github.com/ormar-orm/ormar/pull/2117)
* **Pickling keeps your data**: foreign keys left out of the dump to break cycles, the load state of nested models and models loaded with `flatten_fields()` survive, and the pickled model is not changed. [#2153](https://github.com/ormar-orm/ormar/pull/2153), [#2165](https://github.com/ormar-orm/ormar/pull/2165), [#2166](https://github.com/ormar-orm/ormar/pull/2166)
* **Keys work wherever a related model does**: dictionaries and keys in `add()`, `remove()`, `model_construct()` and `ForwardRef` foreign keys, model instances as primary key filter values, and composite keys checked and converted to the types of their fields. [#2089](https://github.com/ormar-orm/ormar/pull/2089), [#2116](https://github.com/ormar-orm/ormar/pull/2116), [#2141](https://github.com/ormar-orm/ormar/pull/2141), [#2142](https://github.com/ormar-orm/ormar/pull/2142), [#2152](https://github.com/ormar-orm/ormar/pull/2152), [#2156](https://github.com/ormar-orm/ormar/pull/2156), [#2157](https://github.com/ormar-orm/ormar/pull/2157), [#2168](https://github.com/ormar-orm/ormar/pull/2168)
* **Safer `iterate()`**: a stream cut by another query on MySQL raises instead of ending early, and a loop left early no longer breaks the later queries of the task. [#2091](https://github.com/ormar-orm/ormar/pull/2091)
* **Freed models in relations**: lists no longer show children that were freed, and a parent and a child no longer keep each other in memory. [#2088](https://github.com/ormar-orm/ormar/pull/2088), [#2090](https://github.com/ormar-orm/ormar/pull/2090), [#2118](https://github.com/ormar-orm/ormar/pull/2118)
* **Fields**: microseconds are kept on MySQL and MariaDB, `UUID` filters take strings in any form, and `ormar.Enum(enum_name=...)` names the database enum type. [#2143](https://github.com/ormar-orm/ormar/pull/2143), [#2100](https://github.com/ormar-orm/ormar/pull/2100), [#2139](https://github.com/ormar-orm/ormar/pull/2139)

```python
await post.categories.add({"id": 1})  # the key is enough
del album.tracks[0]
await album.save_related()  # the track is unlinked in the database
```

Please read the **Breaking changes** before upgrading: `DateTime` and `Time` columns on MySQL and MariaDB need a migration to keep microseconds, `iterate()` outside a transaction reads from a connection pool of its own (see **Fixes**), FastAPI responses show a related model holding only its key as its key, and the JSON/OpenAPI schema of relations changes. Fields with a literal default stay nullable in 0.32 and become `NOT NULL` in 0.33.

Thanks to @Arav-Bhandari for contributing to this release ([#2100](https://github.com/ormar-orm/ormar/pull/2100)).

### ✨ Breaking changes

* `get_relations_sides_and_names` is removed from `ormar.relations`; it was an internal helper of relation registration. ([#2088](https://github.com/ormar-orm/ormar/pull/2088))
* A book deleted by `await author.books.remove(book, keep_reversed=False)` or `clear(keep_reversed=False)` no longer holds the author: `book.author` reads `None` and the book is marked as not saved. A later `book.save()` inserts the row without the author when the foreign key is nullable, and raises `ModelPersistenceError` when it is required; before, the book could keep the author and re-create its row with it. ([#2093](https://github.com/ormar-orm/ormar/pull/2093))
* A child given to its parent by its key, e.g. `Album(id=1, name="a", tracks=[{"id": 2}]).tracks[0]` or `tracks=[2]`, dumps its parent: `model_dump()` and `model_dump_json()` give `{"id": 2, "album": {"id": 1, "name": "a"}}` instead of `{"id": 2}`. The parent is nested as a full child dumps it, without its list of children, and a pk-only model dumps any foreign key it holds a model for, also after `load()`. ([#2092](https://github.com/ormar-orm/ormar/pull/2092))
* On MySQL and MariaDB `DateTime` and `Time` columns are created as `DATETIME(6)` and `TIME(6)`, so microseconds are stored. Before they were rounded to whole seconds, and a filter by the value just saved found no row. Existing tables keep their columns until you migrate them, e.g. `ALTER TABLE readings MODIFY taken_at DATETIME(6) NOT NULL` (repeat the column's `DEFAULT` in the statement if it has one, `MODIFY` drops it otherwise); Alembic autogenerate does not detect the change. A `server_default=text("CURRENT_TIMESTAMP")` on such a column fails to create the table on MySQL; `func.now()` works there (MySQL 8.0.13+) but its default has no microseconds on MySQL, so use `text("CURRENT_TIMESTAMP(6)")` (MySQL, MariaDB, PostgreSQL) or `func.now(6)` (MySQL, MariaDB) when the default should keep them. ([#2143](https://github.com/ormar-orm/ormar/pull/2143))
* An enum class used by two `ormar.Enum` columns of one metadata with different stored values raises `ModelDefinitionError` when the model is defined: member names in one column and values (`store_values=True` or `values_callable`) in the other, or two enum classes with the same name. On PostgreSQL both columns shared one database enum type, so inserts into one of them failed. The new `ormar.Enum(enum_name=...)` gives a column its own type. ([#2139](https://github.com/ormar-orm/ormar/pull/2139))
* A filter on a `UUID` field with `uuid_format="string"` given a string that is no UUID, e.g. `filter(ref="nope")`, raises `ValueError`, as the default hex format does; it returned no rows. ([#2100](https://github.com/ormar-orm/ormar/pull/2100))
* `update(_columns=[...])` and `QuerySet.bulk_update(columns=[...])` naming a column the model was loaded without (`fields()`, `exclude_fields()`) and that was not assigned since raise `ModelPersistenceError`; they wrote `NULL` into it. ([#2140](https://github.com/ormar-orm/ormar/pull/2140))
* `save_related()` of a many to many child given only by a key that has no row, e.g. `Post(categories=[99])`, raises `IntegrityError`; it skipped the child. A through model with a required field without a default raises `ValidationError` for a child given by its key, as `add()` does; the child was skipped. ([#2158](https://github.com/ormar-orm/ormar/pull/2158))
* A related dict holding only a composite key with a value its field does not take, assigned with `shift.membership = {...}` or `update_from_dict()`, raises pydantic `ValidationError` before the relation is set, as at init: e.g. a single value for a foreign key part stored in several columns (`"member": "alice"`) or a tuple for a foreign key of one column (`"team": (2, 3)`) raised `RelationshipInstanceError`, and `"tenant_id": [1]` raised `TypeError`. ([#2152](https://github.com/ormar-orm/ormar/pull/2152))
* The values of a composite key given for a relation as a tuple or a list, and of a key dict given to `add()` or `remove()`, are checked against the types of the key fields, as those of a key dict at init are, also in `model_construct()`. A value that can't be converted, e.g. `Line(order=("x", 7))`, `(1.5, 7)` or a number for a string field, raises pydantic `ValidationError`; it was kept as given and mostly failed when saved. Two kinds of values that used to be saved are refused too: the name of an enum member instead of its value, and a `datetime` with a time for a `Date` field, which was cut to the date. ([#2168](https://github.com/ormar-orm/ormar/pull/2168))

* **`save_related()` saves the edits made by hand to reverse foreign key and many to many lists** ([#2108](https://github.com/ormar-orm/ormar/pull/2108))

    Editing a relation list by hand is discouraged: use `add()` and `remove()`, which write the change at once and send the relation signals. As a safety net for such edits, `save_related()` now saves them. Before, it ignored a child removed from a list by hand and linked a child put into it only when the child was not saved yet, with a `NULL` foreign key. Now `del album.tracks[0]`, `pop()`, a slice delete or `*= 0` unlink the track (its foreign key becomes `NULL`) or delete the through model row, and `append()`, `insert()`, `extend()`, `+=` and item assignment link the child; a new child is inserted already linked, after its own relations under `follow=True`, and a many to many item gets the through model fields it carries. Edits by hand send no relation signals (`pre_relation_add`, `post_relation_add`, `pre_relation_remove`, `post_relation_remove`); the save signals of the written rows are sent as usual. A removed child dropped before the save is unlinked by its key, without its update signals. The order of the list is not saved, and loading the relation again (`all()`, `get()` ...) drops the edits not saved yet. A parent given to the child after the edit wins over it. A removed child whose foreign key is required makes `save_related()` raise `ModelPersistenceError` before anything is written; to move it by hand between two lists, save the list that gets it first. Code that edits a list only to show it filtered should filter `copy.copy(album.tracks)` instead.

    ```python
    del album.tracks[0]
    await album.save_related()  # the track's album is now NULL in the database
    ```

* **FastAPI responses and `TypeAdapter` dump a related model holding only its key as its key** ([#2119](https://github.com/ormar-orm/ormar/pull/2119))

    A related model that holds only its key, e.g. the author of a book loaded without `select_related("author")`, `Book(author=1)` or `Author(books=[{"id": 2}])`, is now serialized by a FastAPI `response_model` and `TypeAdapter` as `model_dump()` shows it. Its back references are no longer included, so clients that read them get only the key. Use `select_related()` to return the related model in full.

    ```python
    book = await Book.objects.get(id=1)  # author not selected
    TypeAdapter(Book).dump_python(book)["author"]
    # {"id": 1}  (was {"id": 1, "books": [{"id": 1, "author": {"id": 1}, ...}]})
    ```

* **A ForwardRef foreign key has the same pydantic annotation and JSON/OpenAPI schema as a concrete one** ([#2089](https://github.com/ormar-orm/ormar/pull/2089))

    After `update_forward_refs()` the pydantic field of a foreign key declared with a `ForwardRef` is the one a foreign key to a concrete model gets: `Union[Target, <key type>, PkOnlyTarget]`, plus `None` when nullable. Its JSON and OpenAPI schema changes from `{"$ref": "Target"}` to `anyOf` of the target, the key and its key-only model, so clients generated from the old schema see the new type.

* **Validators of a model see a foreign key given as a bare key as the key** ([#2089](https://github.com/ormar-orm/ormar/pull/2089))

    For `Item(box=3)`, the `mode="before"` model validators of `Item` and the field validators of `box` now receive the key itself instead of a key-only `Box`. A dict with only the key (`Item(box={"id": 3})`) still gives them the pydantic key-only model of the field (`PkOnlyBox`), as before. The relation is set after validation in both cases.

    ```python
    @pydantic.field_validator("box")
    @classmethod
    def check_box(cls, value):
        return value  # Item(box=3): 3 (was a key-only Box)
    ```

* **A many to many field and a through model's foreign keys have the same pydantic annotation and JSON/OpenAPI schema as other relations** ([#2089](https://github.com/ormar-orm/ormar/pull/2089))

    A many to many field (one declared with a `ForwardRef` too) is now `Union[A, list[A]]` with `A = Union[Target, <key type>, PkOnlyTarget]`, as a reverse foreign key already was, so its schema is `anyOf` of the target, the key, its key-only model and an array of those three, instead of separate arrays of `Target` and of `PkOnlyTarget`. The foreign keys ormar adds to a through model are `Optional[Union[Target, <key type>, PkOnlyTarget]]` like any foreign key, instead of `Optional[Target]`. Through models are not part of the schema of the models that use them, so this shows only where a through model is used on its own. Every relation now lists the related model first, then the key and the key-only model, in its annotation and in `anyOf` (it was the key first): related models are the most common value and are validated faster when tried first; the order changes no validation result.

* **Validators of a model see keys in a relation list as keys** ([#2089](https://github.com/ormar-orm/ormar/pull/2089))

    For `Post(tags=[1, 2])`, `Box(items=[1, 2])` and `PostTag(tag=1)` the `mode="before"` model validators and the field validators of the relation now receive the keys instead of key-only models, as for a foreign key above.

### 🐛 Fixes

* `save_related()` links a many to many child given only by its key, with the through values it carries or the through model defaults: `Post(categories=[1])`, `[{"id": 1}]`, `[{"id": 1, "postcategory": None}]` and `[{"id": 1, "postcategory": {"sort_order": 2}}]`, also from `model_validate()`, `model_validate_json()`, a FastAPI request, dump and init and unpickling, on the reverse side and with `follow=True` or `save_all=True`. Before, only a child with through values got a through model row. The child's own row is not written, and a through row that already holds the given values is not written again, so the through model's `pre_update` and `post_update` signals are not sent for it (`add()` still writes the through values it is given). The number `save_related()` returns counts each through row it inserted or whose through values it changed, once per call: `Post(categories=[{"id": 1, "postcategory": {"sort_order": 7}}])` gives 1, then 0. ([#2158](https://github.com/ormar-orm/ormar/pull/2158))
* The `DeprecationWarning` for fields with a literal default and no `nullable` now names 0.33 as the release that makes them `NOT NULL` by default; 0.32 keeps them nullable. ([#2151](https://github.com/ormar-orm/ormar/pull/2151))
* `post.tags = [tag]` (also `post.tags = tag`, a dict or a key of the tag, and `tag.posts = [post]` on the other side) is written by `post.save_related()` as `post.tags.append(tag)` is: the through model row is created, with the through fields the tag carries. Before, a saved tag got no row. The tag is not saved again, no relation signals are sent, and the tags listed before stay linked, as they stay in the list. ([#2124](https://github.com/ormar-orm/ormar/pull/2124))
* A child taken out of its parent's list by hand, e.g. `del album.tracks[0]` or `album.tracks.pop()`, keeps the parent's new key once the parent's primary key (or the field a `to_field` foreign key references) changes and the parent is freed: `track.album` read a pk-only `Album` of the old key, also after the track was listed again. ([#2129](https://github.com/ormar-orm/ormar/pull/2129))
* `update()`, `upsert()`, `save_related()` and `QuerySet.bulk_update()` of a model loaded with `fields()` or `exclude_fields()` no longer write `NULL` into the columns the query did not read, which erased their data, foreign keys included. This covers related models loaded with `select_related()` or `prefetch_related()` and the through models of many to many relations, whose foreign keys were erased by `update()` after `select_related()`. Such columns are written once you assign them, and `load()` reads them all. Copied and pickled models keep this, and so do the related models nested in a pickled model. Nested models reloaded by `load_all(exclude="relation__field")` are rebuilt from a dump and lose it (a later fix). ([#2140](https://github.com/ormar-orm/ormar/pull/2140), [#2153](https://github.com/ormar-orm/ormar/pull/2153))
* Pickling a model keeps the foreign keys that `model_dump()` leaves out to break cycles, e.g. `review.author` after `Author.objects.select_related("books__reviews")` or `leaf.parent.parent` after `Category.objects.select_related("parent__parent")`. They were `None` after unpickling, so `update()` wrote `NULL` into them. Such a related model loads back as a key-only model, call `load()` to read its other columns. Lists and reverse one-to-one models that `model_dump()` leaves out, e.g. the second level of `select_related("children__children")`, are still not pickled. A `to_field` foreign key to a model loaded without that field has no key to keep: it is `None` after unpickling and `update()` skips its column. ([#2165](https://github.com/ormar-orm/ormar/pull/2165))
* Pickling a model loaded with `flatten_fields()` keeps the columns of the flattened related models, and the unpickled model is dumped flattened too. After `Book.objects.flatten_fields("author")` only the key of the author was pickled: `book.author.name` was `None` after unpickling, and `model_dump()` gave `"author": {"id": 1}` instead of `"author": 1`. ([#2166](https://github.com/ormar-orm/ormar/pull/2166))
* `pickle.dumps()` no longer changes the pickled model. It put the dumped related models into the `__dict__` of the model, so after a change of `book.author.name` pydantic still serialized the old name, e.g. in a FastAPI response, and `dict(book)["author"]` was a dict instead of an `Author`. ([#2166](https://github.com/ormar-orm/ormar/pull/2166))
* `remove()` of a child whose parent was freed, e.g. `author.books.remove(book)` with a `book` loaded from another `author` that is gone, no longer raises `ReferenceError`. ([#2165](https://github.com/ormar-orm/ormar/pull/2165))
* A related model nested in a pickled model keeps whether its row exists and the key the row is stored under, as the pickled model does: `upsert()` no longer looks the row up first, and `update()` after its key was changed moves the row instead of changing none. ([#2153](https://github.com/ormar-orm/ormar/pull/2153))
* A model whose primary key changes is found under its new key in the many to many lists of its related models, also of a model removed from its list by hand and not saved yet. Before, `tag.posts` kept the old key of the post, so `post in tag.posts` was `False` and `tag.posts.index(post)` raised. ([#2141](https://github.com/ormar-orm/ormar/pull/2141))
* A related model given as a dict holding only its key no longer overwrites its other columns on `save_related()`: a dict whose key includes a foreign key (`{"profile": {"member": {...}}}`, `{"profile": (1, "a")}`) and a many to many dict with through fields (`{"id": 1, "postcategory": {"sort_order": 2}}`) build a key-only model. Before they built a full model with default values that `save_related()` wrote over the row (and inserted a row filled with defaults when none existed). A key-only child whose row does not exist is not inserted any more, so its link raises `IntegrityError`. A through model dumped with the generated key of another link, e.g. from a dump of a loaded model, no longer makes `save_related()` fail with `IntegrityError`: the new link gets its own key; a key the through model does not generate is kept. ([#2141](https://github.com/ormar-orm/ormar/pull/2141), [#2158](https://github.com/ormar-orm/ormar/pull/2158))
* A composite key value in `filter()`, `exclude()` and `__in` on a foreign key stored in several columns is checked as in `get()`: a tuple with too many parts no longer matches rows by its first parts, and a wrong shape raises `QueryDefinitionError` instead of a database error. A key can also be given with one item per key field, each foreign key of several columns given as its own key, a dict or a model, e.g. `membership=(1, (1, "alice"), "core")`; such a tuple raised `QueryDefinitionError` in `get()` and at init. A column several key fields share must get one value in `get()` and `filter()`, and at init with the per-field tuple: `(1, (2, "alice"), "core")` and the dict `{"tenant_id": 1, "member": (2, "alice"), "team": "core"}` raise `QueryDefinitionError` instead of using the first field's value (values are compared after conversion to the field's type, so `"1"` and `1`, or a UUID and its string, agree). A foreign key with `to_field=` several columns given a tuple of the wrong length at init, e.g. `Stock(product=(1,))`, raises `QueryDefinitionError` instead of building a related model with the missing parts `None`. ([#2142](https://github.com/ormar-orm/ormar/pull/2142))
* A related dict holding only a composite key, e.g. `Shift(membership={"tenant_id": 1, "member": (2, "alice"), "team": 2})`, is checked like the key tuple at init, on assignment, in `update_from_dict()`, `model_validate()` and in relation lists: a column several key fields share given two values raises `QueryDefinitionError` naming the column and its values, instead of building a related model whose key parts disagree, which `save()` of the child then wrote with the first field's value. A foreign key part with too few values, e.g. `"member": (1,)`, raises `QueryDefinitionError` instead of `IndexError`. A value of the wrong type is still reported by pydantic `ValidationError`. In `filter()` and `get()` a single value given for a foreign key part stored in several columns, e.g. `{"tenant_id": 1, "member": "1a", "team": 2}`, raises `QueryDefinitionError`; before, a string was split into its characters (`"1a"` matched tenant `1` and login `"a"`) or raised `IndexError`, and a number raised `TypeError`. ([#2152](https://github.com/ormar-orm/ormar/pull/2152))
* The values of a composite key given for a relation are converted to the types of the key fields: after `line.order = {"tenant_id": "1", "number": "7"}`, `Line(order=("1", "7"))`, `update_from_dict()`, `model_construct()`, in relation lists and in `add()` and `remove()`, `line.order.pk` is `(1, 7)`. Only a dict given at init was converted. The key stayed `("1", "7")`, so the related model did not equal the one loaded from the database, saving it failed on PostgreSQL, and `Shift(membership=("1", "alice", "2"))` with a foreign key in the key raised `RelationshipInstanceError`. A dict holding only a key of one column, e.g. `track.album = {"id": "1"}` or `album.tracks.remove({"id": "1"})`, is converted as at init too. Keys read from the database are taken as they are. ([#2168](https://github.com/ormar-orm/ormar/pull/2168))
* A key or a key dict refused in a list, e.g. `album.tracks = [track, {"id": "x"}]`, leaves the relation as it was, at init, on assignment and in `update_from_dict()`. The children listed before it were linked already, so a later `track.update()` wrote the new album. Only when a full dict that names the parent, or needs it (a required foreign key), is itself refused do the children listed before it stay linked. ([#2168](https://github.com/ormar-orm/ormar/pull/2168))
* Lists of related models no longer show children that were freed: `track.album = album; del track` left a dead entry in `album.tracks` (and in many to many lists), so reading the list raised `ReferenceError`, `len()` counted it, `save_related()` failed and `TypeAdapter` / a FastAPI `response_model` dumped junk. A child taken from another list and put into a list by hand, e.g. `other.tracks.append(album.tracks[0])`, or passed to a relation, e.g. `Album(tracks=[album.tracks[0]])`, leaves that list too once it is freed, and one freed before it was put there leaves on the next read instead of breaking the list (`append()` raised `ReferenceError`). ([#2088](https://github.com/ormar-orm/ormar/pull/2088))
* Changing the primary key of a model whose one to one child set with `passport.holder = person` was freed no longer raises `ReferenceError`. ([#2088](https://github.com/ormar-orm/ormar/pull/2088))
* A parent and a child no longer hold each other, which only the cyclic garbage collector freed, when the foreign key is set to the parent that already lists the child (`Album(tracks=[track])` or `select_related("tracks")`, then `track.album = album`), or when a linked child is put into the parent's list by hand (`track.album = album; album.tracks.append(track)`): the list holds the child and `track.album` refers back weakly. Such a child, or one the list already holds, is listed once instead of twice; once the album is dropped, `track.album` reads a pk-only `Album`. `await album.tracks.add(Track(...))` keeps the new track listed. ([#2090](https://github.com/ormar-orm/ormar/pull/2090))
* Pickling a child given to its parent by its key, e.g. `Album(id=1, tracks=[{"id": 2}]).tracks[0]`, building a model from its dump and saving it with `bulk_create()` keep the album; it was `None`. ([#2092](https://github.com/ormar-orm/ormar/pull/2092))
* A foreign key to the model itself in its primary key, e.g. `parent = ForeignKey(ForwardRef("Node"), primary_key=True)`, alone or in a composite key, and primary keys of two models referencing each other raise `ModelDefinitionError` naming the fields, also when both are declared with a `ForwardRef`; they raised `RecursionError` or `AttributeError`. A foreign key to a model whose primary key is a foreign key not resolved yet raises `ModelDefinitionError` asking to resolve it first, instead of `AttributeError`. ([#2155](https://github.com/ormar-orm/ormar/pull/2155))
* A foreign key to the model itself with `to_field=` a unique field or a `UniqueColumns` set, e.g. `parent = ForeignKey(ForwardRef("Node"), to_field="code")`, no longer raises `AttributeError` in `update_forward_refs()`. It can be part of the primary key too; such a model loaded with `select_related()` of that foreign key dumps a parent that can't rebuild the model (see [foreign keys in the primary key](relations/foreign-key.md#foreign-keys-in-the-primary-key)). ([#2155](https://github.com/ormar-orm/ormar/pull/2155))
* `TypeAdapter` and a FastAPI `response_model` give `null` for the `-1` placeholder of a required relation of a pk-only model, instead of dumping the placeholder with its relations. ([#2092](https://github.com/ormar-orm/ormar/pull/2092))
* `await author.books.clear()` unlinks the books already loaded, as `remove()` does: a kept book reads `book.author` as `None`, and a many to many `tag.posts` no longer lists the post. ([#2093](https://github.com/ormar-orm/ormar/pull/2093))
* `post.tags.append(tag)` followed by `await post.tags.remove(tag)` no longer raises `ValueError` when `tag.posts` was never read. ([#2093](https://github.com/ormar-orm/ormar/pull/2093))
* `await shelf.books.remove(book)` on a required foreign key, and `await shelf.books.clear()` of a shelf with books, raise `ModelPersistenceError` before anything changes. Before, `remove()` took the book out of the list and set `book.shelf` to `None`, then failed with a misleading message, and `clear()` failed in the database. ([#2108](https://github.com/ormar-orm/ormar/pull/2108))
* `await album.tracks.remove(track)` of a key-only track, e.g. one given as `Album(id=1, tracks=[{"id": 2}])`, writes only its foreign key; it overwrote its other columns with empty values. ([#2108](https://github.com/ormar-orm/ormar/pull/2108))
* `save_related(save_all=True)` of a many to many item whose through model fields are set, e.g. `post.tags[0].posttag = {"sort": 5}`, saves them; it failed with `UPDATE ... SET id=NULL`. ([#2108](https://github.com/ormar-orm/ormar/pull/2108))
* `await album.tracks.remove(track)` of a track removed from the list by hand unlinks it, as `save_related()` would; it raised `NoMatch`. ([#2108](https://github.com/ormar-orm/ormar/pull/2108))
* `album.tracks = [track]` (also `album.tracks = track`, and `person.passport = passport` for a one to one relation) marks a track whose album changes as not saved, as `track.album = album` does, so `album.save_related()` writes the new album; a saved track kept its old album in the database. Moving a passport to a person who holds another one now fails on the unique foreign key when it is saved, instead of leaving memory and the database out of step: unlink the old passport first (`old.holder = None; await old.update()`). ([#2109](https://github.com/ormar-orm/ormar/pull/2109))
* Models loaded with `prefetch_related()`, and the models they are loaded into, are marked as saved, so `save_related()` right after the load writes nothing; they were marked as not saved, and every one of them was written again. ([#2109](https://github.com/ormar-orm/ormar/pull/2109))
* A `UUID` field takes the UUID as a string in any form (dashed, hex, uppercase, `{...}`, `urn:uuid:`) in `filter()`, `exclude()`, `__in`, `get()` and `update()`: the default hex format raised `AttributeError`, the string format found no rows and `update()` stored the string as given. `contains()` and `startswith()` (and their `i` variants) match the stored form, so `ref__contains="5678-9abc"` finds the row in both formats; on the hex format they raised. ([#2100](https://github.com/ormar-orm/ormar/pull/2100)) Thanks to @Arav-Bhandari.
* `model_construct()` takes a related model given as a dict holding only its key, e.g. `Track.model_construct(album={"id": 1})`, `Album.model_construct(tracks=[{"id": 2}])` or `Post.model_construct(tags=[{"id": 3}])`, and builds the key-only related model as `__init__` does; it raised `AttributeError`. ([#2116](https://github.com/ormar-orm/ormar/pull/2116))
* `bulk_update()` of a model holding only some of its fields, like a key-only related model (`track.album` loaded without `select_related()`), writes only the columns that model holds, plus its `on_update` fields, as its `update()` does, and skips a model holding none of them. It raised `InvalidRequestError` ("A value is required for bind parameter") for a list of such models, and `KeyError` for a list mixing them with full models. `bulk_update(objects, columns=["id"])` with only the key columns writes nothing instead of failing with a SQL syntax error, and the `columns` list passed is no longer changed. ([#2117](https://github.com/ormar-orm/ormar/pull/2117))
* `str(model)` and `dict(model)` (and rich / devtools output) show a relation as reading it gives it: a parent that was freed shows as its key-only model and a list leaves out the children that were freed. They showed the dead weak reference (`<weakproxy at … to NoneType>`), which raised `ReferenceError` when used. ([#2118](https://github.com/ormar-orm/ormar/pull/2118))
* A related model holding only its key, e.g. `track.album` of a track loaded without `select_related()`, `Track(album=1)`, `Album(tracks=[{"id": 2}])` or `Post(tags=[1])`, is serialized by `TypeAdapter` and a FastAPI `response_model` as `model_dump()` shows it: `{"id": 1}`. It was serialized with its back references (`{"id": 1, "tracks": [...]}`), and a many to many list of such models raised `RelationshipInstanceError` (a 500 response) when its owner was not saved. ([#2119](https://github.com/ormar-orm/ormar/pull/2119))
* A model instance given as a primary key filter value stands for its key: `Membership.objects.get(pk=membership)`, `filter(pk__in=[m1, m2])`, `exclude(pk=...)`, `delete(pk=...)`, `User.objects.filter(memberships__pk=membership)` and `Membership.pk == membership` on a composite key raised `QueryDefinitionError`. `pk__in=[album]` on a single column key raised a database driver error, and on a model whose primary key is a foreign key, `Profile.objects.get(pk=profile)` found no row. ([#2157](https://github.com/ormar-orm/ormar/pull/2157))
* `add()` and `remove()` of a relation list take the related model's key or a dict, as `Post(categories=[{"id": 1}])` does: `await post.categories.add({"id": 1})`, `await album.tracks.add(5)` and `await plan.tenants.remove((1, "a"))` raised `AttributeError` or `TypeError`. A key or a dict holding only the key gives the child the list lists under that key, or else a key-only model, and only its foreign key is written; a dict with more fields gives `add()` the full model, while `remove()` reads only the key of a dict. Through model values inside a dict are ignored, `add(item, **kwargs)` takes them. The relation signals get that model. A key whose row does not exist is handled as the key-only model is: a many to many link fails on the foreign key, and a reverse foreign key child is inserted. A dict with a composite key that gives its columns conflicting values or too few values raises `QueryDefinitionError`, as `Shift(membership={...})` does. ([#2156](https://github.com/ormar-orm/ormar/pull/2156))
* A model of another class given to `add()` or `remove()`, e.g. `await post.categories.add(album)`, raises `RelationshipInstanceError` before anything is written and before the relation signals are sent. A many to many `add()` wrote a through row linking the category whose key the album had, and a reverse foreign key `add()` sent `pre_relation_add`, before they raised. ([#2156](https://github.com/ormar-orm/ormar/pull/2156))

* **`iterate()` on MySQL raises instead of silently stopping when another query cuts it** ([#2091](https://github.com/ormar-orm/ormar/pull/2091))

    Inside a transaction any query in the loop body, a nested `iterate()` or a savepoint ran on the connection `iterate()` was still reading, and MySQL dropped the unread rows, so the loop ended early with only a driver warning. The iterator now raises `IterateInterruptedError` at its next row; the query that cut it has already run. Results of up to 100 rows now read every row, and loops left with `break` work as before. A result of exactly 200, 300, … rows can still raise although no row was lost. See [iterate](queries/read.md#iterate).

* **A loop over `iterate()` left early no longer breaks later queries of the task** ([#2091](https://github.com/ormar-orm/ormar/pull/2091))

    `iterate()` opened its transaction as the task's transaction. After a `break`, an exception in the loop body or an iterator dropped unclosed, later queries of the task ran on its closed connection and failed with `ResourceClosedError` (SQLite through SQLAlchemy: `OperationalError`), and a later `database.transaction()` became a savepoint on it. The writes of the loop body before the `break` were rolled back. Outside a transaction `iterate()` now reads on a connection only it uses. On MySQL queries in the loop body outside a transaction no longer cut the stream, so the loop reads every row. See [iterate](queries/read.md#iterate).

    Behaviour change: outside a transaction the queries of the loop body run on other connections and commit at once; before, they ran in the transaction of `iterate()` and were committed together when the loop read every row. Wrap the loop in `database.transaction()` to keep them together. Outside a transaction `iterate()` reads from a pool of its own (new `iterate_pool_size` option, default 5, with as many overflow connections), so the queries of the loop body never wait for connections the loops hold; a nested `iterate()` in a loop body raises `TimeoutError` after `pool_timeout` when loops hold that whole pool. A process can now open up to `pool_size + max_overflow + 2 * iterate_pool_size` connections (30 with the defaults, before 20); keep that times the number of workers below the database's `max_connections`, or pass `iterate_pool_size=0` to read on the main pool. The pool has its own engine, `database.iterate_engine`: event listeners and instrumentation of `database.engine` (connect hooks such as `SET search_path`, logging, OpenTelemetry) have to be attached to it too, or `iterate()` runs without them. On SQLite `iterate()` outside a transaction reads all rows of the query before the first model, so writes in the loop body are not blocked by the open read.

* **A foreign key declared with a `ForwardRef` takes a dict with only the key** ([#2061](https://github.com/ormar-orm/ormar/issues/2061), [#2089](https://github.com/ormar-orm/ormar/pull/2089))

    `Node(parent={"id": 1})`, `model_validate()`, `model_validate_json()`, a FastAPI request and `Node(**node.model_dump())` raised `ValidationError` (`Field required`) when the related model had required fields. They build a key-only related model now, as for a concrete foreign key. This removes the limitation the 0.31.0 notes left open for a required foreign key to the model itself.

* **A foreign key given as a bare key does not run the related model's validators** ([#2089](https://github.com/ormar-orm/ormar/pull/2089))

    `Item(box=9)`, `model_validate_json('{"box": 9}')`, dump and init, and unpickling ran the validators of `Box` on the key-only `Box`, so a `model_validator` that needs other fields of `Box` raised `ValidationError`. The key is validated as the key and the key-only `Box` is built after validation (see the breaking changes for what validators of `Item` see). A full `Box` passed by you is still validated.

* **Keys in relation lists and through models do not run the related model's validators** ([#2089](https://github.com/ormar-orm/ormar/pull/2089))

    `Post(tags=[1, 2])` (many to many), `Box(items=[1, 2])` (reverse foreign key), `PostTag(tag=1)` (through model), with `model_validate()`, `model_validate_json()`, dump and init, unpickling, `copy.deepcopy()` and FastAPI requests, ran the validators of the related model on the key-only models, so a validator that needs other fields raised `ValidationError`. A through model also refused a dict with only the key (`PostTag(tag={"id": 1})`). The keys are validated as keys now and the key-only models are built after validation. For the same reason `post.tags.add(tag)` and `post.tags.create(...)` on a many to many no longer raise `ValidationError` when the related model has a validator that needs fields other than the key.

### 📦 Dependencies

* **The JSON backend is now [meteorjson](https://github.com/trailofbits/meteorjson) instead of [orjson](https://github.com/ijl/orjson)** ([#2169](https://github.com/ormar-orm/ormar/pull/2169))

    JSON columns are serialized and deserialized with meteorjson, a temporary fork of orjson by Trail of Bits, maintained until 31 May 2027, with the same API and fixes for these vulnerabilities. orjson's maintainer has not released a fix for `CVE-2026-120506` (a critical out-of-bounds write when serializing nested arrays, orjson 3.10.6–3.13.0 and some 3.8.x wheels), `CVE-2026-111186` (an out-of-bounds write in the serializer, 3.12.0–3.13.0), `CVE-2026-111182` (`loads()` can assign a value to the wrong key after a hash collision, 2.0.10–3.13.0) or `CVE-2026-111189` (`loads()` of a released memoryview, 3.5.0–3.13.0); every orjson release ormar allowed is affected by at least one of these. ormar will switch back to orjson once it ships a fixed release. ormar no longer installs orjson, so add it to your own dependencies if your code imports it.

    A `datetime.time` nested in a JSON value keeps the leading zero of its microseconds: orjson wrote `12:00:00.012345` as `12:00:00.12345`, so such values stored before may be wrong.

## 0.31.0

Highlights:

* **SQL expressions everywhere**: `ormar.Func` calls any SQL function, `F()`, functions and other expressions can be the filtered side of a comparison, and like lookups take expression values. [#2018](https://github.com/ormar-orm/ormar/pull/2018), [#2019](https://github.com/ormar-orm/ormar/pull/2019), [#2020](https://github.com/ormar-orm/ormar/pull/2020)
* **Conditional expressions** with `ormar.Case` and `ormar.When` in `update()`, filters and upsert `update_values`. [#2021](https://github.com/ormar-orm/ormar/pull/2021), [#2022](https://github.com/ormar-orm/ormar/pull/2022)
* **Aggregates of related rows**: `ormar.Count`, `Sum`, `Avg`, `Min` and `Max` as correlated subqueries, and `QuerySet.annotate()` to select any expression per row. [#2024](https://github.com/ormar-orm/ormar/pull/2024), [#2026](https://github.com/ormar-orm/ormar/pull/2026)
* **Filtering on JSON paths**: `F("info")["address"]["street"].as_string()`. [#2023](https://github.com/ormar-orm/ormar/pull/2023)
* **`bulk_create()` takes dictionaries** and `tablename_factory` builds default table names (`ormar.snake_case_tablename`). [#2017](https://github.com/ormar-orm/ormar/pull/2017), [#2016](https://github.com/ormar-orm/ormar/pull/2016)
* **Literal defaults in the database**: simple literal defaults become the column `DEFAULT`; `not_null_defaults=True` opts in to the `NOT NULL` columns 0.32 makes the default. [#2025](https://github.com/ormar-orm/ormar/pull/2025), [#2027](https://github.com/ormar-orm/ormar/pull/2027)
* **Relation fixes**: moving a child to another parent, editing relation lists by hand, copying, pickling and dumping models with relations, required self-referencing foreign keys, `bulk_create()` of models given their children, and a child keeps its parent's key after the parent is dropped. [#2057](https://github.com/ormar-orm/ormar/pull/2057), [#2076](https://github.com/ormar-orm/ormar/pull/2076), [#2065](https://github.com/ormar-orm/ormar/pull/2065), [#2058](https://github.com/ormar-orm/ormar/pull/2058), [#2084](https://github.com/ormar-orm/ormar/pull/2084), [#2067](https://github.com/ormar-orm/ormar/pull/2067), [#2066](https://github.com/ormar-orm/ormar/pull/2066), [#2080](https://github.com/ormar-orm/ormar/pull/2080), [#2077](https://github.com/ormar-orm/ormar/pull/2077)
* **Performance**: dropped models are freed without the cyclic gc, faster row building and saving, fewer round trips for MySQL transactions and asyncmy queries. [#2070](https://github.com/ormar-orm/ormar/pull/2070), [#2047](https://github.com/ormar-orm/ormar/pull/2047), [#2053](https://github.com/ormar-orm/ormar/pull/2053), [#2052](https://github.com/ormar-orm/ormar/pull/2052), [#2048](https://github.com/ormar-orm/ormar/pull/2048), [#2050](https://github.com/ormar-orm/ormar/pull/2050)
* The deprecated `map` relation traversal is removed. [#2059](https://github.com/ormar-orm/ormar/pull/2059)

### ✨ Breaking changes

* **Simple literal defaults are set as the column default in the database** ([#2025](https://github.com/ormar-orm/ormar/pull/2025))

    A `default` of `bool`, `int`, `float`, `Decimal`, or `str` on a `String` field now also gives the column a `DEFAULT` in the database. Before, `ormar.Boolean(default=False)` made a nullable column without a default, so adding it to an existing table left `NULL` in the old rows (and in rows inserted outside ormar). Callables, `Text`, `JSON`, `LargeBinary`, `Enum`, `UUID`, date and time fields, encrypted fields, primary keys and relations are not changed, an explicit `server_default` wins, and nullability stays the same. Runtime behaviour does not change: the field's `server_default` stays `None` and ormar still fills the default in python.

    Only the DDL changes: `create_all()` emits the `DEFAULT`, and new Alembic migrations add it to new columns. Alembic shows a diff for existing columns only with `compare_server_default=True`, see [column defaults](models/migrations.md#column-defaults-compare_server_default).

    A literal default that does not fit the column (a string longer than `max_length`, an `Integer` / `SmallInteger` out of range) now fails at `CREATE TABLE` on MySQL and at `ADD COLUMN` on PostgreSQL instead of only when a row is saved. An out of range `Decimal` default still fails only on insert.

    ```python
    is_active: bool = ormar.Boolean(default=False)  # is_active BOOLEAN DEFAULT false
    ```

* **`sum()` and `avg()` count each row once when the query joins a reverse or many to many relation** ([#2030](https://github.com/ormar-orm/ormar/pull/2030))

    A reverse foreign key or many to many join (from `select_related()`, a filter or a related column) returns one row per related model, and `sum()` / `avg()` counted the repeated rows: `Writer.objects.select_related("articles").sum("rating")` added the rating of a writer with 2 articles twice. Each column repeated by such a join is now aggregated over its distinct rows: own fields count once per queried row, related fields once per row of the relation path (for a many to many relation, once per link, e.g. `Article.objects.sum("topics__priority")`), and fields reached through foreign keys only once per queried row (`Article.objects.sum("writer__rating")`). With `limit()` / `offset()` each limited row counts once. Results of such queries were inflated before and change now. `max()` and `min()` are not affected.

* **The `map` relation traversal is removed** ([#2059](https://github.com/ormar-orm/ormar/pull/2059))

    As announced in 0.30.0, the deprecated `map` relation traversal is removed. The relation tree cached on each model class is gone too. So are the `ORMAR_RELATION_TRAVERSAL` environment variable and `ormar.models.traversal.set_relation_traversal()`. `model_dump()`, `save_related()` and `select_all(follow=True)` / `load_all(follow=True)` always use the path based traversal, the default since 0.30.0. `get_pydantic()` always builds the named, recursive models of 0.30.0 and does not walk relation paths.

    If you still used `map`, see the [0.30.0 notes](#0300) for the full list of changes:

    * `model_dump()` and `save_related()` follow a relation unless its target model is already on the path above (a direct self relation is followed once). Where 4 or more models relate to each other the nested output can differ from `map`: the dense benchmark graph has 3840 paths instead of 9240.
    * `get_pydantic()` returns named, recursive models. Pass `max_depth=1` or `omit_back_relations=True` for a shape closer to the old one.
    * `select_all(follow=True)` / `load_all(follow=True)` follow forward foreign keys only, 5 levels deep. Pass `follow_reverse=N` to also follow reverse and many to many relations in the first `N` levels.
    * Setting `ORMAR_RELATION_TRAVERSAL` to anything other than `instance`, even to an empty value, raises `ModelDefinitionError` when ormar is imported. Unset it.

### ⚠️ Deprecations

* **Fields with a literal default become NOT NULL in 0.32** ([#2027](https://github.com/ormar-orm/ormar/pull/2027))

    A field with a simple literal `default` (`bool`, `int`, `float`, `Decimal`, or `str` on a `String` field) is nullable today, and each model with such fields now emits a `DeprecationWarning` listing them. In 0.32 they become `NOT NULL` with a non-`Optional` pydantic type. Opt in now with `OrmarConfig(not_null_defaults=True)` (`copy()` passes it on), keep the old behaviour with `nullable=True` on the field, or with `not_null_defaults=False` for the whole config. Existing columns need a backfill before the migration, see [NOT NULL literal defaults](models/migrations.md#not-null-literal-defaults-not_null_defaults). Projects running pytest with `filterwarnings = error` fail at collection until they set `not_null_defaults` (either value).

    ```python
    base_ormar_config = ormar.OrmarConfig(..., not_null_defaults=True)
    is_active: bool = ormar.Boolean(default=False)  # is_active BOOLEAN DEFAULT false NOT NULL
    ```

### 🆕 Features

* **`tablename_factory` in `OrmarConfig` and snake case table names** ([#1123](https://github.com/ormar-orm/ormar/issues/1123), [#2016](https://github.com/ormar-orm/ormar/pull/2016))

    A function that builds the default table name from the class name. Set it once on the base config, `copy()` passes it on; an explicit `tablename` still wins. `ormar.snake_case_tablename` gives `user_profiles` for `UserProfile` and `http_requests` for `HTTPRequest`. Default through tables use the factory of the model that declares the relation (`user_profiles_tags`). Without a factory the names do not change. See [table names](models/index.md#table-names).

    ```python
    base_ormar_config = ormar.OrmarConfig(..., tablename_factory=ormar.snake_case_tablename)
    ```

* **`bulk_create()` takes dictionaries** ([#2007](https://github.com/ormar-orm/ormar/issues/2007), [#2017](https://github.com/ormar-orm/ormar/pull/2017))

    Rows given as dictionaries of field values skip building the models: only the column values are validated and converted (defaults, foreign keys as a related model or its primary key, field validators, required fields), which roughly halves the time of a 120 row upsert in local timings. Pydantic-only fields (e.g. `@computed_field`) in a row are rejected, so filter `model_dump()` output before passing it. Models and dictionaries cannot be mixed in one call. See [bulk_create](queries/create.md#rows-as-dictionaries).

    ```python
    await Tag.objects.bulk_create(
        [{"name": "python", "score": 5}, {"name": "rust", "score": 1}],
        on_conflict="update",
        conflict_target=["name"],
        update_values={"score": F("score") + Inserted("score")},
    )
    ```

* **`ormar.Func` and filtering on SQL expressions** ([#2018](https://github.com/ormar-orm/ormar/pull/2018), [#2019](https://github.com/ormar-orm/ormar/pull/2019), [#2020](https://github.com/ormar-orm/ormar/pull/2020))

    `Func(name, *arguments)` calls any SQL function wherever `Greatest` / `Least` / `Coalesce` do: in filter values, `update()` and upsert `update_values`. Arguments are fields, expressions or literals; a dotted name calls a function in a schema, `type_=` sets the returned type. See [functions](queries/update.md#functions).

    `F()`, arithmetic and functions can also be the filtered side: compare them with `==`, `!=`, `<`, `<=`, `>`, `>=` or `in_()`, `iexact()`, `(i)contains()`, `(i)startswith()`, `(i)endswith()` and `isnull()`. Each comparison is a filter group for `filter()`, `exclude()`, `get()`, `ormar.and_()` / `or_()` and `~`; related fields are joined automatically. The like lookups take expression values too, in both forms (`name__icontains=Func(...)`), escaped and wrapped in `%` in SQL so they match literally, which makes an accent-insensitive search a one-liner on PostgreSQL. See [filtering on expressions](queries/filter-and-sort.md#filtering-on-expressions).

    ```python
    await Member.objects.update(each=True, email=Func("lower", F("email")))
    await Player.objects.filter(Func("lower", F("team__name")).icontains("red")).all()
    await Town.objects.filter(
        Func("unaccent", F("name")).icontains(Func("unaccent", "krakow"))
    ).all()
    ```

    Comparisons of `F()` and expressions now return filters: `F("a") == x` used to be `False`, `F("a") < x` raised `TypeError`.

* **Conditional expressions: `ormar.Case` and `ormar.When`** ([#2021](https://github.com/ormar-orm/ormar/pull/2021), [#2022](https://github.com/ormar-orm/ormar/pull/2022))

    `Case(*whens, default=None)` takes the value of the first `When` whose condition holds. Conditions take the arguments of `filter()` (keyword filters, `and_()` / `or_()`, `Model.field == value`, comparisons of expressions); values are literals or expressions. Works in `update()`, in filter values and as the filtered side (conditions on own fields and on fields reached through foreign keys, rows without the related row take the next branch or the default), and in upsert `update_values` (conditions on own fields and `Inserted()` values). See [conditional expressions](queries/update.md#conditional-expressions) and [expressions on conflict](queries/create.md#expressions-on-conflict).

    ```python
    await Item.objects.filter(id__in=order).update(
        rank=Case(*(When(id=pk, then=rank) for rank, pk in enumerate(order, 1)))
    )
    ```

* **Filtering on JSON paths** (part of [#548](https://github.com/ormar-orm/ormar/issues/548), [#2023](https://github.com/ormar-orm/ormar/pull/2023))

    `F("info")["address"]["street"]` and `Publisher.info["tags"][0]` read a value inside an `ormar.JSON` field with each database's JSON operators, cast with `as_string()`, `as_integer()`, `as_float()` or `as_boolean()` (required). A JSON path is an expression: compare it like `F()` expressions, use it as a filter value, in `update()` values and in upsert `update_values`; paths through foreign keys are joined. A missing key reads as `NULL`. See [filtering on JSON fields](queries/filter-and-sort.md#filtering-on-json-fields).

    ```python
    await Publisher.objects.filter(F("info")["city"].as_string() == "Warsaw").all()
    await Author.objects.filter(F("publisher__info")["staff"].as_integer() > 10).all()
    ```

* **Aggregates of related rows: `ormar.Count`, `Sum`, `Avg`, `Min` and `Max`** ([#2024](https://github.com/ormar-orm/ormar/pull/2024))

    Compute one value per row of the queried model over its related rows, reached through a reverse foreign key or a many to many relation and optionally further through foreign keys. Chainable `.filter()` and `.exclude()`, taking the same arguments as on a queryset, restrict the aggregated rows of any of them, `Count` takes `distinct=True`. They are correlated subqueries usable wherever expressions are: compared in `filter()` / `exclude()`, as filter values, in `update()` and inside `Case` and functions. See [aggregates of related rows](queries/aggregations.md#aggregates-of-related-rows).

    ```python
    await Member.objects.filter(Count("bookings").filter(status="active") > 3).all()
    await Member.objects.update(each=True, booked=Count("bookings"))
    await Member.objects.update(
        each=True,
        spent=Sum("bookings__training__price").filter(paid=True).exclude(training__name="yoga"),
    )
    ```

* **Annotations: `QuerySet.annotate()` and `ormar.annotations_of()`** ([#2026](https://github.com/ormar-orm/ormar/pull/2026))

    `QuerySet.annotate(**expressions)` selects any expression (aggregates, `Func`, `Case`, arithmetic of fields) for each row under a name: read it with `ormar.annotations_of(model)`, return it from `values()` / `values_list()` and order by it with `order_by()`, also with `select_related()` and `limit()`. Annotations are not dumped or saved. See [annotations](queries/aggregations.md#annotations).

    ```python
    members = await Member.objects.annotate(
        active=Count("bookings").filter(status="active")
    ).order_by("-active").limit(20).all()
    ormar.annotations_of(members[0])["active"]
    ```

    `order_by()` now checks a name without relations when it is called: one that is neither a field, a column nor an annotation raises `QueryDefinitionError` at `order_by()` instead of failing when the query runs.

### 🐛 Fixes

* **Setting a foreign key to `None` or to another parent updates the previous parent** ([#1919](https://github.com/ormar-orm/ormar/issues/1919), [#2057](https://github.com/ormar-orm/ormar/pull/2057))

    `track.album = None`, `track.album = other_album`, `other_album.tracks = [track]` or `Album(tracks=[track])` left the track in the already loaded `album.tracks`. It is removed from there now; one to one relations go through the same path. Only the instance the album lists is removed, so reassigning a copy of the track, or another instance of its row, leaves `album.tracks` unchanged. Reading `album.tracks` and serializing the album (FastAPI `response_model` included) leave the track out. The list object taken before the move, e.g. `tracks = album.tracks` or the list in `dict(album)`, may still show the track until `album.tracks` is read again, and is a detached copy from then on, so later edits to it do not reach `album.tracks` (serializing or pickling the album counts as such a read); moving a track out and back before that changes nothing. A required foreign key set to `None` is cleared too, so `update()` or `save()` raises `ModelPersistenceError` instead of saving the previous parent again. Thanks to @moneebullah25 for the fix ([#1920](https://github.com/ormar-orm/ormar/pull/1920)).

* **A required foreign key to the model itself no longer recurses without end** ([#2061](https://github.com/ormar-orm/ormar/issues/2061), [#2066](https://github.com/ormar-orm/ormar/pull/2066))

    `Node(parent=1)` with a `nullable=False` foreign key to `Node`, and loading such rows from the database, raised `RecursionError`, as the key-only parent got a placeholder parent of its own, which got another one. The same happened for a cycle of required relations (`Chicken.egg` and `Egg.chicken`). The key-only parent now leaves its required relation back to a model already in the chain as `None`.

    ```python
    node = Node(name="leaf", parent=1)
    node.parent.pk  # 1
    node.parent.parent  # None
    ```

    A key-only dict (`Node(parent={"id": 1})`) still fails validation with `Field required`. Thanks to @itzzdev09.

* **`model_dump()` lists relations in the order they are declared** ([#2063](https://github.com/ormar-orm/ormar/issues/2063), [#2067](https://github.com/ormar-orm/ormar/pull/2067))

    The relations of a dump came in an order that changed between Python processes (it followed string hashing), so `model_dump()` and `model_dump_json()` of the same model could give a different key order on every run. Relations now come in the order of the model's fields, after the plain fields as before. Reverse relations follow in the order their models were defined. Only the key order changes, the content is the same.

    ```python
    book.model_dump_json()
    # {"id":1,"title":"Dune","author":{...},"publisher":{...},"editor":{...}}
    ```

    Thanks to @itzzdev09.

* **Editing a reverse or many to many relation list by hand keeps later relation changes right** ([#2076](https://github.com/ormar-orm/ormar/pull/2076))

    `del album.tracks[0]`, `insert()`, `sort()`, `reverse()`, item assignment, `extend()`, `+=` and `*=` left the index of the list out of date, so setting a foreign key, `add()`, `remove()`, `all()` or `pop()` afterwards raised `IndexError` or `KeyError`, or removed the wrong child. Such edits still change only the list in memory, and the list is re-indexed after each of them. A model put into the list by hand counts as listed, so linking it later does not list it twice, and a row listed twice stays listed when its first entry moves out or changes its primary key. An edit that raises part-way, e.g. `sort()` with a comparison that fails, still re-indexes the list. `extend()` and `+=` take all the given entries before the list changes, so a failing generator leaves it as it was, and a value without a hash (e.g. a dict) raises `TypeError` before the list changes. `album.tracks += [track]` no longer raises `RelationshipInstanceError`.

* **Models with a reverse relation whose children require them can be pickled and rebuilt from a dump** ([#2049](https://github.com/ormar-orm/ormar/issues/2049), [#2058](https://github.com/ormar-orm/ormar/pull/2058))

    A child with a not nullable foreign key back to its parent (e.g. a through model whose primary key is made of its foreign keys) could not be built from a dict, as a dump leaves out that back-reference. `pickle`, `Student(**student.model_dump())` and `Student.model_validate(...)` raised `ValidationError`, and so did `Shelf(books=[{"title": "Dune"}])`. Such dict children now get the parent as their back-reference, also when the dict holds an explicit `None` for it. Such a dict is built after the parent is validated, and so is the whole value of its relation (a list mixing it with models included): the parent's validators see that relation empty. Values without such a dict (models, dicts that name the parent, dicts with only the child's primary key) are validated as before.

    ```python
    shelf = Shelf(id=1, books=[{"id": 2, "title": "Dune"}])
    shelf.books[0].shelf.id  # 1
    ```

    Thanks to @agustin18.

* **The parent's list keeps a child added after the child named the parent** ([#2058](https://github.com/ormar-orm/ormar/pull/2058))

    After `note = Note(shelf=shelf)` the parent listed the child only by a weak reference, and `shelf.notes = [note]` did not change that, so once the last other reference to the child was gone, `shelf.notes` held a dead reference that raised `ReferenceError` when used. The list holds the child itself now. A child added with the same primary key as a listed one that no longer exists replaces it instead of being dropped. Thanks to @agustin18.

* **Flattened required relations of nested models are optional in `get_pydantic()` schemas** ([#2059](https://github.com/ormar-orm/ormar/pull/2059))

    A required relation flattened in a nested model (`Author.get_pydantic(flatten_fields="books__author")`) was a required pk in the schema. The dump leaves it out, as its target model is already on the path, so validating the dump failed with `Field required`. It is now `Optional` with a `None` default, like the nested relations.

* **`get_pydantic()` no longer grows with every relation defined after it was called** ([#2062](https://github.com/ormar-orm/ormar/pull/2062))

    Registering a relation (defining a related model, `update_forward_refs()`) makes `get_pydantic()` rebuild its models, and the rebuilt models of related models nested the previous ones, which nested the ones before. Each rebuild took about 3 times the time and memory of the previous one, and nested models could miss the newly registered relation. Rebuilt models now refer only to each other.

* **`~` on a filter group returns a negated copy** ([#2045](https://github.com/ormar-orm/ormar/pull/2045))

    `~group` negated the group in place, so `group` itself excluded its rows afterwards. The original group is left unchanged now. Thanks to @agustin18.

* **`load_all(exclude=...)` works with excluded own fields that have `nullable=False`** ([#2027](https://github.com/ormar-orm/ormar/pull/2027))

    Excluding such a field of the model raised `ValidationError`, as the reload copied its `None` back with validation. Now the field keeps its current value, including a local change that was not saved yet; other excluded own fields are still set to `None`. Excluded fields of related models behave as before.

* **Several filter groups in one `filter()` keep each other's joins** ([#2019](https://github.com/ormar-orm/ormar/pull/2019))

    `filter(Team.players.score > 7, Team.name == "Red")` kept only the joins of the last group, so a relation filtered in an earlier group was cross joined instead of joined. Every group's joins are kept now.

* **`iexact` no longer treats `%` and `_` as wildcards** ([#2015](https://github.com/ormar-orm/ormar/pull/2015))

    `iexact` is compiled to `ILIKE`, but only `contains`, `startswith` and `endswith` escaped the wildcards in the value, so `filter(name__iexact="a_c")` also matched `"abc"` and `"100%"` matched `"1000"`. The value is now escaped the same way, without the surrounding `%`. Thanks to @zzoraemon043.

* **A many to many relation inherited from an abstract model works when the child has no explicit `tablename`** ([#1123](https://github.com/ormar-orm/ormar/issues/1123), [#2016](https://github.com/ormar-orm/ormar/pull/2016))

    The cloned through table name used the child's `tablename` from its config, which is empty until the default is built, and the class definition raised `TypeError`.

* **Through models are attached to models used before their many to many relation was declared** ([#2047](https://github.com/ormar-orm/ormar/pull/2047))

    A model whose relation metadata was read before a many to many relation to it was declared (or, for the owner of a relation to a `ForwardRef`, before `update_forward_refs()`) kept an outdated list of through fields. Its rows loaded through the relation (`target.owners.all()`) then came without the through model. Declaring the relation and `update_forward_refs()` now refresh the cached relation metadata of both models.

* **Transactions on an engine with `isolation_level="AUTOCOMMIT"` really open one** ([#2050](https://github.com/ormar-orm/ormar/pull/2050))

    On MySQL and PostgreSQL `database.transaction()` stayed in autocommit, so a rollback undid nothing. It now opens a real transaction.

* **Transaction completion waits for native statements** ([#2054](https://github.com/ormar-orm/ormar/issues/2054), [#2060](https://github.com/ormar-orm/ormar/pull/2060))

    Tasks sharing a transaction (`asyncio.gather()` inside `database.transaction()`) run their statements on its connection one at a time. The final `COMMIT` or `ROLLBACK` did not wait for them, so it could overlap a statement still running: asyncmy failed with `Command Out of Sync`, aiomysql with `readexactly()` errors and asyncpg with `InterfaceError`. On every driver the transaction now ends and gives its connection back only after the running statement. A statement of another task that waits for the connection after that fails instead of running outside of the transaction, where PostgreSQL and SQLite kept its writes. Thanks to @agustin18.

* **`values_list(flatten=True)` counts the returned fields** ([#2026](https://github.com/ormar-orm/ormar/pull/2026))

    Flattening without fields now works when only one field is left (e.g. after `exclude_fields()`). A many to many path like `"tags__name"` without `exclude_through=True` raises `QueryDefinitionError` that suggests it, instead of silently returning the through model ids, and `values_list("tags", flatten=True)` raises `QueryDefinitionError` instead of `IndexError`.

* **`max()`, `min()`, `sum()` and `avg()` work on fields with a custom column name** ([#2028](https://github.com/ormar-orm/ormar/pull/2028))

    They take ormar field names like the rest of the API, but did not translate them to the column name in SQL, so `Player.objects.max("score")` on `score = ormar.Integer(name="user_score")` failed with an SQL error, also through relations (`select_related("league").max("league__level")`) and many to many through fields. The field name is now translated to its column.

* **`max()`, `min()`, `sum()` and `avg()` join the relations of related columns** ([#2029](https://github.com/ormar-orm/ormar/pull/2029))

    `Author.objects.max("posts__score")` failed with an SQL error unless the relation was joined with `select_related()` or a filter. The aggregate joins the relations of its columns now, like `values()` and filters do.

    A relation whose name starts with the name of another one (`team` and `teams`) no longer hides it: with `select_related("teams")`, `max("team__score")` did not join `team` and failed with an SQL error.

* **`model_copy()`, `copy.copy()` and `copy.deepcopy()` of a model with relations work** ([#2064](https://github.com/ormar-orm/ormar/issues/2064), [#2065](https://github.com/ormar-orm/ormar/pull/2065))

    The copy lacked ormar's internal state, so reading a relation, `model_dump()`, `save()`, `update()`, `load()` and `delete()` raised `AttributeError`, and a deep copy of a model holding a related model raised `RecursionError`. A copy now works like the original and keeps its persisted state, so `update()` on a copy of a loaded model writes to the same row.

    A shallow copy holds the same related models, and making it does not change them, as the copy is not added to their relations. Relation edits through a shallow copy act on the shared related models; to edit relations independently use `model_copy(deep=True)`, which copies the related models too, each one once, and relates the copies to each other only. The values in `model_copy(update=...)` are assigned like attributes, so they are validated and a related model is set on both sides. A copy keeps the annotations added with `annotate()`. `copy.copy()` and `copy.deepcopy()` of a relation list (`author.books`) return a plain list. See [model_copy()](models/methods.md#model_copy).

* **Setting `pk` updates the hash of the model** ([#2077](https://github.com/ormar-orm/ormar/pull/2077))

    `book.pk = 9` left the model hashed by its previous key, so `Book(id=9) in author.books` was false for the book in the list. Setting `pk` updates the hash and the relation cache like setting the key field itself.

* **Changing the key of a copy no longer breaks the relation cache of the original** ([#2065](https://github.com/ormar-orm/ormar/pull/2065))

    Changing the key of one instance of a row moved the relation cache entry of another instance with the same key, which made `book in author.books` false for the book still in the list. Only the entry of the instance in the list moves now.

* **`bulk_create()` of models given reverse or many to many children** ([#2080](https://github.com/ormar-orm/ormar/pull/2080))

    `Author.objects.bulk_create([Author(name="a", books=[book])])` raised `KeyError: 'books'`, and so did a many to many relation given in the constructor. The children are now left out of the insert, as in `save()`: only the authors are inserted, and the books are saved by their own side or with `save_related()`. A reverse one to one relation set on the model no longer takes the place of the model's own primary key: `bulk_create()` kept an explicit primary key out of the insert, and `bulk_update()` of a model loaded with `select_related()` of such a relation updated no row.

* **Key-only models can be pickled** ([#2084](https://github.com/ormar-orm/ormar/pull/2084))

    `pickle.dumps()` of a model holding only its primary key raised `AttributeError: __pydantic_private__`: a parent given by its key (`Track(album=8).album`), or a child given as a key or as a dict of its key (`Album(tracks=[{"id": 2}]).tracks[0]`). Such a model is now pickled as it is dumped, and loads back as a key-only model.

### ⚡ Performance

* **Dropped query results and their related models are freed right away** ([#2068](https://github.com/ormar-orm/ormar/issues/2068), [#2070](https://github.com/ormar-orm/ormar/pull/2070))

    The relation bookkeeping of each model held itself in a reference cycle, so a dropped model kept its related models alive until Python's cyclic garbage collector ran: `del author` after `select_related("books")` left all the books in memory until then. The back-references are weak now, and a dropped model, its relations and its related models are freed by reference counting as soon as the last reference to them is gone. Deep copies (`copy.deepcopy()`, `model_copy(deep=True)`) still hold each other strongly and wait for the collector. Pickling a relation list (`author.books`) gives a plain list of its models, like `copy.copy()`. The internal `relation` attribute of a relation list or its queryset proxy (`author.books.relation`) raises `ReferenceError` once the model that owns the relation is gone; the public methods behave as before.

    A child the dropped parent held, e.g. `book = author.books[0]; del author`, keeps its foreign key: `book.author` reads a pk-only `Author` with the key the author had last, like a book loaded without `select_related()`, and `update()`, `upsert()`, `bulk_update()`, `model_dump()` and a FastAPI `response_model` keep it instead of writing or showing `None`. Holding a shallow copy of the book (`copy.copy()`, `model_copy()`) keeps its author alive ([#2077](https://github.com/ormar-orm/ormar/pull/2077)).

* **Rows of models without relations are built in one tight loop** ([#2053](https://github.com/ormar-orm/ormar/pull/2053))

    A query without joins of a model with no relations, excluded fields or JSON snapshot (`partial_updates`) now sets each instance's final state directly, instead of going through the per-row construction steps. Loading 10k such rows takes about 30% less CPU (66 → 47 ms on PostgreSQL, 63 → 44 ms on MySQL in local timings).

* **Less per-row work when saving models** ([#2052](https://github.com/ormar-orm/ormar/pull/2052))

    `bulk_create()`, `save()` and `update()` skip row helpers a model does not need (relations, bytes fields, renamed columns) and cache its field layout per class. `bulk_create()` of 1000 rows of a 34 column model takes 30–40% less CPU.

* **Rows of models with many to many relations are built without validation** ([#2047](https://github.com/ormar-orm/ormar/pull/2047))

    Rows from the database skip `__init__` and pydantic validation for models whose values the column types already convert, but a model that declares a many to many relation (or is the target of one) was always validated, because of the hidden field that holds the through model. That field is never a column of the row, so these models now take the fast path too, and a through model loaded with a row (`post.tags.all()`) is still attached. Loading 2000 rows of a model with a self referencing foreign key and an unloaded self referencing many to many relation goes from 78k to 143k rows/s on SQLite and from 65k to 107k rows/s on PostgreSQL in local timings, close to the same model without the many to many relation (150k and 117k rows/s).

    Models loaded with `fields()` no longer hold a `<through name>: None` key in `__dict__` (it showed in pickled state and `model_copy()`, not in dumps).

* **Queries outside transactions on asyncmy take one round trip** ([#2048](https://github.com/ormar-orm/ormar/pull/2048))

    The connection pool rolled back every connection returned to it, and asyncmy sends that `ROLLBACK` to the server even when no transaction is open, so each standalone query (`get()`, `all()`, `create()`, ...) cost two round trips. With asyncmy and native execution a returned connection is now rolled back only when the driver reports an open transaction, autocommit off or a lost connection. 10 concurrent `get()` calls by primary key on MySQL 8.4 run about 1.3× faster and use about a fifth less CPU. Other drivers are unchanged.

    Trade-off: session state changed on the raw driver connection (`get_raw_connection().driver_connection`) that asyncmy does not track, a one-shot `SET TRANSACTION READ ONLY` / `SET TRANSACTION ISOLATION LEVEL ...` or `SET autocommit=0`, is no longer rolled back on return. Pass `pool_reset_on_return="rollback"` to `DatabaseConnection` to roll back every returned connection again. See [database connection](models/index.md#database-connection).

* **Transactions on MySQL send four statements instead of seven** ([#2050](https://github.com/ormar-orm/ormar/pull/2050))

    A transaction now sends `SET autocommit=0`, its statements, `COMMIT`, `SET autocommit=1` instead of going through SQLAlchemy's isolation level switch (asyncmy with native execution; other setups add the pool's `ROLLBACK`, five). A one-insert transaction runs about 1.4× faster; transaction semantics are unchanged.

### 📦 Dependencies

* **cryptography 51 supported** for the `crypto` extra, the range is now `>=44.0.1,<52.0.0`. Thanks to @itzzdev09 ([#2056](https://github.com/ormar-orm/ormar/pull/2056)).

## 0.30.0

### ✨ Breaking changes

* **Relations are traversed from the loaded instances, not from a precomputed relation map** ([#1998](https://github.com/ormar-orm/ormar/pull/1998))

    `model_dump()`, `save_related()`, `get_pydantic()` and `select_all(follow=True)` / `load_all(follow=True)` decided which relations to follow from a relation tree cached on each model class. On densely related schemas (4+ models related to each other) that tree left out valid paths and contained paths with a model twice on them, and building it correctly grows exponentially. The default relation map is now decided per node from the set of models on the current path (a relation is followed unless its target is already on the path, a direct self relation once), and the nodes are shared and cached per class (at most 256 per class). Where the old tree was right the output is identical.

    The old behaviour stays available for one release with `ORMAR_RELATION_TRAVERSAL=map` (environment variable) or `ormar.models.traversal.set_relation_traversal(mode="map")`. Selecting it emits a `DeprecationWarning`; the `map` mode and the relation tree are removed in 0.31.0.

* **`follow=True` follows forward foreign keys, 5 levels deep** ([#1998](https://github.com/ormar-orm/ormar/pull/1998))

    `select_all(follow=True)` and `load_all(follow=True)` followed every relation without a limit, which on dense schemas meant hundreds of thousands of joins and multiplied rows. They now follow foreign keys and one to one relations of the model (nullable ones too) up to `max_depth` levels (default 5), so the joins never multiply rows. Reverse foreign keys and many to many relations are loaded with `follow_reverse=N` (they are followed in the first N levels, `True` = 1) or by naming them in `select_related()`. Unlike Django's `select_related()` without arguments, nullable foreign keys are followed, as ormar foreign keys are nullable by default.

    ```python
    await Department.objects.select_all(follow=True, follow_reverse=2).get()
    await chapter.load_all(follow=True, max_depth=2)
    ```

* **Table aliases in generated SQL change** ([#1998](https://github.com/ormar-orm/ormar/pull/1998))

    Joined tables and their column labels are prefixed with a 10 hex digit hash of the relation path instead of 6 (`t6bba8518ed_albums` instead of `t1b26c7_albums`), so two paths of one query practically never share an alias. Only code that matches on the raw SQL text (tests asserting SQL, query log filters) is affected.

* **`get_pydantic()` generates one named nested model per model** ([#1998](https://github.com/ormar-orm/ormar/pull/1998))

    Nested relations point to a nested model of the related model (`Book_nested`), so cycles become recursive models (`$ref` in OpenAPI) instead of a fixed-depth copy of the tree. Relation fields of nested models are optional and include the relation back to the parent; the root model keeps its required/optional rules. Names no longer have a random suffix and do not depend on the order of calls (`Book`, `Book_nested`, `Book_depth2`, a hash suffix for `include`/`exclude`/`flatten_fields`), so the OpenAPI document is stable between runs. New parameters: `max_depth=` limits nesting, `omit_back_relations=True` leaves the relation back to the parent out of nested models (closer to the old shape, more models). Generated models validate an ormar instance through its `model_dump()`, so returning an instance from a FastAPI endpoint does not loop over its relations. This also fixes the cached nested model of a class being reused under every parent (`Author.get_pydantic()` followed by `Book.get_pydantic()` returned `Book` without `author`).

    Migration: if a response must keep exactly one level of nesting use `get_pydantic(max_depth=1)`; if `select_all(follow=True)` / `load_all(follow=True)` must load reverse or many to many relations pass `follow_reverse=N` or list them in `select_related()`; for deeper forward chains pass `max_depth=`.

* **`values()` and `values_list()` join the relations of selected related fields** ([#2005](https://github.com/ormar-orm/ormar/pull/2005))

    Related fields they select (e.g. `values(["name", "category__name"])`, also after `fields()`) are joined like in filters. Without `select_related()` those fields used to be silently dropped. As with `select_related()`, a reverse or many to many relation returns one row per related model, so such queries can return more rows than before.

* **`ormar.Enum` forwards `sqlalchemy.Enum` options** ([#1385](https://github.com/ormar-orm/ormar/issues/1385), [#1987](https://github.com/ormar-orm/ormar/pull/1987))

    `values_callable`, `native_enum`, `create_constraint`, `length`, `validate_strings`, `schema`, `metadata`, `inherit_schema` and `quote` are passed to the column type. They used to be accepted and silently dropped, so e.g. an `int` enum with `values_callable` stored member names (`"UK"`) instead of values. If you passed any of them, check the generated DDL and the stored data: rows written as names are not read back with `values_callable`.

### 🆕 Features

* **`update()` and `delete()` with related models** ([#1967](https://github.com/ormar-orm/ormar/issues/1967), [#1973](https://github.com/ormar-orm/ormar/pull/1973))

    `update()` and `delete()` accept filters on related models of any kind (forward, reverse, many to many) and touch the rows the same filters select in `all()`, instead of raising `QueryDefinitionError`. Expressions in `update()` can read fields of models reached through foreign keys; rows with a `NULL` foreign key on the path are not updated. See [update](queries/update.md#reading-related-models).

    ```python
    await Booking.objects.filter(training__instructor=instructor).delete()
    await Track.objects.filter(album__name="A").update(position=F("album__rank"))
    ```

* **`Greatest`, `Least` and `Coalesce` in column expressions** ([#1974](https://github.com/ormar-orm/ormar/issues/1974), [#1977](https://github.com/ormar-orm/ormar/pull/1977))

    Functions for filters and `update()`, e.g. atomic "never go back" or "never below zero" updates. On SQLite `Greatest` / `Least` compile to the scalar `max()` / `min()`; with a `NULL` argument PostgreSQL ignores it, MySQL and SQLite return `NULL`. See [update](queries/update.md#functions).

    ```python
    await Member.objects.filter(id=1).update(read_id=Greatest(F("read_id"), newest))
    await Pass.objects.filter(id=1).update(refunded=Coalesce(F("refunded"), 0) + amount)
    ```

* **`Random()` in column expressions** ([#1977](https://github.com/ormar-orm/ormar/pull/1977))

    A random float in `[0, 1)` per row for filters and `update()`, also accepted by `order_by()` like `"?"` and `ormar.random()`.

    ```python
    await Player.objects.update(each=True, score=Random())
    ```

* **Atomic upsert with `create(on_conflict="update")`** ([#1975](https://github.com/ormar-orm/ormar/issues/1975), [#1978](https://github.com/ormar-orm/ormar/pull/1978))

    Inserts the row or updates the one it conflicts with on `conflict_target`, in one statement, and returns the stored row. Unlike `update_or_create()` concurrent calls neither fail nor overwrite each other. `pre_save` / `post_save` are sent in both cases. See [conflict handling](queries/create.md#update-conflicting-rows).

    ```python
    device = await Device.objects.create(
        endpoint_hash=h, keys=k,
        on_conflict="update", conflict_target=["endpoint_hash"], update_fields=["keys"],
    )
    ```

* **`update_returning()`: update rows and get them back** ([#1986](https://github.com/ormar-orm/ormar/pull/1986))

    `QuerySet.update_returning(each=False, **kwargs)` (and on `QuerysetProxy`) updates like `update()`, with the same filters and expressions, and returns the updated models as stored, with their own columns. PostgreSQL and SQLite (3.35+) run one `UPDATE ... RETURNING`; MySQL locks the rows with `SELECT ... FOR UPDATE`, updates them by primary key and reads them back in one transaction. `update()` is unchanged. See [update_returning](queries/update.md#update_returning).

    ```python
    expired = await Booking.objects.filter(status="waitlisted").update_returning(
        status="expired"
    )
    ```

* **Expressions on conflict with `update_values`** ([#1985](https://github.com/ormar-orm/ormar/pull/1985))

    `create()` and `bulk_create()` with `on_conflict="update"` take `update_values`: values or column expressions set on the conflicting row in the same statement, e.g. an atomic counter or a "never go back" marker. `F("x")` is the existing row's column, the new `ormar.Inserted("x")` the value the insert tried to write (`excluded.x`, `VALUES(x)` on MySQL). With `update_values` the `update_fields` default to none; `on_update` fields not named in either still get their value. The rules of expressions in `update()` apply, the statement is cached per expression shape, and MySQL bulk upserts keep their single batch. See [expressions on conflict](queries/create.md#expressions-on-conflict).

    ```python
    await TrackLevel.objects.create(
        track=track, level=3, completed=1,
        on_conflict="update", conflict_target=["track", "level"],
        update_values={"completed": F("completed") + 1},
    )
    await Member.objects.create(
        chat=chat, user=user, read_id=message_id,
        on_conflict="update", conflict_target=["chat", "user"],
        update_values={"read_id": Greatest(F("read_id"), Inserted("read_id"))},
    )
    ```

* **Enums stored by value with `ormar.Enum(store_values=True)`** ([#1991](https://github.com/ormar-orm/ormar/pull/1991))

    An `int` enum gets an `INTEGER` column with a check constraint on its values instead of a string enum column, so the database holds `1`, `2` and compares them as numbers. Other enums store their values instead of member names.

    ```python
    class Country(IntEnum):
        UK = 1
        US = 2

    country: Country = ormar.Enum(enum_class=Country, store_values=True)
    # country INTEGER NOT NULL CHECK (country IN (1, 2))
    ```

* **Unsigned integers with `unsigned=True`** ([#1015](https://github.com/ormar-orm/ormar/issues/1015), [#1992](https://github.com/ormar-orm/ormar/pull/1992))

    `Integer`, `BigInteger` and `SmallInteger` accept `unsigned=True`: the column is `UNSIGNED` on MySQL and MariaDB (foreign keys to it too), gets `CHECK (column >= 0)` on PostgreSQL and SQLite, and `minimum` defaults to `0`. Alembic autogenerate no longer recreates columns that were made unsigned by hand.

* **Rows as tuples from the query executor** ([#1983](https://github.com/ormar-orm/ormar/pull/1983))

    `fetch_all()` and `fetch_one()` of `database.get_query_executor()` take `as_tuples=True` and return tuples of values in select order instead of rows keyed by result label, with the same type conversion.

    ```python
    async with database.get_query_executor() as executor:
        rows = await executor.fetch_all(select(users.c.id, users.c.name), as_tuples=True)
        # -> [(1, "a"), (2, "b")]
    ```

### 🐛 Fixes

* `OrmarConfig(constraints=[...])` and `ormar_config.copy(constraints=[...])` accept `IndexColumns` for type checkers. The annotation was `list[ColumnCollectionConstraint]`, which `IndexColumns` (a subclass of `sqlalchemy.Index`) is not, so mypy rejected it although it worked at runtime. [#1982](https://github.com/ormar-orm/ormar/pull/1982)
* `fetch_val(query, column=...)` of the query executor returned the first column for any `column` when the statement ran through SQLAlchemy (drivers without native execution, `native_execution=False`); it returns the requested column now. [#1984](https://github.com/ormar-orm/ormar/pull/1984)
* Two relation paths of one query whose table aliases had the same hash raised `QueryDefinitionError: Alias ... collides with an already joined relation` (since 0.27.0, aliases were a 24 bit hash of the relation path). Rare for one query, but likely with many joins (about 11 % for 2,000 joins). Aliases are now a 40 bit hash (0.0002 % for 2,000 joins), and a remaining collision is resolved: every alias is owned by the first path that gets it and a colliding path gets the next free salted hash. [#1998](https://github.com/ormar-orm/ormar/pull/1998)

### 📝 Docs

* **SQLAlchemy core statements**: how to run core statements on ormar's connection and in its transactions with `database.get_query_executor()`, what its methods return and how to turn the rows back into models. See [SQLAlchemy core statements](queries/sqlalchemy-core.md). [#1984](https://github.com/ormar-orm/ormar/pull/1984)

### ⚡ Performance

* **Relation trees keep their size with densely related models** ([#1995](https://github.com/ormar-orm/ormar/issues/1995), [#1996](https://github.com/ormar-orm/ormar/pull/1996))

    The relation tree behind `model_dump()`, `save_related()` and `get_pydantic()` (only used by the deprecated `map` traversal since [#1998](https://github.com/ormar-orm/ormar/pull/1998)) was built by spelling out every relation path of the model, and the number of paths grows exponentially with how densely models are related (self references, several relations to the same model, reverse relations). It was cached on each model class, so a class could keep tens of megabytes for the life of the process. The tree is now built directly and a repeated subtree is stored once: 7 models related to each other through foreign keys and many to many relations take 0.02 MB and 3 ms instead of 64 MB and 1.2 s per class. The tree has the same content; the flat list of paths is only built for `load_all(follow=True)` and `select_all(follow=True)`.
* **Upserts reuse their compiled statement** ([#1979](https://github.com/ormar-orm/ormar/issues/1979), [#1980](https://github.com/ormar-orm/ormar/pull/1980))

    SQLAlchemy gives no cache key to inserts with `ON CONFLICT` / `ON DUPLICATE KEY`, so `create(on_conflict=...)` and `bulk_create(on_conflict=...)` compiled their statement on every call and asyncpg prepared it again for a single row. Statements without a cache key now keep their plan per statement object (bounded like the other plans): a one-row upsert on PostgreSQL takes one round trip instead of up to three.
* **MySQL bulk upserts with `on_update` fields run as one batch** ([#1979](https://github.com/ormar-orm/ormar/issues/1979), [#1980](https://github.com/ormar-orm/ormar/pull/1980))

    `bulk_create(on_conflict="update")` of a model with `on_update` fields ran one statement per row on MySQL. The `on_update` values are now set once in user variables, so the rows go in one multi-row insert.

### 📦 Dependencies

* **SQLAlchemy 2.1 supported**, the range is now `>=2.0.50,<2.2`. Native execution reads the asyncpg transaction state the way both versions do, and an empty `execute_many()` no longer passes the empty parameter list SQLAlchemy 2.1 deprecates. The lower bound goes up from 2.0.40, because ormar 0.29 already needed 2.0.50 (asyncmy error translation and asyncpg disconnects failed on older releases); CI now also runs the suite on 2.0.50. [#1981](https://github.com/ormar-orm/ormar/pull/1981)

## 0.29.0

### 🆕 Features

* **`select_for_update()` row locks** ([#781](https://github.com/ormar-orm/ormar/issues/781), [#1963](https://github.com/ormar-orm/ormar/pull/1963))

    Locks the rows of the queried model until the end of the transaction, with `nowait`, `skip_locked`, `read` (`FOR SHARE`) and `no_key` (PostgreSQL `FOR NO KEY UPDATE` / `FOR KEY SHARE`) options. It raises `QueryDefinitionError` outside a transaction and with count, exists and aggregates; on SQLite it's a no-op. See [transactions](transactions.md#row-locks-with-select_for_update).

    ```python
    async with database.transaction():
        jobs = await Job.objects.select_for_update(skip_locked=True).order_by("id").limit(10).all()
    ```

* **Column expressions in filters and `update()`** ([#782](https://github.com/ormar-orm/ormar/issues/782), [#1962](https://github.com/ormar-orm/ormar/pull/1962))

    Field accessors and the new `ormar.F("field")` combine with `+`, `-` and `*` into expressions the database evaluates: compare two columns in a filter, also of related models (joined automatically), or update a column from its own value in one statement, so concurrent updates are not lost.

    ```python
    await Slot.objects.filter(taken__lt=F("capacity")).all()
    await Slot.objects.filter(taken__lt=F("owner__limit")).all()
    await Slot.objects.filter(Slot.taken < Slot.capacity).all()
    await Slot.objects.filter(id=1, taken__lt=F("capacity")).update(taken=Slot.taken + 1)
    ```

* **`ne` filter operator** ([#1962](https://github.com/ormar-orm/ormar/pull/1962))

    `filter(name__ne="a")` and `Model.name != "a"` filter by not equal (`IS NOT NULL` for `None`), also with column expressions (`filter(taken__ne=F("capacity"))`). A trailing `ne` is now always the operator, like the other operators: filter a field named `ne` with `ne__exact=...` (`location__ne=5` compares the `location` key, not `location.ne`).

* **Conflict handling in `create()` and `bulk_create()`** ([#1016](https://github.com/ormar-orm/ormar/issues/1016), [#1437](https://github.com/ormar-orm/ormar/discussions/1437), [#1964](https://github.com/ormar-orm/ormar/pull/1964))

    `create(on_conflict="ignore")` skips a row that conflicts with an existing one on any unique key and returns `None` instead of raising `IntegrityError`, so concurrent creates of the same row no longer fail. `bulk_create(on_conflict="ignore")` skips such rows, and `bulk_create(on_conflict="update", conflict_target=[...], update_fields=[...])` updates the existing rows (an upsert). See [conflict handling](queries/create.md#conflict-handling).

* **Random order** ([#605](https://github.com/ormar-orm/ormar/issues/605), [#1971](https://github.com/ormar-orm/ormar/pull/1971))

    `order_by("?")` or `order_by(ormar.random())` orders the rows randomly (`random()`, `rand()` on MySQL and MariaDB), also with `limit()`, `select_related()`, relations and `Prefetch` querysets.

    ```python
    winners = await User.objects.order_by(ormar.random()).limit(3).all()
    ```

### 🐛 Fixes

* `get_or_create()` (also on relations) inside `database.transaction()` now runs the insert in a savepoint. On PostgreSQL a lost race used to abort the whole transaction and raise `InFailedSQLTransactionError`; now it returns the concurrent caller's row, and an unrelated constraint error is raised as `IntegrityError` with the transaction still usable. [#1960](https://github.com/ormar-orm/ormar/pull/1960)
* `prefixed_table()` (`ormar.relations.aliases`) takes keyword arguments only. A positional call, e.g. when building a custom `where()` on a `select_related()` query, returned a second aliased table under the same name, so PostgreSQL failed with `table name "..." specified more than once`; it raises a `TypeError` now. The other cached helpers `build_prefixed_columns()`, `build_shared_row_plan()` and `key_dict_type()` are keyword-only too. [#1961](https://github.com/ormar-orm/ormar/pull/1961)
* `order_by()` with `nulls_ordering` on a `mariadb://` database URL emulates `NULLS FIRST` / `NULLS LAST` like on MySQL; it used to emit the `NULLS` clause, which MariaDB rejects. [#1966](https://github.com/ormar-orm/ormar/pull/1966)
* Paths to the through model of a many to many relation that omit the relation (e.g. `postcategory__sort_order` from `Post`) now resolve like the explicit `categories__postcategory__sort_order`: filters join the relation instead of producing a cross join, and `update()`/`delete()` reject them like other related filters. In a many to many `Prefetch` queryset, ordering by a through field raises a clear `QueryDefinitionError` (it was an SQL "no such column" error) and filtering on one, which used to be silently ignored, is rejected. Aggregates on through fields no longer raise `KeyError` for a single column, and multi-column results are keyed by the requested paths. [#1962](https://github.com/ormar-orm/ormar/pull/1962)

## 0.28.0

### ✨ Breaking changes

* **`upsert()` inserts never-saved models whose key is already set**

    `upsert()` of a model that was never saved but has its primary key set (a uuid `default`, a natural or a composite key) used to run an `UPDATE` that matched no row and silently saved nothing (unless `__force_save__=True` was passed). It now looks the row up and inserts it when it's missing. Loaded or saved models are still updated directly. `__force_save__` is accepted and ignored. [#1926](https://github.com/ormar-orm/ormar/pull/1926)

    ```python
    country = Country(iso_code="PL", name="Poland")  # natural key, never saved
    # before: an UPDATE matching no row, nothing saved
    await country.upsert(__force_save__=True)  # the workaround
    # after: SELECT by key, then INSERT (or UPDATE when the row exists)
    await country.upsert()
    ```

* **`update()`, `delete()` and `load()` target the row the model was loaded with**

    After changing a model's primary key, `update()` moves the row to the new key (`UPDATE ... SET id = 5 WHERE id = 1`) instead of updating the row with the new key, and `delete()` / `load()` use the original key. [#1926](https://github.com/ormar-orm/ormar/pull/1926)

    ```python
    album = await Album.objects.get(id=1)
    album.id = 5
    await album.update()
    # before: UPDATE albums SET ... WHERE id = 5 (row 1 untouched)
    # after:  UPDATE albums SET id = 5, ... WHERE id = 1
    ```

    To update another row, load it (`await Album.objects.get(id=5)`) or use `Album.objects.filter(id=5).update(...)`.

* **`save()` raises `ModelPersistenceError` for a missing primary key value** that the database doesn't generate (no autoincrement, no server default), before sending the insert. [#1926](https://github.com/ormar-orm/ormar/pull/1926)

* **Primary key and relation internals replaced**

    The primary key of a model is now described by `ormar_config.pk` and the columns connecting two models by `field.link`. Model definitions, queries, generated SQL and DDL are unchanged; code using these internals needs updating:

    | Removed | Use instead |
    |---|---|
    | `Model.ormar_config.pkname` | `Model.ormar_config.pk.fields` (field names) |
    | `model.pk_column` | `Model.ormar_config.pk.columns()` |
    | `Model.pk_type()` | `Model.ormar_config.pk.python_type()` |
    | `field.get_related_field_alias()`, `field.get_related_field_name()`, `field.get_model_relation_fields()` | `field.link` (`source_fields()`, `source_columns()`, `target_fields()`, `target_columns()`) |
    | `field.to_pk_only`, `field.construct_pk_only_model()` | `field.to_key_only`, `field.construct_key_only_model()` |
    | `ormar.fields.foreign_key.create_dummy_instance` / `create_dummy_model` | `ormar.fields.key_only.key_only_instance` / `key_only_model_type` |
    | `ForeignKeyConstraint` and `field.constraints` | foreign keys are built from `field.link` |
    | `ormar.queryset.templates.primary_key_column` / `primary_key_bind` | `Model.ormar_config.pk.columns()` / `.where_clause()` |

    ```python
    # before
    pk_name = Album.ormar_config.pkname
    column = album.pk_column
    # after (a composite key has several fields and columns)
    (pk_name,) = Album.ormar_config.pk.fields
    (column,) = Album.ormar_config.pk.columns()
    ```

    The statement builders `build_update`, `build_delete`, `build_pk_select` and `build_bulk_update` take `primary_key=` instead of `pk_column=`, and `count_statement` takes `pk_column_names=` (a tuple) instead of `pk_column_name=`. [#1913](https://github.com/ormar-orm/ormar/pull/1913)

* **A dict with a primary key and nested relations builds a full related model**

    A related model given as a dict with its primary key and nested relations, e.g. `Writer(notes=[{"id": 2, "letter": {"id": 3}}])`, used to be built as a pk-only model, which silently dropped the nested relations. It now builds a full model with them, so its required fields have to be given, or a `ValidationError` is raised. A dict with only the primary key (`{"id": 2}`) is still pk-only. [#1957](https://github.com/ormar-orm/ormar/pull/1957)

* **Python 3.10 is no longer supported**

    Python 3.10 reaches end-of-life in October 2026, and the fixes for the `filelock` advisories (GHSA-567q-5qvw-pf92, GHSA-9vhv-jxww-xfm5, GHSA-v4x8-3wr5-3wq8) require Python 3.11 or newer. ormar now requires Python 3.11+. [#1904](https://github.com/ormar-orm/ormar/pull/1904)

### 🆕 Features

* **Composite primary and foreign keys** ([#137](https://github.com/ormar-orm/ormar/issues/137))

    ormar maps schemas it didn't design: keys of several columns, foreign keys in primary keys, link tables keyed by their foreign keys and relations to such link tables. Single-column models need no changes (see the breaking changes above for `upsert()` and `update()`).

    ```python
    class Order(ormar.Model):  # PRIMARY KEY (tenant_id, number)
        ormar_config = base_ormar_config.copy(tablename="orders")

        tenant_id: int = ormar.Integer(primary_key=True)
        number: int = ormar.Integer(primary_key=True)


    class OrderLine(ormar.Model):  # FOREIGN KEY (ord_tenant, ord_no) REFERENCES orders
        ormar_config = base_ormar_config.copy(tablename="order_lines")

        id: int = ormar.Integer(primary_key=True)
        order: Optional[Order] = ormar.ForeignKey(
            Order, columns={"tenant_id": "ord_tenant", "number": "ord_no"}
        )


    order = await Order.objects.create(tenant_id=1, number=7)
    order.pk  # (1, 7)
    await Order.objects.get(pk=(1, 7))
    await OrderLine.objects.create(order=(1, 7))  # a model, dict or key tuple
    await OrderLine.objects.filter(order__in=[(1, 7), (1, 8)]).all()
    ```

    What's included:

    * Composite primary keys: mark several fields with `primary_key=True`. The key value is a tuple (`order.pk == (1, 7)`) and works in `get(pk=...)`, `filter(pk__in=...)`, `exclude()`, `order_by("pk")`, bulk operations and `update_or_create(pk=...)`, and in Python-style filters (`Order.pk == (1, 7)`, `Order.pk.in_([...])`, `Order.pk.desc()`, also through relations: `Book.author.pk == 1`). See [primary keys](models/primary-keys.md). [#1926](https://github.com/ormar-orm/ormar/pull/1926)
    * Foreign keys in the primary key (`ForeignKey(..., primary_key=True)`) for link tables keyed by their foreign keys and for shared primary keys (`enrollment.pk == (student.id, course.id)`); `ForeignKey(..., to_field="iso_code")` to reference a unique non-pk column; `ForeignKey(..., db_constraint=False)` to skip the database `FOREIGN KEY` constraint. See [foreign keys in the primary key](relations/foreign-key.md#foreign-keys-in-the-primary-key). [#1927](https://github.com/ormar-orm/ormar/pull/1927)
    * Foreign keys to models with a composite key, and to a set of unique columns (`to_field=["tenant_id", "sku"]`), are stored in several columns (named with `columns={...}` or `<field>_<column>` by default) under one composite `FOREIGN KEY` constraint. They work in joins, prefetching, filters (`order=...`, `order__in=...`, `order__isnull=...`), bulk operations, `values()` / `values_list()` and flattened dumps. See [foreign keys to several columns](relations/foreign-key.md#foreign-keys-to-several-columns). [#1935](https://github.com/ormar-orm/ormar/pull/1935)
    * A `ManyToMany` `through` model can declare its own foreign keys to both sides, e.g. an existing link table keyed by them, and ormar uses those fields instead of adding its own. See [using an existing link table](relations/many-to-many.md#using-an-existing-link-table). [#1930](https://github.com/ormar-orm/ormar/pull/1930)
    * `ManyToMany` relations to and from models with a composite key: the generated through table stores each key in several columns. See [many to many](relations/many-to-many.md#models-with-a-composite-primary-key). [#1938](https://github.com/ormar-orm/ormar/pull/1938)
    * Foreign keys stored in several columns can be part of a primary key, and fields can share a column named in `columns=`, so link tables like `PRIMARY KEY (tenant_id, member_login, team_code)` map directly and work as `ManyToMany` `through` models. Different values for a shared column raise `ModelPersistenceError`; a shared column becomes `NULL` only when every field storing it is `None`. See [link tables keyed by foreign keys to several columns](relations/foreign-key.md#link-tables-keyed-by-foreign-keys-to-several-columns). [#1939](https://github.com/ormar-orm/ormar/pull/1939), [#1954](https://github.com/ormar-orm/ormar/pull/1954)
    * `ForeignKey`, `OneToOne` and `ManyToMany` relations to such link tables, and `ManyToMany` relations declared on them: the referencing side stores one column per key column of the link table (a shared column once). See [relations to link tables](relations/foreign-key.md#relations-to-link-tables). [#1953](https://github.com/ormar-orm/ormar/pull/1953)

* **Partial instance updates: `OrmarConfig(partial_updates=True)`**

    `Model.update(**kwargs)` writes every column of the model from memory, so a row changed in the database after the model was loaded (by another request or a worker) has those changes silently reverted. With `partial_updates=True` `update()` writes only the passed fields, the fields assigned since the model was loaded or saved (also in `pre_update` signal handlers), `Json` fields mutated in place and `on_update` fields; with nothing changed it still writes all columns. `update(_partial=True | False)` overrides the setting per call.

    The default, `partial_updates=None`, keeps writing all columns but emits a `DeprecationWarning` when `update(**kwargs)` also writes columns that did not change. **The default will change to partial updates in a future release**: set `partial_updates=True` to opt in now, or `partial_updates=False` to keep the old behaviour without the warning. `QuerySet.update_or_create()` and the relation proxies' `update()` / `update_or_create()` (which load the row and update it right away) always write only the changed fields. Closes [#1948](https://github.com/ormar-orm/ormar/issues/1948), see [partial updates](models/index.md#partial-updates). [#1949](https://github.com/ormar-orm/ormar/pull/1949)

    ```python
    base_ormar_config = ormar.OrmarConfig(
        database=database, metadata=metadata, partial_updates=True
    )

    track = await Track.objects.get(name="The Bird")
    track.position = 3
    await track.update(name="The Bird Strikes Again")
    # before (and with the default None): UPDATE tracks SET <every column> ...
    # after: UPDATE tracks SET name=..., position=... WHERE id = ...
    ```

* `ormar.OneToOne(to, ...)` relation: a unique foreign key whose reverse side holds a single model or `None`. Closes [#256](https://github.com/ormar-orm/ormar/issues/256). See [OneToOne](relations/one-to-one.md). [#1934](https://github.com/ormar-orm/ormar/pull/1934)

* `ormar.Prefetch(relation, queryset=...)` in `prefetch_related()` filters, orders and narrows prefetched models with a queryset of the related model. See [prefetch with a queryset](queries/joins-and-subqueries.md#prefetch-with-a-queryset). [#1933](https://github.com/ormar-orm/ormar/pull/1933)

* Read-only models for database views: `OrmarConfig(view=True)`. They can be queried, joined and prefetched; writes raise the new `ReadOnlyModelError`, and their tables are kept out of `metadata.create_all()` / Alembic. Closes [#970](https://github.com/ormar-orm/ormar/issues/970). See [views](models/views.md). [#1932](https://github.com/ormar-orm/ormar/pull/1932)

* Python 3.15 is now supported and tested in CI, and the CI matrix now also covers Python 3.14. [#1904](https://github.com/ormar-orm/ormar/pull/1904)

### ⚡ Performance

* Reverse relations no longer create a full copy of the related model class for every reverse field. Each copy compiled its own pydantic validator and serializer and showed up as a separate model in every later schema, so memory grew roughly with the square of the number of related models. Importing 60 models with dense relations now takes 107 MiB instead of 306 MiB (25 MiB instead of 38 MiB with `defer_build`), and a real 45-model application went from 158 MiB to 61 MiB. The annotation of a reverse relation field now refers to the related model itself. [#1940](https://github.com/ormar-orm/ormar/pull/1940)
* Registering a reverse relation (or a many to many through model field) no longer rebuilds the pydantic schema of the target model right away, once per relation (a hub model with 44 related models was compiled 44 times, ignoring `defer_build`). The model is marked as pending and rebuilt once, with its final fields, when its schema, validator or serializer is first needed: on validation, serialization, `model_json_schema()`, or when FastAPI or another pydantic model / `TypeAdapter` builds a schema containing it. Importing 60 models with dense relations now takes 13 MiB and 0.13 s instead of 107 MiB and 0.61 s (16 MiB once every model is used; with `defer_build` 11 MiB and 0.12 s instead of 25 MiB and 0.37 s, 45 MiB instead of 35 MiB once every model is used). [#1941](https://github.com/ormar-orm/ormar/pull/1941)
* `model_dump()`, `bulk_create()`, `save_related()` and `get_pydantic()` no longer rebuild the nested map of a model's relation paths on every call. The map is built once per model class and reused, so dumping a model of a densely related schema (91,000 relation paths) takes 0.01 ms instead of 165 ms, and `bulk_create()` of 300 rows of a model with 12,000 relation paths 17 ms instead of 5.6 s. The cached maps are rebuilt when a relation is registered later, which also fixes `model_dump()`, `save_related()`, `select_all(follow=True)` and `load_all(follow=True)` leaving out relations registered after the model was first used (e.g. the reverse side of a foreign key declared by a model defined later). [#1947](https://github.com/ormar-orm/ormar/pull/1947)

### 🐛 Fixes

* A model with both a concrete relation and a `ForwardRef` relation (e.g. `ForeignKey(Author)` next to `ForeignKey(ForwardRef("Book"))`) no longer fails at class creation with `PydanticUndefinedAnnotation`. The related models finish building when `update_forward_refs()` resolves the reference; before that, other models connected to them already work in `model_dump()`, `bulk_create()`, `save_related()` and `get_pydantic()`, which skip the unresolved relation. [#1931](https://github.com/ormar-orm/ormar/pull/1931), [#1952](https://github.com/ormar-orm/ormar/pull/1952)
* `pk` lookups other than `pk=` (`pk__in`, `pk__gt`, ...) failed with `KeyError`, and ordering by `pk` (`order_by("pk")` / `order_by("-pk")`, `ormar_config` `order_by=["-pk"]`, relation `orders_by` / `related_orders_by`) produced invalid SQL. Both work for every model now. [#1926](https://github.com/ormar-orm/ormar/pull/1926)
* The reverse side of a relation is registered when the related model has a field named like the owner model, e.g. `Player.coach = ForeignKey(Coach)` next to `Coach.fans = ManyToMany(Player, related_name="idols")`. `idols` was silently skipped (`Player(idols=...)` raised `ModelError`, `coach.fans.add()` a `KeyError`), a field with that name leading to another model raised a false `ModelDefinitionError`, and with a `ForwardRef` the model failed with `AttributeError: 'ForwardRef' object has no attribute 'ormar_config'`. [#1958](https://github.com/ormar-orm/ormar/pull/1958)
* A model created before `update_forward_refs()` resolved a `ForwardRef` of a related model (failing with `PydanticUndefinedAnnotation`) works once the reference is resolved. It failed with `RecursionError` on every later use. [#1955](https://github.com/ormar-orm/ormar/pull/1955)
* `values()` / `values_list()` return fields with a custom database column `name=` (they were left out). [#1935](https://github.com/ormar-orm/ormar/pull/1935)
* Self-referencing `ManyToMany` relations with explicit `through_relation_name` and `through_reverse_relation_name` use the names as documented on both sides; the primary side swapped them, so the reverse side of the relation returned nothing. [#1930](https://github.com/ormar-orm/ormar/pull/1930)
* Models inheriting the same foreign key from an abstract parent no longer share one field object. Queries joining or filtering through that relation from any child but the last one defined (e.g. `select_related("label")`) referenced the other child's table and failed with `no such column`. [#1913](https://github.com/ormar-orm/ormar/pull/1913)
* Relations to a model whose primary key is `0` work: the foreign key keeps `0` (it was replaced with `-1`), non-nullable foreign keys to it can be saved, and `prefetch_related` loads its related rows. [#1913](https://github.com/ormar-orm/ormar/pull/1913)
* Pydantic-only fields (`pydantic.Field(...)` or plain defaults) on ormar models no longer fail with `PydanticUserError: Field ... requires a type annotation` on Python 3.14+, where class bodies no longer store `__annotations__` (PEP 649). [#1904](https://github.com/ormar-orm/ormar/pull/1904)
* A related model given as a dict with only its primary key and nested relations (e.g. `Writer(notes=[{"id": 2, "letter": {"id": 3}}])`) keeps the nested relations; it was built as a pk-only model, which dropped them. Such a dict now builds a full model, so required fields of that model have to be given (see Breaking changes). [#1957](https://github.com/ormar-orm/ormar/pull/1957)

## 0.27.0

### ✨ Breaking changes

* **Query results share related models across rows**

    A related model reached through the same relation with the same pk is now one instance in the whole query result, the same way `prefetch_related` already loads them. Previously each joined row got its own copy. With `Chapter.objects.select_related("book").all()`:

    * `chapters[0].book is chapters[1].book` for chapters of the same book, so changing one of them is visible through all of them.
    * Reverse relations of a shared model list every loaded row: `chapter.book.chapters` contains all loaded chapters of that book, not only the one it was reached from, so code iterating those relations sees all of them.

    The same applies to pk-only models of relations that are not selected: with `Chapter.objects.all()`, chapters of the same book share one `book` instance with only its pk set, so loading it with `await chapter.book.load()` fills it in for all of them.

    Models reached through a many-to-many relation stay separate per parent, so each keeps its own through model, and the same model on two different relations (e.g. `author` and `editor`) stays two instances. Serialized results (`model_dump()`, FastAPI responses) are unchanged. If you relied on per-row copies, take an independent one with `model_copy()` before changing it. [#1851](https://github.com/ormar-orm/ormar/pull/1851)

### ✨ Features

* `DatabaseConnection.connect()` opens the whole connection pool up front, so the first concurrent queries after startup don't pay for opening connections (about 30 ms each on a local PostgreSQL). `min_connections=N` opens up to `N` instead (at most `pool_size`), and `min_connections=0` keeps the lazy pool. As a result `connect()` now raises when the database is unreachable, instead of the first query; pass `min_connections=0` to keep connecting lazily, e.g. when the application can start before its database. Listeners for SQLAlchemy's `connect` event (pragmas, session settings) added to the engine after `connect()` miss the connections opened up front, so register them on the pool class beforehand or pass `min_connections=0`.
* `asyncmy` is now the recommended MySQL driver (`mysql+asyncmy://...`) and `pip install ormar[mysql]` installs it alongside `aiomysql` and `pymysql`. On MySQL it is ~1.2× faster overall and up to 2.5× faster when fetching larger result sets than `aiomysql`, which stays supported, so existing `mysql+aiomysql://` URLs keep working.
* Add `IndexColumns(..., case_insensitive=True)` to build a case-insensitive unique index (each named column wrapped in `LOWER()`), so values that differ only in case cannot both be stored. `IndexColumns` now also accepts SQLAlchemy expressions for arbitrary functional indexes. On MySQL this needs 8.0.13+. [#615](https://github.com/collerek/ormar/issues/615)
* Add `flatten_fields` and `flatten_all` to `get_pydantic()`, matching `model_dump()` and `QuerySet.flatten_fields()`. Flattened relations are generated as the related model's pk type (a list of pks for many-to-many and reverse relations) and accept a pk, dict or model, so one generated model works for both requests and responses — thanks @iron3oxide for the initial idea in #893 [#1850](https://github.com/ormar-orm/ormar/pull/1850)

### ⚡ Performance

* Rows of models without custom validators, encrypted or base64 fields are turned into models directly from the already converted column values instead of going through `__init__` and validation again (rows holding a related model still go through `__init__`), queries of such models without `select_related` skip the relation-aware row merging, and models without relations skip relation bookkeeping during initialization. Loading many rows is 1.4–2.2× faster in the orm-benchmarks suite (small filters 1.3–1.5×), the most on wide models. For such models values stored in the database are no longer re-validated on load (e.g. a string longer than `max_length` written outside ormar loads as is); models with an overwritten pydantic type, value-changing `model_config` (`use_enum_values`, string transformations, `strict`) or a custom `__init__` keep full validation.
* Rows of such models holding related models (a foreign key, `select_related` or a reverse relation) are built the same way, with only the relations registered on both sides, and the cached hash of a new instance no longer goes through `__getattr__` on its first use. Loading rows with a foreign key is about 1.4× faster, with `select_related` and reverse relations 1.25–1.35× faster.
* The relation fields of a model are mapped by name once per model and shared by every instance instead of being rebuilt for each one, which makes building models 5–12% faster.
* Whether rows can be built directly from their values is decided once per query position instead of once per row, which makes loading many rows of a model without relations about 9% faster.
* Native execution builds each row in one step and runs only the columns that have a result processor through it, instead of checking every column of every row. On asyncpg, where most columns need no processor, building a row of a wide model is about 30% faster.
* JSON columns are serialized and deserialized with orjson by default instead of the standard library `json` (`json_serializer` and `json_deserializer` of `DatabaseConnection` still override it), which makes reading rows with JSON columns about 7–17% faster. Stored JSON text is compact and keeps non-ASCII characters unescaped. Values orjson rejects fall back to `json`; integers over 64 bits stored in JSON are read back as floats, so pass `json_deserializer=json.loads` if you store them.
* `values()` and `values_list()` pick the returned columns of each row with labels resolved once per query, and rows whose labels already are the returned names are copied as a whole, which makes them 1.2–1.3× faster on wide models.
* `bulk_create()` of such models without relations copies field values instead of calling `model_dump()`, batch parameters are bound by position without per-row expansion, and on asyncpg a bulk insert of one column set runs without an explicit transaction (asyncpg's `executemany` is atomic on its own). Bulk inserts are about 1.6× faster on a warm connection pool.
* Single statements whose values are all named bind parameters are bound by position too, the driver connection of an established connection is read without a greenlet switch, and signals without receivers return immediately: inserts and updates inside a transaction are about 1.15× faster.
* Writes (`save()`, `update()`, `delete()`, `load()`, `upsert()`, `QuerySet.update()`/`delete()`, `bulk_create()` and `bulk_update()`) now reuse one statement per write shape and only bind the values, like read queries. `bulk_create()` runs a single-row insert once per row (`executemany`) inside one transaction instead of building one multi-row statement per call, which also removes the driver's bound-parameter limit on large batches. In the orm-benchmarks suite on PostgreSQL, inserts are 1.1–4.8× and updates 1.4–2.9× faster, the most on wide models. `bulk_create()` of models with only a primary key now inserts every row (it inserted a single row before). Context-sensitive SQLAlchemy column defaults (`default=callable(context)`) see the bound parameters of these statements under generated names.
* Read queries (`get()`, `first()`, `all()`, `iterate()`, `values()`, `count()`, `exists()` and aggregates) now cache the built SQLAlchemy statement per query shape and only bind the new values on later calls, instead of rebuilding the statement and its cache key every time. A `get()` by primary key spends ~40% less CPU (about 7.8k instead of 4.8k `get()` calls per second with 10 concurrent workers on PostgreSQL); in the orm-benchmarks suite `get()` is 1.4–2× and small filters 1.2–1.3× faster.
* With `asyncpg`, `asyncmy` and `aiosqlite`, queries now run directly on the driver connection instead of through SQLAlchemy's async execution layer. SQLAlchemy still builds and compiles statements, converts values with its column types and manages the pool and transactions, so results and raised `sqlalchemy.exc` exceptions are unchanged. On PostgreSQL this makes `get()` ~1.2× faster, `values()`/`values_list()` up to 1.7× faster and the orm-benchmarks suite 1.08–1.18× faster overall. SQLAlchemy engine events and `echo=True` no longer see these statements; pass `DatabaseConnection(url, native_execution=False)` to go back to SQLAlchemy's execution layer. `aiopg` and `aiomysql` are unchanged. SQLAlchemy is now pinned to `<2.1`, as native execution relies on its compiler internals.
* The default connection pool size of `DatabaseConnection` is raised from 5 to
  10. SQLAlchemy closes overflow connections on checkin, so with more than 5 concurrent queries every extra one opened a new database connection; with 10 concurrent `get()` calls on PostgreSQL this is 4–6× faster. Pass `pool_size` to `DatabaseConnection` to size the pool for your concurrency.
* Adding an already saved child to a reverse `ForeignKey` relation with `add()` no longer queries the database to check that the child exists first; the check now runs only for unsaved children (e.g. with a preset pk), so `add()` of saved children is ~2× faster.
* `select_related` queries now build each related model once per query result instead of once per joined row, and reuse it in every row it appears in. Queries over deep or fanned-out relations are 2–14× faster (e.g. 1000 rows joined five levels deep with a many-to-many: 1.24s → 0.09s). [#1851](https://github.com/ormar-orm/ormar/pull/1851)
* Queries also build one pk-only model per related pk for foreign keys that are not selected, instead of one per row, so e.g. loading 1000 books by 50 authors is 1.8× faster.
* On SQLite the engine now runs in AUTOCOMMIT, like MySQL, instead of switching every pooled connection into AUTOCOMMIT and back, which cost two hops to the driver thread per query. Standalone queries (`get`, `create`, `save`, `delete`, `count`, ...) are 25–45% faster; transactions keep using an explicit `BEGIN`, so savepoints and rollbacks work as before. Postgres is unchanged and a user-supplied `isolation_level` is respected. [#1852](https://github.com/ormar-orm/ormar/pull/1852)

### 🐛 Fixes

* Fix JSON fields of related models turning into strings. Passing a model with a JSON field to a relation (`Pet(owner=owner)`, `create(owner=owner)`) or loading it through a forward `select_related` left its JSON values encoded as strings, also in `model_dump()`; the related model now keeps its decoded values. [#1885](https://github.com/ormar-orm/ormar/issues/1885)
* Fix `QuerySet.update()` with relation, JSON and bytes values. Foreign keys now accept the related model or a dictionary with its pk besides the pk itself (self-referencing foreign keys rejected even the pk), JSON fields accept a value to dump (a dict or list was rejected, and a JSON string was stored encoded twice and read back as a string), and bytes fields accept strings, like `create()` and `save()` do.
* Fix `get()` after `exclude()` returning the last row instead of raising `MultipleMatches` when several rows match. A queryset narrowed only by `exclude()` was treated as unfiltered; code relying on `exclude(...).get()` returning the last row should add a `filter()` or use `first()`/`last()`. [#1858](https://github.com/ormar-orm/ormar/issues/1858)
* Fix `bulk_update()` writing encrypted fields as plain text. The update now runs as a SQLAlchemy statement, so column types process the values like in `save()` and `update()`. [#1866](https://github.com/ormar-orm/ormar/issues/1866)
* Fix `bulk_update()` failing on a nullable `uuid` field that is `None`. [#1854](https://github.com/ormar-orm/ormar/issues/1854)
* Fix encrypted `Enum` fields storing a value that could not be read back, they are now saved by member name and decrypted to the enum member [#1855](https://github.com/ormar-orm/ormar/issues/1855)
* Fix `get_pydantic()` cache being keyed by model class name, so same-named models from different modules could get each other's generated models.
* Support pydantic 2.14 (upper bound raised to `<2.15`). On 2.14 reverse relation fields were dropped from the cached model schema, so they were missing from FastAPI request/response models and OpenAPI docs.
* Fix queries over two relation paths ending in the same relation (e.g. `order.buyer.city` and `order.seller.city`): filters, `exclude()`, `order_by()`, `fields()`, `exclude_fields()`, `values()` and `prefetch_related()` could target the wrong table, produce cross joins or load fields of the other path, depending on the order of the calls. Table aliases are now derived from the relation path and stable between queries; internally `AliasManager` and `OrmarConfig.alias_manager` were removed.
* Fix chained `exclude()` calls applying only the last one; an empty `exclude()` is now a no-op — thanks @moneebullah25 for the initial implementation in #1826 [#1816](https://github.com/ormar-orm/ormar/issues/1816)
* Fix `select_related()` crashing when a column alias (`name=`) on the related model equals the relation name — thanks @moneebullah25 for the fix and tests in #1829 [#1827](https://github.com/ormar-orm/ormar/issues/1827)
* Fix `add()` on a reverse ForeignKey relation silently not inserting a child that already had a primary key set (a `uuid` pk with a default or an explicit id on a non-autoincrement pk) — thanks @moneebullah25 [#1819](https://github.com/ormar-orm/ormar/issues/1819)
* Fix `clear()` on a self-referencing many-to-many relation deleting through rows by the wrong column. It now removes only the rows of the side being cleared (e.g. `person.friends.clear()` no longer touches `person.friend_of`), and the relation is emptied only after the delete succeeds — thanks @moneebullah25 [#1820](https://github.com/ormar-orm/ormar/issues/1820)
* Fix `add()`, `remove()` and through model updates on the reverse side of a self-referencing many-to-many relation storing the link in the wrong direction (e.g. `member.followers.add(other)` added `other` to `member.follows`). [#1836](https://github.com/ormar-orm/ormar/issues/1836)
* Fix querying through a self-referencing many-to-many relation resolving the wrong table alias - e.g. `member.followers.all()` / `.count()` returned every row, and filters, `order_by()`, `values()` and default `orders_by` on such relations failed or produced cross joins. [#1837](https://github.com/ormar-orm/ormar/issues/1837)
* Fix `add()` of an already linked child on a many-to-many relation inserting a duplicate through row (it now updates the existing link with passed through fields, if any), and `remove()` emptying the in-memory relation before the through rows were deleted. `remove()` now deletes all matching through rows. [#1821](https://github.com/ormar-orm/ormar/issues/1821)
* Raise `QueryDefinitionError` when `update()` or `delete()` is called on a queryset filtered or excluded by a related model's field (e.g. `filter(category__name="x")`), instead of generating an invalid statement that ignores or fails on the missing join — thanks @moneebullah25 [#1817](https://github.com/ormar-orm/ormar/issues/1817)
* Fix `bulk_create()` losing explicit values (a primary key or a field with a `server_default`) when the objects in one call had different sets of values set: the insert now runs once per distinct set of keys, so objects with mixed key sets are not inserted in list order (documented in the `bulk_create()` docs; split such objects into separate calls if you need that order). [#1859](https://github.com/ormar-orm/ormar/issues/1859)

## 0.26.0

### ✨ Features

* Add `OrmarConfig(comment=...)` to attach a SQL `COMMENT ON TABLE` value to a model — forwarded to the underlying SQLAlchemy `Table` and emitted by `metadata.create_all()` on dialects that support table comments (PostgreSQL, MySQL; SQLite ignores it). [#1240](https://github.com/collerek/ormar/issues/1240)

### 🐛 Fixes

* Fix an unexpected cartesian product (cross join) when filtering on two foreign keys that reach the same target table through the same relation (e.g. `a_port__switch__name` and `z_port__switch__name`). The filter now resolves complex join aliases in the same depth-first order as the join builder, and ignores complex aliases left in the globally shared alias manager by earlier queries, so a repeated query is no longer corrupted. [#1706](https://github.com/collerek/ormar/issues/1706)
* Require [`ormar-utils`](https://pypi.org/project/ormar-utils/) `>=0.2.0`, which ships CPython stable-ABI (`abi3`) wheels. A single wheel now works on Python 3.10+ — including 3.14 and future releases — so installing ormar no longer fails for lack of a matching `ormar-utils` wheel on a new Python. [#1702](https://github.com/collerek/ormar/issues/1702)
* Fix race in `get_or_create` (and the m2m / reverse-fk variant) where concurrent callers leaked `IntegrityError`. [#1016](https://github.com/collerek/ormar/issues/1016)
* Fix `update_or_create` raising `NoMatch` instead of creating when called with a pk that doesn't exist in the database.
* Fix `values()` / `values_list()` leaking columns of related models that were pulled in by a filter (e.g. `filter(project__id=...)`) or by a bare `select_related()` but never named in `fields()`. Such relations - and their through models for m2m - are now excluded from the projected result, matching the columns the caller actually requested. [#800](https://github.com/collerek/ormar/issues/800)
* Fix `values()` / `values_list()` leaking main-model columns when `fields()` named only nested fields (e.g. `values_list("garage__owner", flatten=True)`). The flat projection now drops every column from any model the caller never named - including the parent FK column and any in-between models the path passes through
  - so `flatten=True` returns the requested nested value instead of the first leaked main-model column. [#1060](https://github.com/collerek/ormar/issues/1060)

## 0.25.0

### ⚡ Performance

A broad performance pass across model construction, row hydration, relation resolution, alias lookups, and result merging — combining per-class caching, lazy initialization of relation machinery, and porting the hottest helpers to Rust via the new required [`ormar-utils`](https://pypi.org/project/ormar-utils/) dependency. End-to-end speedups vs 0.24.0 range from ~12 % on `select_related`, through ~30 % on `iterate` and `first`, to ~60 - 80 % on initialization of models, and up to x2.5 speedup in getting `all`.

### ✨ Features

* Add `flatten_fields()` queryset method and `model_dump(flatten_fields=...)` / `model_dump(flatten_all=True)` arguments to render related models as their primary key value instead of nested dicts — see [docs](./queries/select-columns.md#flatten_fields) [#1641](https://github.com/collerek/ormar/pull/1641)

    ```python
    cars = await Car.objects.flatten_fields("manufacturer").all()
    assert cars[0].model_dump() == {"id": 1, "name": "Corolla", "manufacturer": 1} # Note the id 1 and not the nested model

    car.model_dump(flatten_all=True)
    car.model_dump(flatten_fields={"manufacturer": ...})
    ```

* Add **proxy model inheritance** (`OrmarConfig(proxy=True)`) — child class shares the parent's table and only adds methods / computed fields / a custom `queryset_class` — thanks @SepehrBazyar — see [docs](./models/inheritance.md#proxy-models) [#760](https://github.com/collerek/ormar/pull/760)

    ```python
    class User(Human):
        ormar_config = base_ormar_config.copy(proxy=True)

        def full_name(self) -> str:
            return f"{self.first_name} {self.last_name}"
    ```

* Add per-table `schema=` support on `OrmarConfig` so models can live in non-default database schemas (PostgreSQL full, MySQL with caveats, SQLite not supported for cross-schema FKs) — thanks @hk3dva — see [docs](./models/index.md#schemas) [#1493](https://github.com/collerek/ormar/pull/1493)
* Add Python-style indexing and slicing on `QuerySet` — `Track.objects[:10]`, `Track.objects[-5:]`, `Track.objects[5]` — thanks @SepehrBazyar — see [docs](./queries/pagination-and-rows-number.md#slicing-with-__getitem__) [#765](https://github.com/collerek/ormar/pull/765)
* Add `nulls_ordering` argument to `.asc()` / `.desc()` (`ormar.NullsOrdering.FIRST` / `LAST`) with MySQL emulation — thanks @SepehrBazyar — see [docs](./queries/filter-and-sort.md#controlling-null-placement-with-nulls_ordering) [#769](https://github.com/collerek/ormar/pull/769)
* Allow filtering by a foreign-key column directly (`Book.objects.filter(Book.author == 5)` or with a model instance) without adding a JOIN — thanks @djalouehz — see [docs](./queries/filter-and-sort.md#python-style-filters) [#854](https://github.com/collerek/ormar/pull/854)
* Add `through_relation_nullable` and `through_reverse_relation_nullable` to `ormar.ManyToMany` to enforce `NOT NULL` on the through table's FK columns — thanks @evadev-eva — see [docs](./relations/many-to-many.md#making-through-relation-columns-non-nullable) [#852](https://github.com/collerek/ormar/pull/852)
* Add `last()` / `last_or_none()` on `QuerySet` and expose `first_or_none()` / `last()` / `last_or_none()` on `QuerysetProxy` — see [docs](./queries/pagination-and-rows-number.md) [#765](https://github.com/collerek/ormar/pull/765)
* Forward unrecognized `**kwargs` from `ormar.ForeignKey` / `ormar.ManyToMany` to `BaseField` — fixes `comment=` (and other `BaseField` kwargs) being silently dropped on relation fields — thanks @booqoffsky [#1239](https://github.com/collerek/ormar/pull/1239)

### 🐛 Fixes

* Clearing a nullable `ForeignKey` with `instance.fk = None` now also clears the in-memory relation, so subsequent reads return `None` without a reload — originally @amit12297, rebased — see [docs](./relations/foreign-key.md) [#1230](https://github.com/collerek/ormar/pull/1230)
* Drop the unnecessary post-`INSERT` pk reload in `save()`, and raise `ModelPersistenceError` on backends that cannot return a generated pk (Oracle MySQL with non-`AUTO_INCREMENT` server-default pk) instead of silently assigning the row count to `Model.pk` — thanks @vnicolaichuk [#919](https://github.com/collerek/ormar/pull/919)
* `SelectAction` aggregate identifiers now go through `sqlalchemy.column()` instead of string concatenation [#1637](https://github.com/collerek/ormar/pull/1637)
* Fix the `mkdocs` deployment workflow [#1638](https://github.com/collerek/ormar/pull/1638)

## 0.24.0

### ✨ Features

* Add `on_update` option to fields to customize SQL `ON UPDATE` behavior - thanks @vvanglro [#1273](https://github.com/collerek/ormar/pull/1273)
* Allow overriding auto-generated foreign key constraint names via `fk_name` parameter on `ormar.ForeignKey`, useful when the generated name exceeds the database's identifier length limit - thanks @nikelborm [#849](https://github.com/collerek/ormar/pull/849)
* Forward `autoincrement` property from ormar field to the underlying SQLAlchemy column, enabling DDL with manually managed integer primary keys - thanks @smuething [#674](https://github.com/collerek/ormar/pull/674)

### 🐛 Fixes

* Run standalone queries under AUTOCOMMIT isolation to remove the per-query `BEGIN`/`COMMIT` round-trip introduced in 0.22.0. Restores (and exceeds) 0.21-era performance on per-row CRUD and single-row reads while keeping explicit `database.transaction()` and savepoints working. `bulk_update` and `iterate` are internally wrapped in an explicit transaction so their batch-commit and server-side-cursor semantics are preserved [#1629](https://github.com/collerek/ormar/discussions/1629) [#1635](https://github.com/collerek/ormar/pull/1635)

## 0.23.1

### ‼️🚨 High vulnerability fixed – please upgrade ASAP

* In this version of ormar a high severity vulnerability (CVE-2026-27953) in model initialization was patched. The vulnerability allowed injection of `__pk_only__` and `__excluded__` parameters through user-supplied `**kwargs` (e.g. JSON request bodies). Passing `__pk_only__=True` bypassed all Pydantic validation, and `__excluded__` could nullify arbitrary fields. Thanks @Mistz1 for reporting!
* Affected versions:
  * All versions prior to `0.23.1`

## 0.23.0

### ‼️🚨 Critical vulnerability fixed – please upgrade ASAP

* In this version of ormar the critical vulnerability (`CVE-2026-26198`) in aggregate functions was patched - thanks @AAtomical for reporting. The vulnerability was caused by the way ormar generated SQL queries for aggregate functions, allowing arbitrary SQL execution through user input.
* Affected versions:
  * `0.9.9 - 0.12.2`
  * `0.20.0b1 - 0.22.0 (latest)`

### ✨ Breaking changes

* Drop support for Python 3.9

### 🐛 Fixes

* Fix selecting data with nested models with json fields [#1530](https://github.com/collerek/ormar/pull/1530)
* Fix prefetching JSON list field throwing TypeError - thanks @jannyware-inc [#1402](https://github.com/collerek/ormar/pull/1402)


## 0.22.0

### ✨ Breaking changes

* **Migration from `databases` library to native async SQLAlchemy**

    Version 0.22.0 migrates from the `databases` library to native async SQLAlchemy using ormar's `DatabaseConnection` wrapper. This provides better integration with SQLAlchemy's async ecosystem and improved transaction handling and avoid dependency on archived `databases` library.

* **Import changes**

    Replace `databases` import with `DatabaseConnection` from ormar:

    ```python
    # ormar < 0.22
    import databases
    database = databases.Database("sqlite:///db.sqlite")

    # ormar >= 0.22
    from ormar import DatabaseConnection
    database = DatabaseConnection("sqlite+aiosqlite:///db.sqlite")
    ```

* **Database URLs require async drivers**

    Database connection strings must now use async-compatible drivers:

    - SQLite: `sqlite+aiosqlite://` (not `sqlite://`)
    - PostgreSQL: `postgresql+asyncpg://` (not `postgresql://`)
    - MySQL: `mysql+aiomysql://` (not `mysql://`)

    ```python
    # ormar < 0.22
    database = databases.Database("sqlite:///db.sqlite")

    # ormar >= 0.22
    database = DatabaseConnection("sqlite+aiosqlite:///db.sqlite")
    ```

* **Engine parameter removed from OrmarConfig**

    The `engine` parameter is no longer needed in `OrmarConfig` - it's created internally by `DatabaseConnection`:

    ```python
    # ormar < 0.22
    import databases
    import sqlalchemy

    database = databases.Database("sqlite:///db.sqlite")
    engine = sqlalchemy.create_engine("sqlite:///db.sqlite")

    base_ormar_config = ormar.OrmarConfig(
        database=database,
        metadata=sqlalchemy.MetaData(),
        engine=engine,  # <- No longer needed
    )

    # ormar >= 0.22
    from ormar import DatabaseConnection
    import sqlalchemy

    database = DatabaseConnection("sqlite+aiosqlite:///db.sqlite")

    base_ormar_config = ormar.OrmarConfig(
        database=database,
        metadata=sqlalchemy.MetaData(),
        # engine is created internally
    )
    ```

* **Table creation requires sync engine**

    When using `metadata.create_all()`, you must create a separate sync engine:

    ```python
    # ormar >= 0.22
    import sqlalchemy
    from ormar import DatabaseConnection

    DATABASE_URL = "sqlite+aiosqlite:///db.sqlite"
    database = DatabaseConnection(DATABASE_URL)
    metadata = sqlalchemy.MetaData()

    # Create a sync engine for table creation
    sync_engine = sqlalchemy.create_engine(
        DATABASE_URL.replace('+aiosqlite', '')
    )
    metadata.create_all(sync_engine)
    ```

### ✨ Features

* **Improved transaction handling**

    Transactions now use context variables and SQLAlchemy savepoints for better nested transaction support:

    ```python
    # Nested transactions with automatic savepoints
    async with database.transaction():
        await Model1.objects.create(...)

        async with database.transaction():  # Uses savepoint
            await Model2.objects.create(...)
    ```

* **Enhanced testing support**

    The `force_rollback` parameter for transactions makes testing easier. Like in databases `force_rollback` can also be used with DatabaseConnection directly to use one global transaction.

    ```python
    async with database.transaction(force_rollback=True):
        # Your test code - will rollback even on success
        await Model.objects.create(...)
    ```

### 💬 Other

* Improved pyright support - thanks @MaximSrour - [#1491](https://github.com/collerek/ormar/pull/1491)


## 0.21.0

### ✨ Breaking changes

* Drop support for Python 3.8
* Remove the possibility to exclude parents' fields in children models (discouraged as bad practice anyway)
* Add support for Sqlalchemy 2.0 and drop for 1.4

### 💬 Other
* Bump dependencies to newer versions: among others pydantic, databases and fastapi
* Move setuptools to dev dependencies
* Solve vulnerabilities in dependencies


### 🐛 Fixes

* Fix mutable default argument in translate list to dict  - thanks @cadlagtrader [#1382](https://github.com/collerek/ormar/pull/1382)
* Fix fastapi docs - thanks @inktrap [#1362](https://github.com/collerek/ormar/pull/1362)
* Fix clashing many to many fields names [#1407](https://github.com/collerek/ormar/pull/1407)

### 💬 Other
* Add official support for python 3.12 - thanks @ChristopherMacGown [#1395](https://github.com/collerek/ormar/pull/1395)
* Unpin pydantic allowing pydantic versions <2.9.0 - thanks @camillol [#1388](https://github.com/collerek/ormar/pull/1388)


## 0.20.2

### 🐛 Fixes

* Fix mutable default argument in translate list to dict  - thanks @cadlagtrader [#1382](https://github.com/collerek/ormar/pull/1382)
* Fix fastapi docs - thanks @inktrap [#1362](https://github.com/collerek/ormar/pull/1362)
* Fix clashing many to many fields names [#1407](https://github.com/collerek/ormar/pull/1407)

### 💬 Other
* Add official support for python 3.12 - thanks @ChristopherMacGown [#1395](https://github.com/collerek/ormar/pull/1395)
* Unpin pydantic allowing pydantic versions <2.9.0 - thanks @camillol [#1388](https://github.com/collerek/ormar/pull/1388)


# Release notes

## 0.20.1

### ✨ Breaking changes

* Note that this is the first non-beta release of ormar with support for Pydantic v2. Check release notes for 0.20.0 and https://collerek.github.io/ormar/0.20.0b1/migration/

### 🐛 Fixes

* Fix merging same target models when using `select_related` with `prefetch_related` [#906](https://github.com/collerek/ormar/issues/906)
* Fix saving related with pk only models [#812](https://github.com/collerek/ormar/issues/812)
* Fix adding the same relation multiple times corrupting relation cache [#1335](https://github.com/collerek/ormar/issues/1335)

### ✨ Features

* Allow adding indexed on foreign keys by @cmflynn [#1276](https://github.com/collerek/ormar/pull/1276)

### 💬 Other
* Some docs fixes by @Chaoyingz, thanks!



## 0.20.0

### ✨ Breaking changes
* `ormar` Model configuration

    Instead of defining a `Meta` class now each of the ormar models require an ormar_config parameter that is an instance of the `OrmarConfig` class. Note that the attribute must be named `ormar_config` and be an instance of the config class.

    ```python
    import databases
    import ormar
    import sqlalchemy

    database = databases.Database("sqlite:///db.sqlite")
    metadata = sqlalchemy.MetaData()

    # ormar < 0.20
    class Album(ormar.Model):
        class Meta:
            database = database
            metadata = metadata
            tablename = "albums"


        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        favorite: bool = ormar.Boolean(default=False)

    # ormar >= 0.20
    class AlbumV20(ormar.Model):
        ormar_config = ormar.OrmarConfig(
            database=database,
            metadata=metadata,
            tablename="albums_v20"
        )

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        favorite: bool = ormar.Boolean(default=False)
    ```

* `OrmarConfig` api/ parameters

    The `ormar_config` expose the same set of settings as `Meta` class used to provide. That means that you can use any of the following parameters initializing the config:

    ```python
    metadata: Optional[sqlalchemy.MetaData]
    database: Optional[databases.Database]
    engine: Optional[sqlalchemy.engine.Engine]
    tablename: Optional[str]
    order_by: Optional[List[str]]
    abstract: bool
    queryset_class: Type[QuerySet]
    extra: Extra
    constraints: Optional[List[ColumnCollectionConstraint]]
    ```

* `BaseMeta` equivalent - best practice

    Note that to reduce the duplication of code and ease of development it's still recommended to create a base config and provide each of the models with a copy. OrmarConfig provides a convenient `copy` method for that purpose.

    The `copy` method accepts the same parameters as `OrmarConfig` init, so you can overwrite if needed, but by default it will return already existing attributes, except for: `tablename`, `order_by` and `constraints` which by default are cleared.

    ```python hl_lines="5-8 11 20"
    import databases
    import ormar
    import sqlalchemy

    base_ormar_config = ormar.OrmarConfig(
        database=databases.Database("sqlite:///db.sqlite"),
        metadata=sqlalchemy.MetaData()
    )

    class AlbumV20(ormar.Model):
        ormar_config = base_ormar_config.copy(
            tablename="albums_v20"
        )

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)


    class TrackV20(ormar.Model):
        ormar_config = base_ormar_config.copy(
            tablename="tracks_v20"
        )

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
    ```

* `choices` Field parameter is no longer supported.

    Before version 0.20 you could provide `choices` parameter to any existing ormar Field to limit the accepted values. This functionality was dropped, and you should use `ormar.Enum` field that was designed for this purpose. If you want to keep the database field type (i.e. an Integer field) you can always write a custom validator.

    ```python
    import databases
    import ormar
    import sqlalchemy

    database = databases.Database("sqlite:///db.sqlite")
    metadata = sqlalchemy.MetaData()

    # ormar < 0.20
    class Artist(ormar.Model):
        class Meta:
            database = database
            metadata = metadata


        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        country: str = ormar.String(default=False, max_length=50, choices=["UK", "US", "Vietnam", "Colombia"])

    # ormar >= 0.20
    from enum import Enum

    class Country(str, Enum):
        UK = "UK"
        US = "US"
        VIETNAM = "Vietnam"
        COLOMBIA = "Colombia"

    class ArtistV20(ormar.Model):
        ormar_config = ormar.OrmarConfig(
            database=database,
            metadata=metadata,
            tablename="artists_v20"
        )

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        country: Country = ormar.Enum(enum_class=Country)
    ```


* `pydantic_only` Field parameter is no longer supported

    `pydantic_only` fields were already deprecated and are removed in v 0.20. Ormar allows defining pydantic fields as in ordinary pydantic model.

    ```python
    import databases
    import ormar
    import sqlalchemy

    database = databases.Database("sqlite:///db.sqlite")
    metadata = sqlalchemy.MetaData()

    # ormar < 0.20
    class Dish(ormar.Model):
        class Meta:
            database = database
            metadata = metadata
            tablename = "dishes"


        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        cook: str = ormar.String(max_length=40, pydantic_only=True, default="sam")

    # ormar >= 0.20
    class DishV20(ormar.Model):
        ormar_config = ormar.OrmarConfig(
            database=database,
            metadata=metadata,
            tablename="dishes_v20"
        )

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        cook: str = "sam"  # this is normal pydantic field
    ```

* `property_field` decorator is no longer supported

    `property_field` decorator was used to provide a way to pass calculated fields that were included in dictionary/ serialized json representation of the model. Version 2.X of pydantic introduced such a possibility, so you should now switch to the one native to the pydantic.

    ```python
    import databases
    import ormar
    import sqlalchemy
    import pydantic

    database = databases.Database("sqlite:///db.sqlite")
    metadata = sqlalchemy.MetaData()

    # ormar < 0.20
    class Employee(ormar.Model):
        class Meta:
            database = database
            metadata = metadata


        id: int = ormar.Integer(primary_key=True)
        first_name: str = ormar.String(max_length=100)
        last_name: str = ormar.String(max_length=100)

        @ormar.property_field()
        def full_name(self) -> str:
            return f"{self.first_name} {self.last_name}"

    # ormar >= 0.20
    class EmployeeV20(ormar.Model):
        ormar_config = ormar.OrmarConfig(
            database=database,
            metadata=metadata,
        )

        id: int = ormar.Integer(primary_key=True)
        first_name: str = ormar.String(max_length=100)
        last_name: str = ormar.String(max_length=100)

        @pydantic.computed_field()
        def full_name(self) -> str:
            return f"{self.first_name} {self.last_name}"
    ```

* Deprecated methods

    All methods listed below are deprecated and will be removed in version 0.30 of `ormar`.

    * `dict()` becomes the `model_dump()`

    ```python
    import databases
    import ormar
    import sqlalchemy

    database = databases.Database("sqlite:///db.sqlite")
    metadata = sqlalchemy.MetaData()

    class Album(ormar.Model):
        ormar_config = ormar.OrmarConfig(
            database=database,
            metadata=metadata,
            tablename="albums"
        )

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        favorite: bool = ormar.Boolean(default=False)

    album = Album(name="Dark Side of the Moon")

    # ormar < 0.20
    album_dict = album.dict()

    # ormar >= 0.20
    new_album_dict = album.model_dump()
    ```

    Note that parameters remain the same i.e. `include`, `exclude` etc.

    * `json()` becomes the `model_dump_json()`

      ```python
      import databases
      import ormar
      import sqlalchemy

      database = databases.Database("sqlite:///db.sqlite")
      metadata = sqlalchemy.MetaData()

      class Album(ormar.Model):
          ormar_config = ormar.OrmarConfig(
              database=database,
              metadata=metadata,
              tablename="albums"
          )

          id: int = ormar.Integer(primary_key=True)
          name: str = ormar.String(max_length=100)
          favorite: bool = ormar.Boolean(default=False)

      album = Album(name="Dark Side of the Moon")

      # ormar < 0.20
      album_json= album.json()

      # ormar >= 0.20
      new_album_dict = album.model_dump_json()
      ```

      Note that parameters remain the same i.e. `include`, `exclude` etc.

    * `construct()` becomes the `model_construct()`

    ```python
    import databases
    import ormar
    import sqlalchemy

    database = databases.Database("sqlite:///db.sqlite")
    metadata = sqlalchemy.MetaData()

    class Album(ormar.Model):
        ormar_config = ormar.OrmarConfig(
            database=database,
            metadata=metadata,
            tablename="albums"
        )

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        favorite: bool = ormar.Boolean(default=False)

    params = {
        "name": "Dark Side of the Moon",
        "favorite": True,
    }
    # ormar < 0.20
    album = Album.construct(**params)

    # ormar >= 0.20
    album = Album.model_construct(**params)
    ```

    To read more about construct please refer to `pydantic` documentation.


##0.12.2

###✨ Features
* Bump support for `FastAPI` up to the newest version (0.97.0) [#1110](https://github.com/collerek/ormar/pull/1110)
* Add support and tests for `Python 3.11` [#1110](https://github.com/collerek/ormar/pull/1110)


##0.12.1

###✨ Features
* Massive performance improvements in area of loading the models due to recursive loads and caching of the models and related models. (by @erichaydel - thanks!) [#853](https://github.com/collerek/ormar/pull/948)

###💬 Internals
* Benchmarks for comparing performance effect of implemented changes in regard of trends (again, by @erichaydel - thanks!) [#853](https://github.com/collerek/ormar/pull/948)


##0.12.0

###✨ Breaking Changes

* `Queryset.bulk_create` will now raise `ModelListEmptyError` on empty list of models (by @ponytailer - thanks!) [#853](https://github.com/collerek/ormar/pull/853)

###✨ Features
* `Model.upsert()` now handles a flag `__force_save__`: `bool` that allow upserting the models regardless of the fact if they have primary key set or not. Note that setting this flag will cause two queries for each upserted model -> `get` to check if model exists and later `update/insert` accordingly. [#889](https://github.com/collerek/ormar/pull/853)

###🐛 Fixes

* Fix for empty relations breaking `construct` method (by @Abdeldjalil-H - thanks!) [#870](https://github.com/collerek/ormar/issues/870)
* Fix save related not saving models with already set pks (including uuid) [#885](https://github.com/collerek/ormar/issues/885)
* Fix for wrong relations exclusions depending on the order of exclusions [#779](https://github.com/collerek/ormar/issues/779)
* Fix `property_fields` not being inherited properly [#774](https://github.com/collerek/ormar/issues/774)

##0.11.3

###✨ Features

* Document `onupdate` and `ondelete` referential actions in `ForeignKey` and provide `ReferentialAction` enum to specify the behavior of the relationship (by @SepehrBazyar - thanks!) [#724](https://github.com/collerek/ormar/issues/724)
* Add `CheckColumn` to supported constraints in models Meta (by @SepehrBazyar - thanks!) [#729](https://github.com/collerek/ormar/issues/729)

###🐛 Fixes

* Fix limiting query result to 0 should return empty list (by @SepehrBazyar - thanks!) [#766](https://github.com/collerek/ormar/issues/713)

###💬 Other

* Add dark mode to docs (by @SepehrBazyar - thanks!) [#717](https://github.com/collerek/ormar/pull/717)
* Update aiomysql dependency [#778](https://github.com/collerek/ormar/issues/778)


##0.11.2

###🐛 Fixes

* Fix database drivers being required, while they should be optional [#713](https://github.com/collerek/ormar/issues/713)
* Fix boolean field problem in `limit` queries in postgres without `limit_raw_sql` flag [#704](https://github.com/collerek/ormar/issues/704)
* Fix enum_class spilling to schema causing errors in OpenAPI [#699](https://github.com/collerek/ormar/issues/699)

##0.11.1

###🐛 Fixes

* Fix deepcopy issues introduced in pydantic 1.9 [#685](https://github.com/collerek/ormar/issues/685)

##0.11.0

###✨ Breaking Changes

* Dropped support for python 3.6
* `Queryset.get_or_create` returns now a tuple with model and bool value indicating if the model was created (by @MojixCoder - thanks!) [#554](https://github.com/collerek/ormar/pull/554)
* `Queryset.count()` now counts the number of distinct parent model rows by default, counting all rows is possible by setting `distinct=False` (by @erichaydel - thanks) [#588](https://github.com/collerek/ormar/pull/588)

###✨ Features

* Added support for python 3.10

###🐛 Fixes

* Fix inconsistent `JSON` fields behaviour in `save` and `bulk_create` [#584](https://github.com/collerek/ormar/issues/584)
* Fix maximum recursion error [#580](https://github.com/collerek/ormar/pull/580)


##0.10.25

###✨ Features

* Add `queryset_class` option to `Model.Meta` that allows you to easily swap `QuerySet` for your Model (by @ponytailer - thanks!) [#538](https://github.com/collerek/ormar/pull/538)
* Allow passing extra `kwargs` to `IndexColumns` that will be passed to sqlalchemy `Index` (by @zevisert - thanks) [#575](https://github.com/collerek/ormar/pull/538)

###🐛 Fixes

* Fix nullable setting on `JSON` fields [#529](https://github.com/collerek/ormar/issues/529)
* Fix bytes/str mismatch in bulk operations when using orjson instead of json (by @ponytailer - thanks!) [#538](https://github.com/collerek/ormar/pull/538)

##0.10.24

###✨ Features

* Add `post_bulk_update` signal (by @ponytailer - thanks!) [#524](https://github.com/collerek/ormar/pull/524)

###🐛 Fixes

* Fix support for `pydantic==1.9.0` [#502](https://github.com/collerek/ormar/issues/502)
* Fix timezone issues with datetime [#504](https://github.com/collerek/ormar/issues/504)
* Remove literal binds in query generation to unblock postgres arrays [#/tophat/ormar-postgres-extensions/9](https://github.com/tophat/ormar-postgres-extensions/pull/9)
* Fix bulk update for `JSON` fields [#519](https://github.com/collerek/ormar/issues/519)

###💬 Other

* Improve performance of `bulk_create` by bypassing `databases` `execute_many` suboptimal implementation. (by @Mng-dev-ai thanks!) [#520](https://github.com/collerek/ormar/pull/520)
* Bump min. required `databases` version to `>=5.4`.

##0.10.23

###✨ Features

* Add ability to pass `comment` to sqlalchemy when creating a column [#485](https://github.com/collerek/ormar/issues/485)

###🐛 Fixes

* Fix `LargeBinary` fields that can be nullable [#409](https://github.com/collerek/ormar/issues/409)
* Make `ormar.Model` pickable [#413](https://github.com/collerek/ormar/issues/413)
* Make `first()` and `get()` without arguments respect ordering of main model set by user, fallback to primary key (asc, and desc respectively) [#453](https://github.com/collerek/ormar/issues/453)
* Fix improper quoting of non-aliased join `on` clauses in postgress [#455](https://github.com/collerek/ormar/issues/455)

##0.10.22

###🐛 Fixes

* Hot fix for validators not being inherited when parent `ormar` model was set [#365](https://github.com/collerek/ormar/issues/365)


##0.10.21

###🐛 Fixes

* Add `ormar` implementation of `construct` classmethod that allows to build `Model` instances without validating the input to speed up the whole flow, if your data is already validated [#318](https://github.com/collerek/ormar/issues/318)
* Fix for "inheriting" field validators from `ormar` model when newly created pydanic model is generated with `get_pydantic` [#365](https://github.com/collerek/ormar/issues/365)

##0.10.20

###✨ Features

* Add `extra` parameter in `Model.Meta` that accepts `Extra.ignore` and `Extra.forbid` (default) and either ignores the extra fields passed to `ormar` model or raises an exception if one is encountered [#358](https://github.com/collerek/ormar/issues/358)

###🐛 Fixes

* Allow `None` if field is nullable and have choices set [#354](https://github.com/collerek/ormar/issues/354)
* Always set `primary_key` to `not null` regardless of `autoincrement` and explicit `nullable` setting to avoid problems with migrations [#348](https://github.com/collerek/ormar/issues/348)

##0.10.19

###✨ Features

* Add support for multi-column non-unique `IndexColumns` in `Meta.constraints` [#307](https://github.com/collerek/ormar/issues/307)
* Add `sql_nullable` field attribute that allows to set different nullable setting for pydantic model and for underlying sql column [#308](https://github.com/collerek/ormar/issues/308)

###🐛 Fixes

* Enable caching of relation map to increase performance [#337](https://github.com/collerek/ormar/issues/337)
* Clarify and fix documentation in regard of nullable fields [#339](https://github.com/collerek/ormar/issues/339)

###💬 Other

* Bump supported `databases` version to `<=5.2`.



##0.10.18

###🐛 Fixes

* Fix order of fields in pydantic models [#328](https://github.com/collerek/ormar/issues/328)
* Fix databases 0.5.0 support [#142](https://github.com/collerek/ormar/issues/142)

##0.10.17

###✨ Features

* Allow overwriting the default pydantic type for model fields [#312](https://github.com/collerek/ormar/issues/312)
* Add support for `sqlalchemy` >=1.4 (requires `databases` >= 0.5.0) [#142](https://github.com/collerek/ormar/issues/142)

##0.10.16

###✨ Features

* Allow passing your own pydantic `Config` to `ormar.Model` that will be merged with the default one by @naturalethic (thanks!) [#285](https://github.com/collerek/ormar/issues/285)
* Add `SmallInteger` field type by @ProgrammerPlus1998 (thanks!) [#297](https://github.com/collerek/ormar/pull/297)


###🐛 Fixes

* Fix generating openapi schema by removing obsolete pydantic field parameters that were directly exposed in schema [#291](https://github.com/collerek/ormar/issues/291)
* Fix unnecessary warning for auto generated through models [#295](https://github.com/collerek/ormar/issues/295)



##0.10.15

###🐛 Fixes

* Fix generating pydantic models tree with nested models (by @pawamoy - thanks!) [#278](https://github.com/collerek/ormar/issues/278)
* Fix missing f-string in warning about missing primary key field [#274](https://github.com/collerek/ormar/issues/274)
* Fix passing foreign key value as relation (additional guard, fixed already in the latest release) [#270](https://github.com/collerek/ormar/issues/270)


##0.10.14

###✨ Features

* Allow passing `timezone:bool = False` parameter to `DateTime` and `Time` fields for timezone aware database columns [#264](https://github.com/collerek/ormar/issues/264)
* Allow passing datetime, date and time for filter on `DateTime`, `Time` and `Date` fields to allow filtering by datetimes instead of converting the value to string [#79](https://github.com/collerek/ormar/issues/79)

###🐛 Fixes

* Fix dependencies from `psycopg2` to `psycopg2-binary` [#255](https://github.com/collerek/ormar/issues/255)


##0.10.13

###✨ Features

* Allow passing field accessors in `select_related` and `prefetch_related` aka. python style `select_related` [#225](https://github.com/collerek/ormar/issues/225).
  * Previously:
  ```python
    await Post.objects.select_related(["author", "categories"]).get()
    await Author.objects.prefetch_related("posts__categories").get()
  ```
  * Now also:
  ```python
    await Post.objects.select_related([Post.author, Post.categories]).get()
    await Author.objects.prefetch_related(Author.posts.categories).get()
  ```

###🐛 Fixes

* Fix overwriting default value for inherited primary key [#253](https://github.com/collerek/ormar/issues/253)

##0.10.12

###🐛 Fixes

* Fix `QuerySet.create` method not using init (if custom provided) [#245](https://github.com/collerek/ormar/issues/245)
* Fix `ForwardRef` `ManyToMany` relation setting wrong pydantic type [#250](https://github.com/collerek/ormar/issues/250)


##0.10.11

###✨ Features

* Add `values` and `values_list` to `QuerySet` and `QuerysetProxy` that allows to return raw data from query [#223](https://github.com/collerek/ormar/issues/223).
  * Allow returning list of tuples or list of dictionaries from a query
  * Skips parsing the data to ormar model so skips also the validation
  * Allow excluding models in between in chain of relations, so you can extract only needed columns
  * `values_list` allows you to flatten the result if you extract only one column.

###🐛 Fixes

* Fix creation of auto through model for m2m relation with ForwardRef [#226](https://github.com/collerek/ormar/issues/226)

##0.10.10

###✨ Features

* Add [`get_pydantic`](https://collerek.github.io/ormar/models/methods/#get_pydantic) flag that allows you to auto generate equivalent pydantic models tree from ormar.Model. This newly generated model tree can be used in requests and responses to exclude fields you do not want to include in the data.
* Add [`exclude_parent_fields`](https://collerek.github.io/ormar/models/inheritance/#exclude_parent_fields) parameter to model Meta that allows you to exclude fields from parent models during inheritance. Note that best practice is to combine models and mixins but if you have many similar models and just one that differs it might be useful tool to achieve that.

###🐛 Fixes

* Fix is null filter with pagination and relations (by @erichaydel) [#214](https://github.com/collerek/ormar/issues/214)
* Fix not saving child object on reverse side of the relation if not saved before [#216](https://github.com/collerek/ormar/issues/216)


###💬 Other

* Expand [fastapi](https://collerek.github.io/ormar/fastapi) part of the documentation to show samples of using ormar in requests and responses in fastapi.
* Improve the docs in regard of `default`, `ForeignKey.add` etc.

##0.10.9

###Important security fix

* Update pin for pydantic to fix security vulnerability [CVE-2021-29510](https://github.com/samuelcolvin/pydantic/security/advisories/GHSA-5jqp-qgf6-3pvh)

You are advised to update to version of pydantic that was patched. In 0.10.9 ormar excludes versions with vulnerability in pinned dependencies.

###🐛 Fixes

* Fix OpenAPi schema for LargeBinary [#204](https://github.com/collerek/ormar/issues/204)

##0.10.8

###🐛 Fixes

* Fix populating default values in pk_only child models [#202](https://github.com/collerek/ormar/issues/202)
* Fix mypy for LargeBinary fields with base64 str representation [#199](https://github.com/collerek/ormar/issues/199)
* Fix OpenAPI schema format for LargeBinary fields with base64 str representation [#199](https://github.com/collerek/ormar/issues/199)
* Fix OpenAPI choices encoding for LargeBinary fields with base64 str representation

##0.10.7

###✨ Features

* Add `exclude_primary_keys: bool = False` flag to `dict()` method that allows to exclude all primary key columns in the resulting dictionaru. [#164](https://github.com/collerek/ormar/issues/164)
* Add `exclude_through_models: bool = False` flag to `dict()` that allows excluding all through models from `ManyToMany` relations [#164](https://github.com/collerek/ormar/issues/164)
* Add `represent_as_base64_str: bool = False` parameter that allows conversion of bytes `LargeBinary` field to base64 encoded string. String is returned in `dict()`, on access to attribute and string is converted to bytes on setting. Data in database is stored as bytes. [#187](https://github.com/collerek/ormar/issues/187)
* Add `pk` alias to allow field access by `Model.pk` in filters and order by clauses (python style)

###🐛 Fixes

* Remove default `None` option for `max_length` for `LargeBinary` field [#186](https://github.com/collerek/ormar/issues/186)
* Remove default `None` option for `max_length` for `String` field

###💬 Other

* Provide a guide and samples of `dict()` parameters in the [docs](https://collerek.github.io/ormar/models/methods/)
* Major refactor of getting/setting attributes from magic methods into descriptors -> noticeable performance improvement

##0.10.6

###✨ Features

* Add `LargeBinary(max_length)` field type [#166](https://github.com/collerek/ormar/issues/166)
* Add support for normal pydantic fields (including Models) instead of `pydantic_only` attribute which is now deprecated [#160](https://github.com/collerek/ormar/issues/160). Pydantic fields should be declared normally as in pydantic model next to ormar fields, note that (obviously) `ormar` does not save and load the value for this field in database that mean that **ONE** of the following has to be true:

    * pydantic field declared on ormar model has to be `Optional` (defaults to None)
    * pydantic field has to have a default value set
    * pydantic field has `default_factory` function set
    * ormar.Model with pydantic field has to overwrite `__init__()` and provide the value there

    If none of the above `ormar` (or rather pydantic) will fail during loading data from the database, with missing required value for declared pydantic field.
* Ormar provides now a meaningful examples in openapi schema, including nested models. The same algorithm is used to iterate related models without looks as with `dict()` and `select/load_all`. Examples appear also in `fastapi`. [#157](https://github.com/collerek/ormar/issues/157)

###🐛 Fixes

* By default `pydantic` is not validating fields during assignment, which is not a desirable setting for an ORM, now all `ormar.Models` have validation turned-on during assignment (like `model.column = 'value'`)

###💬 Other

* Add connecting to the database in QuickStart in readme [#180](https://github.com/collerek/ormar/issues/180)
* OpenAPI schema does no longer include `ormar.Model` docstring as description, instead just model name is provided if you do not provide your own docstring.
* Some performance improvements.

##0.10.5

###🐛 Fixes

* Fix bug in `fastapi-pagination` [#73](https://github.com/uriyyo/fastapi-pagination/issues/73)
* Remove unnecessary `Optional` in `List[Optional[T]]` in return value for `QuerySet.all()` and `Querysetproxy.all()` return values [#174](https://github.com/collerek/ormar/issues/174)
* Run tests coverage publish only on internal prs instead of all in github action.

##0.10.4

###✨ Features

* Add **Python style** to `filter` and `order_by` with field access instead of dunder separated strings. [#51](https://github.com/collerek/ormar/issues/51)
  * Accessing a field with attribute access (chain of dot notation) can be used to construct `FilterGroups` (`ormar.and_` and `ormar.or_`)
  * Field access overloads set of python operators and provide a set of functions to allow same functionality as with dunder separated param names in `**kwargs`, that means that querying from sample model `Track` related to model `Album` now you have more options:
    * exact - exact match to value, sql `column = <VALUE>`
       * OLD: `album__name__exact='Malibu'`
       * NEW: can be also written as `Track.album.name == 'Malibu`
    * iexact - exact match sql `column = <VALUE>` (case insensitive)
       * OLD: `album__name__iexact='malibu'`
       * NEW: can be also written as `Track.album.name.iexact('malibu')`
    * contains - sql `column LIKE '%<VALUE>%'`
       * OLD: `album__name__contains='Mal'`
       * NEW: can be also written as `Track.album.name % 'Mal')`
       * NEW: can be also written as `Track.album.name.contains('Mal')`
    * icontains - sql `column LIKE '%<VALUE>%'` (case insensitive)
       * OLD: `album__name__icontains='mal'`
       * NEW: can be also written as `Track.album.name.icontains('mal')`
    * in - sql ` column IN (<VALUE1>, <VALUE2>, ...)`
       * OLD: `album__name__in=['Malibu', 'Barclay']`
       * NEW: can be also written as `Track.album.name << ['Malibu', 'Barclay']`
       * NEW: can be also written as `Track.album.name.in_(['Malibu', 'Barclay'])`
    * isnull - sql `column IS NULL` (and sql `column IS NOT NULL`)
       * OLD: `album__name__isnull=True` (isnotnull `album__name__isnull=False`)
       * NEW: can be also written as `Track.album.name >> None`
       * NEW: can be also written as `Track.album.name.isnull(True)`
       * NEW: not null can be also written as `Track.album.name.isnull(False)`
       * NEW: not null can be also written as `~(Track.album.name >> None)`
       * NEW: not null can be also written as `~(Track.album.name.isnull(True))`
    * gt - sql `column > <VALUE>` (greater than)
       * OLD: `position__gt=3`
       * NEW: can be also written as `Track.album.name > 3`
    * gte - sql `column >= <VALUE>` (greater or equal than)
       * OLD: `position__gte=3`
       * NEW: can be also written as `Track.album.name >= 3`
    * lt - sql `column < <VALUE>` (lower than)
       * OLD: `position__lt=3`
       * NEW: can be also written as `Track.album.name < 3`
    * lte - sql `column <= <VALUE>` (lower equal than)
       * OLD: `position__lte=3`
       * NEW: can be also written as `Track.album.name <= 3`
    * startswith - sql `column LIKE '<VALUE>%'` (exact start match)
       * OLD: `album__name__startswith='Mal'`
       * NEW: can be also written as `Track.album.name.startswith('Mal')`
    * istartswith - sql `column LIKE '<VALUE>%'` (case insensitive)
       * OLD: `album__name__istartswith='mal'`
       * NEW: can be also written as `Track.album.name.istartswith('mal')`
    * endswith - sql `column LIKE '%<VALUE>'` (exact end match)
       * OLD: `album__name__endswith='ibu'`
       * NEW: can be also written as `Track.album.name.endswith('ibu')`
    * iendswith - sql `column LIKE '%<VALUE>'` (case insensitive)
       * OLD: `album__name__iendswith='IBU'`
       * NEW: can be also written as `Track.album.name.iendswith('IBU')`
* You can provide `FilterGroups` not only in `filter()` and `exclude()` but also in:
  * `get()`
  * `get_or_none()`
  * `get_or_create()`
  * `first()`
  * `all()`
  * `delete()`
* With `FilterGroups` (`ormar.and_` and `ormar.or_`) you can now use:
  * `&` - as `and_` instead of next level of nesting
  * `|` - as `or_' instead of next level of nesting
  * `~` - as negation of the filter group
* To combine groups of filters into one set of conditions use `&` (sql `AND`) and `|` (sql `OR`)
  ```python
  # Following queries are equivalent:
  # sql: ( product.name = 'Test'  AND  product.rating >= 3.0 )

  # ormar OPTION 1 - OLD one
  Product.objects.filter(name='Test', rating__gte=3.0).get()

  # ormar OPTION 2 - OLD one
  Product.objects.filter(ormar.and_(name='Test', rating__gte=3.0)).get()

  # ormar OPTION 3 - NEW one (field access)
  Product.objects.filter((Product.name == 'Test') & (Product.rating >=3.0)).get()
  ```
* Same applies to nested complicated filters
  ```python
  # Following queries are equivalent:
  # sql: ( product.name = 'Test' AND product.rating >= 3.0 )
  #       OR (categories.name IN ('Toys', 'Books'))

  # ormar OPTION 1 - OLD one
  Product.objects.filter(ormar.or_(
                            ormar.and_(name='Test', rating__gte=3.0),
                            categories__name__in=['Toys', 'Books'])
                        ).get()

  # ormar OPTION 2 - NEW one (instead of nested or use `|`)
  Product.objects.filter(
                        ormar.and_(name='Test', rating__gte=3.0) |
                        ormar.and_(categories__name__in=['Toys', 'Books'])
                        ).get()

  # ormar OPTION 3 - NEW one (field access)
  Product.objects.filter(
                        ((Product.name='Test') & (Product.rating >= 3.0)) |
                        (Product.categories.name << ['Toys', 'Books'])
                        ).get()
  ```
* Now you can also use field access to provide OrderActions to `order_by()`
  * Order ascending:
    * OLD: `Product.objects.order_by("name").all()`
    * NEW: `Product.objects.order_by(Product.name.asc()).all()`
  * Order descending:
    * OLD: `Product.objects.order_by("-name").all()`
    * NEW: `Product.objects.order_by(Product.name.desc()).all()`
  * You can of course also combine different models and many order_bys: `Product.objects.order_by([Product.category.name.asc(), Product.name.desc()]).all()`

### 🐛 Fixes

* Not really a bug but rather inconsistency. Providing a filter with nested model i.e. `album__category__name = 'AA'` is checking if album and category models are included in `select_related()` and if not it's auto-adding them there. The same functionality was not working for `FilterGroups` (`and_` and `or_`), now it works (also for python style filters which return `FilterGroups`).

## 0.10.3

### ✨ Features

* `ForeignKey` and `ManyToMany` now support `skip_reverse: bool = False` flag [#118](https://github.com/collerek/ormar/issues/118). If you set `skip_reverse` flag internally the field is still registered on the other side of the relationship so you can:
  * `filter` by related models fields from reverse model
  * `order_by` by related models fields from reverse model

  But you cannot:
  * access the related field from reverse model with `related_name`
  * even if you `select_related` from reverse side of the model the returned models won't be populated in reversed instance (the join is not prevented so you still can `filter` and `order_by`)
  * the relation won't be populated in `dict()` and `json()`
  * you cannot pass the nested related objects when populating from `dict()` or `json()` (also through `fastapi`). It will be either ignored or raise error depending on `extra` setting in pydantic `Config`.
* `Model.save_related()` now can save whole data tree in once [#148](https://github.com/collerek/ormar/discussions/148) meaning:
  * it knows if it should save main `Model` or related `Model` first to preserve the relation
  * it saves main `Model` if
    * it's not `saved`,
    * has no `pk` value
    * or `save_all=True` flag is set

    in those cases you don't have to split save into two calls (`save()` and `save_related()`)
  * it supports also `ManyToMany` relations
  * it supports also optional `Through` model values for m2m relations
* Add possibility to customize `Through` model relation field names.
  * By default `Through` model relation names default to related model name in lowercase. So in example like this:
    ```python
    ... ## course declaration omitted
    class Student(ormar.Model):
        class Meta:
            database = database
            metadata = metadata

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        courses = ormar.ManyToMany(Course)

    ## will produce default Through model like follows (example simplified)
    class StudentCourse(ormar.Model):
        class Meta:
            database = database
            metadata = metadata
            tablename = "students_courses"

        id: int = ormar.Integer(primary_key=True)
        student = ormar.ForeignKey(Student) ## default name
        course = ormar.ForeignKey(Course)  # default name
    ```
  * To customize the names of fields/relation in Through model now you can use new parameters to `ManyToMany`:
    * `through_relation_name` - name of the field leading to the model in which `ManyToMany` is declared
    * `through_reverse_relation_name` - name of the field leading to the model to which `ManyToMany` leads to

    Example:
    ```python
    ... # course declaration omitted
    class Student(ormar.Model):
        class Meta:
            database = database
            metadata = metadata

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        courses = ormar.ManyToMany(Course,
                                   through_relation_name="student_id",
                                   through_reverse_relation_name="course_id")

    # will produce default Through model like follows (example simplified)
    class StudentCourse(ormar.Model):
        class Meta:
            database = database
            metadata = metadata
            tablename = "students_courses"

        id: int = ormar.Integer(primary_key=True)
        student_id = ormar.ForeignKey(Student) # set by through_relation_name
        course_id = ormar.ForeignKey(Course)  # set by through_reverse_relation_name
    ```

### 🐛 Fixes

* Fix weakref `ReferenceError` error [#118](https://github.com/collerek/ormar/issues/118)
* Fix error raised by Through fields when pydantic `Config.extra="forbid"` is set
* Fix bug with `pydantic.PrivateAttr` not being initialized at `__init__` [#149](https://github.com/collerek/ormar/issues/149)
* Fix bug with pydantic-type `exclude` in `dict()` with `__all__` key not working

### 💬 Other
* Introduce link to `sqlalchemy-to-ormar` auto-translator for models
* Provide links to fastapi ecosystem libraries that support `ormar`
* Add transactions to docs (supported with `databases`)


## 0.10.2

### ✨ Features

* `Model.save_related(follow=False)` now accept also two additional arguments: `Model.save_related(follow=False, save_all=False, exclude=None)`.
  * `save_all:bool` -> By default (so with `save_all=False`) `ormar` only upserts models that are not saved (so new or updated ones), with `save_all=True` all related models are saved, regardless of `saved` status, which might be useful if updated models comes from api call, so are not changed in the backend.
  * `exclude: Union[Set, Dict, None]` -> set/dict of relations to exclude from save, those relation won't be saved even with `follow=True` and `save_all=True`. To exclude nested relations pass a nested dictionary like: `exclude={"child":{"sub_child": {"exclude_sub_child_realtion"}}}`. The allowed values follow the `fields/exclude_fields` (from `QuerySet`) methods schema so when in doubt you can refer to docs in queries -> selecting subset of fields -> fields.
* `Model.update()` method now accepts `_columns: List[str] = None` parameter, that accepts list of column names to update. If passed only those columns will be updated in database. Note that `update()` does not refresh the instance of the Model, so if you change more columns than you pass in `_columns` list your Model instance will have different values than the database!
* `Model.model_dump()` method previously included only directly related models or nested models if they were not nullable and not virtual, now all related models not previously visited without loops are included in `dict()`. This should be not breaking as just more data will be dumped to dict, but it should not be missing.
* `QuerySet.delete(each=False, **kwargs)` previously required that you either pass a `filter` (by `**kwargs` or as a separate `filter()` call) or set `each=True` now also accepts `exclude()` calls that generates NOT filter. So either `each=True` needs to be set to delete whole table or at least one of `filter/exclude` clauses.
* Same thing applies to `QuerySet.update(each=False, **kwargs)` which also previously required that you either pass a `filter` (by `**kwargs` or as a separate `filter()` call) or set `each=True` now also accepts `exclude()` calls that generates NOT filter. So either `each=True` needs to be set to update whole table or at least one of `filter/exclude` clauses.
* Same thing applies to `QuerysetProxy.update(each=False, **kwargs)` which also previously required that you either pass a `filter` (by `**kwargs` or as a separate `filter()` call) or set `each=True` now also accepts `exclude()` calls that generates NOT filter. So either `each=True` needs to be set to update whole table or at least one of `filter/exclude` clauses.

### 🐛 Fixes

* Fix improper relation field resolution in `QuerysetProxy` if fk column has different database alias.
* Fix hitting recursion error with very complicated models structure with loops when calling `dict()`.
* Fix bug when two non-relation fields were merged (appended) in query result when they were not relation fields (i.e. JSON)
* Fix bug when during translation to dict from list the same relation name is used in chain but leads to different models
* Fix bug when bulk_create would try to save also `property_field` decorated methods and `pydantic` fields
* Fix wrong merging of deeply nested chain of reversed relations

### 💬 Other

* Performance optimizations
* Split tests into packages based on tested area

## 0.10.1

### Features

* add `get_or_none(**kwargs)` method to `QuerySet` and `QuerysetProxy`. It is exact equivalent of `get(**kwargs)` but instead of raising `ormar.NoMatch` exception if there is no db record matching the criteria, `get_or_none` simply returns `None`.

### Fixes

* Fix dialect dependent quoting of column and table names in order_by clauses not working properly in postgres.

## 0.10.0

### Breaking

* Dropped supported for long deprecated notation of field definition in which you use ormar fields as type hints i.e. `test_field: ormar.Integger() = None`
* Improved type hints -> `mypy` can properly resolve related models fields (`ForeignKey` and `ManyToMany`) as well as return types of `QuerySet` methods. Those mentioned are now returning proper model (i.e. `Book`) instead or `ormar.Model` type. There is still problem with reverse sides of relation and `QuerysetProxy` methods, to ease type hints now those return `Any`. Partially fixes #112.

### Features

* add `select_all(follow: bool = False)` method to `QuerySet` and `QuerysetProxy`. It is kind of equivalent of the Model's `load_all()` method but can be used directly in a query. By default `select_all()` adds only directly related models, with `follow=True` also related models of related models are added without loops in relations. Note that it's not and end `async` model so you still have to issue `get()`, `all()` etc. as `select_all()` returns a QuerySet (or proxy) like `fields()` or `order_by()`.

### Internals

* `ormar` fields are no longer stored as classes in `Meta.model_fields` dictionary but instead they are stored as instances.

## 0.9.9

### Features
* Add possibility to change default ordering of relations and models.
    * To change model sorting pass `orders_by = [columns]` where `columns: List[str]` to model `Meta` class
    * To change relation order_by pass `orders_by = [columns]` where `columns: List[str]`
    * To change reverse relation order_by pass `related_orders_by = [columns]` where `columns: List[str]`
    * Arguments can be column names or `-{col_name}` to sort descending
    * In relations you can sort only by directly related model columns or for `ManyToMany` columns also `Through` model columns `"{through_field_name}__{column_name}"`
    * Order in which order_by clauses are applied is as follows:
      * Explicitly passed `order_by()` calls in query
      * Relation passed `orders_by` if exists
      * Model `Meta` class `orders_by`
      * Model primary key column asc (fallback, used if none of above provided)
* Add 4 new aggregated functions -> `min`, `max`, `sum` and `avg` that are their corresponding sql equivalents.
    * You can pass one or many column names including related columns.
    * As of now each column passed is aggregated separately (so `sum(col1+col2)` is not possible, you can have `sum(col1, col2)` and later add 2 returned sums in python)
    * You cannot `sum` and `avg` non numeric columns
    * If you aggregate on one column, the single value is directly returned as a result
    * If you aggregate on multiple columns a dictionary with column: result pairs is returned
* Add 4 new signals -> `pre_relation_add`, `post_relation_add`, `pre_relation_remove` and `post_relation_remove`
    * The newly added signals are emitted for `ManyToMany` relations (both sides) and reverse side of `ForeignKey` relation (same as `QuerysetProxy` is exposed).
    * Signals receive following args: `sender: Type[Model]` - sender class, `instance: Model` - instance to which related model is added, `child: Model` - model being added, `relation_name: str` - name of the relation to which child is added, for add signals also `passed_kwargs: Dict` - dict of kwargs passed to `add()`

### Changes
* `Through` models for ManyToMany relations are now instantiated on creation, deletion and update, so you can provide not only autoincrement int as a primary key but any column type with default function provided.
* Since `Through` models are now instantiated you can also subscribe to `Through` model pre/post save/update/delete signals
* `pre_update` signals receivers now get also passed_args argument which is a dict of values passed to update function if any (else empty dict)

### Fixes
* `pre_update` signal now is sent before the extraction of values so you can modify the passed instance in place and modified fields values will be reflected in database
* `bulk_update` now works correctly also with `UUID` primary key column type


## 0.9.8

### Features
* Add possibility to encrypt the selected field(s) in the database
  * As minimum you need to provide `encrypt_secret` and `encrypt_backend`
  * `encrypt_backend` can be one of the `ormar.EncryptBackends` enum (`NONE, FERNET, HASH, CUSTOM`) - default: `NONE`
  * When custom backend is selected you need to provide your backend class that subclasses `ormar.fields.EncryptBackend`
  * You cannot encrypt `primary_key` column and relation columns (FK and M2M).
  * Provided are 2 backends: HASH and FERNET
    * HASH is a one-way hash (like for password), never decrypted on retrieval
    * FERNET is a two-way encrypt/decrypt backend
  * Note that in FERNET backend you loose `filtering` possibility altogether as part of the encrypted value is a timestamp.
  * Note that in HASH backend you can filter by full value but filters like `contain` will not work as comparison is make on encrypted values
  * Note that adding `encrypt_backend` changes the database column type to `TEXT`, which needs to be reflected in db either by migration or manual change

### Fixes
* (Advanced/ Internal) Restore custom sqlalchemy types (by `types.TypeDecorator` subclass) functionality that ceased to working so `process_result_value` was never called

## 0.9.7

### Features
* Add `isnull` operator to filter and exclude methods.
    ```python
    album__name__isnull=True #(sql: album.name is null)
    album__name__isnull=False #(sql: album.name is not null))
    ```
* Add `ormar.or_` and `ormar.and_` functions that can be used to compose complex queries with nested conditions. Sample query:
  ```python
  books = (
      await Book.objects.select_related("author")
      .filter(
          ormar.and_(
              ormar.or_(year__gt=1960, year__lt=1940),
              author__name="J.R.R. Tolkien",
          )
      )
      .all()
  )
  ```
  Check the updated docs in Queries -> Filtering and sorting -> Complex filters

### Other
* Setting default on `ForeignKey` or `ManyToMany` raises and `ModelDefinition` exception as it is (and was) not supported

## 0.9.6

##Important
* `Through` model for `ManyToMany` relations now **becomes optional**. It's not a breaking change since if you provide it everything works just fine as it used to. So if you don't want or need any additional fields on `Through` model you can skip it. Note that it's going to be created for you automatically and still has to be included in example in `alembic` migrations. If you want to delete existing one check the default naming convention to adjust your existing database structure.

  Note that you still need to provide it if you want to customize the `Through` model name or the database table name.

### Features
* Add `update` method to `QuerysetProxy` so now it's possible to update related models directly from parent model in `ManyToMany` relations and in reverse `ForeignKey` relations. Note that update like in `QuerySet` `update` returns number of updated models and **does not update related models in place** on parent model. To get the refreshed data on parent model you need to refresh the related models (i.e. `await model_instance.related.all()`)
* Add `load_all(follow=False, exclude=None)` model method that allows to load current instance of the model with all related models in one call. By default it loads only directly related models but setting `follow=True` causes traversing the tree (avoiding loops). You can also pass `exclude` parameter that works the same as `QuerySet.exclude_fields()` method.
* Added possibility to add more fields on `Through` model for `ManyToMany` relationships:
    * name of the through model field is the lowercase name of the Through class
    * you can pass additional fields when calling `add(child, **kwargs)` on relation (on `QuerysetProxy`)
    * you can pass additional fields when calling `create(**kwargs)` on relation (on `QuerysetProxy`) when one of the keyword arguments should be the through model name with a dict of values
    * you can order by on through model fields
    * you can filter on through model fields
    * you can include and exclude fields on through models
    * through models are attached only to related models (i.e. if you query from A to B -> only on B)
    * note that through models are explicitly loaded without relations -> relation is already populated in ManyToMany field.
    * note that just like before you cannot declare the relation fields on through model, they will be populated for you by `ormar`, but now if you try to do so `ModelDefinitionError` will be thrown
    * check the updated ManyToMany relation docs for more information

## Other
* Updated docs and api docs
* Refactors and optimisations mainly related to filters, exclusions and order bys


## 0.9.5

### Fixes
* Fix creation of `pydantic` FieldInfo after update of `pydantic` to version >=1.8
* Pin required dependency versions to avoid such situations in the future


## 0.9.4

### Fixes
* Fix `fastapi` OpenAPI schema generation for automatic docs when multiple models refer to the same related one


## 0.9.3

### Fixes
* Fix `JSON` field being double escaped when setting value after initialization
* Fix `JSON` field not respecting `nullable` field setting due to `pydantic` internals
* Fix `choices` verification for `JSON` field
* Fix `choices` not being verified when setting the attribute after initialization
* Fix `choices` not being verified during `update` call from `QuerySet`


## 0.9.2

### Other
* Updated the Quick Start in docs/readme
* Updated docs with links to queries subpage
* Added badges for code climate and pepy downloads


## 0.9.1

### Features
* Add choices values to `OpenAPI` specs, so it looks like native `Enum` field in the result schema.

### Fixes
* Fix `choices` behavior with `fastapi` usage when special fields can be not initialized yet but passed as strings etc.

## 0.9.0

### Important
* **Braking Fix:** Version 0.8.0 introduced a bug that prevents generation of foreign_keys constraint in the database, both in alembic and during creation through sqlalchemy.engine, this is fixed now.
* **THEREFORE IF YOU USE VERSION >=0.8.0 YOU ARE STRONGLY ADVISED TO UPDATE** cause despite that most of the `ormar` functions are working your database **CREATED with ormar (or ormar + alembic)** does not have relations and suffer from perspective of performance and data integrity.
* If you were using `ormar` to connect to existing database your performance and integrity should be fine nevertheless you should update to reflect all future schema updates in your models.


### Breaking
* **Breaking:** All foreign_keys and unique constraints now have a name so `alembic` can identify them in db and not depend on db
* **Breaking:** During model construction if `Meta` class of the `Model` does not include `metadata` or `database` now `ModelDefinitionError` will be raised instead of generic `AttributeError`.
* **Breaking:** `encode/databases` used for running the queries does not have a connection pool for sqlite backend, meaning that each query is run with a new connection and there is no way to enable enforcing ForeignKeys constraints as those are by default turned off on every connection. This is changed in `ormar` since >=0.9.0 and by default each sqlite3 query has `"PRAGMA foreign_keys=1;"` run so now each sqlite3 connection by default enforces ForeignKey constraints including cascades.

### Other

* Update api docs.
* Add tests for fk creation in db and for cascades in db

## 0.8.1

### Features

* Introduce processing of `ForwardRef` in relations. Now you can create self-referencing models - both `ForeignKey` and `ManyToMany` relations. `ForwardRef` can be used both for `to` and `through` `Models`.
* Introduce the possibility to perform two **same relation** joins in one query, so to process complex relations like:
  ```
      B = X = Y
    //
   A
    \
      C = X = Y <= before you could link from X to Y only once in one query
                   unless two different relation were used
                   (two relation fields with different names)
  ```
* Introduce the `paginate` method that allows to limit/offset by `page` and `page_size`. Available for `QuerySet` and `QuerysetProxy`.

### Other

* Refactoring and performance optimization in queries and joins.
* Add python 3.9 to tests and pypi setup.
* Update API docs and docs -> i.e. split of queries documentation.

## 0.8.0

### Breaking
* **Breaking:** `remove()` parent from child side in reverse ForeignKey relation now requires passing a relation `name`, as the same model can be registered multiple times and `ormar` needs to know from which relation on the parent you want to remove the child.
* **Breaking:** applying `limit` and `offset` with `select_related` is by default applied only on the main table before the join -> meaning that not the total number of rows is limited but just number of main models (first one in the query, the one used to construct it). You can still limit all rows from db response with `limit_raw_sql=True` flag on either `limit` or `offset` (or both)
* **Breaking:** issuing `first()` now fetches the first row ordered by the primary key asc (so first one inserted (can be different for non number primary keys - i.e. alphabetical order of string))
* **Breaking:** issuing `get()` **without any filters** now fetches the first row ordered by the primary key desc (so should be last one inserted (can be different for non number primary keys - i.e. alphabetical order of string))
* **Breaking (internal):** sqlalchemy columns kept at `Meta.columns` are no longer bind to table, so you cannot get the column straight from there

### Features
* Introduce **inheritance**. For now two types of inheritance are possible:
    * **Mixins** - don't subclass `ormar.Model`, just define fields that are later used on different models (like `created_date` and `updated_date` on each child model), only actual models create tables, but those fields from mixins are added
    * **Concrete table inheritance** - means that parent is marked as `abstract=True` in Meta class and each child has its own table with columns from the parent and own child columns, kind of similar to Mixins but parent also is a (an abstract) Model
    * To read more check the docs on models -> inheritance section.
* QuerySet `first()` can be used with `prefetch_related`

### Fixes
* Fix minor bug in `order_by` for primary model order bys
* Fix in `prefetch_query` for multiple related_names for the same model.
* Fix using same `related_name` on different models leading to the same related `Model` overwriting each other, now `ModelDefinitionError` is raised and you need to change the name.
* Fix `order_by` overwriting conditions when multiple joins to the same table applied.

### Docs
* Split and cleanup in docs:
    * Divide models section into subsections
    * Divide relations section into subsections
    * Divide fields section into subsections
* Add model inheritance section
* Add API (BETA) documentation

## 0.7.5

* Fix for wrong relation column name in many_to_many relation joins (fix [#73][#73])

## 0.7.4

* Allow multiple relations to the same related model/table.
* Fix for wrong relation column used in many_to_many relation joins (fix [#73][#73])
* Fix for wrong relation population for m2m relations when also fk relation present for same model.
* Add check if user provide related_name if there are multiple relations to same table on one model.
* More eager cleaning of the dead weak proxy models.

## 0.7.3

* Fix for setting fetching related model with UUDI pk, which is a string in raw (fix [#71][#71])

## 0.7.2

* Fix for overwriting related models with pk only in `Model.update() with fields passed as parameters` (fix [#70][#70])

## 0.7.1

* Fix for overwriting related models with pk only in `Model.save()` (fix [#68][#68])

## 0.7.0

* **Breaking:** QuerySet `bulk_update` method now raises `ModelPersistenceError` for unsaved models passed instead of `QueryDefinitionError`
* **Breaking:** Model initialization with unknown field name now raises `ModelError` instead of `KeyError`
* Added **Signals**, with pre-defined list signals and decorators: `post_delete`, `post_save`, `post_update`, `pre_delete`, `pre_save`, `pre_update`
* Add `py.typed` and modify `setup.py` for mypy support
* Performance optimization
* Updated docs

## 0.6.2

* Performance optimization
* Fix for bug with `pydantic_only` fields being required
* Add `property_field` decorator that registers a function as a property that will be included in `Model.model_dump()` and in `fastapi` response
* Update docs

## 0.6.1

* Explicitly set None to excluded nullable fields to avoid pydantic setting a default value (fix [#60][#60]).

## 0.6.0

* **Breaking:** calling instance.load() when the instance row was deleted from db now raises `NoMatch` instead of `ValueError`
* **Breaking:** calling add and remove on ReverseForeignKey relation now updates the child model in db setting/removing fk column
* **Breaking:** ReverseForeignKey relation now exposes QuerySetProxy API like ManyToMany relation
* **Breaking:** querying related models from ManyToMany cleans list of related models loaded on parent model:
    * Example: `post.categories.first()` will set post.categories to list of 1 related model -> the one returned by first()
    * Example 2: if post has 4 categories so `len(post.categories) == 4` calling `post.categories.limit(2).all()` -> will load only 2 children and now `assert len(post.categories) == 2`
* Added `get_or_create`, `update_or_create`, `fields`, `exclude_fields`, `exclude`, `prefetch_related` and `order_by` to QuerySetProxy so now you can use those methods directly from relation
* Update docs

## 0.5.5

* Fix for alembic autogenaration of migration `UUID` columns. It should just produce sqlalchemy `CHAR(32)` or `CHAR(36)`
* In order for this to work you have to set user_module_prefix='sa.' (must be equal to sqlalchemy_module_prefix option (default 'sa.'))

## 0.5.4

* Allow to pass `uuid_format` (allowed 'hex'(default) or 'string') to `UUID` field to change the format in which it's saved. By default field is saved in hex format (trimmed to 32 chars (without dashes)), but you can pass format='string' to use 36 (with dashes) instead to adjust to existing db or other libraries.

   Sample:
   * hex value = c616ab438cce49dbbf4380d109251dce
   * string value = c616ab43-8cce-49db-bf43-80d109251dce

## 0.5.3

* Fixed bug in `Model.model_dump()` method that was ignoring exclude parameter and not include dictionary argument.

## 0.5.2

* Added `prefetch_related` method to load subsequent models in separate queries.
* Update docs

## 0.5.1

* Switched to github actions instead of travis
* Update badges in the docs

## 0.5.0

* Added save status -> you can check if model is saved with `ModelInstance.saved` property
    * Model is saved after `save/update/load/upsert` method on model
    * Model is saved after `create/get/first/all/get_or_create/update_or_create` method
    * Model is saved when passed to `bulk_update` and `bulk_create`
    * Model is saved after adding/removing `ManyToMany` related objects (through model instance auto saved/deleted)
    * Model is **not** saved after change of any own field (including pk as `Model.pk` alias)
    * Model is **not** saved after adding/removing `ForeignKey` related object (fk column not saved)
    * Model is **not** saved after instantiation with `__init__` (w/o `QuerySet.create` or before calling `save`)
* Added `Model.upsert(**kwargs)` that performs `save()` if pk not set otherwise `update(**kwargs)`
* Added `Model.save_related(follow=False)` that iterates all related objects in all relations and checks if they are saved. If not it calls `upsert()` on each of them.
* **Breaking:** added raising exceptions if `add`-ing/`remove`-ing not saved (pk is None) models to `ManyToMany` relation
* Allow passing dictionaries and sets to fields and exclude_fields
* Auto translate str and lists to dicts for fields and exclude_fields
* **Breaking:** passing nested models to fields and exclude_fields is now by related ForeignKey name and not by target model name
* Performance optimizations - in modelproxy, newbasemodel - > less queries, some properties are cached on models
* Cleanup of unused relations code
* Optional performance dependency orjson added (**strongly recommended**)
* Updated docs

## 0.4.4

* add exclude_fields() method to exclude fields from sql
* refactor column names setting (aliases)
* fix ordering by for column with aliases
* additional tests for fields and exclude_fields
* update docs

## 0.4.3

* include properties in models.model_dump() and model.model_dump_json()

## 0.4.2

* modify creation of pydantic models to allow returning related models with only pk populated

## 0.4.1

* add order_by method to queryset to allow sorting
* update docs

## 0.4.0

* Changed notation in Model definition -> now use name = ormar.Field() not name: ormar.Field()
    * Note that old notation is still supported but deprecated and will not play nice with static checkers like mypy and pydantic pycharm plugin
* Type hint docs and test
* Use mypy for tests also not, only ormar package
* Fix scale and precision translation with max_digits and decimal_places pydantic Decimal field
* Update docs - add best practices for dependencies
* Refactor metaclass and model_fields to play nice with type hints
* Add mypy and pydantic plugin to docs
* Expand the docs on ManyToMany relation

## 0.3.11

* Fix setting server_default as default field value in python

## 0.3.10

* Fix postgresql check to avoid exceptions with drivers not installed if using different backend

## 0.3.9

* Fix json schema generation as of [#19][#19]
* Fix for not initialized ManyToMany relations in fastapi copies of ormar.Models
* Update docs in regard of fastapi use
* Add tests to verify fastapi/docs proper generation

## 0.3.8

* Added possibility to provide alternative database column names with name parameter to all fields.
* Fix bug with selecting related ManyToMany fields with `fields()` if they are empty.
* Updated documentation

## 0.3.7

* Publish documentation and update readme

## 0.3.6

* Add fields() method to limit the selected columns from database - only nullable columns can be excluded.
* Added UniqueColumns and constraints list in model Meta to build unique constraints on list of columns.
* Added UUID field type based on Char(32) column type.

## 0.3.5

* Added bulk_create and bulk_update for operations on multiple objects.

## 0.3.4

Add queryset level methods
* delete
* update
* get_or_create
* update_or_create

## 0.3.3

* Add additional filters - startswith and endswith

## 0.3.2

* Add choices parameter to all fields - limiting the accepted values to ones provided

## 0.3.1

* Added exclude to filter where not conditions.
* Added tests for mysql and postgres with fixes for postgres.
* Rafactors and cleanup.

## 0.3.0

* Added ManyToMany field and support for many to many relations


[#19]: https://github.com/collerek/ormar/issues/19
[#60]: https://github.com/collerek/ormar/issues/60
[#68]: https://github.com/collerek/ormar/issues/68
[#70]: https://github.com/collerek/ormar/issues/70
[#71]: https://github.com/collerek/ormar/issues/71
[#73]: https://github.com/collerek/ormar/issues/73
