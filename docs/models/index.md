# Models

## Defining models

By defining an ormar Model you get corresponding **Pydantic model** as well as **Sqlalchemy table** for free.
They are being managed in the background and you do not have to create them on your own.

### Model Class

To build an ormar model you simply need to inherit a `ormar.Model` class.

```Python hl_lines="10"
--8<-- "../docs_src/models/docs001.py"
```

### Defining Fields

Next assign one or more of the [Fields][fields] as a class level variables.

#### Basic Field Types

Each table **has to** have a primary key column, which you specify by setting `primary_key=True` on selected field.

Only one primary key column is allowed.

```Python hl_lines="16-18"
--8<-- "../docs_src/models/docs001.py"
```

!!! warning 
    Not assigning `primary_key` column or assigning more than one column per `Model` will raise `ModelDefinitionError`
    exception.

By default if you assign primary key to `Integer` field, the `autoincrement` option is set to true.

You can disable by passing `autoincrement=False`.

```Python 
id: int = ormar.Integer(primary_key=True, autoincrement=False)
```

#### Non Database Fields

Note that if you need a normal pydantic field in your model (used to store value on model or pass around some value) you can define a 
field like usual in pydantic.

Fields created like this are added to the `pydantic` model fields -> so are subject to validation according to `Field` type, 
also appear in `model_dump()` and `model_dump_json()` result. 

The difference is that **those fields are not saved in the database**. So they won't be included in underlying sqlalchemy `columns`, 
or `table` variables (check [Internals][Internals] section below to see how you can access those if you need).

Subsequently, pydantic fields won't be included in migrations or any database operation (like `save`, `update` etc.)

Fields like those can be passed around into payload in `fastapi` request and will be returned in `fastapi` response 
(of course only if you set their value somewhere in your code as the value is **not** fetched from the db. 
If you pass a value in `fastapi` `request` and return the same instance that `fastapi` constructs for you in `request_model`
you should get back exactly same value in `response`.).

!!!warning
    pydantic fields have to be always **Optional** and it cannot be changed (otherwise db load validation would fail)

```Python hl_lines="20"
--8<-- "../docs_src/models/docs014.py"
```

If you set pydantic field with `default` parameter and do not pass actual value in request you will always get default value.
Since it can be a function you can set `default=datetime.datetime.now` and get current timestamp each time you call an endpoint etc.

#### Non Database Fields in Fastapi

!!!note
    Note, that both pydantic and calculated_fields decorated field can be included/excluded in both `model_dump()` and `fastapi`
    response with `include`/`exclude` and `response_model_include`/`response_model_exclude` accordingly.

```python
# <==part of related code removed for clarity==>
base_ormar_config = ormar.OrmarConfig(
    database=DatabaseConnection(DATABASE_URL),
    metadata=sqlalchemy.MetaData(),
)


class User(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="users2")

    id: int = ormar.Integer(primary_key=True)
    email: str = ormar.String(max_length=255, nullable=False)
    password: str = ormar.String(max_length=255)
    first_name: str = ormar.String(max_length=255)
    last_name: str = ormar.String(max_length=255)
    category: Optional[str] = ormar.String(max_length=255, nullable=True)
    timestamp: datetime.datetime = pydantic.Field(
        default=datetime.datetime.now
    )

# <==part of related code removed for clarity==>
app = FastAPI()

@app.post("/users/")
async def create_user(user: User):
    return await user.save()

# <==part of related code removed for clarity==>

def test_excluding_fields_in_endpoints():
    client = TestClient(app)
    with client as client:
        timestamp = datetime.datetime.now()

        user = {
            "email": "test@domain.com",
            "password": "^*^%A*DA*IAAA",
            "first_name": "John",
            "last_name": "Doe",
            "timestamp": str(timestamp),
        }
        response = client.post("/users/", json=user)
        assert list(response.json().keys()) == [
            "id",
            "email",
            "first_name",
            "last_name",
            "category",
            "timestamp",
        ]
        # returned is the same timestamp
        assert response.json().get("timestamp") == str(timestamp).replace(" ", "T")


# <==part of related code removed for clarity==>
```

#### Fields names vs Column names

By default names of the fields will be used for both the underlying `pydantic` model and `sqlalchemy` table.

If for whatever reason you prefer to change the name in the database but keep the name in the model you can do this 
with specifying `name` parameter during Field declaration

Here you have a sample model with changed names
```Python hl_lines="19-22"
--8<-- "../docs_src/models/docs008.py"
```

Note that you can also change the ForeignKey column name
```Python hl_lines="36"
--8<-- "../docs_src/models/docs009.py"
```

But for now you cannot change the ManyToMany column names as they go through other Model anyway.
```Python hl_lines="44"
--8<-- "../docs_src/models/docs010.py"
```

### Overwriting the default QuerySet

If you want to customize the queries run by ormar you can define your own queryset class (that extends the ormar `QuerySet`) in your model class, default one is simply the `QuerySet`

You can provide a new class in `ormar_config` of your class as `queryset_class` parameter.

```python
import ormar
from ormar.queryset.queryset import QuerySet
from fastapi import HTTPException


class MyQuerySetClass(QuerySet):
    
    async def first_or_404(self, *args, **kwargs):
        entity = await self.get_or_none(*args, **kwargs) 
        if entity is None:
            # in fastapi or starlette
            raise HTTPException(404)

        
class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(
        queryset_class=MyQuerySetClass,
        tablename="book",
    )
    
    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=32)


# when book not found, raise `404` in your view.
book = await Book.objects.first_or_404(name="123")

```

### Type Hints

Note that for better IDE support and mypy checks you can provide type hints.

```Python hl_lines="16-18"
--8<-- "../docs_src/models/docs001.py"
```

Note that type hints are **optional** so perfectly valid `ormar` code can look like this:

```Python hl_lines="16-18"
--8<-- "../docs_src/models/docs012.py"
```

!!!warning
    Even if you use type hints **`ormar` does not use them to construct `pydantic` fields!**
    
    Type hints are there only to support static checkers and linting, 
    `ormar` construct annotations used by `pydantic` from own fields.



### Dependencies

Since ormar depends on [SQLAlchemy async][sqlalchemy-async] and [`sqlalchemy-core`][sqlalchemy-core] for database connection
and table creation you need to assign each `Model` with two special parameters.

#### Database Connection

One is `DatabaseConnection` instance created with your database url in [sqlalchemy connection string][sqlalchemy connection string] format (with async driver).

Created instance needs to be passed to every `Model` with `ormar_config` object `database` parameter.

```Python hl_lines="4 6 12"
--8<-- "../docs_src/models/docs001.py"
```

!!! tip
    You need to create the `DatabaseConnection` instance **only once** and use it for all models.
    You can create several ones if you want to use multiple databases.

Any extra keyword arguments are passed to SQLAlchemy's `create_async_engine`, so you can
tune the connection pool there.

```python
database = DatabaseConnection(DATABASE_URL, pool_size=20, max_overflow=10)
```

!!!note
    By default ormar keeps up to `pool_size=10` connections open and allows
    `max_overflow=10` extra ones. Overflow connections are closed as soon as they are
    returned to the pool, so when more queries run at once than `pool_size`, the extra
    ones open a new database connection each time, which can make concurrent queries
    several times slower. Set `pool_size` to at least the number of queries you expect
    to run concurrently in one process, keeping the total across all processes below
    your database's connection limit (`max_connections` in PostgreSQL).

When the `DatabaseConnection` is created before its options are known, e.g. at import
because the models bind to it while each process sizes its own pool, set them with
`configure()` before `connect()`. It takes the same options as the constructor and
`native_execution`. Options given again replace the earlier values, and `None` is a value
as in the constructor. Options named in `unset` are removed, so their defaults apply
again, e.g. `database.configure(unset=["pool_size"])`; a name that is not set raises
`ValueError`:

```python
database = DatabaseConnection(DATABASE_URL)

async def startup():
    # asyncpg; asyncmy and aiomysql take connect_args={"connect_timeout": 5}
    database.configure(pool_size=2, max_overflow=2, connect_args={"timeout": 5})
    await database.connect()
```

`configure()` raises `RuntimeError` while the database is connected, as the options
are read when the engine is created.

A pool without a size takes no `pool_size`: `poolclass=NullPool` (a new connection
per checkout, e.g. behind PgBouncer), `poolclass=StaticPool`, a `pool` instance of your
own, and the `StaticPool` SQLAlchemy uses for SQLite `:memory:` URLs. ormar then adds
no pool size, opens nothing up front and `iterate()` reads on the main engine.

A `StaticPool` holds one connection that every query and transaction shares, so use
it only for SQLite `:memory:` in tests. A query of one task joins an open transaction
of another and is rolled back with it, and the in-memory database is lost with its
connection: on `disconnect()`, and when a running query is cancelled.

Connections that are closed after every checkout:

```python
from sqlalchemy.pool import NullPool

database = DatabaseConnection(DATABASE_URL, poolclass=NullPool)
```

`connect()` opens the whole pool up front, so the first concurrent requests after
startup don't wait for new connections. Pass `min_connections` to open fewer (at
most `pool_size` are opened), or `min_connections=0` to open connections lazily,
on first use:

```python
database = DatabaseConnection(DATABASE_URL, pool_size=20, min_connections=5)
```

`connect()` waits until every connection it opens up front is open. A connection the
server or a proxy never answers holds it for the driver's connect timeout, which is
60 seconds on asyncpg, longer than most startup timeouts. Pass a shorter one in
`connect_args`, under the driver's own name:

```python
# asyncpg
database = DatabaseConnection(DATABASE_URL, connect_args={"timeout": 5})
# asyncmy and aiomysql
database = DatabaseConnection(DATABASE_URL, connect_args={"connect_timeout": 5})
```

When `connect()` fails or is cancelled, the database stays disconnected and every
connection it opened is closed, so calling `connect()` again starts over.

`iterate()` outside a transaction reads from a separate pool that opens connections
on first use; `iterate_pool_size` (default 5) sets its size and its overflow, see
[iterate](../queries/read.md#iterate). One process can open up to
`pool_size + max_overflow + 2 * iterate_pool_size` connections (30 with the
defaults); keep that times the number of workers below `max_connections`.
A pool without a size has no `iterate()` pool, and `NullPool` opens one connection
per query running at once, without a limit.
`iterate_pool_size=0` makes `iterate()` read on the main pool instead; the queries
in loop bodies then raise `TimeoutError` after `pool_timeout` when loops hold the
whole main pool.

The separate pool has its own engine, `database.iterate_engine` (`None` on SQLite
and with `iterate_pool_size=0`). Event listeners and
instrumentation added to `database.engine` (connect hooks such as `SET search_path`
or `SET ROLE`, statement logging, OpenTelemetry) do not apply to it: attach them to
both engines after `connect()`. A per-tenant connect hook missing on the iterate
engine makes `iterate()` silently read another schema.

```python
for engine in (database.engine, database.iterate_engine):
    if engine is not None:
        event.listen(engine.sync_engine, "connect", set_search_path)
```

With asyncmy and native execution (the default for `mysql+asyncmy://` urls), a
connection returned to the pool is rolled back only when the driver reports an open
transaction, autocommit off or a lost connection, so a standalone query costs one
round trip instead of two (the query and a `ROLLBACK`). Other drivers keep the
SQLAlchemy pool's rollback of every returned connection.

!!!note
    asyncmy only sees the transaction state from some server replies, so session
    state changed with statements run on the driver connection itself
    (`get_raw_connection().driver_connection`) is no longer rolled back on return:
    a one-shot `SET TRANSACTION READ ONLY` or `SET TRANSACTION ISOLATION LEVEL ...`,
    and `SET autocommit=0`. ormar's own queries and `database.connection()` are not
    affected. Pass `pool_reset_on_return="rollback"` to roll back every returned
    connection again.

JSON columns are serialized and deserialized with [meteorjson][meteorjson] by default
(values meteorjson rejects, like integers over 64 bits or `NaN`, fall back to the
standard library `json`). Pass your own functions, e.g. to keep integers over
64 bits exact when reading (meteorjson reads them as floats):

```python
import json

database = DatabaseConnection(
    DATABASE_URL, json_serializer=json.dumps, json_deserializer=json.loads
)
```

#### Native execution

With `asyncpg`, `asyncmy` and `aiosqlite`, ormar runs its queries directly on the
driver connection instead of through SQLAlchemy's execution layer, which removes a
noticeable amount of per-query overhead. SQLAlchemy still builds and compiles every
statement, converts values with its column types, manages the connection pool and
transactions, and Alembic is unaffected. Results and raised exceptions
(`sqlalchemy.exc.IntegrityError` and friends) are the same as on the SQLAlchemy path.
Other drivers (`aiopg`, `aiomysql`) always use SQLAlchemy's execution layer.

Because natively executed statements bypass SQLAlchemy's engine, engine events such as
`before_cursor_execute` and SQL logging with `echo=True` do not see them. To go back
to SQLAlchemy's execution layer, e.g. while debugging, pass `native_execution=False`:

```python
database = DatabaseConnection(DATABASE_URL, native_execution=False)
```

!!!note
    With `asyncpg` behind PgBouncer in transaction-pooling mode, use
    `native_execution=False` together with SQLAlchemy's documented PgBouncer settings
    (`prepared_statement_name_func` and a zero `prepared_statement_cache_size`).
    Native execution uses asyncpg's own named prepared statements, which such poolers do
    not support.

#### Sqlalchemy

Second dependency is sqlalchemy `MetaData` instance.

Created instance needs to be passed to every `Model` with `ormar_config` object `metadata` parameter.

```Python hl_lines="1 7 13"
--8<-- "../docs_src/models/docs001.py"
```

!!! tip
    You need to create the `MetaData` instance **only once** and use it for all models. 
    You can create several ones if you want to use multiple databases.

#### Best practice

Note that `ormar` expects the field with name `ormar_config` that is an instance of `OrmarConfig` class.
To ease the config management, the `OrmarConfig` class provide `copy` method.
So instead of providing the same parameters over and over again for all models
you should create a base object and use its copy in all models.

```Python hl_lines="10-13 20 29"
--8<-- "../docs_src/models/docs013.py"
```

### Table Names

By default table name is created from Model class name as lowercase name plus 's'.

You can overwrite this parameter by providing `ormar_config` object's `tablename` argument.

```Python hl_lines="14-16"
--8<-- "../docs_src/models/docs002.py"
```

To change the default naming for all models set `tablename_factory` on the base config.
It is a function that gets the class name and returns the table name, and `copy()`
passes it on to every model. An explicit `tablename` always wins.
The factory is passed on only by `copy()`: a model that declares a fresh `OrmarConfig()`
does not inherit it from an abstract parent model.

`ormar.snake_case_tablename` turns the class name into snake case plus 's'
(`UserProfile` -> `user_profiles`, `HTTPRequest` -> `http_requests`).

```Python
base_ormar_config = ormar.OrmarConfig(
    database=database,
    metadata=metadata,
    tablename_factory=ormar.snake_case_tablename,
)


class UserProfile(ormar.Model):
    ormar_config = base_ormar_config.copy()  # table name: user_profiles

    id: int = ormar.Integer(primary_key=True)
    tags: list[Tag] = ormar.ManyToMany(Tag)  # through table: user_profiles_tags
```

The default through table of a many to many relation is named with the factory of
the model that declares the relation: `factory(owner) + "_" + factory(target)`.

### Schemas

You can place a model in a non-default database schema by passing `schema=` to
`OrmarConfig` (or `OrmarConfig.copy()`). This lets you have multiple tables that
share a name as long as they live in different schemas, and lets you logically
group tables by domain.

```python
base = ormar.OrmarConfig(database=..., metadata=sqlalchemy.MetaData())

class HrEmployee(ormar.Model):
    ormar_config = base.copy(tablename="employees", schema="hr")
    id: int = ormar.Integer(primary_key=True)

class ItEmployee(ormar.Model):
    ormar_config = base.copy(tablename="employees", schema="it")
    id: int = ormar.Integer(primary_key=True)
```

`copy()` inherits the parent config's schema by default; pass `schema=None`
explicitly to opt out, or pass a different value to override.

#### Dialect support

| Dialect    | Status                  | Notes |
|------------|-------------------------|-------|
| PostgreSQL | Supported               | True schemas. Cross-schema foreign keys work. You must `CREATE SCHEMA` before `metadata.create_all()`. |
| MySQL      | Supported with caveats  | `schema` maps to a database name (qualified `db.tbl`). Cross-database FKs require both tables to be InnoDB. `DEFERRABLE`/`MATCH` are not allowed. You must `CREATE DATABASE` before `metadata.create_all()`. |
| SQLite     | Not supported           | SQLite forbids foreign keys whose parent and child live in different attached databases. Ormar raises `ModelDefinitionError` if it sees a cross-schema FK targeting SQLite. |

!!! warning
    `metadata.create_all()` does **not** create the schemas themselves. You must
    issue `CREATE SCHEMA <name>` (PostgreSQL) or `CREATE DATABASE <name>` (MySQL)
    before tables can be created in those schemas.

### Table Comment

You can attach a SQL `COMMENT ON TABLE` value to a model by passing `comment=` to
`OrmarConfig` (or `OrmarConfig.copy()`). The value is forwarded to the underlying
SQLAlchemy `Table` and emitted by `metadata.create_all()` on dialects that
support table comments (PostgreSQL and MySQL; SQLite ignores it).

```python
class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="books",
        comment="Library catalogue entries.",
    )

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=200)
```

`copy()` inherits the parent config's comment by default; pass `comment=None`
explicitly to opt out, or pass a different value to override.

### Constraints

On a model level you can also set model-wise constraints on sql columns.

Right now only `IndexColumns`, `UniqueColumns` and `CheckColumns` constraints are supported. 

!!!note
    Note that both constraints should be used only if you want to set a name on constraint or want to set the index on multiple columns, otherwise `index` and `unique` properties on ormar fields are preferred.

!!!tip
    To read more about columns constraints like `primary_key`, `unique`, `ForeignKey` etc. visit [fields][fields].

#### UniqueColumns

You can set this parameter by providing `ormar_config` object `constraints` argument.

```Python hl_lines="14-17"
--8<-- "../docs_src/models/docs006.py"
```

!!!note
    Note that constraints are meant for combination of columns that should be unique. 
    To set one column as unique use [`unique`](../fields/common-parameters.md#unique) common parameter. 
    Of course you can set many columns as unique with this param but each of them will be checked separately.

#### IndexColumns

You can set this parameter by providing `ormar_config` object `constraints` argument.

```Python hl_lines="14-17"
--8<-- "../docs_src/models/docs017.py"
```

!!!note
    Note that constraints are meant for combination of columns that should be in the index. 
    To set one column index use [`unique`](../fields/common-parameters.md#index) common parameter. 
    Of course, you can set many columns as indexes with this param but each of them will be a separate index.

##### Case-insensitive unique index

To enforce uniqueness while ignoring case (for example so that `John` and `JOHN`
cannot both exist), pass `case_insensitive=True` together with `unique=True`. Ormar
wraps each named column in `LOWER()` and builds a unique functional index:

```python
import ormar

class Person(ormar.Model):
    ormar_config = base_ormar_config.copy(
        constraints=[
            ormar.IndexColumns(
                "first_name", "last_name", unique=True, case_insensitive=True
            )
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    first_name: str = ormar.String(max_length=100)
    last_name: str = ormar.String(max_length=100)
```

!!!note
    Case-insensitive uniqueness is a unique *functional index*, not a `UniqueColumns`
    constraint, because a SQL unique constraint cannot hold expressions like `LOWER()`.
    For other functional indexes you can pass SQLAlchemy expressions directly, e.g.
    `ormar.IndexColumns(sqlalchemy.func.upper(sqlalchemy.column("name")), unique=True)`.
    On MySQL this requires version 8.0.13 or newer.

To lower only some of the columns, pass their names to `case_insensitive`.
The other columns are compared as they are.

```python
ormar.IndexColumns("child", "title", unique=True, case_insensitive=["title"])
# CREATE UNIQUE INDEX ix_books_child_lower_title ON books (child, lower(title))
```

##### Partial index

Pass `where` to index only the rows that match a condition.
The condition is raw SQL with database column names, as in `CheckColumns`, or a SQLAlchemy expression.
A unique partial index keeps values unique among the matching rows only.

```python
import ormar

class PairingCode(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="pairing_codes",
        constraints=[
            ormar.IndexColumns("code_hash", unique=True, where="used_at IS NULL")
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    code_hash: str = ormar.String(max_length=64)
    used_at: Optional[datetime] = ormar.DateTime(nullable=True)

# CREATE UNIQUE INDEX ix_pairing_codes_code_hash ON pairing_codes (code_hash)
# WHERE used_at IS NULL
```

Two unused codes cannot share a hash, while used codes may repeat it.

In raw SQL a `:` followed by a word is read as a bind parameter, which has no value here and becomes `NULL`.
Write it as `\:`, or pass a SQLAlchemy expression instead. The PostgreSQL cast `::` needs no escape.
In an expression give the column its type when the value is an enum or a `UUID`, so the value is written as the column stores it.

```python
ormar.IndexColumns("code_hash", where=r"kind = '\:live'")
# CREATE INDEX ix_pairing_codes_code_hash ON pairing_codes (code_hash)
# WHERE kind = ':live'
ormar.IndexColumns("code_hash", where=sqlalchemy.column("kind") == ":live")
# the same index
```

`where` works on PostgreSQL and SQLite.
MySQL has no partial indexes, so a unique index with `where` raises `ModelDefinitionError` when the model is defined there.
A non-unique index with `where` becomes a plain index on all rows on MySQL.

A partial unique index can be the `conflict_target` of an [upsert](../queries/create.md#update-conflicting-rows).
Ormar adds its condition to `ON CONFLICT`, which the database requires to use the index.

`IndexColumns` passes other keyword arguments to `sqlalchemy.Index`.
The condition for one dialect only can still be set with `postgresql_where` or `sqlite_where`.
`where` sets both, so it cannot be combined with them.

!!!note
    Alembic autogenerate writes the condition when it creates the index.
    It does not notice a condition added to or changed on an existing index.
    Give the index an explicit `name` and rename it when you change the condition, or drop and create it in the migration by hand.
    The generated name does not include the condition: a second index on the same columns gets a number, e.g. `ix_pairing_codes_code_hash_2`.
    The numbers follow the order in `constraints`, so add a new index after the existing one or give it an explicit `name`; otherwise it takes the name of the existing index and Alembic misses it.

!!!note
    A model inheriting from another model, abstract or not, gets its indexes with their `unique`, `where`, `method`, `nulls_not_distinct` and dialect arguments.
    Their names, also explicit ones, are generated again for the new table.

##### Index method

Pass `method` to build the index with a method other than the default B-tree.
`gin`, `gist` and `brin` work on PostgreSQL, `fulltext` works on MySQL and MariaDB.

```python
class Event(ormar.Model):
    ormar_config = base_ormar_config.copy(  # a PostgreSQL database
        tablename="events",
        constraints=[ormar.IndexColumns("published", method="brin")],
    )

    id: int = ormar.Integer(primary_key=True)
    published: int = ormar.Integer()
    title: str = ormar.String(max_length=100)

# CREATE INDEX ix_events_published ON events USING brin (published)
```

On a MySQL database `fulltext` builds a full-text index:

```python
ormar.IndexColumns("title", method="fulltext")
# CREATE FULLTEXT INDEX ix_events_title ON events (title)
```

The method must exist on the backend of the model.
A method the backend does not have raises `ModelDefinitionError` when the model is defined.
None of these methods builds a unique index, so `method` with `unique=True` raises `ModelDefinitionError` too.

To build the method on one backend and a plain index on the others, pass the SQLAlchemy dialect argument instead of `method`.
Other backends ignore it.

```python
ormar.IndexColumns("published", postgresql_using="brin")
# PostgreSQL:     CREATE INDEX ix_events_published ON events USING brin (published)
# SQLite, MySQL:  CREATE INDEX ix_events_published ON events (published)
```

A plain index does not fit every column, so check it on each backend.
MySQL cannot index a `Text` column without a key length, and PostgreSQL rejects B-tree rows over about 2.7 KB.

Operator classes are PostgreSQL only, so they are passed with the `postgresql_ops` argument of SQLAlchemy:

```python
ormar.IndexColumns("title", method="gin", postgresql_ops={"title": "gin_trgm_ops"})
# CREATE INDEX ix_events_title ON events USING gin (title gin_trgm_ops)
```

`gin_trgm_ops` comes from the `pg_trgm` extension, so run `CREATE EXTENSION pg_trgm` before the table is created.
`method` sets `postgresql_using`, or `mysql_prefix` and `mariadb_prefix`, so it cannot be combined with the argument it sets.

!!!note
    Alembic autogenerate writes the method when it creates the index.
    It does not notice a method changed on an existing index, as with `where`.

##### NULLs in unique indexes

A unique index allows many rows with `NULL`, as NULLs are not equal to each other.
Pass `nulls_not_distinct=True` to treat them as equal, so only one row can have `NULL`.
It works on PostgreSQL 15 and newer, for `IndexColumns(..., unique=True)` and for `UniqueColumns`.

```python
class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="members",
        constraints=[
            ormar.IndexColumns("email", unique=True, nulls_not_distinct=True),
            ormar.UniqueColumns("club", "nickname", nulls_not_distinct=True),
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    email: Optional[str] = ormar.String(max_length=100, nullable=True)
    club: str = ormar.String(max_length=100)
    nickname: Optional[str] = ormar.String(max_length=100, nullable=True)

# CREATE UNIQUE INDEX ix_members_email ON members (email) NULLS NOT DISTINCT
# CONSTRAINT uc_members_club_nickname UNIQUE NULLS NOT DISTINCT (club, nickname)
```

SQLite and MySQL always treat NULLs as distinct, so `nulls_not_distinct=True` raises `ModelDefinitionError` when the model is defined there.
PostgreSQL older than 15 rejects the statement when the table is created.
Alembic autogenerate notices `nulls_not_distinct` added to or removed from an existing index.

#### CheckColumns

You can set this parameter by providing `ormar_config` object `constraints` argument.

```Python hl_lines="16-21"
--8<-- "../docs_src/models/docs018.py"
```

!!!note
    Note that some databases do not actively support check constraints (such as MySQL).


### Pydantic configuration

As each `ormar.Model` is also a `pydantic` model, you might want to tweak the settings of the pydantic configuration.

The way to do this in pydantic is to adjust the settings on the `model_config` dictionary provided to your model, and it works exactly the same for ormar models.

So in order to set your own preferences you need to provide not only the `ormar_config` class but also the `model_config = ConfigDict()` class to your model.

!!!note
    To read more about available settings visit the [pydantic](https://pydantic-docs.helpmanual.io/usage/model_config/) config page.

Note that if you do not provide your own configuration, ormar will do it for you.
The default config provided is as follows:

```python
model_config = ConfigDict(validate_assignment=True, ser_json_bytes="base64")
```

So to overwrite setting or provide your own a sample model can look like following:
```Python hl_lines="17"
--8<-- "../docs_src/models/docs016.py"
```

### Extra fields in models

By default `ormar` forbids you to pass extra fields to Model.

If you try to do so the `ModelError` will be raised.

Since the extra fields cannot be saved in the database the default to disallow such fields seems a feasible option.

On the contrary in `pydantic` the default option is to ignore such extra fields, therefore `ormar` provides an `ormar_config.extra` setting to behave in the same way.

To ignore extra fields passed to `ormar` set this setting to `Extra.ignore` instead of default `Extra.forbid`.

Note that `ormar` does not allow accepting extra fields, you can only ignore them or forbid them (raise exception if present)

```python
from ormar import Extra, OrmarConfig

class Child(ormar.Model):
    ormar_config = OrmarConfig(
        tablename="children",
        extra=Extra.ignore  # set extra setting to prevent exceptions on extra fields presence
    )

    id: int = ormar.Integer(name="child_id", primary_key=True)
    first_name: str = ormar.String(name="fname", max_length=100)
    last_name: str = ormar.String(name="lname", max_length=100)
```

To set the same setting on all model check the [best practices]("../models/index/#best-practice") and `base_ormar_config` concept.

### Partial updates

By default `Model.update(**kwargs)` writes all columns of the model, not only the passed
ones, which can revert changes made in the database since the model was loaded (see
[update()](methods.md#update)). Set `partial_updates=True` to write only the passed
fields, the fields assigned since the model was loaded or saved, `Json` fields mutated
in place and fields with `on_update`.

```python
base_ormar_config = ormar.OrmarConfig(
    database=DatabaseConnection(DATABASE_URL),
    metadata=sqlalchemy.MetaData(),
    partial_updates=True,
)
```

| `partial_updates` | `update(**kwargs)` writes |
|---|---|
| `None` (default) | all columns, with a `DeprecationWarning` when other columns than the changed ones are written |
| `True` | only the changed fields (all columns if nothing changed) |
| `False` | all columns, without a warning |

The default changes to `True` in a future release. `copy()` keeps the setting of the
parent config unless you pass `partial_updates`.

With `partial_updates=True` models with `Json` fields keep a copy of their `Json` values
from the moment they are loaded or saved, to detect values mutated in place.

## Model sort order

When querying the database with given model by default the Model is ordered by the `primary_key`
column ascending. If you wish to change the default behaviour you can do it by providing `orders_by`
parameter to model `ormar_config` object.

Sample default ordering (not specified - so by primary key):
```python
base_ormar_config = ormar.OrmarConfig(
    database=DatabaseConnection(DATABASE_URL),
    metadata=sqlalchemy.MetaData(),
)


# default sort by column id ascending
class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="authors",
    )

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
```
Modified
```python hl_lines="9"
base_ormar_config = ormar.OrmarConfig(
    database=DatabaseConnection(DATABASE_URL),
    metadata=sqlalchemy.MetaData(),
)

# now default sort by name descending
class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(
        orders_by = ["-name"],
        tablename="authors",
    )

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
```

## Model Initialization

There are two ways to create and persist the `Model` instance in the database.

If you plan to modify the instance in the later execution of your program you can initiate your `Model` as a normal class and later await a `save()` call.  

```Python hl_lines="30-31"
--8<-- "../docs_src/models/docs007.py"
```

If you want to initiate your `Model` and at the same time save in in the database use a QuerySet's method `create()`.

For creating multiple objects at once a `bulk_create()` QuerySet's method is available.

Each model has a `QuerySet` initialised as `objects` parameter 

```Python hl_lines="33"
--8<-- "../docs_src/models/docs007.py"
```

!!!info
    To read more about `QuerySets` (including bulk operations) and available methods visit [queries][queries]

## `Model` save status

Each model instance is a separate python object and they do not know anything about each other.

```python
track1 = await Track.objects.get(name='The Bird')
track2 = await Track.objects.get(name='The Bird')
assert track1 == track2 # True

track1.name = 'The Bird2'
await track1.save()
assert track1.name == track2.name # False
# track2 does not update and knows nothing about track1
```

The objects itself have a saved status, which is set as following:

*  Model is saved after `save/update/load/upsert` method on model
*  Model is saved after `create/get/first/all/get_or_create/update_or_create` method
*  Model is saved when passed to `bulk_update` and `bulk_create`
*  Model is saved after `adding/removing` `ManyToMany` related objects (through model instance auto saved/deleted)
*  Model is **not** saved after change of any own field (including `pk` as `Model.pk` alias)
*  Model is **not** saved after adding/removing `ForeignKey` related object (fk column not saved)
*  Model is **not** saved after instantiation with `__init__` (w/o `QuerySet.create` or before calling `save`)

You can check if model is saved with `ModelInstance.saved` property

[fields]: ../fields/field-types.md
[relations]: ../relations/index.md
[queries]: ../queries/index.md
[pydantic]: https://pydantic-docs.helpmanual.io/
[sqlalchemy-core]: https://docs.sqlalchemy.org/en/latest/core/
[sqlalchemy-metadata]: https://docs.sqlalchemy.org/en/13/core/metadata.html
[sqlalchemy-async]: https://docs.sqlalchemy.org/en/20/orm/extensions/asyncio.html
[sqlalchemy connection string]: https://docs.sqlalchemy.org/en/13/core/engines.html#database-urls
[sqlalchemy table creation]: https://docs.sqlalchemy.org/en/13/core/metadata.html#creating-and-dropping-database-tables
[alembic]: https://alembic.sqlalchemy.org/en/latest/tutorial.html
[save status]:  ../models/index/#model-save-status
[Internals]:  ../models/internals.md
[meteorjson]: https://github.com/trailofbits/meteorjson
