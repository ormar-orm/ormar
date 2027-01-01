"""
``IndexColumns(method=)`` picks the index method of the backend that has it and
builds a plain index elsewhere; ``nulls_not_distinct`` makes NULLs equal in a
unique key on PostgreSQL and is rejected on backends without it. Inherited
indexes and unique keys keep both. The models are built on database urls of
each backend without connecting, so every check runs on every test backend.
"""

from typing import Any, Optional, cast

import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.dialects.mysql.mariadb import MariaDBDialect
from sqlalchemy.schema import CreateIndex, CreateTable

import ormar
from ormar.exceptions import ModelDefinitionError

DATABASE_URLS = {
    "postgresql": "postgresql+asyncpg://user:password@localhost/db",
    "sqlite": "sqlite+aiosqlite:///options.db",
    "mysql": "mysql+asyncmy://user:password@localhost/db",
    "mariadb": "mariadb+asyncmy://user:password@localhost/db",
}
DIALECTS = {
    "postgresql": postgresql.dialect(),
    "sqlite": sqlite.dialect(),
    "mysql": mysql.dialect(),
}


def make_config(backend: str, **kwargs: Any) -> ormar.OrmarConfig:
    return ormar.OrmarConfig(
        database=ormar.DatabaseConnection(DATABASE_URLS[backend]),
        metadata=sqlalchemy.MetaData(),
        **kwargs,
    )


def make_event_model(*constraints: Any, backend: str) -> type[ormar.Model]:
    class Event(ormar.Model):
        ormar_config = make_config(
            backend=backend, tablename="events", constraints=list(constraints)
        )

        id: int = ormar.Integer(primary_key=True)
        created: int = ormar.Integer()
        title: str = ormar.String(max_length=50)
        email: Optional[str] = ormar.String(max_length=50, nullable=True)

    return Event


inherited_from = pytest.mark.parametrize(
    "abstract", [True, False], ids=["abstract", "concrete"]
)


def make_inheriting_models(
    constraint: Any, backend: str, abstract: bool
) -> list[type[ormar.Model]]:
    """
    Build two children of one parent and return every model that has a table, so
    a concrete parent is checked to keep its own constraint too.
    """
    config = make_config(backend=backend)

    class Parent(ormar.Model):
        ormar_config = config.copy(
            tablename="parent", abstract=abstract, constraints=[constraint]
        )

        id: int = ormar.Integer(primary_key=True)
        created: int = ormar.Integer()
        email: Optional[str] = ormar.String(max_length=50, nullable=True)

    class First(Parent):
        ormar_config = config.copy(tablename="first")

    class Second(Parent):
        ormar_config = config.copy(tablename="second")

    return [First, Second] if abstract else [Parent, First, Second]


def index_ddl(model: type[ormar.Model], backend: str) -> str:
    (index,) = model.ormar_config.table.indexes
    return str(CreateIndex(index).compile(dialect=DIALECTS[backend])).strip()


def unique_ddl(model: type[ormar.Model], backend: str) -> str:
    table_ddl = str(
        CreateTable(model.ormar_config.table).compile(dialect=DIALECTS[backend])
    )
    (line,) = [line for line in table_ddl.splitlines() if "UNIQUE" in line]
    return line.strip().rstrip(",")


@pytest.mark.parametrize(
    "method, column, expected",
    [
        ("brin", "created", "ON events USING brin (created)"),
        ("gin", "title", "ON events USING gin (title)"),
        ("gist", "title", "ON events USING gist (title)"),
    ],
    ids=["brin", "gin", "gist"],
)
def test_method_builds_index_on_postgresql(
    method: Any, column: str, expected: str
) -> None:
    model = make_event_model(
        ormar.IndexColumns(column, method=method), backend="postgresql"
    )
    assert index_ddl(model=model, backend="postgresql") == (
        f"CREATE INDEX ix_events_{column} {expected}"
    )


@pytest.mark.parametrize(
    "backend, dialect",
    [("mysql", mysql.dialect()), ("mariadb", MariaDBDialect())],
    ids=["mysql", "mariadb"],
)
def test_fulltext_method_on_mysql(backend: str, dialect: Any) -> None:
    model = make_event_model(
        ormar.IndexColumns("title", method="fulltext"), backend=backend
    )
    (index,) = model.ormar_config.table.indexes
    assert str(CreateIndex(index).compile(dialect=dialect)).strip() == (
        "CREATE FULLTEXT INDEX ix_events_title ON events (title)"
    )


@pytest.mark.parametrize(
    "method, backend, dialect_kwargs",
    [
        ("brin", "sqlite", "postgresql_using='brin'"),
        ("gin", "mysql", "postgresql_using='gin'"),
        ("gist", "mariadb", "postgresql_using='gist'"),
        ("fulltext", "postgresql", "mysql_prefix='FULLTEXT', mariadb_prefix="),
        ("fulltext", "sqlite", "mysql_prefix='FULLTEXT', mariadb_prefix="),
    ],
    ids=["brin-sqlite", "gin-mysql", "gist-mariadb", "fulltext-pg", "fulltext-sqlite"],
)
def test_method_without_backend_support_is_rejected(
    method: Any, backend: str, dialect_kwargs: str
) -> None:
    with pytest.raises(
        ModelDefinitionError,
        match=rf"{backend} has no {method} indexes: .* pass {dialect_kwargs}",
    ):
        make_event_model(ormar.IndexColumns("title", method=method), backend=backend)


@pytest.mark.parametrize(
    "backend, expected",
    [
        ("postgresql", "CREATE INDEX ix_events_title ON events USING gin (title)"),
        ("sqlite", "CREATE INDEX ix_events_title ON events (title)"),
        ("mysql", "CREATE INDEX ix_events_title ON events (title)"),
    ],
)
def test_dialect_method_keyword_is_a_plain_index_elsewhere(
    backend: str, expected: str
) -> None:
    model = make_event_model(
        ormar.IndexColumns("title", postgresql_using="gin"), backend=backend
    )
    assert index_ddl(model=model, backend=backend) == expected


def test_mysql_index_keywords_reach_the_index() -> None:
    model = make_event_model(
        ormar.IndexColumns("title", mysql_length=10, mysql_using="BTREE"),
        backend="mysql",
    )
    assert index_ddl(model=model, backend="mysql") == (
        "CREATE INDEX ix_events_title ON events (title(10)) USING `BTREE`"
    )


def test_method_takes_operator_classes_and_condition() -> None:
    model = make_event_model(
        ormar.IndexColumns(
            "title",
            method="gin",
            postgresql_ops={"title": "gin_trgm_ops"},
            where="email IS NOT NULL",
        ),
        backend="postgresql",
    )
    assert index_ddl(model=model, backend="postgresql") == (
        "CREATE INDEX ix_events_title ON events USING gin (title gin_trgm_ops) "
        "WHERE email IS NOT NULL"
    )


@pytest.mark.parametrize(
    "build, message",
    [
        (
            lambda: ormar.IndexColumns("title", method=cast(Any, "hash")),
            r"Unknown index method 'hash', use one of \['gin', 'gist', 'brin'",
        ),
        (
            lambda: ormar.IndexColumns("title", method="gin", unique=True),
            "'gin' cannot build a unique index",
        ),
        (
            lambda: ormar.IndexColumns("title", method="gin", postgresql_using="gist"),
            "either method or postgresql_using, not both",
        ),
        (
            lambda: ormar.IndexColumns("email", nulls_not_distinct=True),
            r"nulls_not_distinct needs a unique index \(unique=True\)",
        ),
        (
            lambda: ormar.IndexColumns(
                "email",
                unique=True,
                nulls_not_distinct=True,
                postgresql_nulls_not_distinct=False,
            ),
            "either nulls_not_distinct or postgresql_nulls_not_distinct",
        ),
        (
            lambda: ormar.UniqueColumns(
                "email", nulls_not_distinct=True, postgresql_nulls_not_distinct=True
            ),
            "either nulls_not_distinct or postgresql_nulls_not_distinct",
        ),
    ],
    ids=[
        "unknown-method",
        "unique-method",
        "method-and-dialect-keyword",
        "nulls-not-unique",
        "index-nulls-and-dialect-keyword",
        "unique-nulls-and-dialect-keyword",
    ],
)
def test_invalid_options_are_rejected(build: Any, message: str) -> None:
    with pytest.raises(ModelDefinitionError, match=message):
        build()


def test_nulls_not_distinct_unique_index_on_postgresql() -> None:
    model = make_event_model(
        ormar.IndexColumns("email", unique=True, nulls_not_distinct=True),
        backend="postgresql",
    )
    assert index_ddl(model=model, backend="postgresql") == (
        "CREATE UNIQUE INDEX ix_events_email ON events (email) NULLS NOT DISTINCT"
    )


def test_nulls_not_distinct_unique_columns_on_postgresql() -> None:
    model = make_event_model(
        ormar.UniqueColumns("title", "email", nulls_not_distinct=True),
        backend="postgresql",
    )
    assert unique_ddl(model=model, backend="postgresql") == (
        "CONSTRAINT uc_events_title_email UNIQUE NULLS NOT DISTINCT (title, email)"
    )


@pytest.mark.parametrize("backend", ["sqlite", "mysql"])
@pytest.mark.parametrize(
    "constraint",
    [
        lambda: ormar.IndexColumns("email", unique=True, nulls_not_distinct=True),
        lambda: ormar.UniqueColumns("email", nulls_not_distinct=True),
    ],
    ids=["index", "unique-columns"],
)
def test_nulls_not_distinct_is_rejected_without_backend_support(
    constraint: Any, backend: str
) -> None:
    with pytest.raises(
        ModelDefinitionError, match=f"{backend} has no NULLS NOT DISTINCT"
    ):
        make_event_model(constraint(), backend=backend)


def test_dialect_nulls_not_distinct_applies_only_to_its_dialect() -> None:
    model = make_event_model(
        ormar.UniqueColumns("email", postgresql_nulls_not_distinct=True),
        backend="sqlite",
    )
    assert unique_ddl(model=model, backend="sqlite") == (
        "CONSTRAINT uc_events_email UNIQUE (email)"
    )


@pytest.mark.parametrize(
    "constraint, expected",
    [
        (
            lambda: ormar.IndexColumns("created", method="brin"),
            "CREATE INDEX ix_{table}_created ON {table} USING brin (created)",
        ),
        (
            lambda: ormar.IndexColumns(
                "email", method="gin", postgresql_ops={"email": "gin_trgm_ops"}
            ),
            "CREATE INDEX ix_{table}_email ON {table} USING gin (email gin_trgm_ops)",
        ),
        (
            lambda: ormar.IndexColumns("email", unique=True, nulls_not_distinct=True),
            "CREATE UNIQUE INDEX ix_{table}_email ON {table} (email) "
            "NULLS NOT DISTINCT",
        ),
    ],
    ids=["method", "method-and-operator-class", "nulls-not-distinct"],
)
@inherited_from
def test_inherited_index_keeps_its_options(
    constraint: Any, expected: str, abstract: bool
) -> None:
    for model in make_inheriting_models(
        constraint=constraint(), backend="postgresql", abstract=abstract
    ):
        table = model.ormar_config.tablename
        assert index_ddl(model=model, backend="postgresql") == expected.format(
            table=table
        )


@pytest.mark.parametrize(
    "constraint",
    [
        lambda: ormar.UniqueColumns("email", nulls_not_distinct=True),
        lambda: ormar.UniqueColumns("email", postgresql_nulls_not_distinct=True),
    ],
    ids=["option", "dialect-keyword"],
)
@inherited_from
def test_inherited_unique_columns_keep_nulls_not_distinct(
    constraint: Any, abstract: bool
) -> None:
    for model in make_inheriting_models(
        constraint=constraint(), backend="postgresql", abstract=abstract
    ):
        table = model.ormar_config.tablename
        assert unique_ddl(model=model, backend="postgresql") == (
            f"CONSTRAINT uc_{table}_email UNIQUE NULLS NOT DISTINCT (email)"
        )


@inherited_from
def test_inherited_unique_columns_keep_info_comment_and_deferrable(
    abstract: bool,
) -> None:
    models = make_inheriting_models(
        constraint=ormar.UniqueColumns(
            "email",
            info={"owner": "events"},
            comment="one account per email",
            deferrable=True,
            initially="DEFERRED",
        ),
        backend="postgresql",
        abstract=abstract,
    )
    for model in models:
        (unique,) = [
            constraint
            for constraint in model.ormar_config.table.constraints
            if isinstance(constraint, sqlalchemy.UniqueConstraint)
        ]
        assert (unique.info, unique.comment, unique.deferrable, unique.initially) == (
            {"owner": "events"},
            "one account per email",
            True,
            "DEFERRED",
        )


@pytest.mark.parametrize("backend", ["sqlite", "mysql"])
@pytest.mark.parametrize(
    "constraint, message",
    [
        (
            lambda: ormar.UniqueColumns("email", nulls_not_distinct=True),
            "has no NULLS NOT DISTINCT: the unique key of {table}",
        ),
        (
            lambda: ormar.IndexColumns("email", unique=True, nulls_not_distinct=True),
            "has no NULLS NOT DISTINCT: the unique key of {table}",
        ),
        (
            lambda: ormar.IndexColumns("created", method="brin"),
            "has no brin indexes: the index of {table}",
        ),
    ],
    ids=["unique-nulls", "index-nulls", "index-method"],
)
@pytest.mark.parametrize(
    "abstract, table",
    [(True, "first"), (False, "parent")],
    ids=["abstract", "concrete"],
)
def test_inherited_option_is_rejected_without_backend_support(
    abstract: bool, table: str, constraint: Any, message: str, backend: str
) -> None:
    expected = f"{backend} {message.format(table=table)}"
    with pytest.raises(ModelDefinitionError, match=expected):
        make_inheriting_models(
            constraint=constraint(), backend=backend, abstract=abstract
        )
