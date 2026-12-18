"""
``IndexColumns(where=)`` builds a partial index on PostgreSQL and SQLite and is
rejected as unique on MySQL; ``case_insensitive`` can name the lowered columns.
Inherited indexes keep their uniqueness, condition and dialect keywords. The
models are built on database urls of each backend without connecting, so every
check runs on every test backend.
"""

from typing import Any, Optional, cast

import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.schema import CreateIndex
from sqlalchemy.sql import ClauseElement

import ormar
from ormar.databases.dialects import PostgresRules, SqliteRules
from ormar.exceptions import ModelDefinitionError, QueryDefinitionError
from ormar.queryset.templates import value_binds

DATABASE_URLS = {
    "postgresql": "postgresql+asyncpg://user:password@localhost/db",
    "sqlite": "sqlite+aiosqlite:///partial.db",
    "mysql": "mysql+asyncmy://user:password@localhost/db",
}
DIALECTS = {
    "postgresql": postgresql.dialect(),
    "sqlite": sqlite.dialect(),
    "mysql": mysql.dialect(),
}


def make_config(backend: str = "postgresql", **kwargs: Any) -> ormar.OrmarConfig:
    return ormar.OrmarConfig(
        database=ormar.DatabaseConnection(DATABASE_URLS[backend]),
        metadata=sqlalchemy.MetaData(),
        not_null_defaults=True,
        **kwargs,
    )


def make_code_model(
    *constraints: Any, backend: str = "postgresql", unique_code: bool = False
) -> type[ormar.Model]:
    class Code(ormar.Model):
        ormar_config = make_config(
            backend=backend, tablename="codes", constraints=list(constraints)
        )

        id: int = ormar.Integer(primary_key=True)
        code_hash: str = ormar.String(max_length=50, unique=unique_code)
        title: str = ormar.String(max_length=50)
        used_at: Optional[int] = ormar.Integer(nullable=True)

    return Code


def index_ddl(model: type[ormar.Model], backend: str) -> str:
    (index,) = model.ormar_config.table.indexes
    return str(CreateIndex(index).compile(dialect=DIALECTS[backend])).strip()


@pytest.mark.parametrize(
    "where",
    ["used_at IS NULL", sqlalchemy.column("used_at").is_(None)],
    ids=["sql", "expression"],
)
@pytest.mark.parametrize("backend", ["postgresql", "sqlite"])
def test_where_builds_partial_index(where: Any, backend: str) -> None:
    model = make_code_model(
        ormar.IndexColumns("code_hash", unique=True, where=where), backend=backend
    )
    assert index_ddl(model=model, backend=backend) == (
        "CREATE UNIQUE INDEX ix_codes_code_hash ON codes (code_hash) "
        "WHERE used_at IS NULL"
    )


def test_where_combines_with_case_insensitive() -> None:
    model = make_code_model(
        ormar.IndexColumns(
            "code_hash", unique=True, case_insensitive=True, where="used_at IS NULL"
        )
    )
    assert index_ddl(model=model, backend="postgresql") == (
        "CREATE UNIQUE INDEX ix_codes_lower_code_hash ON codes (lower(code_hash)) "
        "WHERE used_at IS NULL"
    )


@pytest.mark.parametrize("keyword", ["postgresql_where", "sqlite_where"])
def test_where_with_dialect_where_is_rejected(keyword: str) -> None:
    dialect_where: dict[str, Any] = {keyword: "used_at IS NULL"}
    with pytest.raises(ModelDefinitionError, match="either where or"):
        ormar.IndexColumns("code_hash", where="used_at IS NULL", **dialect_where)


def test_unique_partial_index_is_rejected_on_mysql() -> None:
    with pytest.raises(ModelDefinitionError, match="mysql has no partial indexes"):
        make_code_model(
            ormar.IndexColumns("code_hash", unique=True, where="used_at IS NULL"),
            backend="mysql",
        )


def test_plain_partial_index_is_a_full_index_on_mysql() -> None:
    model = make_code_model(
        ormar.IndexColumns("code_hash", where="used_at IS NULL"), backend="mysql"
    )
    assert index_ddl(model=model, backend="mysql") == (
        "CREATE INDEX ix_codes_code_hash ON codes (code_hash)"
    )


@pytest.mark.parametrize(
    "columns, case_insensitive, expected",
    [
        (("code_hash", "title"), ["title"], "(code_hash, lower(title))"),
        (("code_hash", "title"), True, "(lower(code_hash), lower(title))"),
        (
            (sqlalchemy.func.upper(sqlalchemy.column("code_hash")), "title"),
            True,
            "(upper(code_hash), lower(title))",
        ),
    ],
    ids=["listed", "all", "expression-kept"],
)
def test_case_insensitive_columns(
    columns: tuple, case_insensitive: Any, expected: str
) -> None:
    model = make_code_model(
        ormar.IndexColumns(*columns, unique=True, case_insensitive=case_insensitive)
    )
    assert index_ddl(model=model, backend="postgresql").endswith(f"ON codes {expected}")


def test_case_insensitive_string_is_rejected() -> None:
    with pytest.raises(ModelDefinitionError, match=r"pass \['title'\]"):
        ormar.IndexColumns("code_hash", "title", case_insensitive="title")


def test_case_insensitive_unknown_column_is_rejected() -> None:
    with pytest.raises(ModelDefinitionError, match=r"\['name'\]"):
        ormar.IndexColumns("code_hash", unique=True, case_insensitive=["name"])


def make_inheriting_models(constraint: Any, backend: str) -> list[type[ormar.Model]]:
    config = make_config(backend=backend)

    class Parent(ormar.Model):
        ormar_config = config.copy(abstract=True, constraints=[constraint])

        id: int = ormar.Integer(primary_key=True)
        code_hash: str = ormar.String(max_length=50)
        used_at: Optional[int] = ormar.Integer(nullable=True)

    class First(Parent):
        ormar_config = config.copy(tablename="first")

    class Second(Parent):
        ormar_config = config.copy(tablename="second")

    return [First, Second]


@pytest.mark.parametrize(
    "constraint, backend, expected",
    [
        (
            lambda: ormar.IndexColumns("code_hash", unique=True),
            "postgresql",
            "CREATE UNIQUE INDEX ix_{table}_code_hash ON {table} (code_hash)",
        ),
        (
            lambda: ormar.IndexColumns(
                "code_hash", unique=True, postgresql_where="used_at IS NULL"
            ),
            "postgresql",
            "CREATE UNIQUE INDEX ix_{table}_code_hash ON {table} (code_hash) "
            "WHERE used_at IS NULL",
        ),
        (
            lambda: ormar.IndexColumns(
                "code_hash", unique=True, where="used_at IS NULL"
            ),
            "sqlite",
            "CREATE UNIQUE INDEX ix_{table}_code_hash ON {table} (code_hash) "
            "WHERE used_at IS NULL",
        ),
        (
            lambda: ormar.IndexColumns("code_hash", unique=True, case_insensitive=True),
            "postgresql",
            "CREATE UNIQUE INDEX ix_{table}_lower_code_hash "
            "ON {table} (lower(code_hash))",
        ),
    ],
    ids=["unique", "dialect-where", "where", "case-insensitive"],
)
def test_inherited_index_keeps_its_definition(
    constraint: Any, backend: str, expected: str
) -> None:
    for model in make_inheriting_models(constraint=constraint(), backend=backend):
        table = model.ormar_config.tablename
        assert index_ddl(model=model, backend=backend) == expected.format(table=table)


def test_inherited_index_keeps_info_and_raw_sql() -> None:
    models = make_inheriting_models(
        constraint=ormar.IndexColumns(
            sqlalchemy.text("lower(code_hash)"), info={"owner": "codes"}
        ),
        backend="postgresql",
    )
    for model in models:
        (index,) = model.ormar_config.table.indexes
        assert index.info == {"owner": "codes"}
        assert index_ddl(model=model, backend="postgresql").endswith(
            "(lower(code_hash))"
        )


def test_inherited_unique_partial_index_is_rejected_on_mysql() -> None:
    with pytest.raises(ModelDefinitionError, match="mysql has no partial indexes"):
        make_inheriting_models(
            constraint=ormar.IndexColumns(
                "code_hash", unique=True, where="used_at IS NULL"
            ),
            backend="mysql",
        )


def test_inherited_expression_index_checks_its_columns() -> None:
    config = make_config()

    class Parent(ormar.Model):
        ormar_config = config.copy(
            abstract=True,
            constraints=[ormar.IndexColumns("title", case_insensitive=True)],
        )

        id: int = ormar.Integer(primary_key=True)
        title: str = ormar.String(max_length=50)

    with pytest.raises(ModelDefinitionError, match="not in the model fields"):

        class Child(Parent):
            ormar_config = config.copy(tablename="child")

            title: str = ormar.String(max_length=50, name="renamed")


CONFLICT_RULES = {
    "postgresql": PostgresRules(backend_name="postgresql"),
    "sqlite": SqliteRules(backend_name="sqlite"),
}


def conflict_sql(model: type[ormar.Model], backend: str, target: tuple) -> str:
    table = model.ormar_config.table
    statement = CONFLICT_RULES[backend].conflict_insert(
        table=table,
        values=value_binds(table=table, names=("code_hash", "title")),
        on_conflict="update",
        target=target,
        update_names=("title",),
        on_update=(),
        returning=(),
    )
    return str(cast(ClauseElement, statement).compile(dialect=DIALECTS[backend]))


@pytest.mark.parametrize("backend", ["postgresql", "sqlite"])
@pytest.mark.parametrize(
    "constraint",
    [
        lambda: ormar.IndexColumns("code_hash", unique=True, where="used_at IS NULL"),
        lambda: ormar.IndexColumns(
            "code_hash",
            unique=True,
            postgresql_where="used_at IS NULL",
            sqlite_where="used_at IS NULL",
        ),
    ],
    ids=["where", "dialect-where"],
)
def test_conflict_on_partial_unique_index_repeats_its_condition(
    constraint: Any, backend: str
) -> None:
    model = make_code_model(constraint(), backend=backend)
    assert "ON CONFLICT (code_hash) WHERE used_at IS NULL DO UPDATE" in conflict_sql(
        model=model, backend=backend, target=("code_hash",)
    )


@pytest.mark.parametrize(
    "constraint, target",
    [
        (
            ormar.IndexColumns("code_hash", unique=True, where="used_at IS NULL"),
            ("id",),
        ),
        (ormar.IndexColumns("code_hash", where="used_at IS NULL"), ("code_hash",)),
        (ormar.IndexColumns("code_hash", unique=True), ("code_hash",)),
        (
            ormar.IndexColumns(
                "code_hash", unique=True, case_insensitive=True, where="used_at IS NULL"
            ),
            ("code_hash",),
        ),
        (
            ormar.IndexColumns(
                "code_hash", "title", unique=True, where="used_at IS NULL"
            ),
            ("code_hash",),
        ),
    ],
    ids=["other-target", "not-unique", "full-index", "functional", "more-columns"],
)
def test_conflict_target_without_partial_index_has_no_condition(
    constraint: Any, target: tuple
) -> None:
    model = make_code_model(constraint)
    sql = conflict_sql(model=model, backend="postgresql", target=target)
    assert f"ON CONFLICT ({', '.join(target)}) DO UPDATE" in sql


PARTIAL = "used_at IS NULL"


@pytest.mark.parametrize("backend", ["postgresql", "sqlite"])
@pytest.mark.parametrize(
    "full_key, unique_code, target",
    [
        (lambda: ormar.UniqueColumns("code_hash"), False, ("code_hash",)),
        (lambda: ormar.IndexColumns("code_hash", unique=True), False, ("code_hash",)),
        (None, True, ("code_hash",)),
        (
            lambda: ormar.UniqueColumns("title", "code_hash"),
            False,
            ("code_hash", "title"),
        ),
    ],
    ids=["unique-columns", "unique-index", "unique-field", "unordered-columns"],
)
def test_full_unique_key_wins_over_partial_index(
    full_key: Any, unique_code: bool, target: tuple, backend: str
) -> None:
    constraints = [ormar.IndexColumns(*target, unique=True, where=PARTIAL)]
    if full_key is not None:
        constraints.append(full_key())
    model = make_code_model(*constraints, backend=backend, unique_code=unique_code)
    sql = conflict_sql(model=model, backend=backend, target=target)
    assert f"ON CONFLICT ({', '.join(target)}) DO UPDATE" in sql


@pytest.mark.parametrize("backend", ["postgresql", "sqlite"])
def test_primary_key_wins_over_partial_index(backend: str) -> None:
    model = make_code_model(
        ormar.IndexColumns("id", unique=True, where=PARTIAL), backend=backend
    )
    sql = conflict_sql(model=model, backend=backend, target=("id",))
    assert "ON CONFLICT (id) DO UPDATE" in sql


def test_several_partial_indexes_on_target_are_rejected() -> None:
    model = make_code_model(
        ormar.IndexColumns("code_hash", unique=True, where=PARTIAL, name="ix_live"),
        ormar.IndexColumns("code_hash", unique=True, where="title = 'a'", name="ix_a"),
    )
    with pytest.raises(QueryDefinitionError, match=r"\['ix_a', 'ix_live'\]"):
        conflict_sql(model=model, backend="postgresql", target=("code_hash",))


def test_dialect_where_applies_only_to_its_dialect() -> None:
    model = make_code_model(
        ormar.IndexColumns(
            "code_hash", unique=True, postgresql_where="used_at IS NULL"
        ),
        backend="sqlite",
    )
    assert "ON CONFLICT (code_hash) DO UPDATE" in conflict_sql(
        model=model, backend="sqlite", target=("code_hash",)
    )
