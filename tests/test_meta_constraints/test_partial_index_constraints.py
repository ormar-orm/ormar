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
from sqlalchemy.schema import CreateIndex, CreateTable
from sqlalchemy.sql import ClauseElement

import ormar
from ormar.databases.dialects import LiteralCondition, PostgresRules, SqliteRules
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


def test_escaped_colon_in_where_is_not_a_bind_parameter() -> None:
    model = make_code_model(ormar.IndexColumns("code_hash", where=r"title = '\:live'"))
    assert index_ddl(model=model, backend="postgresql").endswith(
        "WHERE title = ':live'"
    )


@pytest.mark.parametrize("backend", ["postgresql", "sqlite"])
def test_dialect_where_takes_a_string(backend: str) -> None:
    dialect_where: dict[str, Any] = {f"{backend}_where": "used_at IS NULL"}
    model = make_code_model(
        ormar.IndexColumns("code_hash", **dialect_where), backend=backend
    )
    assert index_ddl(model=model, backend=backend).endswith("WHERE used_at IS NULL")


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


inherited_from = pytest.mark.parametrize(
    "abstract", [True, False], ids=["abstract", "concrete"]
)


def make_inheriting_models(
    constraint: Any, backend: str, abstract: bool
) -> list[type[ormar.Model]]:
    """
    Build two children of one parent and return every model that has a table, so
    a concrete parent is checked to keep its own index too.
    """
    config = make_config(backend=backend)

    class Parent(ormar.Model):
        ormar_config = config.copy(
            tablename="parent", abstract=abstract, constraints=[constraint]
        )

        id: int = ormar.Integer(primary_key=True)
        code_hash: str = ormar.String(max_length=50)
        used_at: Optional[int] = ormar.Integer(nullable=True)

    class First(Parent):
        ormar_config = config.copy(tablename="first")

    class Second(Parent):
        ormar_config = config.copy(tablename="second")

    return [First, Second] if abstract else [Parent, First, Second]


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
        (
            lambda: ormar.IndexColumns("code_hash", "used_at"),
            "mysql",
            "CREATE INDEX ix_{table}_code_hash_used_at ON {table} (code_hash, used_at)",
        ),
    ],
    ids=["unique", "dialect-where", "where", "case-insensitive", "two-columns"],
)
@inherited_from
def test_inherited_index_keeps_its_definition(
    constraint: Any, backend: str, expected: str, abstract: bool
) -> None:
    for model in make_inheriting_models(
        constraint=constraint(), backend=backend, abstract=abstract
    ):
        table = model.ormar_config.tablename
        assert index_ddl(model=model, backend=backend) == expected.format(table=table)


@pytest.mark.parametrize(
    "abstract, expected",
    [
        (True, ["ix_first_code_hash", "ix_second_code_hash"]),
        (False, ["ix_explicit", "ix_first_code_hash", "ix_second_code_hash"]),
    ],
    ids=["abstract", "concrete"],
)
def test_explicit_index_name_is_not_inherited(
    abstract: bool, expected: list[str]
) -> None:
    models = make_inheriting_models(
        constraint=ormar.IndexColumns("code_hash", name="ix_explicit"),
        backend="postgresql",
        abstract=abstract,
    )
    assert [
        index.name for model in models for index in model.ormar_config.table.indexes
    ] == expected


@pytest.mark.parametrize("name", [None, "ix_live"], ids=["generated", "explicit"])
def test_second_index_on_the_same_columns_gets_a_number(name: Optional[str]) -> None:
    config = make_config()

    class Parent(ormar.Model):
        ormar_config = config.copy(
            abstract=True,
            constraints=[
                ormar.IndexColumns("code_hash"),
                ormar.IndexColumns("code_hash", where="id > 1", name=name),
                ormar.IndexColumns("code_hash", where="id > 2"),
            ],
        )

        id: int = ormar.Integer(primary_key=True)
        code_hash: str = ormar.String(max_length=50)

    class First(Parent):
        ormar_config = config.copy(tablename="first")

    class Second(First):
        ormar_config = config.copy(tablename="second")

    for model in (First, Second):
        table = model.ormar_config.table
        assert sorted(str(index.name) for index in table.indexes) == [
            f"ix_{table.name}_code_hash",
            f"ix_{table.name}_code_hash_2",
            f"ix_{table.name}_code_hash_3",
        ]


@pytest.mark.parametrize(
    "convention, schema, expected",
    [
        (None, None, ["ix_first_code_hash", "ix_first_code_hash_2"]),
        (None, "shop", ["ix_first_code_hash", "ix_shop_first_code_hash"]),
        (
            {"ix": "own_%(column_0_name)s"},
            None,
            ["ix_first_code_hash", "own_code_hash"],
        ),
    ],
    ids=["default", "schema", "naming-convention"],
)
def test_inherited_index_beside_an_indexed_field_has_its_own_name(
    convention: Any, schema: Optional[str], expected: list[str]
) -> None:
    config = make_config()
    config.metadata = sqlalchemy.MetaData(naming_convention=convention)

    class Parent(ormar.Model):
        ormar_config = config.copy(
            abstract=True,
            constraints=[
                ormar.IndexColumns("code_hash", where="id > 1", name="ix_live")
            ],
        )

        id: int = ormar.Integer(primary_key=True)
        code_hash: str = ormar.String(max_length=50, index=True)

    class First(Parent):
        ormar_config = config.copy(tablename="first", schema=schema)

    names = [str(index.name) for index in First.ormar_config.table.indexes]
    assert sorted(names) == expected


@inherited_from
def test_inherited_index_keeps_info_and_raw_sql(abstract: bool) -> None:
    models = make_inheriting_models(
        constraint=ormar.IndexColumns(
            sqlalchemy.text("lower(code_hash)"), info={"owner": "codes"}
        ),
        backend="postgresql",
        abstract=abstract,
    )
    for model in models:
        (index,) = model.ormar_config.table.indexes
        assert index.info == {"owner": "codes"}
        assert index_ddl(model=model, backend="postgresql").endswith(
            "(lower(code_hash))"
        )


@inherited_from
def test_inherited_unique_partial_index_is_rejected_on_mysql(abstract: bool) -> None:
    with pytest.raises(ModelDefinitionError, match="mysql has no partial indexes"):
        make_inheriting_models(
            constraint=ormar.IndexColumns(
                "code_hash", unique=True, where="used_at IS NULL"
            ),
            backend="mysql",
            abstract=abstract,
        )


@pytest.mark.parametrize(
    "constraint, expected",
    [
        (
            lambda: ormar.IndexColumns("db_code", unique=True),
            "CREATE UNIQUE INDEX ix_{table}_db_code ON {table} (db_code)",
        ),
        (
            lambda: ormar.IndexColumns("db_code", unique=True, where="used_at IS NULL"),
            "CREATE UNIQUE INDEX ix_{table}_db_code ON {table} (db_code) "
            "WHERE used_at IS NULL",
        ),
        (
            lambda: ormar.IndexColumns(
                "used_at", "db_code", unique=True, case_insensitive=["db_code"]
            ),
            "CREATE UNIQUE INDEX ix_{table}_used_at_lower_db_code "
            "ON {table} (used_at, lower(db_code))",
        ),
        (
            lambda: ormar.IndexColumns("db_code", postgresql_using="hash"),
            "CREATE INDEX ix_{table}_db_code ON {table} USING hash (db_code)",
        ),
    ],
    ids=["unique", "where", "case-insensitive", "dialect-keyword"],
)
@inherited_from
def test_index_inherited_over_two_levels(
    constraint: Any, expected: str, abstract: bool
) -> None:
    config = make_config()

    class Top(ormar.Model):
        ormar_config = config.copy(
            tablename="top", abstract=abstract, constraints=[constraint()]
        )

        id: int = ormar.Integer(primary_key=True)
        code_hash: str = ormar.String(max_length=50, name="db_code")
        used_at: Optional[int] = ormar.Integer(nullable=True)

    class Middle(Top):
        ormar_config = config.copy(tablename="middle")

    class Child(Middle):
        ormar_config = config.copy(tablename="child")

    for model in [Middle, Child] if abstract else [Top, Middle, Child]:
        table = model.ormar_config.tablename
        assert index_ddl(model=model, backend="postgresql") == expected.format(
            table=table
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


@pytest.mark.parametrize(
    "constraint, expected",
    [
        (lambda: ormar.UniqueColumns("note"), "uc_link_note UNIQUE (note)"),
        (
            lambda: ormar.UniqueColumns("note", name="uq_mine"),
            "uq_mine UNIQUE (note)",
        ),
        (
            lambda: ormar.UniqueColumns("note", deferrable=True, initially="DEFERRED"),
            "uc_link_note UNIQUE (note) DEFERRABLE INITIALLY DEFERRED",
        ),
        (
            lambda: ormar.UniqueColumns("note", postgresql_nulls_not_distinct=True),
            "uc_link_note UNIQUE NULLS NOT DISTINCT (note)",
        ),
        (
            lambda: ormar.CheckColumns("position > 0", name="ck_mine"),
            "ck_mine CHECK (position > 0)",
        ),
        (
            lambda: postgresql.ExcludeConstraint(
                (sqlalchemy.column("position"), "="), name="ex_mine", using="btree"
            ),
            "ex_mine EXCLUDE USING btree (position WITH =)",
        ),
    ],
    ids=["unique", "named", "deferrable", "nulls-not-distinct", "check", "exclude"],
)
def test_inherited_link_table_keeps_other_constraints_as_they_are(
    constraint: Any, expected: str
) -> None:
    config = make_config()

    class Tag(ormar.Model):
        ormar_config = config.copy(tablename="tag")

        id: int = ormar.Integer(primary_key=True)

    class Link(ormar.Model):
        ormar_config = config.copy(tablename="link", constraints=[constraint()])

        id: int = ormar.Integer(primary_key=True)
        note: Optional[str] = ormar.String(max_length=50, nullable=True)
        position: int = ormar.Integer(default=1)

    class Tagged(ormar.Model):
        ormar_config = config.copy(abstract=True)

        id: int = ormar.Integer(primary_key=True)
        tags = ormar.ManyToMany(Tag, through=Link, related_name="tagged")

    class Post(Tagged):
        ormar_config = config.copy(tablename="post")

    table = config.metadata.tables["link_post"]
    ddl = str(CreateTable(table).compile(dialect=DIALECTS["postgresql"]))
    assert f"CONSTRAINT {expected}," in ddl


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


@pytest.mark.parametrize("backend", ["postgresql", "sqlite"])
@pytest.mark.parametrize(
    "where, expected",
    [
        (sqlalchemy.column("title") == "live", "title = 'live'"),
        (sqlalchemy.column("title").in_(["a", "b"]), "title IN ('a', 'b')"),
        (sqlalchemy.column("used_at") > 5, "used_at > 5"),
        (
            sqlalchemy.text("title = :title").bindparams(title="live"),
            "title = 'live'",
        ),
    ],
    ids=["equals", "in", "greater", "text-bind"],
)
def test_conflict_condition_has_its_values_in_the_sql(
    where: Any, expected: str, backend: str
) -> None:
    model = make_code_model(
        ormar.IndexColumns("code_hash", unique=True, where=where), backend=backend
    )
    assert index_ddl(model=model, backend=backend).endswith(f"WHERE {expected}")
    sql = conflict_sql(model=model, backend=backend, target=("code_hash",))
    assert f"ON CONFLICT (code_hash) WHERE {expected} DO UPDATE" in sql


def test_literal_condition_values_are_part_of_the_cache_key() -> None:
    column: sqlalchemy.ColumnClause[str] = sqlalchemy.column("title")
    live, same, dead = (
        LiteralCondition(condition=column == value)._generate_cache_key()
        for value in ("live", "live", "dead")
    )
    assert live is not None and same is not None and dead is not None
    assert live.key == same.key
    assert live.key != dead.key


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
        (
            ormar.IndexColumns(
                "code_hash",
                "title",
                unique=True,
                case_insensitive=["title"],
                where="used_at IS NULL",
            ),
            ("code_hash",),
        ),
    ],
    ids=[
        "other-target",
        "not-unique",
        "full-index",
        "functional",
        "more-columns",
        "column-and-expression",
    ],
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
