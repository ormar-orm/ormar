import decimal
import enum
import uuid
from typing import Optional

import pydantic
import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.dialects.mysql.asyncmy import MySQLDialect_asyncmy
from sqlalchemy.dialects.postgresql.asyncpg import PGDialect_asyncpg
from sqlalchemy.dialects.sqlite.aiosqlite import SQLiteDialect_aiosqlite
from sqlalchemy.engine import Dialect
from sqlalchemy.schema import CreateColumn, CreateTable

import ormar
from tests.lifespan import init_tests
from tests.schema_helpers import AddColumn
from tests.settings import create_config

base_ormar_config = create_config()

SQLALCHEMY_VERSION = tuple(int(part) for part in sqlalchemy.__version__.split(".")[:2])


class Color(enum.Enum):
    RED = "red"
    BLUE = "blue"


class Level(enum.IntEnum):
    LOW = 1


class Gadget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="default_gadgets")

    id: int = ormar.Integer(primary_key=True)
    label: str = ormar.String(max_length=50)
    flag: bool = ormar.Boolean(default=False)
    active: bool = ormar.Boolean(default=True)
    count: int = ormar.Integer(default=5)
    offset: int = ormar.Integer(default=-3)
    big_count: int = ormar.BigInteger(default=2**53 + 1)
    ratio: float = ormar.Float(default=0.5)
    whole_ratio: float = ormar.Float(default=2)
    tiny_ratio: float = ormar.Float(default=-1.5e-05)
    price: decimal.Decimal = ormar.Decimal(
        default=decimal.Decimal("1.50"), max_digits=10, decimal_places=2
    )
    whole_price: decimal.Decimal = ormar.Decimal(
        default=3, max_digits=10, decimal_places=2
    )
    name: str = ormar.String(max_length=20, default="it's")
    backslash: str = ormar.String(max_length=20, default="C:\\path\\n")
    percent: str = ormar.String(max_length=20, default="50%% off :name %s")
    multiline: str = ormar.String(max_length=20, default="first\nsecond")
    accented: str = ormar.String(max_length=20, default="zażółć 🙂")
    lone_percent: str = ormar.String(max_length=20, default="100%")


class Excluded(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="default_excluded")

    id: int = ormar.Integer(primary_key=True)
    notes: Optional[str] = ormar.Text(default="note")
    payload: Optional[dict] = ormar.JSON(default={"key": 1})
    data: Optional[bytes] = ormar.LargeBinary(max_length=10, default=b"bytes")
    color: Optional[Color] = ormar.Enum(enum_class=Color, default=Color.RED)
    shade: Optional[str] = ormar.String(max_length=10, default=Color.BLUE)
    token: Optional[uuid.UUID] = ormar.UUID(default=uuid.uuid4)
    counter: Optional[int] = ormar.Integer(default=lambda: 1)
    flag_as_int: Optional[bool] = ormar.Boolean(default=0)
    number_as_str: Optional[int] = ormar.Integer(default="5")
    number_as_enum: Optional[int] = ormar.Integer(default=Level.LOW)
    number_as_bool: Optional[int] = ormar.Integer(default=True)
    huge_ratio: Optional[float] = ormar.Float(default=10**400)
    not_a_number: Optional[float] = ormar.Float(default=float("nan"))
    infinite_price: Optional[decimal.Decimal] = ormar.Decimal(
        default=decimal.Decimal("Infinity"), max_digits=10, decimal_places=2
    )
    secret: Optional[str] = ormar.String(
        max_length=200,
        default="hidden",
        encrypt_secret="secret123",
        encrypt_backend=ormar.EncryptBackends.FERNET,
    )


class StringPk(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="default_string_pk")

    code: str = ormar.String(max_length=10, primary_key=True, default="main")


class Account(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="default_accounts")

    tenant_id: int = ormar.Integer(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)


class Membership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="default_memberships")

    id: int = ormar.Integer(primary_key=True)
    account: Optional[Account] = ormar.ForeignKey(
        Account,
        columns={"tenant_id": "tenant_id", "login": "account_login"},
        related_name="memberships",
    )
    tenant_id: int = ormar.Integer(default=4, nullable=False)


class Explicit(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="default_explicit")

    id: int = ormar.Integer(primary_key=True)
    count: int = ormar.Integer(default=1, server_default=sqlalchemy.text("2"))
    flag: bool = ormar.Boolean(default=False, nullable=False)
    strict_flag: bool = ormar.Boolean(default=True, sql_nullable=False)
    loose_count: Optional[int] = ormar.Integer(default=7, nullable=True)


create_test_database = init_tests(base_ormar_config)

DERIVED_DEFAULTS = {
    "flag": False,
    "active": True,
    "count": 5,
    "offset": -3,
    "big_count": 9007199254740993,
    "ratio": 0.5,
    "whole_ratio": 2.0,
    "tiny_ratio": -1.5e-05,
    "price": decimal.Decimal("1.50"),
    "whole_price": decimal.Decimal("3.00"),
    "name": "it's",
    "backslash": "C:\\path\\n",
    "percent": "50%% off :name %s",
    "multiline": "first\nsecond",
    "accented": "zażółć 🙂",
    "lone_percent": "100%",
}


def server_default_sql(
    table: sqlalchemy.Table, column_name: str, dialect: Dialect
) -> str:
    """
    Render the server default of a column as the DDL text the database receives.

    Drivers with the format paramstyle (asyncmy, aiomysql) format the statement
    with the empty parameters SQLAlchemy passes along with DDL, which turns the
    ``%%`` SQLAlchemy escapes percent signs with back into ``%``.
    """
    column = table.columns[column_name]
    ddl = str(CreateColumn(column).compile(dialect=dialect))
    if dialect.paramstyle == "format":
        ddl = ddl % ()
    return ddl.split(" DEFAULT ", 1)[1].removesuffix(" NOT NULL")


def connected_dialect(dialect_class: type, backslash_escapes: bool) -> Dialect:
    """
    Dialect with the string escaping SQLAlchemy sets up when it connects:
    backslash escapes in string literals are off on PostgreSQL with
    standard_conforming_strings (the default since 9.1) and on MySQL with
    NO_BACKSLASH_ESCAPES in sql_mode. A dialect that has not connected yet
    assumes them on for MySQL, and for PostgreSQL before SQLAlchemy 2.1.
    """
    dialect = dialect_class()
    dialect._backslash_escapes = backslash_escapes
    return dialect


def mysql_expression(literal: str) -> str:
    """
    SQLAlchemy 2.1 parenthesises MySQL defaults that are not plain words or
    numbers, which MySQL 8.0.13+ takes as expression defaults; SQLAlchemy 2.0
    leaves them as they are, and 2.1 does too for servers before 8.0.13.
    """
    return f"({literal})" if SQLALCHEMY_VERSION >= (2, 1) else literal


# the DEFAULT clause of each Gadget column as each database receives it
SQLITE_DEFAULTS = {
    "flag": "false",
    "active": "true",
    "count": "5",
    # SQLAlchemy parenthesises defaults that are not plain words or numbers;
    # SQLite takes them as constant expressions, in ALTER TABLE ADD COLUMN too
    "offset": "(-3)",
    "big_count": "9007199254740993",
    "ratio": "(0.5)",
    "whole_ratio": "(2.0)",
    "tiny_ratio": "(-1.5e-05)",
    "price": "(1.50)",
    "whole_price": "3",
    "name": "'it''s'",
    # backslashes are plain characters in standard SQL string literals
    "backslash": "'C:\\path\\n'",
    "percent": "'50%% off :name %s'",
    "multiline": "'first\nsecond'",
    "accented": "'zażółć 🙂'",
    "lone_percent": "'100%'",
}

POSTGRESQL_DEFAULTS = {
    "flag": "false",
    "active": "true",
    "count": "5",
    "offset": "-3",
    "big_count": "9007199254740993",
    "ratio": "0.5",
    "whole_ratio": "2.0",
    "tiny_ratio": "-1.5e-05",
    "price": "1.50",
    "whole_price": "3",
    "name": "'it''s'",
    # standard_conforming_strings: backslashes are plain characters
    "backslash": "'C:\\path\\n'",
    "percent": "'50%% off :name %s'",
    "multiline": "'first\nsecond'",
    "accented": "'zażółć 🙂'",
    "lone_percent": "'100%'",
}

MYSQL_DEFAULTS = {
    # BOOL is TINYINT(1) and false/true are 0/1
    "flag": "false",
    "active": "true",
    "count": "5",
    "offset": mysql_expression("-3"),
    "big_count": "9007199254740993",
    "ratio": mysql_expression("0.5"),
    "whole_ratio": mysql_expression("2.0"),
    "tiny_ratio": mysql_expression("-1.5e-05"),
    "price": mysql_expression("1.50"),
    "whole_price": "3",
    "name": "'it''s'",
    # backslash is an escape character in MySQL string literals by default
    "backslash": "'C:\\\\path\\\\n'",
    "percent": "'50%% off :name %s'",
    "multiline": "'first\nsecond'",
    "accented": "'zażółć 🙂'",
    "lone_percent": "'100%'",
}

MYSQL_NO_BACKSLASH_ESCAPES_DEFAULTS = {
    **MYSQL_DEFAULTS,
    "backslash": "'C:\\path\\n'",
}

DIALECT_DEFAULTS = [
    pytest.param(SQLiteDialect_aiosqlite(), SQLITE_DEFAULTS, id="sqlite"),
    pytest.param(
        connected_dialect(PGDialect_asyncpg, backslash_escapes=False),
        POSTGRESQL_DEFAULTS,
        id="postgresql",
    ),
    pytest.param(
        connected_dialect(MySQLDialect_asyncmy, backslash_escapes=True),
        MYSQL_DEFAULTS,
        id="mysql",
    ),
    pytest.param(
        connected_dialect(MySQLDialect_asyncmy, backslash_escapes=False),
        MYSQL_NO_BACKSLASH_ESCAPES_DEFAULTS,
        id="mysql-no-backslash-escapes",
    ),
]


@pytest.mark.parametrize("dialect,expected_defaults", DIALECT_DEFAULTS)
def test_simple_literal_defaults_get_a_server_default(dialect, expected_defaults):
    table = Gadget.ormar_config.table
    assert expected_defaults.keys() == DERIVED_DEFAULTS.keys()
    for column_name, expected_sql in expected_defaults.items():
        assert (
            server_default_sql(table=table, column_name=column_name, dialect=dialect)
            == expected_sql
        ), column_name
    assert table.columns["label"].server_default is None


def test_other_defaults_get_no_server_default():
    columns = Excluded.ormar_config.table.columns
    for column_name in Excluded.ormar_config.model_fields:
        assert columns[column_name].server_default is None, column_name
    assert StringPk.ormar_config.table.columns["code"].server_default is None


@pytest.mark.parametrize(
    "dialect",
    [pytest.param(*param.values[:1], id=param.id) for param in DIALECT_DEFAULTS],
)
def test_shared_column_takes_the_plain_field_default(dialect):
    table = Membership.ormar_config.table
    assert not table.columns["tenant_id"].nullable
    column_ddl = str(CreateColumn(table.columns["tenant_id"]).compile(dialect=dialect))
    assert "NOT NULL" in column_ddl
    assert (
        server_default_sql(table=table, column_name="tenant_id", dialect=dialect) == "4"
    )


@pytest.mark.parametrize("dialect,expected_defaults", DIALECT_DEFAULTS)
def test_explicit_server_default_and_nullable_win(dialect, expected_defaults):
    table = Explicit.ormar_config.table
    columns = table.columns
    assert columns["count"].server_default.arg.text == "2"
    assert server_default_sql(table=table, column_name="count", dialect=dialect) == "2"
    assert not columns["flag"].nullable
    assert (
        server_default_sql(table=table, column_name="flag", dialect=dialect)
        == expected_defaults["flag"]
    )
    assert (
        server_default_sql(table=table, column_name="strict_flag", dialect=dialect)
        == expected_defaults["active"]
    )
    assert not columns["strict_flag"].nullable
    assert not Explicit.ormar_config.model_fields["strict_flag"].nullable


def test_field_server_default_stays_unset():
    for field_name in DERIVED_DEFAULTS:
        field = Gadget.ormar_config.model_fields[field_name]
        assert field.server_default is None
        assert field.has_default(use_server=False)
        assert not field.nullable
        assert not Gadget.ormar_config.table.columns[field_name].nullable
    assert not Gadget.ormar_config.model_fields["label"].has_default()


@pytest.mark.parametrize(
    "dialect,expected_fragments",
    [
        (
            sqlite.dialect(),
            [
                "flag BOOLEAN DEFAULT false NOT NULL",
                "ratio FLOAT DEFAULT (0.5) NOT NULL",
                "name VARCHAR(20) DEFAULT 'it''s' NOT NULL",
            ],
        ),
        (
            postgresql.dialect(),
            [
                "flag BOOLEAN DEFAULT false NOT NULL",
                "ratio FLOAT DEFAULT 0.5 NOT NULL",
                "name VARCHAR(20) DEFAULT 'it''s' NOT NULL",
            ],
        ),
        (
            mysql.dialect(),
            [
                "flag BOOL NOT NULL DEFAULT false",
                "count INTEGER NOT NULL DEFAULT 5",
                "name VARCHAR(20) NOT NULL DEFAULT 'it''s'",
            ],
        ),
    ],
)
def test_create_table_ddl(dialect, expected_fragments):
    gadget_ddl = str(CreateTable(Gadget.ormar_config.table).compile(dialect=dialect))
    excluded_ddl = str(
        CreateTable(Excluded.ormar_config.table).compile(dialect=dialect)
    )
    for fragment in expected_fragments:
        assert fragment in gadget_ddl
    assert "notes TEXT," in excluded_ddl
    assert "DEFAULT" not in excluded_ddl


@pytest.mark.asyncio
async def test_saving_keeps_runtime_defaults():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            with_defaults = await Gadget(label="defaults").save()

            loaded = await Gadget.objects.get(label="defaults")
            for field_name, value in DERIVED_DEFAULTS.items():
                assert getattr(with_defaults, field_name) == value
                assert getattr(loaded, field_name) == value


@pytest.mark.asyncio
async def test_explicit_none_is_saved_as_null_on_a_nullable_literal_default():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            explicit_none = await Explicit(loose_count=None).save()
            with_default = await Explicit().save()

            assert Explicit.ormar_config.table.columns["loose_count"].nullable
            assert explicit_none.loose_count is None
            assert (await Explicit.objects.get(id=explicit_none.id)).loose_count is None
            assert (await Explicit.objects.get(id=with_default.id)).loose_count == 7


def test_explicit_none_is_rejected_for_a_literal_default():
    with pytest.raises(pydantic.ValidationError):
        Gadget(label="none", flag=None)


@pytest.mark.asyncio
async def test_added_column_fills_existing_rows():
    legacy_metadata = sqlalchemy.MetaData()
    legacy_table = sqlalchemy.Table(
        "default_legacy_gadgets",
        legacy_metadata,
        sqlalchemy.Column("id", sqlalchemy.Integer, primary_key=True),
    )
    gadget_columns = Gadget.ormar_config.table.columns
    async with base_ormar_config.engine.begin() as connection:
        await connection.run_sync(legacy_metadata.drop_all)
        await connection.run_sync(legacy_metadata.create_all)
        await connection.execute(legacy_table.insert(), [{"id": 1}, {"id": 2}])
        # the column DDL comes from the dialect compiler directly; how alembic
        # renders these defaults is not covered as alembic is not a test dependency
        for field_name in DERIVED_DEFAULTS:
            await connection.execute(
                AddColumn(
                    table_name="default_legacy_gadgets",
                    column=gadget_columns[field_name],
                )
            )
        # a row inserted outside ormar after the columns exist
        await connection.execute(legacy_table.insert(), [{"id": 3}])
        extended_table = sqlalchemy.Table(
            "default_legacy_gadgets",
            sqlalchemy.MetaData(),
            sqlalchemy.Column("id", sqlalchemy.Integer, primary_key=True),
            *(gadget_columns[field_name]._copy() for field_name in DERIVED_DEFAULTS),
        )
        result = await connection.execute(
            extended_table.select().order_by(extended_table.c.id)
        )
        rows = result.mappings().all()
        # untyped columns return what the database stored, without the result
        # processing of the column types (e.g. bool() on SQLite and MySQL)
        raw_result = await connection.execute(
            sqlalchemy.select(*map(sqlalchemy.column, DERIVED_DEFAULTS))
            .select_from(sqlalchemy.table("default_legacy_gadgets"))
            .order_by(sqlalchemy.column("id"))
        )
        raw_rows = raw_result.mappings().all()
        await connection.run_sync(legacy_metadata.drop_all)

    assert [row["id"] for row in rows] == [1, 2, 3]
    assert len(raw_rows) == 3
    for row, raw_row in zip(rows, raw_rows):
        for field_name, value in DERIVED_DEFAULTS.items():
            assert row[field_name] == value, field_name
            assert type(row[field_name]) is type(value), field_name
            # stored booleans are true/false or 1/0, not e.g. the 'true' string
            assert raw_row[field_name] == value, field_name
