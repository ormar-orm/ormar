import enum
from typing import Any, Literal, Optional

import pydantic
import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.schema import CreateTable

import ormar
from ormar.exceptions import ModelDefinitionError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class AccessMixin:
    access: Literal["reader", "editor"] = ormar.String(max_length=10, default="reader")


class Account(ormar.Model, AccessMixin):
    ormar_config = base_ormar_config.copy(tablename="literal_accounts")

    id: int = ormar.Integer(primary_key=True)
    mode: Literal["user", "admin"] = ormar.String(max_length=10)
    level: Optional[Literal[1, 2, 3]] = ormar.SmallInteger(nullable=True)
    note: Literal["short", "long"] = ormar.Text(default="short", nullable=False)
    tier: Literal[1, 2] = ormar.Integer(default=1, unsigned=True)


class Owner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="literal_owners")

    id: int = ormar.Integer(primary_key=True)


create_test_database = init_tests(base_ormar_config)


def define_model(annotation: Any, field: Any) -> type[ormar.Model]:
    """Defines a model with one field ``value`` on its own metadata."""
    namespace = {
        "__module__": __name__,
        "__qualname__": "Probe",
        "__annotations__": {"id": int, "value": annotation},
        "ormar_config": base_ormar_config.copy(metadata=sqlalchemy.MetaData()),
        "id": ormar.Integer(primary_key=True),
        "value": field,
    }
    return ormar.models.metaclass.ModelMetaclass("Probe", (ormar.Model,), namespace)


def check_texts(model: type[ormar.Model]) -> list[str]:
    """CHECK constraints of the model table, as SQL."""
    return [
        str(constraint.sqltext.compile(compile_kwargs={"literal_binds": True}))
        for constraint in model.ormar_config.table.constraints
        if isinstance(constraint, sqlalchemy.CheckConstraint)
    ]


@pytest.mark.parametrize(
    "field_name, annotation",
    [
        ("mode", Literal["user", "admin"]),
        ("level", Optional[Literal[1, 2, 3]]),
        ("note", Literal["short", "long"]),
        ("tier", Literal[1, 2]),
        ("access", Literal["reader", "editor"]),
    ],
)
def test_literal_annotation_is_the_pydantic_type(field_name, annotation):
    assert Account.model_fields[field_name].annotation == annotation


@pytest.mark.parametrize(
    "values",
    [
        pytest.param({"mode": "guest"}, id="init-str"),
        pytest.param({"mode": "user", "level": 4}, id="init-int"),
        pytest.param({"mode": "user", "access": "owner"}, id="init-mixin"),
    ],
)
def test_values_outside_the_literal_are_rejected(values):
    with pytest.raises(pydantic.ValidationError):
        Account(**values)


def test_assignment_and_json_are_validated():
    account = Account(mode="user")
    with pytest.raises(pydantic.ValidationError):
        account.mode = "guest"
    with pytest.raises(pydantic.ValidationError):
        Account.model_validate_json('{"mode": "guest"}')
    assert Account(mode="admin", level=None).level is None


def test_schema_lists_the_values():
    properties = Account.model_json_schema()["properties"]
    assert properties["mode"]["enum"] == ["user", "admin"]
    assert properties["mode"]["maxLength"] == 10


@pytest.mark.parametrize(
    "dialect", [sqlite.dialect(), postgresql.dialect(), mysql.dialect()]
)
def test_columns_get_a_check_of_the_values(dialect):
    ddl = str(CreateTable(Account.ormar_config.table).compile(dialect=dialect))
    assert "CHECK (mode IN ('user', 'admin'))" in ddl
    assert "CHECK (level IN (1, 2, 3))" in ddl
    assert "CHECK (note IN ('short', 'long'))" in ddl
    assert "CHECK (tier IN (1, 2))" in ddl
    assert "CHECK (access IN ('reader', 'editor'))" in ddl


@pytest.mark.asyncio
async def test_values_round_trip_and_the_database_rejects_others():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            account = await Account.objects.create(mode="admin", level=2)
            loaded = await Account.objects.get(id=account.id)
            assert (loaded.mode, loaded.level, loaded.access) == ("admin", 2, "reader")
            assert await Account.objects.filter(mode="admin").count() == 1
    # MySQL reports a violated CHECK as an OperationalError
    with pytest.raises((IntegrityError, OperationalError)):
        async with base_ormar_config.engine.begin() as connection:
            await connection.execute(
                Account.ormar_config.table.insert().values(
                    mode="guest", access="reader", note="short", tier=1
                )
            )


@pytest.mark.parametrize(
    "annotation, field",
    [
        pytest.param(Literal[1], ormar.String(max_length=5), id="int-on-string"),
        pytest.param(Literal["a"], ormar.Integer(), id="str-on-integer"),
        pytest.param(Literal[True], ormar.Integer(), id="bool-on-integer"),
        pytest.param(
            Literal["fits", "toolong"], ormar.String(max_length=4), id="too-long"
        ),
    ],
)
def test_literal_values_must_fit_the_field(annotation, field):
    with pytest.raises(ModelDefinitionError, match="Literal annotation of field value"):
        define_model(annotation=annotation, field=field)


class Color(enum.Enum):
    RED = "red"


@pytest.mark.parametrize(
    "annotation, field",
    [
        pytest.param(Literal[True], ormar.Boolean(), id="boolean"),
        pytest.param(Literal[1.5], ormar.Float(), id="float"),
        pytest.param(Literal[Color.RED], ormar.Enum(enum_class=Color), id="enum"),
        pytest.param(Literal["x"], ormar.UUID(), id="uuid"),
    ],
)
def test_literal_on_other_field_types_is_ignored(annotation, field):
    model = define_model(annotation=annotation, field=field)
    assert model.model_fields["value"].annotation != annotation
    assert check_texts(model=model) == []


def test_string_annotation_is_resolved():
    model = define_model(
        annotation="Literal['a', 'b']", field=ormar.String(max_length=5)
    )
    assert model.model_fields["value"].annotation == Literal["a", "b"]
    assert check_texts(model=model) == ["value IN ('a', 'b')"]


def test_explicit_pydantic_type_of_the_field_type_wins():
    model = define_model(
        annotation=Literal["a"],
        field=ormar.String(max_length=5, overwrite_pydantic_type=str),
    )
    assert model.model_fields["value"].annotation is str
    assert check_texts(model=model) == []


def test_checks_are_named_with_a_naming_convention():
    metadata = sqlalchemy.MetaData(
        naming_convention={"ck": "ck_%(table_name)s_%(constraint_name)s"}
    )

    class Level(enum.IntEnum):
        LOW = 1

    class Named(ormar.Model):
        ormar_config = base_ormar_config.copy(metadata=metadata, tablename="named")

        id: int = ormar.Integer(primary_key=True)
        mode: Literal["a", "b"] = ormar.String(max_length=5)
        count: int = ormar.Integer(unsigned=True)
        level: Level = ormar.Enum(enum_class=Level, store_values=True)

    names = sorted(
        constraint.name
        for constraint in Named.ormar_config.table.constraints
        if isinstance(constraint, sqlalchemy.CheckConstraint)
    )
    assert names == ["ck_named_count_unsigned", "ck_named_level_in", "ck_named_mode_in"]


class Long(ormar.Model):
    ormar_config = base_ormar_config.copy(
        metadata=sqlalchemy.MetaData(),
        tablename="organization_memberships_history_archive",
    )

    id: int = ormar.Integer(primary_key=True)
    notification_preference_level_value: Literal[1, 2] = ormar.Integer(unsigned=True)


@pytest.mark.parametrize(
    "dialect, limit",
    [(sqlite.dialect(), None), (postgresql.dialect(), 63), (mysql.dialect(), 64)],
)
def test_long_check_names_are_truncated_to_the_identifier_limit(dialect, limit):
    ddl = str(CreateTable(Long.ormar_config.table).compile(dialect=dialect))
    names = [line.split()[1] for line in ddl.splitlines() if "CONSTRAINT" in line]
    assert len(names) == (1 if dialect.name == "mysql" else 2)
    assert len(set(names)) == len(names)
    assert all(name.startswith("ck_organization_memberships") for name in names)
    if limit is not None:
        assert all(len(name) <= limit for name in names)


def test_checks_are_named_after_the_table_and_column():
    assert sorted(
        constraint.name
        for constraint in Account.ormar_config.table.constraints
        if isinstance(constraint, sqlalchemy.CheckConstraint)
    ) == [
        "ck_literal_accounts_access_in",
        "ck_literal_accounts_level_in",
        "ck_literal_accounts_mode_in",
        "ck_literal_accounts_note_in",
        "ck_literal_accounts_tier_in",
        "ck_literal_accounts_tier_unsigned",
    ]


def test_explicit_pydantic_type_wins_without_a_check():
    model = define_model(
        annotation=Literal["a"],
        field=ormar.String(max_length=5, overwrite_pydantic_type=Literal["a", "b"]),
    )
    assert model.model_fields["value"].annotation == Literal["a", "b"]
    assert check_texts(model=model) == []


def test_overwritten_pydantic_type_is_optional_when_nullable():
    model = define_model(
        annotation=Optional[int],
        field=ormar.String(
            max_length=5, nullable=True, overwrite_pydantic_type=pydantic.PositiveInt
        ),
    )
    assert model(value=None).value is None
    with pytest.raises(pydantic.ValidationError):
        model(value=-1)


def test_encrypted_literal_has_no_check():
    model = define_model(
        annotation=Literal["a", "b"],
        field=ormar.String(
            max_length=100,
            encrypt_secret="secret",
            encrypt_backend=ormar.EncryptBackends.FERNET,
        ),
    )
    assert model.model_fields["value"].annotation == Literal["a", "b"]
    assert check_texts(model=model) == []


def test_relation_with_a_literal_annotation_is_left_alone():
    model = define_model(
        annotation=Literal[1],
        field=ormar.ForeignKey(Owner, related_name="literal_probes"),
    )
    assert check_texts(model=model) == []
