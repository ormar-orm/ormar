import enum
import pickle
from typing import Any, Literal, Optional

import pydantic
import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.schema import CreateTable

import ormar
from ormar.exceptions import ModelDefinitionError
from tests import cross_check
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


class Mode(str, enum.Enum):
    FAST = "fast"
    SLOW = "slow"


class Priority(enum.IntEnum):
    LOW = 1
    HIGH = 2


class Team(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="literal_teams")

    id: int = ormar.Integer(primary_key=True)


class Job(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="literal_jobs")

    id: int = ormar.Integer(primary_key=True)
    mode: Literal["other", Mode.FAST] = ormar.String(max_length=5)
    priority: Literal[Priority.LOW, Priority.HIGH] = ormar.Integer(default=1)
    owner: Optional[Team] = ormar.ForeignKey(Team, related_name="jobs")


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
    return sorted(
        str(constraint.sqltext.compile(compile_kwargs={"literal_binds": True}))
        for constraint in model.ormar_config.table.constraints
        if isinstance(constraint, sqlalchemy.CheckConstraint)
    )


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


def test_enum_members_count_as_their_plain_values():
    assert Job.model_fields["mode"].annotation == Literal["other", "fast"]
    assert Job.model_fields["priority"].annotation == Literal[1, 2]
    assert check_texts(model=Job) == ["mode IN ('other', 'fast')", "priority IN (1, 2)"]
    job = Job(mode=Mode.FAST, priority=Priority.HIGH)
    assert (type(job.mode), type(job.priority)) == (str, int)
    with pytest.raises(pydantic.ValidationError):
        Job(mode=Mode.SLOW)


@pytest.mark.asyncio
async def test_enum_members_round_trip():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Job.objects.create(mode=Mode.FAST, priority=Priority.HIGH)
            await Job.objects.bulk_create([Job(mode="other")])
            jobs = await Job.objects.filter(priority__in=[1, Priority.HIGH]).all()
            assert [(job.mode, job.priority) for job in jobs] == [
                ("fast", 2),
                ("other", 1),
            ]
            assert await Job.objects.filter(mode=Mode.FAST).count() == 1
            await Job.objects.filter(mode="fast").update(priority=Priority.LOW)
            assert await Job.objects.filter(priority=1).count() == 2


@pytest.mark.parametrize(
    "field, message",
    [
        (ormar.String(max_length=5, default="c"), "default of field value"),
        (ormar.String(max_length=5, server_default="c"), "default of field value"),
        (ormar.String(max_length=5, default="a"), None),
        (ormar.String(max_length=5, server_default="b"), None),
        (ormar.String(max_length=5, default=lambda: "a", nullable=False), None),
        (ormar.String(max_length=5, server_default=sqlalchemy.text("'a'")), None),
    ],
)
def test_default_has_to_be_one_of_the_values(field, message):
    if message is None:
        assert define_model(annotation=Literal["a", "b"], field=field)
        return
    with pytest.raises(ModelDefinitionError, match=message):
        define_model(annotation=Literal["a", "b"], field=field)


@pytest.mark.parametrize("server_default, fits", [("1", True), ("3", False)])
def test_server_default_of_an_integer_field(server_default, fits):
    field = ormar.Integer(server_default=server_default)
    if fits:
        assert define_model(annotation=Literal[1, 2], field=field)
        return
    with pytest.raises(ModelDefinitionError, match="default of field value"):
        define_model(annotation=Literal[1, 2], field=field)


def test_none_among_the_values_means_optional():
    model = define_model(
        annotation=Literal["a", None],
        field=ormar.String(max_length=5, nullable=True),
    )
    assert model.model_fields["value"].annotation == Optional[Literal["a"]]
    assert check_texts(model=model) == ["value IN ('a')"]


@pytest.mark.parametrize(
    "field",
    [
        ormar.String(
            max_length=5,
            default=lambda: "x",
            overwrite_pydantic_type=pydantic.StrictStr,
        ),
        ormar.String(
            max_length=5, server_default="x", overwrite_pydantic_type=pydantic.StrictStr
        ),
    ],
    ids=["default-function", "server-default"],
)
def test_overwritten_pydantic_type_is_optional_when_implicitly_nullable(field):
    assert define_model(annotation=Optional[str], field=field)(value=None).value is None


def test_rows_of_literal_fields_need_no_validation():
    assert Account.trusted_row_construction()
    assert Job.trusted_row_construction()
    overwritten = define_model(
        annotation=int,
        field=ormar.Enum(
            enum_class=Priority,
            store_values=True,
            overwrite_pydantic_type=Literal[Priority.LOW],
        ),
    )
    assert not overwritten.trusted_row_construction()


READS: dict[str, Any] = {
    "get": lambda: Job.objects.get(),
    "load": lambda: Job(id=1, mode="other").load(),
    "select_related": lambda: Team.objects.select_related("jobs").get(),
    "prefetch_related": lambda: Team.objects.prefetch_related("jobs").get(),
    "load_all": lambda: load_all_of_team(),
    "pickle": lambda: pickled_team(),
    "load_all_of_the_job": lambda: load_all_of_job(),
}


async def load_all_of_team() -> Team:
    return await (await Team.objects.get()).load_all()


async def pickled_team() -> Team:
    return pickle.loads(pickle.dumps(await load_all_of_team()))


async def load_all_of_job() -> Job:
    return await Job(id=1, mode="other").load_all()


@pytest.mark.asyncio
@pytest.mark.parametrize("read", READS.values(), ids=READS)
async def test_rows_outside_the_literal_are_read_as_they_are(read, monkeypatch):
    # the check builds each row with validation too, which refuses such a value
    monkeypatch.setattr(cross_check, "ENABLED", False)
    # the CHECK keeps such rows out of the table, as it was before the upgrade
    metadata = sqlalchemy.MetaData()
    table = Job.ormar_config.table.to_metadata(metadata)
    Team.ormar_config.table.to_metadata(metadata)
    for constraint in list(table.constraints):
        if isinstance(constraint, sqlalchemy.CheckConstraint):
            table.constraints.discard(constraint)
    async with base_ormar_config.engine.begin() as connection:
        await connection.run_sync(metadata.drop_all, tables=[table])
        await connection.run_sync(metadata.create_all, tables=[table])
        await connection.execute(Team.ormar_config.table.insert().values(id=1))
        await connection.execute(
            table.insert().values(id=1, mode="gone", priority=9, owner=1)
        )
    try:
        async with base_ormar_config.database:
            loaded = await read()
            job = loaded if isinstance(loaded, Job) else loaded.jobs[0]
            assert (job.mode, job.priority) == ("gone", 9)
            await job.update(priority=2)
            assert await Job.objects.values_list(["mode", "priority"]) == [("gone", 2)]
    finally:
        async with base_ormar_config.engine.begin() as connection:
            await connection.run_sync(metadata.drop_all, tables=[table])
            await connection.execute(Team.ormar_config.table.delete())
            await connection.run_sync(
                base_ormar_config.metadata.create_all,
                tables=[Job.ormar_config.table],
            )
