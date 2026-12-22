import warnings
from enum import Enum, IntEnum
from typing import Any

import pytest
import sqlalchemy

import ormar
from ormar import ModelDefinitionError
from ormar.models.helpers.sqlalchemy import inherits_schema
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class SharedColor(str, Enum):
    RED = "r"
    BLUE = "b"


class SharedLevel(IntEnum):
    LOW = 1
    HIGH = 2


class Paint(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="enum_shared_paints")

    id: int = ormar.Integer(primary_key=True)
    by_name: SharedColor = ormar.Enum(enum_class=SharedColor)
    by_value: SharedColor = ormar.Enum(
        enum_class=SharedColor, store_values=True, enum_name="sharedcolor_values"
    )


class Brush(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="enum_shared_brushes")

    id: int = ormar.Integer(primary_key=True)
    color: SharedColor = ormar.Enum(enum_class=SharedColor)


create_test_database = init_tests(base_ormar_config)


def other_color_class() -> type[Enum]:
    """An enum class named like SharedColor with other members."""

    class SharedColor(str, Enum):
        GREEN = "g"

    return SharedColor


def define(columns: dict[str, Any], tablename: str = "enum_shared_case") -> None:
    """Defines a model with the given enum columns in a new metadata."""
    config = base_ormar_config.copy(metadata=sqlalchemy.MetaData(), tablename=tablename)
    type(
        "Case",
        (ormar.Model,),
        {
            "__annotations__": {"id": int, **{name: Any for name in columns}},
            "ormar_config": config,
            "id": ormar.Integer(primary_key=True),
            **columns,
        },
    )


@pytest.mark.parametrize(
    "second",
    [
        pytest.param(
            lambda: dict(enum_class=SharedColor, store_values=True), id="values"
        ),
        pytest.param(
            lambda: dict(
                enum_class=SharedColor,
                values_callable=lambda enum: [member.value for member in enum],
            ),
            id="values_callable",
        ),
        pytest.param(
            lambda: dict(enum_class=other_color_class()), id="same_class_name"
        ),
    ],
)
def test_one_type_name_with_other_values_raises(second):
    with pytest.raises(ModelDefinitionError, match="enum_shared_case.second"):
        define(
            columns={
                "first": ormar.Enum(enum_class=SharedColor),
                "second": ormar.Enum(**second()),
            }
        )


def test_one_type_name_with_other_values_in_two_tables_raises():
    metadata = sqlalchemy.MetaData()
    first = base_ormar_config.copy(metadata=metadata, tablename="enum_shared_one")
    second = base_ormar_config.copy(metadata=metadata, tablename="enum_shared_two")

    class One(ormar.Model):
        ormar_config = first

        id: int = ormar.Integer(primary_key=True)
        color: SharedColor = ormar.Enum(enum_class=SharedColor)

    with pytest.raises(
        ModelDefinitionError,
        match=r"enum_shared_one.color and enum_shared_two.color .* 'sharedcolor'",
    ):

        class Two(ormar.Model):
            ormar_config = second

            id: int = ormar.Integer(primary_key=True)
            color: SharedColor = ormar.Enum(enum_class=SharedColor, store_values=True)

    assert list(metadata.tables) == ["enum_shared_one"]


class SharedSize(str, Enum):
    SMALL = "s"
    BIG = "b"


def test_a_failed_model_registers_none_of_its_types():
    metadata = sqlalchemy.MetaData()

    class One(ormar.Model):
        ormar_config = base_ormar_config.copy(
            metadata=metadata, tablename="enum_shared_first"
        )

        id: int = ormar.Integer(primary_key=True)
        color: SharedColor = ormar.Enum(enum_class=SharedColor)

    with pytest.raises(ModelDefinitionError, match="enum_shared_second.color"):

        class Two(ormar.Model):
            ormar_config = base_ormar_config.copy(
                metadata=metadata, tablename="enum_shared_second"
            )

            id: int = ormar.Integer(primary_key=True)
            size: SharedSize = ormar.Enum(enum_class=SharedSize)
            color: SharedColor = ormar.Enum(enum_class=SharedColor, store_values=True)

    class TwoFixed(ormar.Model):
        ormar_config = base_ormar_config.copy(
            metadata=metadata, tablename="enum_shared_second"
        )

        id: int = ormar.Integer(primary_key=True)
        size: SharedSize = ormar.Enum(enum_class=SharedSize, store_values=True)
        color: SharedColor = ormar.Enum(
            enum_class=SharedColor, store_values=True, enum_name="color_values"
        )

    assert sorted(metadata.tables) == ["enum_shared_first", "enum_shared_second"]
    assert sorted(name for _, name in metadata.info["ormar_enum_types"]) == [
        "color_values",
        "sharedcolor",
        "sharedsize",
    ]


@pytest.mark.parametrize(
    "second",
    [
        pytest.param(lambda: dict(enum_class=SharedColor), id="same_values"),
        pytest.param(
            lambda: dict(enum_class=SharedColor, store_values=True, enum_name="other"),
            id="enum_name",
        ),
        pytest.param(
            lambda: dict(enum_class=SharedColor, store_values=True, native_enum=False),
            id="not_native",
        ),
        pytest.param(
            lambda: dict(enum_class=SharedLevel, store_values=True), id="int_values"
        ),
    ],
)
def test_types_that_do_not_clash(second):
    define(
        columns={
            "first": ormar.Enum(enum_class=SharedColor),
            "second": ormar.Enum(**second()),
        }
    )


def test_inherited_enum_column_shares_the_type():
    metadata = sqlalchemy.MetaData()

    class Base(ormar.Model):
        ormar_config = base_ormar_config.copy(metadata=metadata, abstract=True)

        id: int = ormar.Integer(primary_key=True)
        color: SharedColor = ormar.Enum(enum_class=SharedColor)

    class Child(Base):
        ormar_config = base_ormar_config.copy(
            metadata=metadata, tablename="enum_shared_child"
        )

    class Sibling(Base):
        ormar_config = base_ormar_config.copy(
            metadata=metadata, tablename="enum_shared_sibling"
        )

    assert Child.ormar_config.table.c.color.type.name == "sharedcolor"
    assert Sibling.ormar_config.table.c.color.type.name == "sharedcolor"


def test_enum_name_names_the_type():
    assert Paint.ormar_config.table.c.by_name.type.name == "sharedcolor"
    assert Paint.ormar_config.table.c.by_value.type.name == "sharedcolor_values"


@pytest.mark.asyncio
async def test_columns_of_one_enum_class_store_names_and_values():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Paint.objects.create(
                by_name=SharedColor.BLUE, by_value=SharedColor.RED
            )
            await Brush.objects.create(color=SharedColor.RED)

            paint = await Paint.objects.get(by_value=SharedColor.RED)
            brush = await Brush.objects.get(color=SharedColor.RED)

            assert (paint.by_name, paint.by_value) == (
                SharedColor.BLUE,
                SharedColor.RED,
            )
            assert brush.color == SharedColor.RED
            async with base_ormar_config.database.connection() as connection:
                stored = await connection.execute(
                    sqlalchemy.text("SELECT by_name, by_value FROM enum_shared_paints")
                )
                assert [tuple(row) for row in stored.fetchall()] == [("BLUE", "r")]


def test_enum_column_definition_emits_no_deprecation_warning():
    with warnings.catch_warnings():
        warnings.simplefilter("error", category=sqlalchemy.exc.SADeprecationWarning)
        define(
            columns={
                "first": ormar.Enum(enum_class=SharedColor),
                "second": ormar.Enum(
                    enum_class=SharedColor, store_values=True, enum_name="x"
                ),
            }
        )


def test_inherit_schema_takes_the_schema_of_the_table():
    column_type = sqlalchemy.Enum(SharedColor)
    column_type._inherit_schema = True

    assert inherits_schema(enum_type=column_type)
    assert not inherits_schema(enum_type=sqlalchemy.Enum(SharedColor))
