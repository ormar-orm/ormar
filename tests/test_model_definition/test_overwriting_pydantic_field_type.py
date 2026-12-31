from typing import Optional

import pydantic
import pytest
import sqlalchemy
from pydantic import Json, PositiveInt, ValidationError

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class OverwriteTest(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="overwrites")

    id: int = ormar.Integer(primary_key=True)
    my_int: int = ormar.Integer(overwrite_pydantic_type=PositiveInt)
    constraint_dict: Json = ormar.JSON(
        overwrite_pydantic_type=Optional[Json[dict[str, int]]]
    )  # type: ignore


class User(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="users")
    id: int = ormar.Integer(primary_key=True)
    email: str = ormar.String(
        max_length=255,
        unique=True,
        nullable=False,
        overwrite_pydantic_type=pydantic.EmailStr,
    )


create_test_database = init_tests(base_ormar_config)


def test_constraints():
    with pytest.raises(ValidationError, match="Input should be greater than 0"):
        OverwriteTest(my_int=-10)

    with pytest.raises(
        ValidationError,
        match="Input should be a valid integer, unable to parse string as an integer",
    ):
        OverwriteTest(my_int=10, constraint_dict={"aa": "ab"})

    with pytest.raises(
        ValidationError,
        match=(
            r"The email address is not valid. It must have exactly one @-sign|"
            r"An email address must have an @-sign"
        ),
    ):
        User(email="wrong")


@pytest.mark.asyncio
async def test_saving():
    async with base_ormar_config.database:
        await OverwriteTest(my_int=5, constraint_dict={"aa": 123}).save()

        test = await OverwriteTest.objects.get()
        assert test.my_int == 5
        assert test.constraint_dict == {"aa": 123}

        await User(email="test@as.eu").save()
        test = await User.objects.get()
        assert test.email == "test@as.eu"


@pytest.mark.parametrize(
    "field",
    [
        ormar.Integer(nullable=True, overwrite_pydantic_type=PositiveInt),
        ormar.Integer(default=lambda: 1, overwrite_pydantic_type=PositiveInt),
        ormar.Integer(server_default="1", overwrite_pydantic_type=PositiveInt),
    ],
    ids=["nullable", "default-function", "server-default"],
)
def test_overwritten_type_of_a_nullable_field_takes_none(field):
    class Probe(ormar.Model):
        ormar_config = base_ormar_config.copy(metadata=sqlalchemy.MetaData())

        id: int = ormar.Integer(primary_key=True)
        value: Optional[int] = field

    assert Probe(value=None).value is None
    with pytest.raises(ValidationError):
        Probe(value=-1)
