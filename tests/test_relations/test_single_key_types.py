import datetime
import uuid
from typing import Any, Optional

import pydantic
import pytest
import pytest_asyncio
import sqlalchemy

import ormar
from ormar.exceptions import RelationshipInstanceError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()

LABEL_ID = uuid.UUID("3fa85f64-5717-4562-b3fc-2c963f66afa6")
DAY = datetime.date(2026, 12, 30)


class Box(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="skt_boxes")

    id: int = ormar.Integer(primary_key=True)
    code: int = ormar.Integer(unique=True, default=7)


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="skt_labels")

    id: uuid.UUID = ormar.UUID(primary_key=True)


class Day(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="skt_days")

    day: datetime.date = ormar.Date(primary_key=True)


class Name(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="skt_names")

    name: str = ormar.String(primary_key=True, max_length=20)


class Item(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="skt_items")

    id: int = ormar.Integer(primary_key=True)
    box: Optional[Box] = ormar.ForeignKey(Box, related_name="items")
    by_code: Optional[Box] = ormar.ForeignKey(
        Box, to_field="code", related_name="items_by_code"
    )
    label: Optional[Label] = ormar.ForeignKey(Label)
    day: Optional[Day] = ormar.ForeignKey(Day)
    name: Optional[Name] = ormar.ForeignKey(Name)
    extra_boxes = ormar.ManyToMany(Box, related_name="extra_items")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True)
async def connected():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


def init(name: str, value: Any) -> Item:
    return Item(id=1, **{name: value})


def assign(name: str, value: Any) -> Item:
    item = Item(id=1)
    setattr(item, name, value)
    return item


@pytest.mark.parametrize("build", [init, assign])
@pytest.mark.parametrize(
    "name, given, target, expected",
    [
        ("box", "1", "id", 1),
        ("box", 1.0, "id", 1),
        ("by_code", "7", "code", 7),
        ("label", str(LABEL_ID), "id", LABEL_ID),
        ("label", LABEL_ID.hex, "id", LABEL_ID),
        ("day", "2026-12-30", "day", DAY),
    ],
)
def test_key_is_converted_to_the_type_of_its_column(
    build, name, given, target, expected
):
    key = getattr(getattr(build(name=name, value=given), name), target)
    assert (type(key), key) == (type(expected), expected)


@pytest.mark.parametrize("build", [init, assign])
@pytest.mark.parametrize(
    "name, given",
    [
        ("box", "x"),
        ("box", 1.5),
        ("box", [1]),
        ("label", "x"),
        ("name", 1),
        ("file", "YWJj"),
    ],
)
def test_key_that_does_not_fit_raises(build, name, given):
    with pytest.raises(RelationshipInstanceError, match="passed as a parameter"):
        build(name=name, value=given)


def test_string_for_a_bytes_key_raises():
    # MySQL cannot create a table with such a key
    config = base_ormar_config.copy(metadata=sqlalchemy.MetaData())

    class File(ormar.Model):
        ormar_config = config.copy(tablename="skt_files")

        id: bytes = ormar.LargeBinary(primary_key=True, max_length=20)

    class Page(ormar.Model):
        ormar_config = config.copy(tablename="skt_pages")

        id: int = ormar.Integer(primary_key=True)
        file: Optional[File] = ormar.ForeignKey(File)

    assert Page(id=1, file=b"abc").file.id == b"abc"
    with pytest.raises(RelationshipInstanceError):
        Page(id=1, file="YWJj")


@pytest.mark.parametrize("name", ["box", "label"])
def test_key_that_does_not_fit_is_a_validation_error_in_a_request(name):
    class Request(pydantic.BaseModel):
        item: Item

    with pytest.raises(pydantic.ValidationError, match="passed as a parameter"):
        Request.model_validate({"item": {"id": 1, name: "x"}})


def test_json_keys_of_a_list_are_converted():
    item = Item.model_validate_json('{"id": 1, "box": "1", "extra_boxes": ["1", "2"]}')
    assert item.box.id == 1
    assert [box.id for box in item.extra_boxes] == [1, 2]


@pytest.mark.asyncio
async def test_converted_keys_are_saved():
    box = await Box.objects.create(id=1)
    other = await Box.objects.create(id=2, code=8)
    item = await Item.objects.create(id=1, box="1")
    assert item.box == box
    await item.update(box="2")
    await item.extra_boxes.add("1")

    loaded = await Item.objects.select_related(["box", "extra_boxes"]).get()
    assert loaded.box == other
    assert loaded.extra_boxes == [box]
