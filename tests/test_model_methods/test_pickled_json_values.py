"""
Pickling keeps the values of JSON fields, whatever the serializers of the class
make of them, so ``update()`` of the unpickled model stores what was stored.
"""

import json
import pickle
from typing import Any, Callable, Optional

import pytest
from pydantic import field_serializer, field_validator

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Item(ormar.Model):
    ormar_config = base_ormar_config.copy(abstract=True)

    id: int = ormar.Integer(primary_key=True)
    label: str = ormar.String(max_length=5)
    rank: int = ormar.Integer(default=3, nullable=False)
    data: Any = ormar.JSON(nullable=True)


class Text(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_texts")

    @field_serializer("data")
    def as_text(self, value: Any) -> str:
        return json.dumps(value)


class Identity(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_identities")

    @field_serializer("data")
    def keep(self, value: Any) -> Any:
        return value


class Wrapped(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_wrapped")

    @field_serializer("data", mode="wrap")
    def wrap(self, value: Any, handler: Callable[[Any], Any]) -> Any:
        return handler(value)


class Checked(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_checked")

    @field_serializer("label")
    def upper(self, value: str) -> str:
        return value.upper()

    @field_validator("data")
    @classmethod
    def refuse_missing(cls, value: Any) -> Any:
        assert value is not None
        return value


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pjson_shelves")

    id: int = ormar.Integer(primary_key=True)
    text: Optional[Text] = ormar.ForeignKey(Text, related_name="shelves")
    identity: Optional[Identity] = ormar.ForeignKey(Identity, related_name="shelves")
    wrapped: Optional[Wrapped] = ormar.ForeignKey(Wrapped, related_name="shelves")
    checked: Optional[Checked] = ormar.ForeignKey(Checked, related_name="shelves")
    texts = ormar.ManyToMany(Text, related_name="listed_on")
    identities = ormar.ManyToMany(Identity, related_name="listed_on")
    wrappeds = ormar.ManyToMany(Wrapped, related_name="listed_on")


create_test_database = init_tests(base_ormar_config)

FOREIGN_KEYS = {Text: "text", Identity: "identity", Wrapped: "wrapped"}
LISTS = {Text: "texts", Identity: "identities", Wrapped: "wrappeds"}


async def pickled_itself(model: Any, excluded: list[str]) -> Any:
    item = await model.objects.exclude_fields(excluded).get()
    return pickle.loads(pickle.dumps(item))


async def pickled_in_foreign_key(model: Any, excluded: list[str]) -> Any:
    name = FOREIGN_KEYS[model]
    shelf = (
        await Shelf.objects.select_related(name)
        .exclude_fields([f"{name}__{field}" for field in excluded])
        .get()
    )
    return getattr(pickle.loads(pickle.dumps(shelf)), name)


async def pickled_in_list(model: Any, excluded: list[str]) -> Any:
    name = LISTS[model]
    shelf = (
        await Shelf.objects.select_related(name)
        .exclude_fields([f"{name}__{field}" for field in excluded])
        .get()
    )
    return getattr(pickle.loads(pickle.dumps(shelf)), name)[0]


ROOT_AND_RELATED = [pickled_itself, pickled_in_foreign_key, pickled_in_list]


async def check_update_keeps_the_row(
    model: Any, read: Any, data: Any, excluded: list[str]
) -> None:
    """Stores ``data``, then pickles and updates its model and reads the row."""
    async with base_ormar_config.database as database:
        async with database.transaction(force_rollback=True):
            item = await model.objects.create(
                id=1, label="a", rank=7, data=json.dumps(data)
            )
            shelf = await Shelf.objects.create(id=1, **{FOREIGN_KEYS[model]: item})
            await getattr(shelf, LISTS[model]).add(item)
            (row,) = await model.objects.values()
            assert (row["data"], type(row["data"])) == (data, type(data))

            unpickled = await read(model=model, excluded=excluded)
            assert (unpickled.data, type(unpickled.data)) == (data, type(data))
            unpickled.label = "b"
            await unpickled.update()
            assert await model.objects.values() == [{**row, "label": "b"}]


@pytest.mark.asyncio
@pytest.mark.parametrize("read", ROOT_AND_RELATED)
@pytest.mark.parametrize("data", ["5", {"a": [1]}, None], ids=repr)
async def test_text_serializer_does_not_change_the_row(read, data):
    await check_update_keeps_the_row(model=Text, read=read, data=data, excluded=[])


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [Identity, Wrapped])
@pytest.mark.parametrize("read", [pickled_in_foreign_key, pickled_in_list])
@pytest.mark.parametrize("data", ["5", "q", {"a": [1]}], ids=repr)
async def test_string_of_a_related_model_stays_a_string(model, read, data):
    await check_update_keeps_the_row(model=model, read=read, data=data, excluded=[])


@pytest.mark.asyncio
@pytest.mark.parametrize("read", ROOT_AND_RELATED)
async def test_model_loaded_without_a_field_keeps_its_json(read):
    await check_update_keeps_the_row(model=Text, read=read, data="5", excluded=["rank"])


def test_unpickled_models_do_not_share_their_json():
    item = Text(id=1, label="a", data={"a": [1]})
    shelf = Shelf(id=1, texts=[item])
    dumped = shelf.__getstate__()["__dict__"]["texts"][0]["data"]
    assert dumped == {"a": [1]}
    assert dumped is not item.data


def test_validators_see_the_unpickled_json():
    shelf = Shelf(id=1, checked=Checked(id=1, label="a", data={"a": 1}))
    assert pickle.loads(pickle.dumps(shelf)).checked.data == {"a": 1}
