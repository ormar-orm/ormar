"""
Pickling keeps the values of JSON fields, whatever the serializers of the class
make of them, so ``update()`` of the unpickled model stores what was stored.
"""

import json
import pickle
from typing import Any, Awaitable, Callable, Optional

import pytest
import sqlalchemy
from pydantic import field_serializer, model_serializer

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pjson_shelves")

    id: int = ormar.Integer(primary_key=True)


class Item(ormar.Model):
    ormar_config = base_ormar_config.copy(abstract=True, partial_updates=True)

    id: int = ormar.Integer(primary_key=True)
    label: str = ormar.String(max_length=5)
    rank: int = ormar.Integer(default=3)
    data: Any = ormar.JSON(nullable=True)
    options: Any = ormar.JSON(default=dict, nullable=False, sql_nullable=True)


class Plain(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_plain")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="plains")


class OtherField(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_other")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="others")

    @field_serializer("label")
    def upper(self, value: str) -> str:
        return value.upper()


class Identity(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_identity")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="identities")

    @field_serializer("data", "options")
    def keep(self, value: Any) -> Any:
        return value


class Text(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_text")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="texts")

    @field_serializer("data", "options")
    def as_text(self, value: Any) -> str:
        return json.dumps(value)


class Hidden(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_hidden")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="hiddens")

    @field_serializer("data")
    def hide(self, value: Any) -> str:
        return "***"


class Wrapped(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_wrapped")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="wrappeds")

    @field_serializer("data", mode="wrap")
    def wrap(self, value: Any, handler: Callable[[Any], Any]) -> Any:
        return handler(value)


class OnlyJson(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_only_json")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="only_jsons")

    @field_serializer("data", when_used="json")
    def as_text(self, value: Any) -> str:
        return json.dumps(value)


class Everything(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_everything")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="everythings")

    @field_serializer("*")
    def keep(self, value: Any) -> Any:
        return value


class WholeModel(Item):
    ormar_config = base_ormar_config.copy(tablename="pjson_whole")

    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="wholes")

    @model_serializer(mode="wrap")
    def keep(self, handler: Callable[[Any], Any]) -> Any:
        return handler(self)


ITEMS = [
    Plain,
    OtherField,
    Identity,
    Text,
    Hidden,
    Wrapped,
    OnlyJson,
    Everything,
    WholeModel,
]

create_test_database = init_tests(base_ormar_config)


async def store(model: type[ormar.Model], data: Any, options: Any) -> dict[str, Any]:
    """Stores an item of a shelf without validation and gives its row."""
    async with base_ormar_config.database.connection() as connection:
        await connection.execute(Shelf.ormar_config.table.insert().values(id=1))
        await connection.execute(
            model.ormar_config.table.insert().values(
                id=1,
                label="a",
                rank=7,
                data=data,
                options=sqlalchemy.null() if options is None else options,
                shelf=1,
            )
        )
    return await stored(model=model)


async def stored(model: type[ormar.Model]) -> dict[str, Any]:
    return (await model.objects.values())[0]


def reverse_name(model: type[ormar.Model]) -> str:
    return str(model.ormar_config.model_fields["shelf"].related_name)


async def related(model: Any, excluded: list[str]) -> Any:
    name = reverse_name(model=model)
    shelf = (
        await Shelf.objects.select_related(name)
        .exclude_fields([f"{name}__{field}" for field in excluded])
        .get()
    )
    return getattr(pickle.loads(pickle.dumps(shelf)), name)[0]


async def prefetched(model: Any, excluded: list[str]) -> Any:
    name = reverse_name(model=model)
    shelf = (
        await Shelf.objects.prefetch_related(name)
        .exclude_fields([f"{name}__{field}" for field in excluded])
        .get()
    )
    return getattr(pickle.loads(pickle.dumps(shelf)), name)[0]


async def itself(model: Any, excluded: list[str]) -> Any:
    item = await model.objects.exclude_fields(excluded).get()
    return pickle.loads(pickle.dumps(item))


async def twice(model: Any, excluded: list[str]) -> Any:
    name = reverse_name(model=model)
    shelf = (
        await Shelf.objects.select_related(name)
        .exclude_fields([f"{name}__{field}" for field in excluded])
        .get()
    )
    shelf = pickle.loads(pickle.dumps(pickle.loads(pickle.dumps(shelf))))
    return getattr(shelf, name)[0]


PICKLES: dict[str, Callable[[Any, list[str]], Awaitable[Any]]] = {
    "related": related,
    "prefetched": prefetched,
    "itself": itself,
    "twice": twice,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("excluded", [[], ["rank"], ["rank", "options"]], ids=str)
@pytest.mark.parametrize("pickled", PICKLES)
@pytest.mark.parametrize("model", ITEMS)
@pytest.mark.parametrize(
    "data, options",
    [("5", {"b": 1}), ("text", "7"), ({"a": [1]}, None), (5, [1]), (None, "x")],
)
async def test_update_of_an_unpickled_model_keeps_its_json(
    model, pickled, excluded, data, options
):
    async with base_ormar_config.database as database:
        async with database.transaction(force_rollback=True):
            row = await store(model=model, data=data, options=options)
            item = await PICKLES[pickled](model, excluded)
            assert item.data == row["data"]
            assert type(item.data) is type(row["data"])
            assert item._changed_fields() & {"data", "options"} == set()
            assert item._unloaded_fields() - {"shelf"} == set(excluded)
            item.label = "b"
            await item.update(_partial=False)
            assert await stored(model=model) == {**row, "label": "b"}


def test_unpickled_models_do_not_share_their_json():
    item = Text(id=1, label="a", data={"a": [1]})
    shelf = Shelf(id=1, texts=[item])
    first = pickle.loads(pickle.dumps(shelf)).texts[0]
    first.data["a"].append(2)
    assert item.data == {"a": [1]}
    assert shelf.__getstate__()["__dict__"]["texts"][0]["data"] is not item.data


def test_serializer_used_for_json_only_leaves_the_pickled_value_alone():
    item = OnlyJson(id=1, label="a", data={"a": 1})
    assert item.model_dump(mode="json")["data"] == '{"a": 1}'
    assert pickle.loads(pickle.dumps(item)).data == {"a": 1}
