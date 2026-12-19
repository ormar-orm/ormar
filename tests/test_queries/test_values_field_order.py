from typing import Any, Optional

import pytest
import pytest_asyncio

import ormar
from ormar import F
from ormar.queryset.utils import translate_pk_paths
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Writer(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_writers")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    age: int = ormar.Integer()


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_shelves")

    room: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True)


class Novel(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_novels")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    pages: int = ormar.Integer()
    writer: Optional[Writer] = ormar.ForeignKey(Writer)
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf)


class Genre(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_genres")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    novels: list[Novel] = ormar.ManyToMany(Novel)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True, scope="module")
async def sample_data():
    async with base_ormar_config.database:
        writer = await Writer(name="Ann", age=40).save()
        shelf = await Shelf(room=1, number=7).save()
        novel = await Novel(title="Dune", pages=100, writer=writer, shelf=shelf).save()
        genre = await Genre(name="scifi").save()
        await genre.novels.add(novel)


ORDERED_VALUES = [
    pytest.param(["pages", "title"], {"pages": 100, "title": "Dune"}, id="list"),
    pytest.param(
        ["writer__name", "title"],
        {"writer__name": "Ann", "title": "Dune"},
        id="related-field-first",
    ),
    pytest.param(
        ["writer__age", "writer__name", "pages"],
        {"writer__age": 40, "writer__name": "Ann", "pages": 100},
        id="related-fields-reversed",
    ),
    pytest.param(["writer", "title"], {"writer": 1, "title": "Dune"}, id="fk-value"),
    pytest.param(
        ["shelf", "pages"],
        {"shelf": {"room": 1, "number": 7}, "pages": 100},
        id="composite-fk",
    ),
    pytest.param(("pages", "id"), {"pages": 100, "id": 1}, id="tuple"),
    pytest.param(
        {"pages": ..., "title": ...}, {"pages": 100, "title": "Dune"}, id="dict"
    ),
    pytest.param(
        {"writer": {"age": ..., "name": ...}, "title": ...},
        {"writer__age": 40, "writer__name": "Ann", "title": "Dune"},
        id="nested-dict",
    ),
    pytest.param(
        {"writer": {"name", "age"}, "id": ...},
        {"writer__name": "Ann", "writer__age": 40, "id": 1},
        id="nested-set-model-order",
    ),
    pytest.param({"title", "id"}, {"id": 1, "title": "Dune"}, id="set-model-order"),
    pytest.param(["title", "title"], {"title": "Dune"}, id="duplicate"),
    pytest.param(
        ["genres__name", "title"],
        {
            "genres__name": "scifi",
            "title": "Dune",
            "genrenovel__id": 1,
            "genrenovel__novel": 1,
            "genrenovel__genre": 1,
        },
        id="through-columns-last",
    ),
]


async def values_of(fields: Any, as_list: bool) -> Any:
    query = Novel.objects
    if as_list:
        return (await query.values_list(fields))[0]
    return (await query.values(fields))[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("fields, expected", ORDERED_VALUES)
async def test_values_keys_follow_fields_order(fields, expected):
    async with base_ormar_config.database:
        row = await values_of(fields=fields, as_list=False)
        assert list(row.items()) == list(expected.items())


@pytest.mark.asyncio
@pytest.mark.parametrize("fields, expected", ORDERED_VALUES)
async def test_values_list_follows_fields_order(fields, expected):
    async with base_ormar_config.database:
        row = await values_of(fields=fields, as_list=True)
        expected_values = tuple(
            tuple(value.values()) if isinstance(value, dict) else value
            for value in expected.values()
        )
        assert row == expected_values


@pytest.mark.asyncio
async def test_values_list_without_fields_keeps_model_order():
    async with base_ormar_config.database:
        rows = await Writer.objects.values_list()
        assert rows == [(1, "Ann", 40)]


@pytest.mark.asyncio
async def test_fields_selected_earlier_come_after_named_ones():
    async with base_ormar_config.database:
        rows = await Novel.objects.fields(["pages"]).values_list(["title", "id"])
        assert rows == [("Dune", 1, 100)]
        rows = await Novel.objects.fields(["pages", "title"]).values_list(["id"])
        assert rows == [(1, 100, "Dune")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields, expected",
    [
        pytest.param(["size", "title"], (100, "Dune"), id="annotation-first"),
        pytest.param(["title", "size"], ("Dune", 100), id="annotation-last"),
        pytest.param(None, (1, "Dune", 100, 1, (1, 7), 100), id="no-fields"),
    ],
)
async def test_annotations_take_their_place_in_fields(fields, expected):
    async with base_ormar_config.database:
        rows = await Novel.objects.annotate(size=F("pages")).values_list(fields)
        assert rows == [expected]


@pytest.mark.asyncio
async def test_querysetproxy_values_list_follows_fields_order():
    async with base_ormar_config.database:
        writer = await Writer.objects.get()
        rows = await writer.novels.values_list(["pages", "title"])
        assert rows == [(100, "Dune")]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset, expected",
    [
        pytest.param(
            lambda: Novel.objects.fields(["pages", "title"]), (100, "Dune"), id="list"
        ),
        pytest.param(
            lambda: Novel.objects.fields("pages").fields(["writer__name", "id"]),
            (100, "Ann", 1),
            id="chained-calls",
        ),
        pytest.param(
            lambda: Novel.objects.fields({"title": ..., "id": ...}),
            ("Dune", 1),
            id="dict",
        ),
    ],
)
async def test_values_list_follows_order_of_fields_calls(queryset, expected):
    async with base_ormar_config.database:
        assert await queryset().values_list() == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields, expected",
    [
        pytest.param(["pk", "title"], (1, "Dune"), id="pk-first"),
        pytest.param(["title", "pk"], ("Dune", 1), id="pk-last"),
        pytest.param(["writer__pk", "title"], (1, "Dune"), id="related-pk"),
        pytest.param({"pk": ..., "writer": {"pk", "name"}}, (1, 1, "Ann"), id="dict"),
        pytest.param({"title", "pk"}, (1, "Dune"), id="set"),
        pytest.param("pk", (1,), id="string"),
    ],
)
async def test_pk_in_fields_is_the_primary_key(fields, expected):
    async with base_ormar_config.database:
        assert await Novel.objects.values_list(fields) == [expected]


@pytest.mark.asyncio
async def test_pk_of_composite_key_in_fields_returns_its_fields():
    async with base_ormar_config.database:
        assert await Shelf.objects.values_list(["pk"]) == [(1, 7)]
        assert await Shelf.objects.values_list("pk") == [(1, 7)]


@pytest.mark.parametrize(
    "path", ["nope__pk", "title__pk"], ids=["unknown-relation", "not-a-relation"]
)
def test_pk_after_a_non_relation_is_kept(path):
    assert translate_pk_paths(fields=[path], model_cls=Novel) == [path]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "excluded, expected",
    [
        pytest.param("pk", ("Dune", 100, 1, (1, 7), 1, "Ann", 40), id="own-pk"),
        pytest.param(
            "writer__pk",
            (1, "Dune", 100, 1, (1, 7), "Ann", 40),
            id="related-pk",
        ),
    ],
)
async def test_exclude_fields_pk_drops_the_key_from_values(excluded, expected):
    async with base_ormar_config.database:
        query = Novel.objects.select_related("writer").exclude_fields(excluded)
        assert await query.values_list() == [expected]
        assert list((await query.values())[0].values())[:2] == list(expected[:2])


@pytest.mark.asyncio
async def test_exclude_fields_pk_still_loads_the_key_of_models():
    async with base_ormar_config.database:
        novel = (
            await Novel.objects.select_related("writer")
            .exclude_fields(["pk", "writer__pk"])
            .get()
        )
        assert (novel.id, novel.title, novel.writer.id, novel.writer.name) == (
            1,
            "Dune",
            1,
            "Ann",
        )
