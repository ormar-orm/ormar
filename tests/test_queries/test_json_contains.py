import json
import sqlite3
from typing import Any, Optional

import pytest
import pytest_asyncio

import ormar
from ormar import Case, Count, Exists, F, OuterRef, Prefetch, When
from ormar.databases.dialects import DialectRules, SqliteRules
from ormar.databases.json_containment import (
    KEPT_TEXT_LENGTH,
    json_contains,
    kept_text,
)
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.templates import template_cache_for
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="jc_shelves")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    info: Any = ormar.JSON(nullable=True)


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="jc_notes")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    meta: Any = ormar.JSON(nullable=True, name="meta_json")
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="notes")


class Setting(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="jc_settings")

    id: int = ormar.Integer(primary_key=True)
    value: Any = ormar.JSON(nullable=False)
    secret: Any = ormar.JSON(
        nullable=True,
        encrypt_secret="udxc32",
        encrypt_backend=ormar.EncryptBackends.FERNET,
    )


create_test_database = init_tests(base_ormar_config)

ODD_TEXT = 'a"b\\c%_é😀'


@pytest_asyncio.fixture()
async def shelf():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            top = await Shelf.objects.create(name="top", info={"floor": 2})
            await Shelf.objects.create(name="low", info={"floor": 1})
            await Note.objects.create(
                name="a",
                meta={"tags": ["x", "y"], "n": 1, "o": {"k": True}},
                shelf=top,
            )
            await Note.objects.create(name="b", meta={"tags": ["y"], "n": 2}, shelf=top)
            await Note.objects.create(name="c", meta=["x", 1, ODD_TEXT])
            await Note.objects.create(name="d", meta=None)
            await Note.objects.create(name="e", meta=True)
            await Note.objects.create(name="f", meta=1)
            yield top


async def names(queryset):
    return sorted(note.name for note in await queryset.all())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"meta__contains": {"n": 1}}, ["a"]),
        ({"meta__contains": {"n": 1.0}}, ["a"]),
        ({"meta__contains": {"n": True}}, []),
        ({"meta__contains": {"tags": ["y"]}}, ["a", "b"]),
        ({"meta__contains": {"o": {"k": True}}}, ["a"]),
        ({"meta__contains": {"o": {"k": 1}}}, []),
        ({"meta__contains": ["x"]}, ["c"]),
        ({"meta__contains": ("x", "x")}, ["c"]),
        ({"meta__contains": "x"}, ["c"]),
        ({"meta__contains": '["x"]'}, []),
        ({"meta__contains": ODD_TEXT}, ["c"]),
        ({"meta__contains": 1}, ["c", "f"]),
        ({"meta__contains": True}, ["e"]),
        ({"meta__contains": {}}, ["a", "b"]),
        ({"meta__contains": []}, ["c"]),
        ({"meta__contained_by": {"tags": ["y", "z"], "n": 2, "q": 0}}, ["b"]),
        ({"meta__contained_by": [1, True]}, ["e", "f"]),
        ({"meta__contained_by": False}, []),
        ({"meta_json__contains": {"n": 2}}, ["b"]),
        ({"shelf__info__contains": {"floor": 2}}, ["a", "b"]),
        ({"name__contains": "a"}, ["a"]),
    ],
)
async def test_json_containment(shelf, kwargs, expected):
    assert await names(queryset=Note.objects.filter(**kwargs)) == expected


@pytest.mark.asyncio
async def test_null_columns_match_neither_filter_nor_exclude(shelf):
    excluded = await names(queryset=Note.objects.exclude(meta__contains={"n": 1}))
    assert excluded == ["b", "c", "e", "f"]


@pytest.mark.asyncio
async def test_json_null_is_a_value(shelf):
    setting = await Setting.objects.create(value=None)
    settings = Setting.objects.filter(id=setting.id)
    assert not await settings.filter(value__contains="x").exists()
    assert await settings.exclude(value__contains="x").exists()
    assert await settings.filter(value__contained_by=[None]).exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition, expected",
    [
        (Note.meta.contains(["x"]), ["c"]),
        (Note.meta % {"n": 2}, ["b"]),
        (Note.meta.contained_by({"tags": ["y"], "n": 2}), ["b"]),
        (~Note.meta.contains({"tags": ["y"]}), ["c", "e", "f"]),
        (Note.shelf.info.contains({"floor": 2}), ["a", "b"]),  # type: ignore[union-attr]
        (F("meta")["tags"][0].as_string().contains("x"), ["a"]),
    ],
)
async def test_python_style(shelf, condition, expected):
    assert await names(queryset=Note.objects.filter(condition)) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("value, expected", [({"n": 1}, ["a"]), ("z", []), (True, [])])
async def test_related_querysets(shelf, value, expected):
    notes = Note.objects.filter(meta__contains=value)
    assert await names(queryset=shelf.notes.filter(meta__contains=value)) == expected
    loaded = await Shelf.objects.prefetch_related(
        Prefetch("notes", queryset=notes)
    ).get(pk=shelf.pk)
    assert [note.name for note in loaded.notes] == expected


@pytest.mark.asyncio
async def test_prefetch_filtered_by_a_json_value(shelf):
    notes = Note.objects.filter(shelf__info__contains={"floor": 2}, name="a")
    loaded = await Shelf.objects.prefetch_related(
        Prefetch("notes", queryset=notes)
    ).get(pk=shelf.pk)
    assert [note.name for note in loaded.notes] == ["a"]


@pytest.mark.asyncio
@pytest.mark.parametrize("operator", ["contains", "icontains", "endswith"])
async def test_prefetch_filtered_by_a_number_in_text(shelf, operator):
    await Note.objects.create(name="take 17", shelf=shelf)
    notes = Note.objects.filter(**{f"name__{operator}": 17})
    loaded = await Shelf.objects.prefetch_related(
        Prefetch("notes", queryset=notes)
    ).get(pk=shelf.pk)
    assert [note.name for note in loaded.notes] == ["take 17"]


@pytest.mark.asyncio
async def test_subqueries_and_expressions(shelf):
    notes = Note.objects.filter(meta__contains={"tags": ["x"]})
    shelves = Shelf.objects.order_by("name")
    assert await names(queryset=shelves.filter(id__in=notes.fields("shelf"))) == ["top"]
    exists = Exists(notes.filter(shelf=OuterRef("id")))
    assert await names(queryset=shelves.exclude(exists)) == ["low"]
    counted = shelves.annotate(found=Count("notes").filter(meta__contains={"n": 2}))
    assert await counted.values_list(["name", "found"]) == [("low", 0), ("top", 1)]
    kinds = Note.objects.annotate(
        kind=Case(
            When(meta__contains=True, then=1),
            When(meta__contained_by=["x", 1, ODD_TEXT], then=2),
            default=0,
        )
    )
    found = await kinds.order_by("name").values_list("kind", flatten=True)
    assert found == [0, 0, 2, 0, 1, 2]


@pytest.mark.asyncio
async def test_values_of_a_shared_statement(shelf):
    template_cache_for(model_cls=Note).clear()

    def template(**kwargs):
        return Note.objects.filter(**kwargs).build_select_template().statement

    first = template(meta__contains={"n": 1})
    assert template(meta__contains={"n": 2}) is first
    assert template(meta__contained_by={"n": 2}) is not first
    assert template(meta__contains=True) is template(meta__contains=False)
    for value, expected in [(False, []), (True, ["e"]), (False, [])]:
        assert await names(queryset=Note.objects.filter(meta__contains=value)) == (
            expected
        )


@pytest.mark.parametrize(
    "model, kwargs, message",
    [
        (Note, {"meta__contains": None}, "__isnull"),
        (Note, {"meta__contained_by": None}, "__isnull"),
        (Note, {"meta__contains": Shelf(id=1, name="a")}, "takes a JSON value"),
        (Note, {"meta__contains": F("meta")}, "not 'meta__contains'"),
        (Note, {"meta__contains": Note.objects}, "not by 'meta__contains'"),
        (Note, {"name__contained_by": ["a"]}, "ormar.JSON fields only"),
        (Note, {"shelf__contained_by": ["a"]}, "ormar.JSON fields only"),
        (Note, {"meta__contains": {"a": {1, 2}}}, "meta__contains takes a JSON value"),
        (Note, {"meta__contains": {"a": [float("nan")]}}, "takes a JSON value"),
        (Note, {"meta__contained_by": [float("inf")]}, "takes a JSON value"),
        (Note, {"meta__contains": iter([1])}, "can be read only once"),
        (Note, {"meta__contains": {"a": iter([1])}}, "can be read only once"),
        (Setting, {"secret__contains": {"a": 1}}, "encrypted"),
        (Setting, {"secret__contained_by": {"a": 1}}, "encrypted"),
    ],
)
def test_errors(model, kwargs, message):
    with pytest.raises(QueryDefinitionError, match=message):
        model.objects.filter(**kwargs)


@pytest.fixture(scope="module")
def sqlite_connection():
    connection = sqlite3.connect(":memory:")
    SqliteRules(backend_name="sqlite").prepare_connection(dbapi_connection=connection)
    yield connection
    connection.close()


def test_sqlite_connections_check_foreign_keys(sqlite_connection):
    assert sqlite_connection.execute("PRAGMA foreign_keys").fetchone() == (1,)


def test_other_connections_need_nothing():
    rules = DialectRules(backend_name="other")
    rules.prepare_connection(dbapi_connection=None)


@pytest.mark.parametrize(
    "target, candidate, expected",
    [
        ({"a": 1, "b": 2}, {"a": 1}, 1),
        ({"a": 1}, {"a": 2}, 0),
        ({"a": 1}, {"b": 1}, 0),
        ({"a": 1}, [1], 0),
        ({"a": 1}, "a", 0),
        ({"a": [1, 2]}, {"a": [2]}, 1),
        ({"a": ["x", "y"]}, {"a": "x"}, 0),
        ({"a": {"b": [1, 2]}}, {"a": {}}, 1),
        ([1, 2, 3], [3, 1], 1),
        ([1, 2], [4], 0),
        ([1, 2], [], 1),
        ([1, 1], [1, 1, 1], 1),
        (["a", "b"], "a", 1),
        (["a", ["b"]], "b", 0),
        ([{"a": 1}], {"a": 1}, 0),
        ([{"a": 1, "b": 2}], [{"a": 1}], 1),
        ([1, [2, 3]], [3], 0),
        ([1, [2, 3]], [[3]], 1),
        ([1, [2, 3]], 3, 0),
        ([[1, 2], [3]], [[1, 3]], 0),
        ([1], [1.0], 1),
        ([1], ["1"], 0),
        ([1], [True], 0),
        ([0], [False], 0),
        ([None, 1], [None], 1),
        ([None], None, 1),
        (1, 1, 1),
        (1, 1.0, 1),
        (1, [1], 0),
        (True, 1, 0),
        ("a", ["a"], 0),
        ("a", "A", 0),
    ],
)
def test_sqlite_function(sqlite_connection, target, candidate, expected):
    found = sqlite_connection.execute(
        "SELECT ormar_json_contains(?, ?)", (json.dumps(target), json.dumps(candidate))
    )
    assert found.fetchone() == (expected,)


@pytest.mark.parametrize(
    "target, candidate, expected",
    [
        (f"[{2**53}]", f"[{2**53 + 1}]", 0),
        (f"[{2**53 + 1}]", f"[{2**53 + 1}.0]", 1),
        ("[0.1]", "[0.10000000000000000555]", 0),
        ("[1e25]", f"[{10**25}]", 1),
        (b'{"a": "\xc3\xa9"}', b'{"a": "\xc3\xa9"}', 1),
    ],
)
def test_sqlite_function_compares_numbers_exactly_and_reads_bytes(
    sqlite_connection, target, candidate, expected
):
    found = sqlite_connection.execute(
        "SELECT ormar_json_contains(?, ?)", (target, candidate)
    )
    assert found.fetchone() == (expected,)


def test_sqlite_function_reads_stored_numbers_and_null(sqlite_connection):
    found = sqlite_connection.execute(
        "SELECT ormar_json_contains(1, '1'), ormar_json_contains('[0.1]', 0.1), "
        "ormar_json_contains(NULL, '1'), ormar_json_contains('1', NULL)"
    )
    assert found.fetchone() == (1, 1, None, None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stored, candidate",
    [
        ({"a": 1, "b": 2}, {"a": 1}),
        ([1, [2, 3]], [[3]]),
        ({"a": ["x", "y"]}, {"a": ["x"]}),
        ([{"a": 1, "b": 2}], [{"a": 1}]),
        (["a", "b"], "a"),
        ([1], ["1"]),
        ({"a": 1}, {"a": "1"}),
        ([1], [True]),
        ({"a": 1}, {"a": 1.0}),
        ({"a": {"b": [1, 2]}}, {"a": {"b": [2]}}),
        ({"a": 1}, {}),
        ([1, 2], []),
        ({"a": None}, {"a": None}),
        ([None, 1], [None]),
        ([[1, 2], [3]], [[1, 3]]),
        ([1, 1], [1, 1, 1]),
        ({"": 1, 'q"': "A"}, {'q"': "a"}),
    ],
)
async def test_every_database_finds_what_sqlite_does(shelf, stored, candidate):
    note = await Note.objects.create(name="probe", meta=stored)
    probe = Note.objects.filter(id=note.id)
    texts = {"target": json.dumps(stored), "candidate": json.dumps(candidate)}
    assert await probe.filter(meta__contains=candidate).exists() is (
        json_contains(**texts)
    )
    assert await probe.filter(meta__contained_by=candidate).exists() is (
        json_contains(target=texts["candidate"], candidate=texts["target"])
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "stored, candidate",
    [
        ([1, [2, 3]], [3]),
        ([1, [2, 3]], 3),
        ({"a": ["x", "y"]}, {"a": "x"}),
        ([{"a": 1}], {"a": 1}),
    ],
)
async def test_only_mysql_searches_nested_arrays(shelf, stored, candidate):
    note = await Note.objects.create(name="probe", meta=stored)
    found = await Note.objects.filter(id=note.id, meta__contains=candidate).exists()
    assert found is (base_ormar_config.database.rules.backend_name == "mysql")


def test_long_documents_are_compared_but_not_kept():
    document = json.dumps({"text": "x" * KEPT_TEXT_LENGTH, "n": 1})
    kept = kept_text.cache_info().misses
    assert json_contains(target=document, candidate=document) is True
    assert kept_text.cache_info().misses == kept
    assert json_contains(target=document, candidate='{"n": 1}') is True
