from typing import Optional

import pytest
import pytest_asyncio

import ormar
from ormar import F
from ormar.databases.dialects import (
    DialectRules,
    SqliteRules,
    json_contains,
    json_value_contains,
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
    info: Optional[dict] = ormar.JSON(nullable=True)


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="jc_notes")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    meta: Optional[dict] = ormar.JSON(nullable=True)
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def notes():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            top = await Shelf.objects.create(name="top", info={"floor": 2})
            await Note.objects.create(
                name="a",
                meta={"tags": ["x", "y"], "n": 1, "o": {"k": True}},
                shelf=top,
            )
            await Note.objects.create(name="b", meta={"tags": ["y"], "n": 2})
            await Note.objects.create(name="c", meta=["x", 1])
            await Note.objects.create(name="d", meta=None)
            yield


async def names(queryset):
    return sorted(note.name for note in await queryset.all())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"meta__contains": {"n": 1}}, ["a"]),
        ({"meta__contains": {"tags": ["y"]}}, ["a", "b"]),
        ({"meta__contains": {"o": {"k": True}}}, ["a"]),
        ({"meta__contains": {"o": {"k": 1}}}, []),
        ({"meta__contains": ["x"]}, ["c"]),
        ({"meta__contains": "x"}, ["c"]),
        ({"meta__contains": 1}, ["c"]),
        ({"meta__contains": {}}, ["a", "b"]),
        ({"meta__contained_by": {"tags": ["y", "z"], "n": 2, "q": 0}}, ["b"]),
        ({"meta__contained_by": ["x", 1, 2]}, ["c"]),
        ({"shelf__info__contains": {"floor": 2}}, ["a"]),
        ({"name__contains": "a"}, ["a"]),
    ],
)
async def test_json_containment(notes, kwargs, expected):
    assert await names(queryset=Note.objects.filter(**kwargs)) == expected


@pytest.mark.asyncio
async def test_json_containment_exclude_and_python_style(notes):
    assert await names(queryset=Note.objects.exclude(meta__contains={"n": 1})) == [
        "b",
        "c",
    ]
    assert await names(queryset=Note.objects.filter(Note.meta.contains(["x"]))) == ["c"]
    assert await names(
        queryset=Note.objects.filter(Note.meta.contained_by({"tags": ["y"], "n": 2}))
    ) == ["b"]
    assert await names(
        queryset=Note.objects.filter(F("meta")["tags"][0].as_string().contains("x"))
    ) == ["a"]


@pytest.mark.asyncio
async def test_json_containment_values_share_a_statement(notes):
    template_cache_for(model_cls=Note).clear()

    def template(**kwargs):
        return Note.objects.filter(**kwargs).build_select_template()

    first = template(meta__contains={"n": 1})
    assert template(meta__contains={"n": 2}).statement is first.statement
    assert template(meta__contained_by={"n": 2}).statement is not first.statement


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"meta__contains": None}, "isnull"),
        ({"meta__contains": F("meta")}, "not None or an expression"),
        ({"name__contained_by": ["a"]}, "lookup of ormar.JSON fields"),
        ({"name__json_contains": ["a"]}, "not a relation"),
    ],
)
def test_json_containment_errors(kwargs, message):
    with pytest.raises(QueryDefinitionError, match=message):
        Note.objects.filter(**kwargs)


@pytest.mark.parametrize(
    "target, candidate, expected",
    [
        ({"a": 1, "b": 2}, {"a": 1}, True),
        ({"a": 1}, {"a": 2}, False),
        ({"a": 1}, {"b": 1}, False),
        ({"a": 1}, [1], False),
        ({"a": [1, 2]}, {"a": [2]}, True),
        ([1, 2, 3], [3, 1], True),
        ([1, 2], [4], False),
        (["a", "b"], "a", True),
        (["a", ["b"]], "b", False),
        ([{"a": 1}], {"a": 1}, False),
        ([{"a": 1, "b": 2}], [{"a": 1}], True),
        (1, 1, True),
        (1, 1.0, True),
        (True, 1, False),
        (1, [1], False),
        (None, None, True),
        ([1, [2, 3]], [3], False),
        ([1, [2, 3]], [[3]], True),
        ([1, [2, 3]], 3, False),
        ({"a": ["x", "y"]}, {"a": "x"}, False),
        ({"a": ["x", "y"]}, {"a": ["x"]}, True),
        ("a", ["a"], False),
        ([1], ["1"], False),
        ([1], [True], False),
        ({"a": {"b": [1, 2]}}, {"a": {}}, True),
        ([1, 2], [], True),
        ([None, 1], [None], True),
        ([[1, 2], [3]], [[1, 3]], False),
        ([1, 1], [1, 1, 1], True),
    ],
)
def test_json_value_contains(target, candidate, expected):
    assert json_value_contains(target=target, candidate=candidate) is expected


@pytest.mark.parametrize(
    "target, candidate, expected",
    [
        ('{"a": 1}', '{"a": 1}', True),
        ("[1]", "2", False),
        (None, "1", None),
        ("1", None, None),
    ],
)
def test_sqlite_json_contains_function(target, candidate, expected):
    assert json_contains(target=target, candidate=candidate) is expected


class FakeConnection:
    def __init__(self):
        self.functions = {}

    def create_function(self, name, arity, function, deterministic):
        self.functions[name] = (arity, function, deterministic)


def test_only_sqlite_connections_get_functions():
    sqlite_connection, other_connection = FakeConnection(), FakeConnection()
    SqliteRules(backend_name="sqlite").prepare_connection(
        dbapi_connection=sqlite_connection
    )
    DialectRules(backend_name="other").prepare_connection(
        dbapi_connection=other_connection
    )
    assert sqlite_connection.functions == {
        "ormar_json_contains": (2, json_contains, True)
    }
    assert other_connection.functions == {}


# pairs all three databases agree on; MySQL also searches arrays at any depth
# (``[1, [2, 3]]`` contains ``[3]`` there)
DATABASE_CASES = [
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
]


@pytest.mark.asyncio
@pytest.mark.parametrize("stored, candidate", DATABASE_CASES)
async def test_database_containment_matches_json_value_contains(
    notes, stored, candidate
):
    note = await Note.objects.create(name="probe", meta=stored)
    probe = Note.objects.filter(id=note.id)
    assert await probe.filter(meta__contains=candidate).exists() is (
        json_value_contains(target=stored, candidate=candidate)
    )
    assert await probe.filter(meta__contained_by=candidate).exists() is (
        json_value_contains(target=candidate, candidate=stored)
    )
