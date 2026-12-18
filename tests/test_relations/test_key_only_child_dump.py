"""
A child given to its parent as a key (``Author(id=1, books=[{"id": 2}])``) is
a key-only model that refers to its parent. Dumping, pickling and serializing
it keep the parent while it is alive, and only its key once it is freed; the
placeholders of its other required relations are left out.
"""

import json
import pickle
from collections.abc import Callable
from typing import Any, Literal, NamedTuple, Optional, cast

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import TypeAdapter

import ormar
from tests.lifespan import init_tests
from tests.model_zoo import Album, Label, Node, Order, OrderLine, Sticker, Track
from tests.settings import create_config

base_ormar_config = create_config()


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_categories")

    id: int = ormar.Integer(primary_key=True)


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_authors")

    id: int = ormar.Integer(primary_key=True)
    name: Optional[str] = ormar.String(max_length=20, nullable=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_books")

    id: int = ormar.Integer(primary_key=True)
    author: Author = ormar.ForeignKey(Author, nullable=False)
    category: Category = ormar.ForeignKey(Category, nullable=False)


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_shelves")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)


class Volume(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_volumes")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf)


create_test_database = init_tests(base_ormar_config)


class KeyOnlyChild(NamedTuple):
    """A key-only child, its parent (kept alive) and what the child dumps."""

    parent: ormar.Model
    child: ormar.Model
    relation: str
    dumped: dict[str, Any]


def nullable_child_by_dict() -> KeyOnlyChild:
    """:return: a track given to its album as a dict of its key"""
    album = Album(id=1, name="a", tracks=[{"id": 2}])
    return KeyOnlyChild(
        parent=album,
        child=album.tracks[0],
        relation="album",
        dumped={"id": 2, "album": {"id": 1, "name": "a"}},
    )


def nullable_child_by_key() -> KeyOnlyChild:
    """:return: a track given to its album as its key"""
    album = Album(id=1, name="a", tracks=[2])
    return KeyOnlyChild(
        parent=album,
        child=album.tracks[0],
        relation="album",
        dumped={"id": 2, "album": {"id": 1, "name": "a"}},
    )


def required_child() -> KeyOnlyChild:
    """:return: a book given to its author, with a placeholder category"""
    author = Author(id=1, name="Ann", books=[{"id": 2}])
    return KeyOnlyChild(
        parent=author,
        child=author.books[0],
        relation="author",
        dumped={"id": 2, "author": {"id": 1, "name": "Ann"}},
    )


def self_referencing_child() -> KeyOnlyChild:
    """:return: a node given to its parent node"""
    node = Node(id=1, children=[{"id": 2}])
    return KeyOnlyChild(
        parent=node,
        child=node.children[0],
        relation="parent",
        dumped={"id": 2, "parent": {"id": 1}},
    )


def to_field_child() -> KeyOnlyChild:
    """:return: a sticker given to a label it references by code"""
    label = Label(id=1, code="x", stickers=[{"id": 2}])
    return KeyOnlyChild(
        parent=label,
        child=label.stickers[0],
        relation="label",
        dumped={"id": 2, "label": {"id": 1, "code": "x"}},
    )


def composite_child() -> KeyOnlyChild:
    """:return: a line given to an order with a composite key"""
    order = Order(tenant_id=1, number=7, lines=[{"id": 2}])
    return KeyOnlyChild(
        parent=order,
        child=order.lines[0],
        relation="order",
        dumped={"id": 2, "order": {"tenant_id": 1, "number": 7}},
    )


BUILDERS = [
    pytest.param(nullable_child_by_dict, id="nullable-by-dict"),
    pytest.param(nullable_child_by_key, id="nullable-by-key"),
    pytest.param(required_child, id="required-with-placeholder"),
    pytest.param(self_referencing_child, id="self-reference"),
    pytest.param(to_field_child, id="to-field"),
    pytest.param(composite_child, id="composite"),
]


@pytest.mark.parametrize(argnames="build", argvalues=BUILDERS)
def test_key_only_child_dumps_its_parent(build: Callable[[], KeyOnlyChild]):
    case = build()

    assert case.child.model_dump() == case.dumped


@pytest.mark.parametrize(argnames="build", argvalues=BUILDERS)
def test_key_only_child_dumps_its_parent_to_json(build: Callable[[], KeyOnlyChild]):
    case = build()

    assert json.loads(case.child.model_dump_json()) == case.dumped


@pytest.mark.parametrize(argnames="build", argvalues=BUILDERS)
def test_pickled_key_only_child_keeps_its_parent(build: Callable[[], KeyOnlyChild]):
    case = build()
    restored = pickle.loads(pickle.dumps(case.child))

    assert restored.model_dump() == case.dumped
    assert getattr(restored, case.relation).pk == case.parent.pk


@pytest.mark.parametrize(
    argnames="build",
    argvalues=[
        builder
        for builder in BUILDERS
        if builder.id != "required-with-placeholder"  # placeholders are not dumped
    ],
)
def test_key_only_child_dump_builds_child_with_parent(
    build: Callable[[], KeyOnlyChild],
):
    case = build()
    rebuilt = type(case.child)(**case.child.model_dump())

    assert getattr(rebuilt, case.relation).pk == case.parent.pk


@pytest.mark.parametrize(argnames="build", argvalues=BUILDERS)
def test_type_adapter_dumps_parent_of_key_only_child(
    build: Callable[[], KeyOnlyChild],
):
    case = build()
    dumped = TypeAdapter(type(case.child)).dump_python(case.child)

    parent_fields = case.dumped[case.relation]
    assert {
        name: dumped[case.relation][name] for name in parent_fields
    } == parent_fields


@pytest.mark.parametrize(
    argnames="dump",
    argvalues=[
        pytest.param(lambda book: book.model_dump(), id="model_dump"),
        pytest.param(
            lambda book: json.loads(book.model_dump_json()), id="model_dump_json"
        ),
        pytest.param(
            lambda book: pickle.loads(pickle.dumps(book)).model_dump(), id="pickle"
        ),
    ],
)
def test_key_only_child_leaves_out_placeholder(
    dump: Callable[[ormar.Model], dict],
):
    book = required_child().child

    assert book.category.pk == -1
    assert "category" not in dump(book)


@pytest.mark.parametrize(argnames="mode", argvalues=["python", "json"])
def test_type_adapter_dumps_placeholder_as_none(mode: Literal["python", "json"]):
    book = cast(Book, required_child().child)
    dumped = TypeAdapter(Book).dump_python(book, mode=mode)

    assert (dumped["category"], dumped["author"]["id"]) == (None, 1)


@pytest.mark.parametrize(argnames="mode", argvalues=["python", "json"])
@pytest.mark.parametrize(argnames="build", argvalues=BUILDERS)
def test_type_adapter_dumps_key_only_children_of_a_parent_by_their_key(
    build: Callable[[], KeyOnlyChild], mode: Literal["python", "json"]
):
    parent = build().parent

    dumped = TypeAdapter(type(parent)).dump_python(parent, mode=mode)

    assert dumped == parent.model_dump(mode=mode)


def unlinked_child() -> ormar.Model:
    """:return: a key-only track taken out of its album"""
    album = Album(id=1, name="a", tracks=[{"id": 3}])
    track = album.tracks[0]
    track.album = None
    return track


@pytest.mark.parametrize(
    argnames="build, dumped",
    argvalues=[
        pytest.param(
            lambda: Track(id=1, album=8).album, {"id": 8}, id="key-only-parent"
        ),
        pytest.param(
            lambda: OrderLine(id=1, order={"tenant_id": 1, "number": 7}).order,
            {"tenant_id": 1, "number": 7},
            id="key-only-composite-parent",
        ),
        pytest.param(unlinked_child, {"id": 3}, id="unlinked-child"),
    ],
)
def test_key_only_model_without_parent_dumps_its_key(
    build: Callable[[], ormar.Model], dumped: dict
):
    assert build().model_dump() == dumped


def test_key_only_child_of_freed_parent_dumps_parent_key():
    book = Author(id=1, name="Ann", books=[{"id": 2}]).books[0]

    assert book.model_dump() == {"id": 2, "author": {"id": 1}}


@pytest.mark.parametrize(
    argnames="options, dumped",
    argvalues=[
        pytest.param(
            {"exclude": {"author": {"name"}}},
            {"id": 2, "author": {"id": 1}},
            id="exclude-parent-field",
        ),
        pytest.param({"exclude": {"author"}}, {"id": 2}, id="exclude-parent"),
        pytest.param(
            {"include": {"author"}},
            {"author": {"id": 1, "name": "Ann"}},
            id="include-parent",
        ),
        pytest.param(
            {"include": {"id": ..., "author": {"name"}}},
            {"id": 2, "author": {"name": "Ann"}},
            id="include-parent-field",
        ),
        pytest.param(
            {"exclude_primary_keys": True},
            {"author": {"name": "Ann"}},
            id="exclude-primary-keys",
        ),
    ],
)
def test_key_only_child_dump_options_reach_its_parent(options: dict, dumped: dict):
    case = required_child()

    assert case.child.model_dump(**options) == dumped


@pytest.mark.parametrize(
    argnames="build, dumped",
    argvalues=[
        pytest.param(
            nullable_child_by_dict,
            {"id": 1, "name": "a", "tracks": [{"id": 2}]},
            id="nullable",
        ),
        pytest.param(
            required_child,
            {"id": 1, "name": "Ann", "books": [{"id": 2}]},
            id="required-with-placeholder",
        ),
    ],
)
def test_parent_dumps_key_only_child_without_back_reference(
    build: Callable[[], KeyOnlyChild], dumped: dict
):
    assert build().parent.model_dump() == dumped


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames="build, model",
    argvalues=[
        pytest.param(nullable_child_by_dict, Track, id="nullable"),
        pytest.param(required_child, Book, id="required-with-placeholder"),
        pytest.param(to_field_child, Sticker, id="to-field"),
    ],
)
async def test_fastapi_response_of_key_only_child(
    build: Callable[[], KeyOnlyChild], model: type[ormar.Model]
):
    case = build()
    app = FastAPI()
    app.get("/child", response_model=model)(lambda: case.child)
    transport = ASGITransport(app=app)

    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get("/child")

    dumped = response.json()
    assert dumped[case.relation]["id"] == case.parent.id
    if model is Book:
        assert dumped["category"] is None


@pytest.mark.asyncio
async def test_bulk_create_of_key_only_child_saves_its_parent_key():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            shelf = await Shelf(id=1, volumes=[{"id": 2}]).save()
            await Volume.objects.bulk_create([shelf.volumes[0]])
            volume = await Volume.objects.get(id=2)

    assert volume.shelf.pk == 1


@pytest.mark.asyncio
async def test_loaded_key_only_child_dumps_its_parent():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Shelf(id=1).save()
            await Volume(id=2, shelf=1).save()
            volume = Shelf(id=5, volumes=[{"id": 2}]).volumes[0]
            volume.shelf = None
            await volume.load()

    assert volume.model_dump() == {"id": 2, "shelf": {"id": 1}}
