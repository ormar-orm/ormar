"""
A child that refers to its parent weakly (the parent holds the child: a
parent-first build, ``select_related`` of the reverse side, ...) keeps the key
of its parent after the parent is dropped: it reads a key-only parent, and
``update()`` / ``upsert()`` / ``bulk_update()`` keep the foreign key column.
"""

import copy
import gc
import pickle
import weakref
from typing import Any, Awaitable, Callable, ForwardRef, NamedTuple, Optional, cast

import pytest
from pydantic import TypeAdapter

import ormar
from ormar.fields import ForeignKeyField
from ormar.relations.utils import referent
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, default="author")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50, default="book")
    author: Optional[Author] = ormar.ForeignKey(
        Author, related_name="books", nullable=True
    )


class Writer(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_writers")

    id: int = ormar.Integer(primary_key=True)


class Draft(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_drafts")

    id: int = ormar.Integer(primary_key=True)
    writer: Optional[Writer] = ormar.ForeignKey(Writer, related_name="drafts")


class Publisher(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_publishers")

    id: int = ormar.Integer(primary_key=True)


class Edition(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_editions")

    id: int = ormar.Integer(primary_key=True)
    publisher: Publisher = ormar.ForeignKey(
        Publisher, related_name="editions", nullable=False
    )


class Owner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_owners")

    id: int = ormar.Integer(primary_key=True)


class Passport(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_passports")

    id: int = ormar.Integer(primary_key=True)
    owner: Optional[Owner] = ormar.OneToOne(Owner, related_name="passport")


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_categories")

    id: int = ormar.Integer(primary_key=True)
    parent = ormar.ForeignKey(ForwardRef("Category"), related_name="children")


Category.update_forward_refs()


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_countries")

    id: int = ormar.Integer(primary_key=True)
    iso: str = ormar.String(max_length=2, unique=True)


class City(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_cities")

    id: int = ormar.Integer(primary_key=True)
    country: Optional[Country] = ormar.ForeignKey(
        Country, to_field="iso", name="country_iso", related_name="cities"
    )


class Order(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_orders")

    tenant_id: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True, name="order_no")


class Line(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_lines")

    id: int = ormar.Integer(primary_key=True)
    order: Optional[Order] = ormar.ForeignKey(
        Order,
        columns={"tenant_id": "ord_tenant", "order_no": "ord_no"},
        related_name="lines",
    )


class Node(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_nodes")

    id: int = ormar.Integer(primary_key=True)
    parent = ormar.ForeignKey(
        ForwardRef("Node"), related_name="children", nullable=False
    )


Node.update_forward_refs()


create_test_database = init_tests(base_ormar_config)


class Held(NamedTuple):
    """
    A child held alone after its parent was dropped.

    :ivar child: the child
    :ivar field_name: name of the child's foreign key
    :ivar expected: the foreign key values the parent had, by column
    """

    child: Any
    field_name: str
    expected: dict[str, Any]


async def seed_rows() -> None:
    """
    Saves one parent with one child for every relation kind of the module.
    """
    await Author.objects.create(id=1)
    await Book.objects.create(id=1, author=1)
    await Publisher.objects.create(id=1)
    await Edition.objects.create(id=1, publisher=1)
    await Owner.objects.create(id=1)
    await Passport.objects.create(id=1, owner=1)
    await Category.objects.create(id=1)
    await Category.objects.create(id=2, parent=1)
    await Country.objects.create(id=1, iso="PL")
    await City.objects.create(id=1, country="PL")
    await Order.objects.create(tenant_id=1, number=7)
    await Line.objects.create(id=1, order={"tenant_id": 1, "number": 7})


def key_values(model: Any, field_name: str) -> dict[str, Any]:
    """
    :param model: model holding the foreign key
    :type model: Any
    :param field_name: name of the foreign key
    :type field_name: str
    :return: the column values the foreign key stores for its current value
    :rtype: dict[str, Any]
    """
    field = cast(ForeignKeyField, type(model).ormar_config.model_fields[field_name])
    return field.link.values_for(related=getattr(model, field_name))


def held_child(
    parent: Any, child: Any, field_name: str, expected: Optional[dict] = None
) -> Held:
    """
    :param parent: parent holding the child, dropped by the caller
    :type parent: Any
    :param child: child referring to the parent weakly
    :type child: Any
    :param field_name: name of the child's foreign key
    :type field_name: str
    :param expected: foreign key values to expect, by default the parent's
    :type expected: Optional[dict]
    :return: the child with what its foreign key should hold
    :rtype: Held
    """
    if expected is None:
        expected = key_values(model=child, field_name=field_name)
    return Held(child=child, field_name=field_name, expected=expected)


async def drop_parent(build: Callable[[], Awaitable[tuple]]) -> Any:
    """
    Builds a parent with a child, drops the parent and returns the child.

    :param build: returns the parent and the held child
    :type build: Callable[[], Awaitable[tuple]]
    :return: the second item of the build: the child, or its ``Held``
    :rtype: Any
    """
    graph = await build()
    held = graph[1]
    del graph
    gc.collect()
    return held


async def fk_init_models() -> tuple:
    author = Author(id=1, books=[Book(id=1)])
    return author, held_child(author, author.books[0], "author")


async def fk_init_dicts() -> tuple:
    author = Author(id=1, books=[{"id": 1}])
    return author, held_child(author, author.books[0], "author")


async def fk_parent_list_assignment() -> tuple:
    author = await Author.objects.get(id=1)
    book = Book(id=1)
    author.books = [book]
    return author, held_child(author, book, "author")


async def fk_select_related() -> tuple:
    author = await Author.objects.select_related("books").get(id=1)
    return author, held_child(author, author.books[0], "author")


async def fk_prefetch_related() -> tuple:
    author = await Author.objects.prefetch_related("books").get(id=1)
    return author, held_child(author, author.books[0], "author")


async def fk_queryset_proxy_all() -> tuple:
    author = await Author.objects.get(id=1)
    books = await author.books.all()
    return author, held_child(author, books[0], "author")


async def required_fk() -> tuple:
    publisher = await Publisher.objects.select_related("editions").get(id=1)
    return publisher, held_child(publisher, publisher.editions[0], "publisher")


async def one_to_one() -> tuple:
    owner = await Owner.objects.select_related("passport").get(id=1)
    return owner, held_child(owner, owner.passport, "owner")


async def self_reference() -> tuple:
    category = await Category.objects.select_related("children").get(id=1)
    return category, held_child(category, category.children[0], "parent")


async def to_field() -> tuple:
    country = await Country.objects.select_related("cities").get(id=1)
    return country, held_child(country, country.cities[0], "country")


async def composite_fk() -> tuple:
    order = await Order.objects.select_related("lines").get(tenant_id=1, number=7)
    return order, held_child(order, order.lines[0], "order")


SAVED_BUILDS = [
    pytest.param(fk_init_models, id="fk-init-models"),
    pytest.param(fk_parent_list_assignment, id="fk-parent-list-assignment"),
    pytest.param(fk_select_related, id="fk-select-related"),
    pytest.param(fk_prefetch_related, id="fk-prefetch-related"),
    pytest.param(fk_queryset_proxy_all, id="fk-queryset-proxy-all"),
    pytest.param(required_fk, id="required-fk"),
    pytest.param(one_to_one, id="one-to-one"),
    pytest.param(self_reference, id="self-reference"),
    pytest.param(to_field, id="to-field"),
    pytest.param(composite_fk, id="composite-fk"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build", [*SAVED_BUILDS, pytest.param(fk_init_dicts, id="fk-init-dicts")]
)
async def test_child_reads_key_only_parent_after_parent_is_dropped(
    build: Callable[[], Awaitable[tuple]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await drop_parent(build=build)

            parent = getattr(held.child, held.field_name)

    assert parent.__pk_only__
    assert key_values(model=held.child, field_name=held.field_name) == held.expected


@pytest.mark.asyncio
@pytest.mark.parametrize("build", SAVED_BUILDS)
async def test_restored_parent_lists_the_child_like_a_loaded_one(
    build: Callable[[], Awaitable[tuple]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await drop_parent(build=build)

            parent = getattr(held.child, held.field_name)
            back_reference = getattr(
                parent,
                held.child.ormar_config.model_fields[
                    held.field_name
                ].get_related_name(),
            )

    listed = back_reference if isinstance(back_reference, list) else [back_reference]
    assert [referent(value=model) is held.child for model in listed] == [True]


async def write_update(child: Any) -> None:
    await child.update()


async def write_upsert(child: Any) -> None:
    await child.upsert()


async def write_bulk_update(child: Any) -> None:
    await type(child).objects.bulk_update(objects=[child])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "write",
    [
        pytest.param(write_update, id="update"),
        pytest.param(write_upsert, id="upsert"),
        pytest.param(write_bulk_update, id="bulk-update"),
    ],
)
@pytest.mark.parametrize("build", SAVED_BUILDS)
async def test_writes_keep_the_key_of_a_dropped_parent(
    build: Callable[[], Awaitable[tuple]], write: Callable[[Any], Awaitable[None]]
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await drop_parent(build=build)

            await write(held.child)
            row = await type(held.child).objects.get(pk=held.child.pk)

    assert key_values(model=row, field_name=held.field_name) == held.expected


def dump(child: Any) -> Any:
    return child.model_dump()


def dump_json(child: Any) -> Any:
    return child.model_dump_json()


def pydantic_core_dump(child: Any) -> Any:
    # the serialization FastAPI uses for a ``response_model``
    return TypeAdapter(type(child)).dump_python(child, mode="json")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "serialize",
    [
        pytest.param(dump, id="model-dump"),
        pytest.param(dump_json, id="model-dump-json"),
        pytest.param(pydantic_core_dump, id="type-adapter"),
    ],
)
@pytest.mark.parametrize("build", SAVED_BUILDS)
async def test_dropped_parent_serializes_like_a_loaded_key_only_parent(
    build: Callable[[], Awaitable[tuple]], serialize: Callable[[Any], Any]
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await drop_parent(build=build)

            serialized = serialize(held.child)
            loaded = await type(held.child).objects.get(pk=held.child.pk)

    assert serialized == serialize(loaded)


@pytest.mark.asyncio
@pytest.mark.parametrize("build", SAVED_BUILDS)
async def test_views_of_a_child_show_the_key_only_parent_of_a_dropped_one(
    build: Callable[[], Awaitable[tuple]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await drop_parent(build=build)

            shown = str(held.child)
            parent = dict(held.child)[held.field_name]

    field = cast(
        ForeignKeyField, type(held.child).ormar_config.model_fields[held.field_name]
    )
    assert "to NoneType" not in shown
    assert field.link.values_for(related=parent) == held.expected


def shallow_copy(child: Any) -> Any:
    return copy.copy(child)


def model_copy(child: Any) -> Any:
    return child.model_copy()


def deep_copy(child: Any) -> Any:
    return copy.deepcopy(child)


def pickle_round_trip(child: Any) -> Any:
    return pickle.loads(pickle.dumps(child))


COPIES = [
    pytest.param(shallow_copy, id="copy"),
    pytest.param(model_copy, id="model-copy"),
    pytest.param(deep_copy, id="deepcopy"),
    pytest.param(pickle_round_trip, id="pickle"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("copy_child", COPIES)
@pytest.mark.parametrize("build", SAVED_BUILDS)
async def test_copy_made_after_the_parent_is_dropped_keeps_the_key(
    build: Callable[[], Awaitable[tuple]], copy_child: Callable[[Any], Any]
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await drop_parent(build=build)

            copied = copy_child(held.child)

    assert key_values(model=copied, field_name=held.field_name) == held.expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "copy_child",
    [
        pytest.param(shallow_copy, id="copy"),
        pytest.param(model_copy, id="model-copy"),
    ],
)
@pytest.mark.parametrize("build", SAVED_BUILDS)
async def test_copy_made_before_the_parent_is_dropped_keeps_the_key(
    build: Callable[[], Awaitable[tuple]], copy_child: Callable[[Any], Any]
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            parent, held = await build()
            copied = copy_child(held.child)
            del parent, held
            gc.collect()

            values = key_values(model=copied, field_name=copied_field(copied))

    assert None not in values.values()


def copied_field(model: Any) -> str:
    """
    :param model: a child of one of the builds
    :type model: Any
    :return: name of its foreign key
    :rtype: str
    """
    return next(
        name
        for name, field in type(model).ormar_config.model_fields.items()
        if field.is_relation and not field.virtual
    )


async def parent_key_field_set() -> tuple:
    author = await Author.objects.select_related("books").get(id=1)
    author.id = 5
    return author, held_child(author, author.books[0], "author", {"author": 5})


async def parent_key_set_by_pk() -> tuple:
    author = await Author.objects.select_related("books").get(id=1)
    author.pk = 5
    return author, held_child(author, author.books[0], "author", {"author": 5})


async def parent_key_set_from_dict() -> tuple:
    author = await Author.objects.select_related("books").get(id=1)
    author.update_from_dict({"id": 5})
    return author, held_child(author, author.books[0], "author", {"author": 5})


async def new_parent_saved() -> tuple:
    # a model the other tests do not seed, so its key comes from the database
    writer = Writer(drafts=[Draft(id=1)])
    await writer.save()
    draft = writer.drafts[0]
    await draft.save()
    return writer, held_child(writer, draft, "writer", {"writer": writer.pk})


async def to_field_target_changed() -> tuple:
    country = await Country.objects.select_related("cities").get(id=1)
    country.iso = "DE"
    return country, held_child(country, country.cities[0], "country", {"country": "DE"})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(parent_key_field_set, id="field-set"),
        pytest.param(parent_key_set_by_pk, id="pk-set"),
        pytest.param(parent_key_set_from_dict, id="update-from-dict"),
        pytest.param(new_parent_saved, id="first-save-of-new-parent"),
        pytest.param(to_field_target_changed, id="to-field-target-changed"),
    ],
)
async def test_key_changed_while_the_parent_was_alive_is_kept(
    build: Callable[[], Awaitable[tuple]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await drop_parent(build=build)

            read = key_values(model=held.child, field_name=held.field_name)

    assert read == held.expected


async def set_to_none() -> tuple:
    author = await Author.objects.select_related("books").get(id=1)
    book = author.books[0]
    book.author = None
    return author, book


async def parent_without_key() -> tuple:
    author = Author(books=[Book(id=1)])
    return author, author.books[0]


async def composite_parent_without_full_key() -> tuple:
    order = Order(tenant_id=1, lines=[Line(id=1)])
    return order, order.lines[0]


async def removed_through_queryset_proxy() -> tuple:
    author = await Author.objects.select_related("books").get(id=1)
    book = author.books[0]
    await author.books.remove(book)
    return author, book


async def parent_key_cleared() -> tuple:
    author = await Author.objects.select_related("books").get(id=1)
    author.update_from_dict({"id": None})
    return author, author.books[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(set_to_none, id="set-to-none"),
        pytest.param(parent_without_key, id="parent-without-key"),
        pytest.param(
            composite_parent_without_full_key, id="composite-parent-without-full-key"
        ),
        pytest.param(removed_through_queryset_proxy, id="queryset-proxy-remove"),
        pytest.param(parent_key_cleared, id="parent-key-cleared"),
    ],
)
async def test_child_without_a_parent_key_reads_none(
    build: Callable[[], Awaitable[tuple]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            child = await drop_parent(build=build)

    assert getattr(child, "order" if isinstance(child, Line) else "author") is None


@pytest.mark.asyncio
async def test_explicit_none_is_written_after_the_parent_is_dropped() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            book = await drop_parent(build=set_to_none)

            await book.update()
            row = await Book.objects.get(id=1)

    assert row.author is None


@pytest.mark.asyncio
async def test_real_parent_replaces_the_restored_one() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await drop_parent(build=fk_select_related)
            restored = weakref.ref(held.child.author)
            author = await Author.objects.get(id=1)

            held.child.author = author

    assert held.child.author is author
    assert [referent(value=book) is held.child for book in author.books] == [True]
    assert restored() is None


@pytest.mark.asyncio
async def test_reverse_one_to_one_side_reads_none_after_the_child_is_dropped() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            owner = await Owner.objects.get(id=1)
            Passport(id=2, owner=owner)
            gc.collect()

    assert owner.passport is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "copy_child",
    [
        pytest.param(shallow_copy, id="copy"),
        pytest.param(model_copy, id="model-copy"),
    ],
)
async def test_copy_made_before_a_key_change_holds_the_parent(
    copy_child: Callable[[Any], Any],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            await Author.objects.create(id=5)
            author = await Author.objects.select_related("books").get(id=1)
            copied = copy_child(author.books[0])
            author.id = 5
            del author
            gc.collect()

            await copied.update()
            row = await Book.objects.get(id=1)

    assert copied.author.id == 5
    assert key_values(model=row, field_name="author") == {"author": 5}


def test_parent_key_of_the_wrong_type_reads_none_after_the_drop() -> None:
    author = Author.model_construct(id="1", books=[Book(id=1)])
    book = author.books[0]
    del author
    gc.collect()

    assert book.author is None


def test_required_self_reference_restores_a_key_only_parent() -> None:
    root = Node.model_construct(id=1, children=[Node.model_construct(id=3)])
    child = root.children[0]
    del root
    gc.collect()

    assert child.parent.__pk_only__
    assert child.parent.id == 1


@pytest.mark.parametrize(
    "model, key, same_row",
    [
        pytest.param(Book(id=1), 9, Book(id=9), id="key-field"),
        pytest.param(
            Order(tenant_id=1, number=7),
            (1, 9),
            Order(tenant_id=1, number=9),
            id="composite-key",
        ),
    ],
)
def test_hash_follows_the_key_set_through_pk(
    model: Any, key: Any, same_row: Any
) -> None:
    hash(model)

    model.pk = key

    assert hash(model) == hash(same_row)


class SameKeySet(NamedTuple):
    """A parent holding a child, and a field of the parent set to its value."""

    parent: Any
    child: Any
    name: str
    value: Any
    field_name: str


def held_author() -> SameKeySet:
    author = Author(id=1, books=[Book(id=1)])
    return SameKeySet(
        parent=author,
        child=author.books[0],
        name="id",
        value=1,
        field_name="author",
    )


def held_author_through_pk() -> SameKeySet:
    return held_author()._replace(name="pk")


def held_country() -> SameKeySet:
    country = Country(id=1, iso="PL", cities=[City(id=1)])
    return SameKeySet(
        parent=country,
        child=country.cities[0],
        name="iso",
        value="PL",
        field_name="country",
    )


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(held_author, id="key-field"),
        pytest.param(held_author_through_pk, id="pk"),
        pytest.param(held_country, id="to-field-target"),
    ],
)
def test_setting_the_same_key_leaves_the_hash_and_the_children(
    build: Callable[[], SameKeySet], monkeypatch: pytest.MonkeyPatch
) -> None:
    parent, child, name, value, field_name = build()
    expected = key_values(model=child, field_name=field_name)
    before = hash(parent)
    pushed: list = []
    monkeypatch.setattr(
        parent._orm, "refresh_children_keys", lambda: pushed.append(name)
    )

    setattr(parent, name, value)
    after = hash(parent)
    del parent
    gc.collect()

    assert pushed == []
    assert after == before
    assert key_values(model=child, field_name=field_name) == expected


def test_setting_the_key_target_of_a_model_without_pk_updates_its_hash() -> None:
    country = Country(iso="PL", cities=[City(id=1)])
    city = country.cities[0]
    hash(country)

    country.iso = "DE"

    assert hash(country) == hash(Country(iso="DE"))
    assert city in country.cities
    assert key_values(model=city, field_name="country") == {"country": "DE"}


def test_relation_list_finds_a_child_whose_key_was_set_through_pk() -> None:
    author = Author(id=1, books=[Book(id=1)])
    book = author.books[0]

    book.pk = 9

    assert Book(id=9) in author.books


class KeyChange(NamedTuple):
    """A parent listing two children, and a change of the key they store."""

    parent: Any
    list_name: str
    field_name: str
    change: Callable[[Any], None]
    expected: dict[str, Any]


def author_pk_change() -> KeyChange:
    return KeyChange(
        parent=Author(id=1, books=[Book(id=1), Book(id=2)]),
        list_name="books",
        field_name="author",
        change=lambda author: setattr(author, "id", 5),
        expected={"author": 5},
    )


def country_iso_change() -> KeyChange:
    return KeyChange(
        parent=Country(id=1, iso="PL", cities=[City(id=1), City(id=2)]),
        list_name="cities",
        field_name="country",
        change=lambda country: setattr(country, "iso", "DE"),
        expected={"country": "DE"},
    )


def order_key_change() -> KeyChange:
    return KeyChange(
        parent=Order(tenant_id=1, number=7, lines=[Line(id=1), Line(id=2)]),
        list_name="lines",
        field_name="order",
        change=lambda order: setattr(order, "number", 8),
        expected={"ord_tenant": 1, "ord_no": 8},
    )


HAND_REMOVALS: dict[str, Callable[[Any], None]] = {
    "del": lambda children: children.__delitem__(0),
    "del-slice": lambda children: children.__delitem__(slice(0, 1)),
    "pop": lambda children: children.pop(0),
    "setitem": lambda children: children.__setitem__(0, children[1]),
}


@pytest.mark.parametrize("removal", HAND_REMOVALS)
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(author_pk_change, id="pk"),
        pytest.param(country_iso_change, id="to-field-target"),
        pytest.param(order_key_change, id="composite-key"),
    ],
)
def test_child_taken_out_by_hand_keeps_the_new_key_of_its_dropped_parent(
    build: Callable[[], KeyChange], removal: str
) -> None:
    parent, list_name, field_name, change, expected = build()
    child = getattr(parent, list_name)[0]
    HAND_REMOVALS[removal](getattr(parent, list_name))

    change(parent)
    del parent
    gc.collect()

    assert key_values(model=child, field_name=field_name) == expected


def test_child_listed_again_keeps_the_new_key_of_its_dropped_parent() -> None:
    author = Author(id=1, books=[Book(id=1), Book(id=2)])
    book = author.books.pop(0)
    author.id = 5
    author.books = [book]

    del author
    gc.collect()

    assert key_values(model=book, field_name="author") == {"author": 5}
