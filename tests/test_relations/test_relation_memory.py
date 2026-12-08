"""
Memory gate for relations: a dropped graph of models is freed by reference
counting alone, without waiting for the cyclic garbage collector.

Each case builds a graph with ``gc`` disabled, keeps weak references to every
model in it and to the relation bookkeeping of each one (relations manager,
relations, relation proxies and queryset proxies), drops the graph and checks
that all of them are gone. A forced collection afterwards must not find any
ormar object in cyclic garbage either.
"""

import copy
import gc
import pickle
import weakref
from typing import Any, Awaitable, Callable, ForwardRef, Optional

import pytest
from pydantic import TypeAdapter

import ormar
from ormar.queryset.queries.prefetch_query import Node
from ormar.relations.querysetproxy import QuerysetProxy
from ormar.relations.relation_proxy import RelationProxy
from ormar.relations.utils import referent
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()

ROWS = 3


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, default="author")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50, default="book")
    author: Optional[Author] = ormar.ForeignKey(
        Author, related_name="books", nullable=True
    )


class Publisher(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_publishers")

    id: int = ormar.Integer(primary_key=True)


class Edition(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_editions")

    id: int = ormar.Integer(primary_key=True)
    publisher: Publisher = ormar.ForeignKey(
        Publisher, related_name="editions", nullable=False
    )


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_tags")

    id: int = ormar.Integer(primary_key=True)


class PostTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_post_tags")

    id: int = ormar.Integer(primary_key=True)
    weight: int = ormar.Integer(default=0)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_posts")

    id: int = ormar.Integer(primary_key=True)
    tags = ormar.ManyToMany(Tag, through=PostTag, related_name="posts")


class Owner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_owners")

    id: int = ormar.Integer(primary_key=True)


class Passport(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_passports")

    id: int = ormar.Integer(primary_key=True)
    owner: Optional[Owner] = ormar.OneToOne(Owner, related_name="passport")


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_categories")

    id: int = ormar.Integer(primary_key=True)
    parent = ormar.ForeignKey(ForwardRef("Category"), related_name="children")


Category.update_forward_refs()


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_countries")

    id: int = ormar.Integer(primary_key=True)
    iso: str = ormar.String(max_length=2, unique=True)


class City(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_cities")

    id: int = ormar.Integer(primary_key=True)
    country: Optional[Country] = ormar.ForeignKey(
        Country, to_field="iso", name="country_iso", related_name="cities"
    )


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_notes")

    id: int = ormar.Integer(primary_key=True)


class Order(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_orders")

    tenant_id: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True, name="order_no")


class Line(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_lines")

    id: int = ormar.Integer(primary_key=True)
    order: Optional[Order] = ormar.ForeignKey(
        Order,
        columns={"tenant_id": "ord_tenant", "order_no": "ord_no"},
        related_name="lines",
    )


create_test_database = init_tests(base_ormar_config)


async def seed_rows() -> None:
    """
    Saves ``ROWS`` related rows for every relation kind of the module.
    """
    row_ids = range(1, ROWS + 1)
    await Author.objects.create(id=1)
    await Book.objects.bulk_create(
        objects=[Book(id=row_id, author=1) for row_id in row_ids]
    )
    await Publisher.objects.create(id=1)
    await Edition.objects.bulk_create(
        objects=[Edition(id=row_id, publisher=1) for row_id in row_ids]
    )
    post = await Post.objects.create(id=1)
    for row_id in row_ids:
        await post.tags.add(item=await Tag.objects.create(id=row_id))
    await Owner.objects.create(id=1)
    await Passport.objects.create(id=1, owner=1)
    await Category.objects.create(id=1)
    await Category.objects.bulk_create(
        objects=[Category(id=row_id + 1, parent=1) for row_id in row_ids]
    )
    await Country.objects.create(id=1, iso="PL")
    await City.objects.bulk_create(
        objects=[City(id=row_id, country="PL") for row_id in row_ids]
    )
    await Order.objects.create(tenant_id=1, number=1)
    await Line.objects.bulk_create(
        objects=[
            Line(id=row_id, order={"tenant_id": 1, "number": 1}) for row_id in row_ids
        ]
    )


def tracked_refs(roots: tuple) -> list[weakref.ref]:
    """
    Collects weak references to every model reachable from ``roots`` through
    relations, to the relations manager and the relations of each one, and to
    their relation proxies and queryset proxies.

    :param roots: objects the user holds: models, lists of models, queryset
        proxies and plain values
    :type roots: tuple
    :return: weak references to every tracked object
    :rtype: list[weakref.ref]
    """
    refs: dict[int, weakref.ref] = {}
    pending: list[Any] = list(roots)
    while pending:
        item = referent(pending.pop())
        if item is None or id(item) in refs:
            continue
        if isinstance(item, (list, tuple)) and not isinstance(item, RelationProxy):
            pending.extend(item)
        elif isinstance(item, QuerysetProxy):
            refs[id(item)] = weakref.ref(item)
            pending.append(item._owner)
        elif isinstance(item, ormar.Model):
            refs[id(item)] = weakref.ref(item)
            refs[id(item._orm)] = weakref.ref(item._orm)
            for relation in item._orm._relations.values():
                refs[id(relation)] = weakref.ref(relation)
                pending.append(relation.related_models)
        elif isinstance(item, RelationProxy):
            refs[id(item)] = weakref.ref(item)
            pending.append(item._queryset_proxy)
            pending.extend(list.__iter__(item))
    return list(refs.values())


def alive_type_names(refs: list[weakref.ref]) -> list[str]:
    """
    :param refs: weak references to check
    :type refs: list[weakref.ref]
    :return: sorted type names of the objects that are still alive
    :rtype: list[str]
    """
    return sorted(type(ref()).__name__ for ref in refs if ref() is not None)


def ormar_garbage_type_names() -> list[str]:
    """
    Runs a full collection that keeps the collected objects in ``gc.garbage``
    and returns the ormar objects among them.

    :return: sorted type names of the ormar objects found in cyclic garbage
    :rtype: list[str]
    """
    gc.set_debug(gc.DEBUG_SAVEALL)
    try:
        gc.collect()
        return sorted(
            type(item).__name__
            for item in gc.garbage
            if issubclass(type(item), ormar.Model)
            or type(item).__module__.startswith("ormar.")
        )
    finally:
        gc.set_debug(0)
        gc.garbage.clear()


async def init_reverse_fk_dicts() -> tuple:
    return (Author(id=1, books=[{"id": row_id} for row_id in range(ROWS)]),)


async def init_reverse_fk_models() -> tuple:
    return (Author(id=1, books=[Book(id=row_id) for row_id in range(ROWS)]),)


async def init_reverse_non_null_fk() -> tuple:
    return (Publisher(id=1, editions=[{"id": row_id} for row_id in range(ROWS)]),)


async def init_child_side() -> tuple:
    author = Author(id=1)
    return (author, [Book(id=row_id, author=author) for row_id in range(ROWS)])


async def init_m2m_dicts() -> tuple:
    return (Post(id=1, tags=[{"id": row_id} for row_id in range(ROWS)]),)


async def init_m2m_models() -> tuple:
    return (Post(id=1, tags=[Tag(id=row_id) for row_id in range(ROWS)]),)


async def init_one_to_one() -> tuple:
    return (Passport(id=1, owner=Owner(id=1)),)


async def init_self_reference() -> tuple:
    root = Category(id=1)
    return (root, [Category(id=row_id + 2, parent=root) for row_id in range(ROWS)])


async def init_to_field() -> tuple:
    country = Country(id=1, iso="PL")
    return (country, [City(id=row_id, country=country) for row_id in range(ROWS)])


async def init_composite_fk() -> tuple:
    order = Order(tenant_id=1, number=1)
    return (order, [Line(id=row_id, order=order) for row_id in range(ROWS)])


async def model_construct_reverse_fk() -> tuple:
    return (
        Author.model_construct(id=1, books=[Book(id=row_id) for row_id in range(ROWS)]),
    )


async def select_related_reverse_fk() -> tuple:
    return (await Author.objects.select_related("books").get(),)


async def select_related_forward_fk() -> tuple:
    return (await Book.objects.select_related("author").all(),)


async def select_related_reverse_non_null_fk() -> tuple:
    return (await Publisher.objects.select_related("editions").get(),)


async def select_related_m2m() -> tuple:
    return (await Post.objects.select_related("tags").get(),)


async def select_related_m2m_reverse_side() -> tuple:
    return (await Tag.objects.select_related("posts").all(),)


async def select_related_one_to_one_reverse() -> tuple:
    return (await Owner.objects.select_related("passport").all(),)


async def select_related_one_to_one_forward() -> tuple:
    return (await Passport.objects.select_related("owner").all(),)


async def select_related_self_reference() -> tuple:
    return (await Category.objects.select_related("children").get(id=1),)


async def select_related_to_field() -> tuple:
    return (await Country.objects.select_related("cities").get(),)


async def select_related_composite_fk() -> tuple:
    return (await Order.objects.select_related("lines").get(),)


async def prefetch_related_reverse_fk() -> tuple:
    return (await Author.objects.prefetch_related("books").get(),)


async def prefetch_related_forward_fk() -> tuple:
    return (await Book.objects.prefetch_related("author").all(),)


async def prefetch_related_m2m() -> tuple:
    return (await Post.objects.prefetch_related("tags").get(),)


async def proxy_all_reverse_fk() -> tuple:
    author = await Author.objects.get()
    await author.books.all()
    return (author,)


async def proxy_all_m2m() -> tuple:
    post = await Post.objects.get()
    await post.tags.all()
    return (post,)


async def proxy_filter_all_reverse_fk() -> tuple:
    author = await Author.objects.get()
    queryset_proxy = author.books.filter(id__lt=3)
    return (author, queryset_proxy, await queryset_proxy.all())


async def iterate_forward_fk() -> tuple:
    return ([book async for book in Book.objects.select_related("author").iterate()],)


async def proxy_iterate_reverse_fk() -> tuple:
    author = await Author.objects.get()
    return (author, [book async for book in author.books.iterate()])


async def proxy_add_m2m() -> tuple:
    post = await Post.objects.create(id=2)
    tag = await Tag.objects.get(id=1)
    await post.tags.add(item=tag)
    return (post, tag)


async def proxy_add_reverse_fk() -> tuple:
    author = await Author.objects.create(id=2)
    book = await Book.objects.get(id=1)
    await author.books.add(item=book)
    return (author, book)


async def proxy_get_or_create() -> tuple:
    author = await Author.objects.get()
    return (author, await author.books.get_or_create(id=1))


async def queryset_get_or_create_with_parent() -> tuple:
    author = await Author.objects.get()
    return (author, await Book.objects.get_or_create(id=10, author=author))


async def save_new_model() -> tuple:
    # no rows are seeded with explicit ids in this table, so the database
    # sequence gives a free key that is set on the model after the insert
    note = Note()
    await note.save()
    return (note,)


async def create_with_parent() -> tuple:
    author = await Author.objects.get()
    return (author, await Book.objects.create(id=10, author=author))


async def bulk_create_with_parent() -> tuple:
    author = await Author.objects.get()
    books = [Book(id=10 + row_id, author=author) for row_id in range(ROWS)]
    await Book.objects.bulk_create(objects=books)
    return (author, books)


async def pickle_round_trip() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, pickle.loads(pickle.dumps(author)))


async def pickle_relation_list() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, pickle.loads(pickle.dumps(author.books)))


async def model_dump_json() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, author.model_dump_json())


async def copy_copy() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, copy.copy(author))


async def model_copy() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, author.model_copy())


async def copy_copy_of_child() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, copy.copy(author.books[0]))


async def model_copy_of_child() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, author.books[0].model_copy())


async def copy_deepcopy() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, copy.deepcopy(author))


async def model_copy_deep() -> tuple:
    author = await Author.objects.select_related("books").get()
    return (author, author.model_copy(deep=True))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(init_reverse_fk_dicts, id="init-reverse-fk-dicts"),
        pytest.param(init_reverse_fk_models, id="init-reverse-fk-models"),
        pytest.param(init_reverse_non_null_fk, id="init-reverse-non-null-fk"),
        pytest.param(init_child_side, id="init-child-side"),
        pytest.param(init_m2m_dicts, id="init-m2m-dicts"),
        pytest.param(init_m2m_models, id="init-m2m-models"),
        pytest.param(init_one_to_one, id="init-one-to-one"),
        pytest.param(init_self_reference, id="init-self-reference"),
        pytest.param(init_to_field, id="init-to-field"),
        pytest.param(init_composite_fk, id="init-composite-fk"),
        pytest.param(model_construct_reverse_fk, id="model-construct-reverse-fk"),
        pytest.param(select_related_reverse_fk, id="select-related-reverse-fk"),
        pytest.param(select_related_forward_fk, id="select-related-forward-fk"),
        pytest.param(
            select_related_reverse_non_null_fk,
            id="select-related-reverse-non-null-fk",
        ),
        pytest.param(select_related_m2m, id="select-related-m2m"),
        pytest.param(
            select_related_m2m_reverse_side, id="select-related-m2m-reverse-side"
        ),
        pytest.param(
            select_related_one_to_one_reverse, id="select-related-one-to-one-reverse"
        ),
        pytest.param(
            select_related_one_to_one_forward, id="select-related-one-to-one-forward"
        ),
        pytest.param(select_related_self_reference, id="select-related-self-reference"),
        pytest.param(select_related_to_field, id="select-related-to-field"),
        pytest.param(select_related_composite_fk, id="select-related-composite-fk"),
        pytest.param(prefetch_related_reverse_fk, id="prefetch-related-reverse-fk"),
        pytest.param(prefetch_related_forward_fk, id="prefetch-related-forward-fk"),
        pytest.param(prefetch_related_m2m, id="prefetch-related-m2m"),
        pytest.param(proxy_all_reverse_fk, id="proxy-all-reverse-fk"),
        pytest.param(proxy_all_m2m, id="proxy-all-m2m"),
        pytest.param(proxy_filter_all_reverse_fk, id="proxy-filter-all-reverse-fk"),
        pytest.param(iterate_forward_fk, id="iterate-forward-fk"),
        pytest.param(proxy_iterate_reverse_fk, id="proxy-iterate-reverse-fk"),
        pytest.param(proxy_add_m2m, id="proxy-add-m2m"),
        pytest.param(proxy_add_reverse_fk, id="proxy-add-reverse-fk"),
        pytest.param(proxy_get_or_create, id="proxy-get-or-create"),
        pytest.param(
            queryset_get_or_create_with_parent,
            id="queryset-get-or-create-with-parent",
        ),
        pytest.param(save_new_model, id="save-new-model"),
        pytest.param(create_with_parent, id="create-with-parent"),
        pytest.param(bulk_create_with_parent, id="bulk-create-with-parent"),
        pytest.param(pickle_round_trip, id="pickle-round-trip"),
        pytest.param(pickle_relation_list, id="pickle-relation-list"),
        pytest.param(model_dump_json, id="model-dump-json"),
        pytest.param(copy_copy, id="copy-copy"),
        pytest.param(model_copy, id="model-copy"),
        pytest.param(copy_copy_of_child, id="copy-copy-of-child"),
        pytest.param(model_copy_of_child, id="model-copy-of-child"),
    ],
)
async def test_dropped_graph_is_freed_without_the_cyclic_gc(
    build: Callable[[], Awaitable[tuple]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            gc.collect()
            gc.disable()
            try:
                graph = await build()
                refs = tracked_refs(roots=graph)
                del graph
                alive = alive_type_names(refs=refs)
                garbage = ormar_garbage_type_names()
            finally:
                gc.enable()

    assert refs
    assert alive == []
    assert garbage == []


async def restored_reverse_fk() -> Any:
    author = await Author.objects.select_related("books").get()
    return author.books[0]


async def restored_reverse_non_null_fk() -> Any:
    publisher = await Publisher.objects.select_related("editions").get()
    return publisher.editions[0]


async def restored_one_to_one() -> Any:
    owner = await Owner.objects.select_related("passport").get()
    return owner.passport


async def restored_self_reference() -> Any:
    category = await Category.objects.select_related("children").get(id=1)
    return category.children[0]


async def restored_to_field() -> Any:
    country = await Country.objects.select_related("cities").get()
    return country.cities[0]


async def restored_composite_fk() -> Any:
    order = await Order.objects.select_related("lines").get()
    return order.lines[0]


async def restored_after_key_change() -> Any:
    author = await Author.objects.select_related("books").get()
    author.id = 5
    return author.books[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(restored_reverse_fk, id="reverse-fk"),
        pytest.param(restored_reverse_non_null_fk, id="reverse-non-null-fk"),
        pytest.param(restored_one_to_one, id="one-to-one"),
        pytest.param(restored_self_reference, id="self-reference"),
        pytest.param(restored_to_field, id="to-field"),
        pytest.param(restored_composite_fk, id="composite-fk"),
        pytest.param(restored_after_key_change, id="key-changed"),
    ],
)
async def test_restored_parent_is_freed_without_the_cyclic_gc(
    build: Callable[[], Awaitable[Any]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            gc.collect()
            gc.disable()
            try:
                child = await build()
                parent_field = next(
                    name
                    for name, field in child.ormar_config.model_fields.items()
                    if field.is_relation and not field.virtual
                )
                restored = getattr(child, parent_field)
                is_key_only = restored.__pk_only__
                refs = tracked_refs(roots=(child,))
                del child, restored
                alive = alive_type_names(refs=refs)
                garbage = ormar_garbage_type_names()
            finally:
                gc.enable()

    assert is_key_only
    assert alive == []
    assert garbage == []


# a many-to-many list keeps the weak entry of a dropped model, which the
# serializer used by pydantic-core and FastAPI cannot read, so it gives None;
# this changes with the fix that drops dead entries when the list is read
def test_many_to_many_list_of_a_dropped_model_serializes_as_none() -> None:
    post = Post(id=1)
    Tag(id=1, posts=[post])
    gc.collect()

    assert TypeAdapter(Post).dump_python(post, mode="json") == {"id": 1, "tags": None}


# deep copies hold each other strongly on purpose (#2065), so a copied graph
# is one cycle; the #2068 follow-up (deep copy as a spanning tree) frees it by
# reference counting and flips this test
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(copy_deepcopy, id="copy-deepcopy"),
        pytest.param(model_copy_deep, id="model-copy-deep"),
    ],
)
async def test_deep_copies_are_freed_only_by_the_cyclic_gc(
    build: Callable[[], Awaitable[tuple]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            gc.collect()
            gc.disable()
            try:
                graph = await build()
                refs = tracked_refs(roots=graph)
                del graph
                alive_before_collect = alive_type_names(refs=refs)
                gc.collect()
                alive_after_collect = alive_type_names(refs=refs)
            finally:
                gc.enable()

    assert alive_before_collect != []
    assert alive_after_collect == []


@pytest.mark.asyncio
async def test_prefetch_tree_is_freed_without_the_cyclic_gc() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            gc.collect()
            gc.disable()
            try:
                await Author.objects.prefetch_related("books").get()
                nodes = [
                    item for item in gc.get_objects() if issubclass(type(item), Node)
                ]
            finally:
                gc.enable()

    assert nodes == []


async def held_relation_proxy() -> Any:
    author = await Author.objects.select_related("books").get()
    return author.books


async def held_queryset_proxy() -> Any:
    author = await Author.objects.get()
    return author.books.filter(id__lt=3)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "hold",
    [
        pytest.param(held_relation_proxy, id="relation-proxy"),
        pytest.param(held_queryset_proxy, id="queryset-proxy"),
    ],
)
async def test_proxy_of_dropped_owner_has_no_relation(
    hold: Callable[[], Awaitable[Any]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            held = await hold()

            with pytest.raises(ReferenceError):
                held.relation.field_name


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation",
    [
        pytest.param(lambda books: books.all(), id="all"),
        pytest.param(lambda books: books.count(), id="count"),
        pytest.param(lambda books: books.add(item=Book(id=20)), id="add"),
    ],
)
async def test_relation_proxy_of_dropped_owner_cannot_query(
    operation: Callable[[Any], Awaitable[Any]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            books = await held_relation_proxy()

            with pytest.raises(ReferenceError):
                await operation(books)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "read, expected",
    [
        pytest.param(len, ROWS, id="len"),
        pytest.param(lambda books: books[0].id, 1, id="item-field"),
        pytest.param(
            lambda books: (books[0].author.id, books[0].author.__pk_only__),
            (1, True),
            id="item-dropped-owner",
        ),
        pytest.param(
            lambda books: books[0].model_dump(),
            {"id": 1, "title": "book", "author": {"id": 1}},
            id="item-dump",
        ),
    ],
)
async def test_relation_proxy_of_dropped_owner_keeps_its_models(
    read: Callable[[Any], Any], expected: Any
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            books = await held_relation_proxy()

            assert read(books) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation, expected",
    [
        pytest.param(lambda books: books.count(), 2, id="count"),
        pytest.param(lambda books: books.exists(), True, id="exists"),
        pytest.param(lambda books: books.max(columns="id"), 2, id="max"),
    ],
)
async def test_queryset_proxy_of_dropped_owner_keeps_its_query(
    operation: Callable[[Any], Awaitable[Any]], expected: Any
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            books = await held_queryset_proxy()

            assert await operation(books) == expected


@pytest.mark.asyncio
async def test_queryset_proxy_of_dropped_owner_cannot_load_models() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            books = await held_queryset_proxy()

            with pytest.raises(ReferenceError):
                await books.all()


@pytest.mark.asyncio
async def test_iteration_continues_after_the_owner_is_dropped() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            author = await Author.objects.get()
            iterator = author.books.iterate()
            first = await iterator.__anext__()
            del author

            rest = [book.id async for book in iterator]

    assert [first.id, *rest] == [1, 2, 3]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation, expected",
    [
        pytest.param(
            lambda author: author.books.all(), [1, 2, 3], id="relation-proxy-all"
        ),
        pytest.param(
            lambda author: author.books.filter(id__lt=3).all(),
            [1, 2],
            id="queryset-proxy-all",
        ),
        pytest.param(
            lambda author: author.books.get_or_create(id=4),
            [4],
            id="relation-proxy-get-or-create",
        ),
    ],
)
async def test_proxy_of_held_owner_loads_related_models(
    operation: Callable[[Any], Awaitable[Any]], expected: list[int]
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            author = await Author.objects.get()
            gc.collect()

            result = await operation(author)
            loaded = result if isinstance(result, list) else [result[0]]

            assert [book.id for book in loaded] == expected
            assert [book.author.id for book in loaded] == [1] * len(expected)


@pytest.mark.asyncio
async def test_pickled_relation_proxy_unpickles_as_a_plain_list() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            author = await Author.objects.select_related("books").get()

            restored = pickle.loads(pickle.dumps(author.books))

            assert type(restored) is list
            assert [book.id for book in restored] == [1, 2, 3]
            assert [book.author.id for book in restored] == [1, 1, 1]
            assert all(
                restored_book is not book and restored_book.author is not author
                for restored_book, book in zip(restored, author.books)
            )
            assert [book.id for book in author.books] == [1, 2, 3]
