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
from functools import partial
from typing import Any, Awaitable, Callable, ForwardRef, NamedTuple, Optional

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


def reassign_listed_parent(children: list, field_name: str, parent: Any) -> None:
    """
    Sets ``field_name`` of every child to ``parent``, which already lists it.

    :param children: children listed by ``parent``
    :type children: list
    :param field_name: name of the foreign key on the children
    :type field_name: str
    :param parent: the parent the children already have
    :type parent: Any
    """
    for child in list(children):
        setattr(child, field_name, parent)


async def reassign_same_parent_models() -> tuple:
    author = Author(id=1, books=[Book(id=row_id) for row_id in range(ROWS)])
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    return (author,)


async def reassign_same_parent_dicts() -> tuple:
    author = Author(id=1, books=[{"id": row_id} for row_id in range(ROWS)])
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    return (author,)


async def reassign_same_parent_selected() -> tuple:
    author = await Author.objects.select_related("books").get()
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    return (author,)


async def reassign_same_parent_twice() -> tuple:
    author = Author(id=1, books=[Book(id=1)])
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    return (author,)


async def reassign_same_parent_proxy() -> tuple:
    author = Author(id=1, books=[Book(id=1)])
    book = author.books[0]
    book.author = book.author
    return (author,)


async def detach_then_reassign_same_parent() -> tuple:
    author = Author(id=1, books=[Book(id=1)])
    book = author.books[0]
    book.author = None
    book.author = author
    return (author,)


async def move_away_and_back() -> tuple:
    author = Author(id=1, books=[Book(id=1)])
    book = author.books[0]
    book.author = Author(id=2)
    book.author = author
    return (author,)


async def update_from_dict_same_parent() -> tuple:
    author = Author(id=1, books=[Book(id=1)])
    author.books[0].update_from_dict({"author": author})
    return (author,)


async def reassign_same_parent_self_reference() -> tuple:
    root = Category(id=1, children=[Category(id=row_id + 2) for row_id in range(ROWS)])
    reassign_listed_parent(children=root.children, field_name="parent", parent=root)
    return (root,)


async def reassign_same_parent_to_field() -> tuple:
    country = Country(
        id=1, iso="PL", cities=[City(id=row_id) for row_id in range(ROWS)]
    )
    reassign_listed_parent(
        children=country.cities, field_name="country", parent=country
    )
    return (country,)


async def reassign_same_parent_composite_fk() -> tuple:
    order = Order(
        tenant_id=1, number=1, lines=[Line(id=row_id) for row_id in range(ROWS)]
    )
    reassign_listed_parent(children=order.lines, field_name="order", parent=order)
    return (order,)


async def reassign_m2m_reverse_side() -> tuple:
    post = Post(id=1, tags=[Tag(id=row_id) for row_id in range(ROWS)])
    for tag in list(post.tags):
        tag.posts = [post]
    return (post,)


async def reassign_m2m_reverse_side_selected() -> tuple:
    post = await Post.objects.select_related("tags").get()
    for tag in list(post.tags):
        tag.posts = [post]
    return (post,)


async def reassign_one_to_one_reverse_first() -> tuple:
    owner = Owner(id=1, passport=Passport(id=1))
    owner.passport.owner = owner
    return (owner,)


async def reassign_one_to_one_selected() -> tuple:
    owner = await Owner.objects.select_related("passport").get()
    owner.passport.owner = owner
    return (owner,)


async def reassign_one_to_one_forward_first() -> tuple:
    owner = Owner(id=1)
    passport = Passport(id=1, owner=owner)
    owner.passport = passport
    passport.owner = owner
    return (owner,)


async def reassign_same_parent_prefetched() -> tuple:
    author = await Author.objects.prefetch_related("books").get()
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    return (author,)


async def queryset_add_from_m2m_reverse_side() -> tuple:
    tag = await Tag.objects.create(id=ROWS + 1)
    post = Post(id=2, tags=[tag])
    await post.save()
    await tag.posts.add(item=post)
    return (post,)


async def queryset_add_of_listed_m2m_item() -> tuple:
    post = await Post.objects.select_related("tags").get()
    await post.tags[0].posts.add(item=post)
    return (post,)


async def assign_new_listing_parent() -> tuple:
    book = Book(id=1)
    book.author = Author(id=9, books=[book])
    return (book,)


async def queryset_add_new_child() -> tuple:
    author = await Author.objects.get()
    await author.books.add(item=Book(id=ROWS + 1))
    return (author,)


class LinkedChild(NamedTuple):
    """
    A parent, a child linked to it from the child side, and the name of the
    parent's list.
    """

    parent: Any
    child: Any
    list_name: str


def linked_book() -> LinkedChild:
    author = Author(id=1)
    book = Book(id=1)
    book.author = author
    return LinkedChild(parent=author, child=book, list_name="books")


def linked_category() -> LinkedChild:
    root = Category(id=1)
    category = Category(id=2)
    category.parent = root
    return LinkedChild(parent=root, child=category, list_name="children")


def linked_city() -> LinkedChild:
    country = Country(id=1, iso="PL")
    city = City(id=1)
    city.country = country
    return LinkedChild(parent=country, child=city, list_name="cities")


def linked_line() -> LinkedChild:
    order = Order(tenant_id=1, number=1)
    line = Line(id=1)
    line.order = order
    return LinkedChild(parent=order, child=line, list_name="lines")


LINKED_CHILDREN: dict[str, Callable[[], LinkedChild]] = {
    "fk": linked_book,
    "self-reference": linked_category,
    "to-field": linked_city,
    "composite-fk": linked_line,
}


def set_first(items: Any, child: Any) -> None:
    items[0] = child


def set_all(items: Any, child: Any) -> None:
    items[:] = [child]


def add_in_place(items: Any, child: Any) -> None:
    items += [child]


HAND_EDITS: dict[str, Callable[[Any, Any], None]] = {
    "append": lambda items, child: items.append(child),
    "insert": lambda items, child: items.insert(0, child),
    "extend": lambda items, child: items.extend([child]),
    "iadd": add_in_place,
    "setitem": set_first,
    "setslice": set_all,
}


def hand_listed_linked_child(kind: str, edit: str) -> LinkedChild:
    """
    Links a child to its parent from the child side, then puts it into the
    parent's list by hand.

    :param kind: key of ``LINKED_CHILDREN``
    :type kind: str
    :param edit: key of ``HAND_EDITS``
    :type edit: str
    :return: the parent, the child and the name of the list
    :rtype: LinkedChild
    """
    linked = LINKED_CHILDREN[kind]()
    HAND_EDITS[edit](getattr(linked.parent, linked.list_name), linked.child)
    return linked


async def hand_listed_linked_child_graph(kind: str, edit: str) -> tuple:
    linked = hand_listed_linked_child(kind=kind, edit=edit)
    return (linked.parent, linked.child)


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
        pytest.param(reassign_same_parent_models, id="reassign-same-parent-models"),
        pytest.param(reassign_same_parent_dicts, id="reassign-same-parent-dicts"),
        pytest.param(reassign_same_parent_selected, id="reassign-same-parent-selected"),
        pytest.param(reassign_same_parent_twice, id="reassign-same-parent-twice"),
        pytest.param(reassign_same_parent_proxy, id="reassign-same-parent-proxy"),
        pytest.param(
            detach_then_reassign_same_parent, id="detach-then-reassign-same-parent"
        ),
        pytest.param(move_away_and_back, id="move-away-and-back"),
        pytest.param(update_from_dict_same_parent, id="update-from-dict-same-parent"),
        pytest.param(
            reassign_same_parent_self_reference,
            id="reassign-same-parent-self-reference",
        ),
        pytest.param(reassign_same_parent_to_field, id="reassign-same-parent-to-field"),
        pytest.param(
            reassign_same_parent_composite_fk, id="reassign-same-parent-composite-fk"
        ),
        pytest.param(
            reassign_one_to_one_reverse_first, id="reassign-one-to-one-reverse-first"
        ),
        pytest.param(reassign_one_to_one_selected, id="reassign-one-to-one-selected"),
        pytest.param(
            reassign_one_to_one_forward_first, id="reassign-one-to-one-forward-first"
        ),
        pytest.param(
            reassign_same_parent_prefetched, id="reassign-same-parent-prefetched"
        ),
        pytest.param(assign_new_listing_parent, id="assign-new-listing-parent"),
        pytest.param(queryset_add_new_child, id="queryset-add-new-child"),
        *(
            pytest.param(
                partial(hand_listed_linked_child_graph, kind=kind, edit=edit),
                id=f"hand-{edit}-of-linked-child-{kind}",
            )
            for kind in LINKED_CHILDREN
            for edit in HAND_EDITS
        ),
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


async def tag_appended_to_its_post_by_hand() -> tuple:
    tag = Tag(id=1)
    post = Post(id=1, tags=[tag])
    tag.posts.append(post)
    return (post,)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build",
    [
        pytest.param(reassign_m2m_reverse_side, id="reassign-reverse-side"),
        pytest.param(
            reassign_m2m_reverse_side_selected, id="reassign-reverse-side-selected"
        ),
        pytest.param(
            queryset_add_from_m2m_reverse_side, id="queryset-add-from-reverse-side"
        ),
        pytest.param(queryset_add_of_listed_m2m_item, id="queryset-add-of-listed"),
        pytest.param(tag_appended_to_its_post_by_hand, id="appended-by-hand"),
    ],
)
async def test_many_to_many_linked_from_both_sides_is_freed_by_the_cyclic_gc(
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
            finally:
                gc.enable()
            gc.collect()

    assert (alive_before_collect != [], alive_type_names(refs=refs)) == (True, [])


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


# the weak entry of a dropped model leaves the many-to-many list before the
# serializer used by pydantic-core and FastAPI reads it
def test_many_to_many_list_of_a_dropped_model_serializes_as_empty() -> None:
    post = Post(id=1)
    Tag(id=1, posts=[post])
    gc.collect()

    assert TypeAdapter(Post).dump_python(post, mode="json") == {"id": 1, "tags": []}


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


class RelatedPair(NamedTuple):
    """
    A parent and one of its children, with the names of the relation on each
    side.
    """

    parent: Any
    child: Any
    parent_field: str
    child_field: str


async def listed_children_reassigned() -> RelatedPair:
    author = Author(id=1, books=[Book(id=row_id) for row_id in range(ROWS)])
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    return RelatedPair(
        parent=author, child=author.books[0], parent_field="books", child_field="author"
    )


async def selected_children_reassigned() -> RelatedPair:
    author = await Author.objects.select_related("books").get()
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    return RelatedPair(
        parent=author, child=author.books[0], parent_field="books", child_field="author"
    )


async def prefetched_children_reassigned() -> RelatedPair:
    author = await Author.objects.prefetch_related("books").get()
    reassign_listed_parent(children=author.books, field_name="author", parent=author)
    return RelatedPair(
        parent=author, child=author.books[0], parent_field="books", child_field="author"
    )


async def m2m_items_reassigned_from_reverse_side() -> RelatedPair:
    post = Post(id=1, tags=[Tag(id=row_id) for row_id in range(ROWS)])
    for tag in list(post.tags):
        tag.posts = [post]
    return RelatedPair(
        parent=post, child=post.tags[0], parent_field="tags", child_field="posts"
    )


async def m2m_item_added_by_queryset_from_reverse_side() -> RelatedPair:
    tag = await Tag.objects.create(id=ROWS + 1)
    post = Post(id=2, tags=[tag])
    await post.save()
    await tag.posts.add(item=post)
    return RelatedPair(parent=post, child=tag, parent_field="tags", child_field="posts")


async def one_to_one_reassigned_from_forward_side() -> RelatedPair:
    owner = Owner(id=1, passport=Passport(id=1))
    passport = owner.passport
    passport.owner = owner
    return RelatedPair(
        parent=owner, child=passport, parent_field="passport", child_field="owner"
    )


async def child_side_then_parent_side() -> RelatedPair:
    author = Author(id=1)
    book = Book(id=1, author=author)
    author.books = [book]
    return RelatedPair(
        parent=author, child=book, parent_field="books", child_field="author"
    )


async def child_side_then_parent_side_then_child_side() -> RelatedPair:
    author = Author(id=1)
    book = Book(id=1, author=author)
    author.books = [book]
    book.author = author
    return RelatedPair(
        parent=author, child=book, parent_field="books", child_field="author"
    )


async def one_to_one_forward_then_reverse_side() -> RelatedPair:
    owner = Owner(id=1)
    passport = Passport(id=1, owner=owner)
    owner.passport = passport
    return RelatedPair(
        parent=owner, child=passport, parent_field="passport", child_field="owner"
    )


async def one_to_one_forward_then_reverse_then_forward_side() -> RelatedPair:
    owner = Owner(id=1)
    passport = Passport(id=1, owner=owner)
    owner.passport = passport
    passport.owner = owner
    return RelatedPair(
        parent=owner, child=passport, parent_field="passport", child_field="owner"
    )


async def child_side_reassigned() -> RelatedPair:
    author = Author(id=1)
    book = Book(id=1, author=author)
    book.author = author
    return RelatedPair(
        parent=author, child=book, parent_field="books", child_field="author"
    )


async def selected_back_to_children() -> RelatedPair:
    book = await Book.objects.select_related("author__books").get(id=1)
    return RelatedPair(
        parent=book.author, child=book, parent_field="books", child_field="author"
    )


def related_ids(value: Any) -> Any:
    """
    :param value: value of a relation: a model, a list of models or None
    :type value: Any
    :return: id of the model, ids of the listed models, or None
    :rtype: Any
    """
    if isinstance(value, list):
        return [model.id for model in value]
    return None if value is None else value.id


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, parent_lists",
    [
        pytest.param(listed_children_reassigned, [0, 1, 2], id="fk-reassigned"),
        pytest.param(selected_children_reassigned, [1, 2, 3], id="fk-selected"),
        pytest.param(prefetched_children_reassigned, [1, 2, 3], id="fk-prefetched"),
        pytest.param(m2m_items_reassigned_from_reverse_side, [0, 1, 2], id="m2m"),
        pytest.param(
            m2m_item_added_by_queryset_from_reverse_side,
            [ROWS + 1],
            id="m2m-queryset-add",
        ),
        pytest.param(one_to_one_reassigned_from_forward_side, None, id="one-to-one"),
        pytest.param(child_side_then_parent_side, [1], id="fk-child-then-parent"),
        pytest.param(
            child_side_then_parent_side_then_child_side,
            [1],
            id="fk-child-then-parent-then-child",
        ),
        pytest.param(
            one_to_one_forward_then_reverse_side,
            1,
            id="one-to-one-forward-then-reverse",
        ),
        pytest.param(
            one_to_one_forward_then_reverse_then_forward_side,
            None,
            id="one-to-one-forward-then-reverse-then-forward",
        ),
    ],
)
async def test_parent_alone_keeps_children_it_held(
    build: Callable[[], Awaitable[RelatedPair]], parent_lists: Any
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            parent, child, parent_field, _ = await build()
            del child
            gc.collect()

            assert related_ids(value=getattr(parent, parent_field)) == parent_lists


def read_back(model: Any, field_name: str) -> Any:
    """
    Reads a relation of ``model`` as the user sees it. A many-to-many list
    keeps no key of a dropped model, so it is read through a dump, which
    skips the dropped model.

    :param model: model to read the relation of
    :type model: Any
    :param field_name: name of the relation
    :type field_name: str
    :return: the dumped list of a many-to-many relation, else the pk of the
        related model and whether it is a key-only model
    :rtype: Any
    """
    value = getattr(model, field_name)
    if isinstance(value, list):
        return model.model_dump()[field_name]
    return value.pk, value.__pk_only__


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, child_reads, parent_kept",
    [
        pytest.param(listed_children_reassigned, (1, True), False, id="fk-reassigned"),
        pytest.param(selected_children_reassigned, (1, True), False, id="fk-selected"),
        pytest.param(
            prefetched_children_reassigned, (1, True), False, id="fk-prefetched"
        ),
        pytest.param(
            m2m_items_reassigned_from_reverse_side, [{"id": 1}], True, id="m2m"
        ),
        pytest.param(
            m2m_item_added_by_queryset_from_reverse_side,
            [{"id": 2}],
            True,
            id="m2m-queryset-add",
        ),
        pytest.param(
            one_to_one_reassigned_from_forward_side, (1, False), True, id="one-to-one"
        ),
        pytest.param(
            child_side_then_parent_side_then_child_side,
            (1, True),
            False,
            id="fk-child-then-parent-then-child",
        ),
        pytest.param(
            one_to_one_forward_then_reverse_then_forward_side,
            (1, False),
            True,
            id="one-to-one-forward-then-reverse-then-forward",
        ),
        pytest.param(
            child_side_reassigned, (1, False), True, id="fk-child-side-reassigned"
        ),
        pytest.param(
            selected_back_to_children, (1, False), True, id="fk-selected-back"
        ),
    ],
)
async def test_child_alone_reads_parent_it_held(
    build: Callable[[], Awaitable[RelatedPair]], child_reads: Any, parent_kept: bool
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            parent, child, _, child_field = await build()
            parent_ref = weakref.ref(parent)
            del parent
            gc.collect()

            assert (
                read_back(model=child, field_name=child_field),
                parent_ref() is not None,
            ) == (child_reads, parent_kept)


async def saved_book_reassigned_to_listing_author() -> Any:
    author = await Author.objects.get()
    book = await Book.objects.create(id=ROWS + 1)
    author.books = [book]
    book.author = author
    return book


async def saved_passport_reassigned_to_holding_owner() -> Any:
    owner = await Owner.objects.create(id=2)
    passport = await Passport.objects.create(id=2)
    owner.passport = passport
    passport.owner = owner
    return passport


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, model, fk_name, fk_value",
    [
        pytest.param(
            saved_book_reassigned_to_listing_author, Book, "author", 1, id="fk"
        ),
        pytest.param(
            saved_passport_reassigned_to_holding_owner,
            Passport,
            "owner",
            2,
            id="one-to-one",
        ),
    ],
)
async def test_child_alone_saves_key_of_parent_it_held(
    build: Callable[[], Awaitable[Any]], model: Any, fk_name: str, fk_value: int
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            child = await build()
            gc.collect()
            await child.update()

            saved = await model.objects.get(id=child.id)
            assert getattr(saved, fk_name).id == fk_value


def key_changed_then_reassigned(author: Author, book: Book) -> None:
    author.id = 5
    book.author = author


def reassigned_then_key_changed(author: Author, book: Book) -> None:
    book.author = author
    author.id = 5


@pytest.mark.parametrize(
    "change",
    [
        pytest.param(key_changed_then_reassigned, id="key-changed-then-reassigned"),
        pytest.param(reassigned_then_key_changed, id="reassigned-then-key-changed"),
    ],
)
def test_reassigned_child_keeps_current_key_of_dropped_parent(
    change: Callable[[Author, Book], None],
) -> None:
    author = Author(id=1, books=[Book(id=1)])
    book = author.books[0]
    book.author = author
    change(author, book)
    del author
    gc.collect()

    assert read_back(model=book, field_name="author") == (5, True)


@pytest.mark.parametrize("edit", HAND_EDITS)
@pytest.mark.parametrize("kind", LINKED_CHILDREN)
def test_parent_alone_keeps_linked_child_put_in_by_hand_once(
    kind: str, edit: str
) -> None:
    parent, child, list_name = hand_listed_linked_child(kind=kind, edit=edit)
    del child
    gc.collect()

    assert len(getattr(parent, list_name)) == 1


@pytest.mark.parametrize("edit", HAND_EDITS)
@pytest.mark.parametrize("kind", LINKED_CHILDREN)
def test_child_put_in_by_hand_reads_key_only_parent_once_parent_dropped(
    kind: str, edit: str
) -> None:
    parent, child, list_name = hand_listed_linked_child(kind=kind, edit=edit)
    back_name = parent.ormar_config.model_fields[list_name].get_related_name()
    del parent
    gc.collect()

    assert getattr(child, back_name).__pk_only__ is True


@pytest.mark.parametrize(
    "edit", [edit for edit in HAND_EDITS if edit not in ("setitem", "setslice")]
)
def test_listed_child_put_in_by_hand_again_is_listed_once(edit: str) -> None:
    book = Book(id=1)
    author = Author(id=1, books=[book])
    HAND_EDITS[edit](author.books, book)

    assert len(author.books) == 1


@pytest.mark.parametrize("named", [True, False], ids=["name-read", "name-unread"])
@pytest.mark.parametrize(
    "edit, listed",
    [
        pytest.param("append", 2, id="append"),
        pytest.param("insert", 2, id="insert"),
        pytest.param("extend", 2, id="extend"),
        pytest.param("iadd", 2, id="iadd"),
        pytest.param("setitem", 1, id="setitem"),
        pytest.param("setslice", 1, id="setslice"),
    ],
)
def test_list_taken_before_its_owner_was_dropped_takes_hand_edits(
    edit: str, listed: int, named: bool
) -> None:
    author = Author(id=1)
    book = Book(id=1)
    books = author.books
    books.append(book)
    if named:
        books.related_field_name
    del author
    gc.collect()
    HAND_EDITS[edit](books, book)

    assert list.__len__(books) == listed


def test_child_set_to_new_parent_listing_it_reads_key_only_parent() -> None:
    book = Book(id=1)
    book.author = Author(id=9, name="new", books=[book])
    gc.collect()

    assert read_back(model=book, field_name="author") == (9, True)


@pytest.mark.asyncio
async def test_queryset_add_keeps_new_child_listed() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed_rows()
            author = await Author.objects.get(id=1)
            await author.books.add(item=Book(id=ROWS + 1))
            gc.collect()

            assert [book.id for book in author.books] == [ROWS + 1]


@pytest.mark.parametrize(
    "edit",
    [
        pytest.param(lambda items, entry: items.extend([entry]), id="extend"),
        pytest.param(add_in_place, id="iadd"),
    ],
)
def test_weak_entry_of_listed_child_put_in_by_hand_is_listed_too(
    edit: Callable[[Any, Any], None],
) -> None:
    book = Book(id=1)
    author = Author(id=1, books=[book])
    edit(author.books, weakref.proxy(book))

    assert len(author.books) == 2
