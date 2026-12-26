"""
``model_dump()`` leaves out related models of a class already nested above, to
break cycles. A pickled model keeps the keys of the foreign keys left out: they
load back as key-only models, built on the first read, and ``update()`` keeps
their columns.
"""

import copy
import pickle
from typing import Any, Callable, ForwardRef, NamedTuple, Optional

import pytest

import ormar
from ormar.fields import ForeignKeyField
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_tags")

    id: int = ormar.Integer(primary_key=True)
    creator: Optional[Author] = ormar.ForeignKey(Author, related_name="tags")


class BookTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_book_tags")

    id: int = ormar.Integer(primary_key=True)
    position: Optional[int] = ormar.Integer(nullable=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")
    editor: Optional[Author] = ormar.ForeignKey(Author, related_name="edited")
    tags = ormar.ManyToMany(Tag, through=BookTag, related_name="books")


class Review(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_reviews")

    id: int = ormar.Integer(primary_key=True)
    text: Optional[str] = ormar.String(max_length=50, nullable=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="reviews")
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="reviews")


class Cover(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_covers")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.OneToOne(Book, related_name="cover")
    painter: Optional[Author] = ormar.OneToOne(Author, related_name="cover")


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    parent = ormar.ForeignKey(ForwardRef("Category"), related_name="children")


Category.update_forward_refs()


class Person(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_people")

    id: int = ormar.Integer(primary_key=True)
    friends = ormar.ManyToMany(ForwardRef("Person"), related_name="friend_of")


Person.update_forward_refs()


class Order(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_orders")

    tenant: int = ormar.Integer(primary_key=True, autoincrement=False)
    number: int = ormar.Integer(primary_key=True, autoincrement=False)


class Line(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_lines")

    id: int = ormar.Integer(primary_key=True)
    order: Optional[Order] = ormar.ForeignKey(Order, related_name="lines")


class Payment(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_payments")

    id: int = ormar.Integer(primary_key=True)
    line: Optional[Line] = ormar.ForeignKey(Line, related_name="payments")
    order: Optional[Order] = ormar.ForeignKey(Order, related_name="payments")


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_countries")

    id: int = ormar.Integer(primary_key=True)
    iso: Optional[str] = ormar.String(max_length=5, unique=True, nullable=True)


class City(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_cities")

    id: int = ormar.Integer(primary_key=True)
    country: Optional[Country] = ormar.ForeignKey(Country, related_name="cities")


class Address(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_addresses")

    id: int = ormar.Integer(primary_key=True)
    city: Optional[City] = ormar.ForeignKey(City, related_name="addresses")
    country: Optional[Country] = ormar.ForeignKey(
        Country, to_field="iso", related_name="addresses"
    )


create_test_database = init_tests(base_ormar_config)

CHILDREN_FIRST = (
    Payment,
    Line,
    Order,
    Address,
    City,
    Country,
    Cover,
    Review,
    BookTag,
    Book,
    Tag,
    Author,
)


def pickled(model: Any) -> Any:
    return pickle.loads(pickle.dumps(model))


COPY_WAYS: dict[str, Callable[[Any], Any]] = {
    "copy": copy.copy,
    "deepcopy": copy.deepcopy,
    "model_copy": lambda model: model.model_copy(),
    "pickle": pickled,
}


async def seed() -> None:
    for model in CHILDREN_FIRST:
        await model.objects.delete(each=True)
    # children first, a self foreign key is checked per row on mysql
    for category in await Category.objects.order_by("-id").all():
        await category.delete()
    ann = await Author(id=1, name="Ann").save()
    bob = await Author(id=2, name="Bob").save()
    tag = await Tag(id=1, creator=bob).save()
    for book_id in (1, 2):
        book = await Book(id=book_id, title="B", author=ann, editor=bob).save()
        await book.tags.add(tag, position=book_id)
        await Review(id=book_id, text="r", book=book, author=book_id).save()
    await Review(id=3, text="r", book=1, author=2).save()
    await Cover(id=1, book=1, painter=bob).save()
    top = await Category(id=1, name="top").save()
    mid = await Category(id=2, name="mid", parent=top).save()
    await Category(id=3, name="leaf", parent=mid).save()
    order = await Order(tenant=1, number=7).save()
    line = await Line(id=1, order=order).save()
    await Payment(id=1, line=line, order=order).save()
    country = await Country(id=5, iso="PL").save()
    city = await City(id=1, country=country).save()
    await Address(id=1, city=city, country=country).save()


async def author_with_reviews() -> Any:
    return await Author.objects.select_related("books__reviews").get(id=1)


class LeftOut(NamedTuple):
    """A foreign key that ``model_dump()`` leaves out of a loaded model."""

    root: Any
    relations: str
    root_key: Any
    nested: Callable[[Any], Any]
    foreign_key: str
    key: Any
    key_field: str = "pk"


LEFT_OUT = {
    "foreign_key": LeftOut(
        root=Author,
        relations="books__reviews",
        root_key={"id": 1},
        nested=lambda author: author.books[1].reviews[0],
        foreign_key="author",
        key=2,
    ),
    "second_foreign_key_to_the_class_above": LeftOut(
        root=Author,
        relations="books",
        root_key={"id": 1},
        nested=lambda author: author.books[0],
        foreign_key="editor",
        key=2,
    ),
    "one_to_one": LeftOut(
        root=Author,
        relations="books__cover",
        root_key={"id": 1},
        nested=lambda author: author.books[0].cover,
        foreign_key="painter",
        key=2,
    ),
    "many_to_many": LeftOut(
        root=Author,
        relations="books__tags",
        root_key={"id": 1},
        nested=lambda author: author.books[0].tags[0],
        foreign_key="creator",
        key=2,
    ),
    "self_relation": LeftOut(
        root=Category,
        relations="parent__parent",
        root_key={"id": 3},
        nested=lambda leaf: leaf.parent,
        foreign_key="parent",
        key=1,
    ),
    "composite_key": LeftOut(
        root=Order,
        relations="lines__payments",
        root_key={"tenant": 1, "number": 7},
        nested=lambda order: order.lines[0].payments[0],
        foreign_key="order",
        key=(1, 7),
    ),
    "to_field": LeftOut(
        root=Country,
        relations="cities__addresses",
        root_key={"id": 5},
        nested=lambda country: country.cities[0].addresses[0],
        foreign_key="country",
        key="PL",
        key_field="iso",
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", LEFT_OUT.values(), ids=LEFT_OUT.keys())
async def test_foreign_key_left_out_of_the_dump_is_kept_by_update(
    case: LeftOut,
) -> None:
    async with base_ormar_config.database:
        await seed()
        query = case.root.objects.select_related(case.relations)
        # the unpickled model stays referenced, as it holds the nested one
        root = pickled(await query.get(**case.root_key))
        nested = case.nested(root)
        related = getattr(nested, case.foreign_key)
        assert getattr(related, case.key_field) == case.key
        assert related.__pk_only__
        await nested.update()
        stored = await type(nested).objects.get(pk=nested.pk)
        assert getattr(getattr(stored, case.foreign_key), case.key_field) == case.key


@pytest.mark.asyncio
async def test_through_model_is_kept_next_to_a_left_out_key() -> None:
    async with base_ormar_config.database:
        await seed()
        author = pickled(await Author.objects.select_related("books__tags").get(id=1))
        assert [book.tags[0].booktag.position for book in author.books] == [1, 2]


@pytest.mark.asyncio
async def test_related_model_of_class_above_is_key_only_until_loaded() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Author.objects.select_related("books__reviews__author")
        author = pickled(await query.get(id=1))
        review = author.books[1].reviews[0]
        assert (review.author.pk, review.author.name) == (2, None)
        await review.author.load()
        assert review.author.name == "Bob"


@pytest.mark.asyncio
async def test_deeper_lists_of_a_self_relation_are_not_pickled() -> None:
    async with base_ormar_config.database:
        await seed()
        top = await Category.objects.select_related("children__children").get(id=1)
        assert len(top.children[0].children) == 1
        restored = pickled(top)
        assert [child.name for child in restored.children] == ["mid"]
        assert restored.children[0].children == []


@pytest.mark.asyncio
async def test_key_not_loaded_is_not_written() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Country.objects.select_related("cities__addresses__country")
        country = await query.exclude_fields(
            ["iso", "cities__addresses__country__iso"]
        ).get(id=5)
        restored = pickled(pickled(country))
        address = restored.cities[0].addresses[0]
        assert address._unloaded_fields() == {"country"}
        await address.update()
        stored = Address.objects.filter(id=1)
        assert await stored.values_list("country", flatten=True) == ["PL"]


@pytest.mark.asyncio
async def test_loaded_empty_key_is_not_marked_as_unloaded() -> None:
    async with base_ormar_config.database:
        await seed()
        await Country(id=6).save()
        country = await Country.objects.select_related("cities__addresses").get(id=5)
        address = country.cities[0].addresses[0]
        address.country = await Country.objects.get(id=6)
        restored = pickled(country).cities[0].addresses[0]
        assert restored.country is None
        assert restored._unloaded_fields() == frozenset()


@pytest.mark.asyncio
async def test_key_not_loaded_of_a_parent_listing_the_model_is_not_written() -> None:
    async with base_ormar_config.database:
        await seed()
        country = await Country.objects.exclude_fields("iso").get(id=5)
        city = City(id=1, country=country)
        # the country holds the address, so the address refers to it weakly
        country.addresses = [Address(id=1, city=city)]
        address = pickled(country).cities[0].addresses[0]
        assert address._unloaded_fields() == {"country"}


@pytest.mark.asyncio
async def test_foreign_key_the_query_did_not_read_stays_unloaded() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Author.objects.select_related("books__reviews")
        author = await query.exclude_fields("books__reviews__author").get(id=1)
        restored = pickled(author)
        review = restored.books[0].reviews[0]
        assert review._unloaded_fields() == {"author"}
        await review.update()
        stored = Review.objects.filter(id=review.id)
        assert await stored.values_list("author", flatten=True) == [1]


@pytest.mark.asyncio
async def test_key_only_model_is_built_once_on_the_first_read(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async with base_ormar_config.database:
        await seed()
        data = pickle.dumps(await author_with_reviews())
    built = []
    construct = ForeignKeyField.construct_key_only_model

    def counted(self: Any, value: Any) -> Any:
        built.append((self.name, value))
        return construct(self, value=value)

    monkeypatch.setattr(ForeignKeyField, "construct_key_only_model", counted)
    author = pickle.loads(data)
    # a model not read yet is pickled again by its key, without building it
    author = pickle.loads(pickle.dumps(author))
    assert built == []
    review = author.books[1].reviews[0]
    assert review.author is review.author
    assert built == [("author", 2)]


@pytest.mark.asyncio
@pytest.mark.parametrize("copy_model", COPY_WAYS.values(), ids=COPY_WAYS)
async def test_copy_of_an_unread_model_keeps_the_key(copy_model: Callable) -> None:
    async with base_ormar_config.database:
        await seed()
        author = pickled(await author_with_reviews())
        copied = copy_model(author.books[1].reviews[0])
        assert (copied.author.pk, copied.author.__pk_only__) == (2, True)


@pytest.mark.asyncio
@pytest.mark.parametrize("author_id", [1, None], ids=["other_author", "none"])
async def test_unread_foreign_key_can_be_assigned(author_id: Optional[int]) -> None:
    async with base_ormar_config.database:
        await seed()
        author = pickled(await author_with_reviews())
        review = author.books[1].reviews[0]
        review.author = author_id
        await review.update()
        query = Review.objects.filter(id=review.id)
        assert await query.values_list("author", flatten=True) == [author_id]


async def unread_review() -> Any:
    author = pickled(await author_with_reviews())
    return author.books[1].reviews[0]


async def review_of_a_dropped_author() -> Any:
    author = await Author.objects.select_related("reviews").get(id=2)
    return author.reviews[0]


KEYS_WITHOUT_A_MODEL = [unread_review, review_of_a_dropped_author]


@pytest.mark.asyncio
@pytest.mark.parametrize("build", KEYS_WITHOUT_A_MODEL)
@pytest.mark.parametrize("keep_reversed", [True, False])
async def test_model_whose_parent_is_not_built_is_removed_from_a_list(
    build: Callable, keep_reversed: bool
) -> None:
    async with base_ormar_config.database:
        await seed()
        review = await build()
        author = await Author.objects.select_related("reviews").get(id=2)
        await author.reviews.remove(review, keep_reversed=keep_reversed)
        assert review.author is None
        assert review not in author.reviews
        stored = Review.objects.filter(id=review.id)
        expected = [None] if keep_reversed else []
        assert await stored.values_list("author", flatten=True) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("build", KEYS_WITHOUT_A_MODEL)
async def test_parent_that_is_not_built_is_removed_from_its_child(
    build: Callable,
) -> None:
    async with base_ormar_config.database:
        await seed()
        review = await build()
        author = await Author.objects.select_related("reviews").get(id=2)
        review.remove(Author(id=1, name="Ann"), name="author")
        assert review.author.pk == 2
        review = await build()
        review.remove(author, name="author")
        assert review.author is None
        assert review not in author.reviews


async def bulk_update(author: Any) -> None:
    await Book.objects.bulk_update(author.books)
    for book in author.books:
        await Review.objects.bulk_update(book.reviews)


async def save_related(author: Any) -> None:
    await author.save_related(follow=True, save_all=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("write", [bulk_update, save_related])
async def test_unread_foreign_keys_are_kept_by_writes_of_many_models(
    write: Callable,
) -> None:
    async with base_ormar_config.database:
        await seed()
        await write(pickled(await author_with_reviews()))
        reviews = Review.objects.order_by("id")
        assert await reviews.values_list("author", flatten=True) == [1, 2, 2]
        books = await Book.objects.values_list(["author", "editor"])
        assert books == [(1, 2)] * 2


def test_model_reached_again_is_kept_as_its_key() -> None:
    author = Author(id=1, name="Ann")
    book = Book(id=1, title="B", author=author)
    review = Review(id=1, text="r", book=book, author=author)
    restored = pickled(author)
    assert review.author is author
    review_author = restored.books[0].reviews[0].author
    assert (review_author.pk, review_author.__pk_only__) == (1, True)


def test_left_out_keys_go_to_their_models() -> None:
    editor = Author(id=2, name="Bob")
    author = Author(id=1, name="Ann")
    author.books = [
        Book(id=1, title="A", editor=editor),
        Book(id=2, title="B"),
        Book(id=3, title="C", editor=author),
    ]
    restored = pickled(author)
    editors = [book.editor and book.editor.pk for book in restored.books]
    assert editors == [2, None, 1]


def test_self_loop_ends_with_a_key() -> None:
    category = Category(id=1, name="self")
    category.parent = category
    parent = pickled(category).parent
    assert (parent.pk, parent.name) == (1, "self")
    assert (parent.parent.pk, parent.parent.__pk_only__) == (1, True)


def unsaved_review() -> Any:
    author = Author(id=1, name="Ann")
    book = Book(id=1, title="B", author=author)
    return Review(text="new", book=book, author=author)


def unsaved_book_of_one_author() -> Any:
    author = Author(name="new")
    return Book(title="B", author=author, editor=author)


def unsaved_categories() -> Any:
    first = Category(name="first")
    first.parent = Category(name="second", parent=first)
    return first


def unsaved_friends() -> Any:
    person = Person()
    person.friends.append(Person(friends=[person]))
    return person


@pytest.mark.parametrize(
    "build",
    [
        unsaved_review,
        unsaved_book_of_one_author,
        unsaved_categories,
        unsaved_friends,
    ],
)
def test_cycle_of_models_without_a_key_is_unpickled(build: Callable) -> None:
    model = build()
    restored = pickled(model)
    assert restored.model_dump() == model.model_dump()


def dumped_models(value: Any) -> int:
    """Counts the dicts of models in a dump or in a pickled state."""
    if isinstance(value, list):
        return sum(dumped_models(item) for item in value)
    if isinstance(value, dict):
        return 1 + sum(dumped_models(item) for item in value.values())
    return 0


def reviewed_by_all() -> Any:
    authors = [Author(id=number, name="a") for number in range(1, 9)]
    books = [
        Book(id=author.id, title="b", author=author, editor=authors[0])
        for author in authors
    ]
    reviews = [
        Review(id=8 * book.id + author.id, book=book, author=author)
        for book in books
        for author in authors
    ]
    return authors, books, reviews


def all_friends() -> Any:
    people = [Person(id=number) for number in range(1, 13)]
    for person in people:
        for friend in people:
            if friend is not person:
                person.friends.append(friend)
    return people


@pytest.mark.parametrize("build", [reviewed_by_all, all_friends])
def test_densely_linked_models_are_pickled_once_per_dump(build: Callable) -> None:
    graph = build()
    root = graph[0][0] if isinstance(graph, tuple) else graph[0]
    state = root.__getstate__()
    dumped = dumped_models(root.model_dump())
    assert dumped_models(state["__dict__"]) == dumped
    # at most one state per dumped model, no walk of its own
    assert dumped_models(state.get("__ormar_nested__")) <= dumped


@pytest.mark.parametrize("pickled_end", [0, -1], ids=["root", "leaf"])
def test_long_self_relation_chain_is_unpickled(pickled_end: int) -> None:
    chain = [Category(id=1, name="c")]
    for number in range(2, 1001):
        chain.append(Category(id=number, name="c", parent=chain[-1]))
    assert pickled(chain[pickled_end]).id == chain[pickled_end].id


def test_lists_with_the_same_row_twice_are_merged_without_left_out_keys() -> None:
    # known limit: the keys are matched by position, which a merged list lacks
    author = Author(id=1, name="Ann")
    editor = Author(id=2, name="Bob")
    for _ in range(2):
        author.books.append(Book(id=1, title="B", editor=editor))
    assert len(author.books) == 2
    restored = pickled(author)
    assert [book.editor for book in restored.books] == [None]


@pytest.mark.asyncio
async def test_pickle_of_ormar_0_31_is_loaded() -> None:
    async with base_ormar_config.database:
        await seed()
        state = (await author_with_reviews()).__getstate__()
    # 0.31 pickled neither the unloaded columns nor the nested states
    del state["__ormar_unloaded__"], state["__ormar_nested__"]
    author = Author.__new__(Author)
    author.__setstate__(state)
    assert (author.name, author.persisted) == ("Ann", True)
    review = author.books[1].reviews[0]
    assert (review.text, review.author) == ("r", None)
    assert pickled(author).model_dump() == author.model_dump()
