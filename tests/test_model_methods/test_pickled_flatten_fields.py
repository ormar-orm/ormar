"""
A model of a ``flatten_fields()`` query is pickled with its related models, not
with the keys ``model_dump()`` renders them as, and is dumped flattened after
unpickling too.
"""

import pickle
from typing import Any, Callable, ForwardRef, NamedTuple, Optional

import pytest

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="flat_pickle_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="flat_pickle_tags")

    id: int = ormar.Integer(primary_key=True)
    label: str = ormar.String(max_length=50)


class BookTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="flat_pickle_book_tags")

    id: int = ormar.Integer(primary_key=True)
    position: Optional[int] = ormar.Integer(nullable=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="flat_pickle_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50)
    note: Optional[str] = ormar.String(max_length=50, nullable=True)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")
    tags = ormar.ManyToMany(Tag, through=BookTag, related_name="books")


class Review(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="flat_pickle_reviews")

    id: int = ormar.Integer(primary_key=True)
    text: str = ormar.String(max_length=50)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="reviews")
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="reviews")


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="flat_pickle_categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    parent = ormar.ForeignKey(ForwardRef("Category"), related_name="children")


Category.update_forward_refs()


class Membership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="flat_pickle_memberships")

    author: Author = ormar.ForeignKey(
        Author, primary_key=True, related_name="memberships"
    )
    club: int = ormar.Integer(primary_key=True, autoincrement=False)
    level: str = ormar.String(max_length=50)


class Visit(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="flat_pickle_visits")

    id: int = ormar.Integer(primary_key=True)
    membership: Optional[Membership] = ormar.ForeignKey(
        Membership, related_name="visits"
    )


create_test_database = init_tests(base_ormar_config)


def pickled(model: Any) -> Any:
    return pickle.loads(pickle.dumps(model))


async def seed() -> None:
    for model in (Visit, Membership, Review, BookTag, Book, Tag, Author):
        await model.objects.delete(each=True)
    # children first, a self foreign key is checked per row on mysql
    for category in await Category.objects.order_by("-id").all():
        await category.delete()
    ann = await Author(id=1, name="Ann").save()
    bob = await Author(id=2, name="Bob").save()
    book = await Book(id=10, title="B", note="n", author=ann).save()
    await Book(id=11, title="anonymous").save()
    await book.tags.add(await Tag(id=20, label="new").save(), position=7)
    await Review(id=30, text="r", book=book, author=bob).save()
    top = await Category(id=40, name="top").save()
    await Category(id=41, name="sub", parent=top).save()
    membership = await Membership(author=ann, club=5, level="gold").save()
    await Visit(id=50, membership=membership).save()


async def table_rows() -> list:
    return [
        await model.objects.order_by(model.pk.asc()).values()
        for model in (Author, Book, Review, BookTag, Category, Visit)
    ] + [await Membership.objects.values()]


class Flattened(NamedTuple):
    """A query flattening ``relation``, and a value of the flattened model."""

    root: Any
    relation: str
    root_id: Any
    dumped: Callable[[Any], bool]
    related_value: Callable[[Any], Any]
    expected: Any


FLATTENED = {
    "foreign_key": Flattened(
        root=Book,
        relation="author",
        root_id=10,
        dumped=lambda dump: dump["author"] == 1,
        related_value=lambda book: book.author.name,
        expected="Ann",
    ),
    "reverse_foreign_key": Flattened(
        root=Author,
        relation="books",
        root_id=1,
        dumped=lambda dump: dump["books"] == [10],
        related_value=lambda author: [book.title for book in author.books],
        expected=["B"],
    ),
    "many_to_many": Flattened(
        root=Book,
        relation="tags",
        root_id=10,
        dumped=lambda dump: dump["tags"] == [20],
        related_value=lambda book: [tag.label for tag in book.tags],
        expected=["new"],
    ),
    "nested_foreign_key": Flattened(
        root=Review,
        relation="book__author",
        root_id=30,
        dumped=lambda dump: dump["book"]["author"] == 1,
        related_value=lambda review: review.book.author.name,
        expected="Ann",
    ),
    "nested_many_to_many": Flattened(
        root=Author,
        relation="books__tags",
        root_id=1,
        dumped=lambda dump: dump["books"][0]["tags"] == [20],
        related_value=lambda author: author.books[0].tags[0].label,
        expected="new",
    ),
    "self_relation": Flattened(
        root=Category,
        relation="parent",
        root_id=41,
        dumped=lambda dump: dump["parent"] == 40,
        related_value=lambda category: category.parent.name,
        expected="top",
    ),
    "none": Flattened(
        root=Book,
        relation="author",
        root_id=11,
        dumped=lambda dump: dump["author"] is None,
        related_value=lambda book: book.author,
        expected=None,
    ),
    "empty_list": Flattened(
        root=Author,
        relation="books",
        root_id=2,
        dumped=lambda dump: dump["books"] == [],
        related_value=lambda author: author.books,
        expected=[],
    ),
    "composite_key": Flattened(
        root=Visit,
        relation="membership",
        root_id=50,
        dumped=lambda dump: dump["membership"] == {"author": 1, "club": 5},
        related_value=lambda visit: visit.membership.level,
        expected="gold",
    ),
    "composite_key_reverse": Flattened(
        root=Author,
        relation="memberships",
        root_id=1,
        dumped=lambda dump: dump["memberships"] == [{"author": 1, "club": 5}],
        related_value=lambda author: author.memberships[0].level,
        expected="gold",
    ),
    "foreign_key_in_the_key": Flattened(
        root=Membership,
        relation="author",
        root_id=(1, 5),
        dumped=lambda dump: dump["author"] == 1,
        related_value=lambda membership: membership.author.name,
        expected="Ann",
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("load", ["select_related", "prefetch_related"])
@pytest.mark.parametrize("case", FLATTENED.values(), ids=FLATTENED.keys())
async def test_flattened_model_is_pickled_with_its_related_models(
    case: Flattened, load: str
) -> None:
    async with base_ormar_config.database:
        await seed()
        query = getattr(case.root.objects, load)(case.relation)
        model = await query.flatten_fields(case.relation).get(pk=case.root_id)
        dump = model.model_dump()
        assert case.dumped(dump)
        # pickled twice, so an unpickled model is pickled again
        restored = pickled(pickled(model))
        assert model.model_dump() == dump
        assert restored.model_dump() == dump
        assert restored.model_dump_json() == model.model_dump_json()
        assert case.related_value(restored) == case.expected
        rows = await table_rows()
        await restored.update()
        assert await table_rows() == rows


@pytest.mark.asyncio
async def test_flattened_many_to_many_keeps_its_through_values() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Book.objects.select_related("tags").flatten_fields("tags")
        book = pickled(await query.get(id=10))
        assert book.tags[0].booktag.position == 7


@pytest.mark.asyncio
async def test_related_models_of_a_flattened_model_can_be_updated() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Author.objects.select_related("books__reviews")
        author = pickled(await query.flatten_fields("books__reviews").get(id=1))
        rows = await table_rows()
        book = author.books[0]
        assert (book.persisted, book.reviews[0].persisted) == (True, True)
        await book.update()
        # the dump leaves out review.author, only its key is pickled
        assert book.reviews[0].author.pk == 2
        await book.reviews[0].update()
        assert await table_rows() == rows


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "select",
    [
        lambda query: query.exclude_fields("note"),
        lambda query: query.fields(["id", "title", "author"]),
    ],
    ids=["exclude_fields", "fields"],
)
async def test_flattened_model_keeps_its_unloaded_columns(select: Callable) -> None:
    async with base_ormar_config.database:
        await seed()
        query = select(Book.objects.select_related("author"))
        restored = pickled(await query.flatten_fields("author").get(id=10))
        assert restored._unloaded_fields() == {"note"}
        assert restored.model_dump()["author"] == 1
        await restored.update()
        assert (await Book.objects.get(id=10)).note == "n"


@pytest.mark.asyncio
async def test_unpickled_model_can_be_dumped_with_other_relations_flattened() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Book.objects.select_related(["author", "tags"])
        book = pickled(await query.flatten_fields("author").get(id=10))
        dump = book.model_dump(flatten_fields="tags")
        assert dump["author"]["name"] == "Ann"
        assert dump["tags"] == [20]


@pytest.mark.asyncio
async def test_unpickled_model_stays_flattened_after_load() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Book.objects.select_related("author").flatten_fields("author")
        book = pickled(await query.get(id=10))
        await book.load()
        assert book.model_dump()["author"] == 1


@pytest.mark.asyncio
async def test_flattened_model_put_into_another_model_keeps_its_data() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Book.objects.select_related("tags").flatten_fields("tags")
        author = Author(id=1, name="Ann", books=[await query.get(id=10)])
        assert author.model_dump()["books"][0]["tags"] == [20]
        restored = pickled(author)
        assert restored.books[0].tags[0].label == "new"
        # known limit: only the pickled model itself stays flattened
        assert restored.model_dump()["books"][0]["tags"][0]["id"] == 20


@pytest.mark.asyncio
async def test_model_that_is_not_flattened_pickles_no_flatten_paths() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.select_related("author").get(id=10)
        assert "__ormar_flatten__" not in book.__getstate__()
        assert pickled(book).model_dump()["author"]["name"] == "Ann"


@pytest.mark.asyncio
async def test_flattened_pickle_of_ormar_0_31_is_loaded() -> None:
    async with base_ormar_config.database:
        await seed()
        query = Book.objects.select_related("author").flatten_fields("author")
        state = (await query.get(id=10)).__getstate__()
    # 0.31 pickled the flattened dump, without the load state of the columns
    # and related models
    state["__dict__"]["author"] = 1
    for name in ("__ormar_unloaded__", "__ormar_nested__", "__ormar_flatten__"):
        del state[name]
    book: Any = Book.__new__(Book)
    book.__setstate__(state)
    assert (book.author.pk, book.author.name) == (1, None)
    assert pickled(book).model_dump()["author"] == {"id": 1}
