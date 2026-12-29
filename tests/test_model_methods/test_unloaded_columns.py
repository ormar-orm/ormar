import copy
import pickle
import warnings
from datetime import datetime
from typing import Any, Awaitable, Callable, Optional

import pytest

import ormar
from ormar import pre_update
from ormar.exceptions import ModelPersistenceError
from ormar.models.newbasemodel import NO_FIELDS
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    bio: Optional[str] = ormar.String(max_length=50, nullable=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50)
    year: Optional[int] = ormar.Integer(nullable=True)
    note: Optional[str] = ormar.String(max_length=50, nullable=True, name="book_note")
    rank: int = ormar.Integer(default=0, nullable=False)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")


class Review(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_reviews")

    id: int = ormar.Integer(primary_key=True)
    text: Optional[str] = ormar.String(max_length=50, nullable=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="reviews")
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="reviews")


class Stamped(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_stamped")

    id: int = ormar.Integer(primary_key=True)
    name: Optional[str] = ormar.String(max_length=50, nullable=True)
    status: Optional[str] = ormar.String(max_length=20, nullable=True)
    changed_at: Optional[datetime] = ormar.DateTime(
        nullable=True, on_update=lambda: datetime(2030, 1, 1)
    )


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_notes")

    id: int = ormar.Integer(primary_key=True)
    text: Optional[str] = ormar.String(max_length=50, nullable=True)


class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_members")

    tenant_id: int = ormar.Integer(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)


class Badge(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_badges")

    id: int = ormar.Integer(primary_key=True)
    tenant_id: Optional[int] = ormar.Integer(nullable=True)
    label: Optional[str] = ormar.String(max_length=20, nullable=True)
    member: Optional[Member] = ormar.ForeignKey(
        Member,
        columns={"tenant_id": "tenant_id", "login": "member_login"},
        related_name="badges",
    )


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_shelves")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)


class Slot(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_slots")

    shelf: Shelf = ormar.ForeignKey(Shelf, primary_key=True, related_name="slots")
    position: int = ormar.Integer(primary_key=True)
    label: Optional[str] = ormar.String(max_length=20, nullable=True)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_tags")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)
    color: Optional[str] = ormar.String(max_length=20, nullable=True)


class PostTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_post_tags")

    id: int = ormar.Integer(primary_key=True)
    weight: Optional[int] = ormar.Integer(nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_posts")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=20)
    tags = ormar.ManyToMany(Tag, through=PostTag)


@pre_update(Stamped)
async def close_stamped(sender: Any, instance: Stamped, **kwargs: Any) -> None:
    if instance.name == "close":
        instance.status = "closed"


create_test_database = init_tests(base_ormar_config)

FULL_ROW = {"title": "T1", "year": 2000, "note": "n1", "rank": 7, "author": 1}


async def seed() -> None:
    for model in (PostTag, Post, Tag, Review, Book, Author, Stamped):
        await model.objects.delete(each=True)
    author = await Author(id=1, name="Ann", bio="bio1").save()
    await Book(id=1, **{**FULL_ROW, "author": author}).save()
    await Book(id=2, title="T2", year=2001, note="n2", rank=8, author=author).save()


async def book_row(book_id: int = 1) -> dict[str, Any]:
    book = await Book.objects.get(id=book_id)
    return {
        "title": book.title,
        "year": book.year,
        "note": book.note,
        "rank": book.rank,
        "author": book.author.pk if book.author else None,
    }


LOADERS: dict[str, Callable[[], Awaitable[Book]]] = {
    "fields": lambda: Book.objects.fields(["id", "title"]).get(id=1),
    "exclude_fields": lambda: Book.objects.exclude_fields(
        ["year", "note", "rank", "author"]
    ).get(id=1),
}


async def update_default(book: Book) -> None:
    book.title = "X"
    await book.update()


async def update_kwargs(book: Book) -> None:
    # only the passed field is loaded besides the key: nothing else is written
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        await book.update(title="X")


async def update_full(book: Book) -> None:
    await book.update(_partial=False, title="X")


async def update_partial(book: Book) -> None:
    await book.update(_partial=True, title="X")


async def update_columns(book: Book) -> None:
    book.title = "X"
    await book.update(_columns=["title"])


async def upsert(book: Book) -> None:
    book.title = "X"
    await book.upsert()


async def bulk_update(book: Book) -> None:
    book.title = "X"
    await Book.objects.bulk_update([book])


async def bulk_update_columns(book: Book) -> None:
    book.title = "X"
    await Book.objects.bulk_update([book], columns=["title"])


async def save_related(book: Book) -> None:
    book.title = "X"
    await book.save_related(save_all=True)


WRITES = {
    "update": update_default,
    "update_kwargs": update_kwargs,
    "update_full": update_full,
    "update_partial": update_partial,
    "update_columns": update_columns,
    "upsert": upsert,
    "bulk_update": bulk_update,
    "bulk_update_columns": bulk_update_columns,
    "save_related": save_related,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("loader", LOADERS)
@pytest.mark.parametrize("write", WRITES)
async def test_write_skips_unloaded_columns(loader: str, write: str) -> None:
    async with base_ormar_config.database:
        await seed()
        book = await LOADERS[loader]()
        await WRITES[write](book)
        assert await book_row() == {**FULL_ROW, "title": "X"}


@pytest.mark.asyncio
async def test_update_without_changes_writes_loaded_columns_only() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        await Book.objects.filter(id=1).update(title="Q")
        await book.update()
        assert await book_row() == {**FULL_ROW, "title": "T1"}


@pytest.mark.asyncio
async def test_bulk_update_of_models_with_only_key_loaded_writes_nothing() -> None:
    async with base_ormar_config.database:
        await Note.objects.delete(each=True)
        await Note(id=1, text="a").save()
        note = await Note.objects.fields(["id"]).get(id=1)
        await note.update()
        await Note.objects.bulk_update([note])
        assert (await Note.objects.get(id=1)).text == "a"


async def stamp_update(stamped: Stamped) -> None:
    await stamped.update()


async def stamp_update_columns(stamped: Stamped) -> None:
    await stamped.update(_columns=["changed_at"])


async def stamp_bulk_update(stamped: Stamped) -> None:
    await Stamped.objects.bulk_update([stamped])


async def stamp_bulk_update_columns(stamped: Stamped) -> None:
    await Stamped.objects.bulk_update([stamped], columns=["changed_at"])


STAMP_WRITES = {
    "update": stamp_update,
    "update_columns": stamp_update_columns,
    "bulk_update": stamp_bulk_update,
    "bulk_update_columns": stamp_bulk_update_columns,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("write", STAMP_WRITES)
async def test_unloaded_on_update_field_is_written(write: str) -> None:
    async with base_ormar_config.database:
        await Stamped.objects.delete(each=True)
        await Stamped(id=1, name="a", status="open").save()
        stamped = await Stamped.objects.fields(["id"]).get(id=1)
        await STAMP_WRITES[write](stamped)
        saved = await Stamped.objects.get(id=1)
        assert (saved.name, saved.status, saved.changed_at) == (
            "a",
            "open",
            datetime(2030, 1, 1),
        )


ASSIGNMENTS: dict[str, Callable[[Book], Any]] = {
    "setattr": lambda book: setattr(book, "year", 1999),
    "update_from_dict": lambda book: book.update_from_dict({"year": 1999}),
    "model_copy": lambda book: book.model_copy(update={"year": 1999}),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("assign", ASSIGNMENTS)
async def test_assigned_unloaded_field_is_written(assign: str) -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        book = ASSIGNMENTS[assign](book) or book
        await book.update()
        assert await book_row() == {**FULL_ROW, "year": 1999}


@pytest.mark.asyncio
async def test_update_kwargs_of_unloaded_field_is_written() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        await book.update(note=None, _partial=False)
        assert await book_row() == {**FULL_ROW, "note": None}


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [None, "other"], ids=["none", "author"])
async def test_assigned_unloaded_foreign_key_is_written(value: Optional[str]) -> None:
    async with base_ormar_config.database:
        await seed()
        other = await Author(id=2, name="Bob").save()
        book = await Book.objects.exclude_fields(["author"]).get(id=1)
        book.author = other if value else None
        await book.update()
        assert await book_row() == {**FULL_ROW, "author": 2 if value else None}


@pytest.mark.asyncio
async def test_not_null_field_with_default_excluded_is_kept() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.exclude_fields(["rank"]).get(id=1)
        assert book.rank is None
        await book.update(title="X", _partial=False)
        assert await book_row() == {**FULL_ROW, "title": "X"}


@pytest.mark.asyncio
@pytest.mark.parametrize("column", ["year", "note", "book_note"])
async def test_update_columns_naming_unloaded_field_raises(column: str) -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        with pytest.raises(ModelPersistenceError, match="loaded without"):
            await book.update(_columns=["title", column])
        with pytest.raises(ModelPersistenceError, match="loaded without"):
            await Book.objects.bulk_update([book], columns=["title", column])
        assert await book_row() == FULL_ROW


@pytest.mark.asyncio
async def test_update_columns_naming_assigned_unloaded_field_writes_it() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        book.note = "new"
        await book.update(_columns=["title", "note"])
        assert await book_row() == {**FULL_ROW, "note": "new"}


@pytest.mark.asyncio
async def test_unloaded_fields_set_by_pre_update_and_on_update_are_written() -> None:
    async with base_ormar_config.database:
        await Stamped.objects.delete(each=True)
        await Stamped(id=1, name="a", status="open").save()
        stamped = await Stamped.objects.fields(["id", "name"]).get(id=1)
        await stamped.update(name="close", _partial=False)
        saved = await Stamped.objects.get(id=1)
        assert (saved.status, saved.changed_at) == ("closed", datetime(2030, 1, 1))


@pytest.mark.asyncio
async def test_nested_select_related_model_keeps_unloaded_columns() -> None:
    async with base_ormar_config.database:
        await seed()
        book = (
            await Book.objects.select_related("author")
            .fields(["id", "title", "author__id", "author__name"])
            .get(id=1)
        )
        assert book.author is not None
        book.author.name = "AnnX"
        await book.save_related(follow=True, save_all=True)
        author = await Author.objects.get(id=1)
        assert (author.name, author.bio) == ("AnnX", "bio1")
        assert await book_row() == FULL_ROW


@pytest.mark.asyncio
@pytest.mark.parametrize("relation", ["select_related", "prefetch_related"])
async def test_loaded_children_keep_unloaded_columns(relation: str) -> None:
    async with base_ormar_config.database:
        await seed()
        author = await (
            getattr(Author.objects, relation)("books")
            .fields(["id", "name", "books__id", "books__title"])
            .get(id=1)
        )
        author.books[0].title = "X"
        await author.save_related(follow=True, save_all=True)
        await author.books[1].update()
        assert await book_row(1) == {**FULL_ROW, "title": "X"}
        assert (await book_row(2))["year"] == 2001


@pytest.mark.asyncio
async def test_through_model_update_keeps_its_foreign_keys() -> None:
    async with base_ormar_config.database:
        await seed()
        post = await Post(id=1, title="p").save()
        tag = await Tag(id=1, name="t").save()
        await post.tags.add(tag, weight=1)
        loaded = await Post.objects.select_related("tags").get(id=1)
        await loaded.tags[0].posttag.update(weight=5)
        reloaded = await Post.objects.select_related("tags").get(id=1)
        assert [(tag.pk, tag.posttag.weight) for tag in reloaded.tags] == [(1, 5)]


@pytest.mark.asyncio
async def test_bulk_update_writes_each_model_with_its_loaded_columns() -> None:
    async with base_ormar_config.database:
        await seed()
        await Book(id=3, title="T3", year=2003, note="n3", rank=9).save()
        partial = await Book.objects.fields(["id", "title"]).get(id=1)
        assigned = await Book.objects.fields(["id", "title"]).get(id=2)
        full = await Book.objects.get(id=3)
        assigned.year = 1999
        full.year = 1998
        for book in (partial, assigned, full):
            book.title = book.title + "X"
        await Book.objects.bulk_update([partial, assigned, full])
        assert await book_row(1) == {**FULL_ROW, "title": "T1X"}
        assert (await book_row(2))["year"] == 1999
        assert (await book_row(2))["note"] == "n2"
        assert await book_row(3) == {
            "title": "T3X",
            "year": 1998,
            "note": "n3",
            "rank": 9,
            "author": None,
        }


@pytest.mark.asyncio
async def test_written_field_is_no_longer_unloaded() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        book.year = 1999
        await book.update()
        await Book.objects.filter(id=1).update(year=1990)
        book.title = "X"
        await book.update()
        assert book._unloaded_fields() == {"note", "rank", "author"}
        assert await book_row() == {**FULL_ROW, "title": "X", "year": 1999}


RELOADS: dict[str, Callable[[Book], Awaitable[Book]]] = {
    "load": lambda book: book.load(),
    "load_all": lambda book: book.load_all(),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("reload", RELOADS)
async def test_reload_loads_unloaded_fields(reload: str) -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        await RELOADS[reload](book)
        assert book._unloaded_fields() == NO_FIELDS
        assert book.author is not None
        assert (book.year, book.author.pk) == (2000, 1)


@pytest.mark.asyncio
async def test_load_all_excluding_own_field_leaves_it_unloaded() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title", "author"]).get(id=1)
        await book.load_all(exclude=["note", "rank"])
        assert book._unloaded_fields() == {"note", "rank"}
        assert (book.year, book.note) == (2000, None)
        book.title = "X"
        await book.update()
        assert await book_row() == {**FULL_ROW, "title": "X"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fields, unloaded",
    [
        pytest.param(["id", "title", "rank"], NO_FIELDS, id="kept-value"),
        pytest.param(["id", "title"], {"rank"}, id="never-loaded"),
    ],
)
async def test_load_all_excluding_not_null_field_keeps_its_load_state(
    fields: list[str], unloaded: set[str]
) -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(fields).get(id=1)
        await book.load_all(exclude=["rank", "author"])
        assert book._unloaded_fields() == {"author"} | unloaded
        book.title = "X"
        await book.update()
        assert await book_row() == {**FULL_ROW, "title": "X"}


COPIES: dict[str, Callable[[Book], Book]] = {
    "pickle": lambda book: pickle.loads(pickle.dumps(book)),
    "copy": copy.copy,
    "deepcopy": copy.deepcopy,
    "model_copy": lambda book: book.model_copy(),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("make_copy", COPIES)
async def test_copies_keep_unloaded_fields(make_copy: str) -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        book.note = "new"
        copied = COPIES[make_copy](book)
        assert copied._unloaded_fields() == {"year", "rank", "author"}
        copied.title = "X"
        await copied.update()
        assert await book_row() == {**FULL_ROW, "title": "X", "note": "new"}


@pytest.mark.asyncio
async def test_models_loaded_with_all_columns_share_empty_unloaded_set() -> None:
    async with base_ormar_config.database:
        await seed()
        books = await Book.objects.select_related("author").all()
        authors = await Author.objects.all()
        loaded = [*books, *(book.author for book in books if book.author), *authors]
        assert all(model.__ormar_unloaded__ is NO_FIELDS for model in loaded)
        assert Book(title="new").__ormar_unloaded__ is NO_FIELDS


@pytest.mark.asyncio
@pytest.mark.parametrize("bulk", [False, True], ids=["update", "bulk_update"])
@pytest.mark.parametrize(
    "loaded", [["id", "label"], ["id", "label", "tenant_id"]], ids=["no_key", "plain"]
)
async def test_foreign_key_to_several_columns_keeps_unloaded_columns(
    loaded: list[str], bulk: bool
) -> None:
    async with base_ormar_config.database:
        await Badge.objects.delete(each=True)
        await Member.objects.delete(each=True)
        member = await Member(tenant_id=1, login="ann").save()
        await Badge(id=1, label="a", member=member).save()
        badge = await Badge.objects.fields(loaded).get(id=1)
        badge.label = "b"
        if bulk:
            await Badge.objects.bulk_update([badge])
        else:
            await badge.update()
        saved = await Badge.objects.get(id=1)
        assert saved.member is not None
        assert (saved.label, saved.tenant_id, saved.member.pk) == ("b", 1, (1, "ann"))


@pytest.mark.asyncio
async def test_foreign_key_filled_by_selected_model_is_loaded() -> None:
    async with base_ormar_config.database:
        await seed()
        await Review(id=1, text="a", book=1, author=1).save()
        review = (
            await Review.objects.select_related("book")
            .fields(["id", "text", "book__id", "book__title"])
            .get(id=1)
        )
        assert review._unloaded_fields() == {"author"}
        review.text = "b"
        await review.update()
        saved = await Review.objects.get(id=1)
        assert saved.book is not None
        assert saved.author is not None
        assert (saved.text, saved.book.pk, saved.author.pk) == ("b", 1, 1)


async def reverse_list(book: Book, author: Author) -> None:
    author.books = [book]
    await book.update()


async def reverse_init(book: Book, author: Author) -> None:
    await Author(id=3, name="C", books=[book]).save_related(save_all=True)


REVERSE_SETS = {"list": reverse_list, "init": reverse_init}


@pytest.mark.asyncio
@pytest.mark.parametrize("assign", REVERSE_SETS)
async def test_unloaded_foreign_key_set_from_reverse_side_is_written(
    assign: str,
) -> None:
    async with base_ormar_config.database:
        await seed()
        other = await Author(id=2, name="Bob").save()
        book = await Book.objects.fields(["id", "title"]).get(id=1)
        await REVERSE_SETS[assign](book, other)
        expected = 2 if assign != "init" else 3
        assert book.author is not None
        assert book.author.pk == expected
        assert await book_row() == {**FULL_ROW, "author": expected}


async def seed_nested() -> None:
    await seed()
    await Review(id=1, text="r1", book=1, author=1).save()
    post = await Post(id=1, title="p").save()
    tag = await Tag(id=1, name="t", color="red").save()
    await post.tags.add(tag, weight=3)


def pickled(model: ormar.Model) -> Any:
    return pickle.loads(pickle.dumps(model))


async def stored_row(model: ormar.Model) -> dict[str, Any]:
    rows = await type(model).objects.filter(id=model.pk).values()
    return rows[0]


NESTED_PICKLES = {
    "foreign_key": (
        lambda: (
            Book.objects.select_related("author")
            .exclude_fields("author__bio")
            .get(id=1)
        ),
        lambda book: book.author,
        {"bio"},
        True,
    ),
    "reverse_select_related": (
        lambda: (
            Author.objects.select_related("books")
            .exclude_fields(["books__year", "books__note"])
            .get(id=1)
        ),
        lambda author: author.books[0],
        {"year", "note"},
        True,
    ),
    "reverse_prefetch_related": (
        lambda: (
            Author.objects.prefetch_related("books")
            .exclude_fields(["books__year", "books__note"])
            .get(id=1)
        ),
        lambda author: author.books[0],
        {"year", "note"},
        True,
    ),
    "many_to_many": (
        lambda: Post.objects.select_related("tags").exclude_fields("tags__color").get(),
        lambda post: post.tags[0],
        {"color"},
        True,
    ),
    "through": (
        lambda: (
            Post.objects.select_related("tags")
            .exclude_fields("tags__posttag__weight")
            .get()
        ),
        lambda post: post.tags[0].posttag,
        {"weight", "post", "tag"},
        # through models are loaded without their persisted state
        False,
    ),
    "two_levels": (
        lambda: (
            Book.objects.select_related("reviews__author")
            .exclude_fields("reviews__author__bio")
            .get(id=1)
        ),
        lambda book: book.reviews[0].author,
        {"bio"},
        True,
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", NESTED_PICKLES)
async def test_pickled_nested_model_keeps_unloaded_columns(case: str) -> None:
    load, nested_of, unloaded, persisted = NESTED_PICKLES[case]
    async with base_ormar_config.database:
        await seed_nested()
        nested = nested_of(pickled(await load()))
        assert (nested._unloaded_fields(), nested.persisted) == (unloaded, persisted)
        row = await stored_row(nested)
        await nested.update()
        assert await stored_row(nested) == row


RELOADED_RELATED: dict[str, tuple] = {
    "foreign_key": (Book, "author__bio", lambda book: book.author, {"bio"}),
    "reverse": (
        Author,
        ["books__year", "books__rank"],
        lambda author: author.books[0],
        {"year", "rank"},
    ),
    "many_to_many": (Post, "tags__color", lambda post: post.tags[0], {"color"}),
    "through": (
        Post,
        "tags__posttag__weight",
        lambda post: post.tags[0].posttag,
        {"weight", "post", "tag"},
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", RELOADED_RELATED)
async def test_load_all_leaves_excluded_columns_of_related_unloaded(case: str) -> None:
    model, exclude, related_of, unloaded = RELOADED_RELATED[case]
    async with base_ormar_config.database:
        await seed_nested()
        loaded = await model.objects.get(id=1)
        related = related_of(await loaded.load_all(exclude=exclude))
        assert related._unloaded_fields() == unloaded
        row = await stored_row(related)
        await related.update()
        assert await stored_row(related) == row


@pytest.mark.asyncio
async def test_pickled_nested_model_with_changed_key_moves_its_row() -> None:
    async with base_ormar_config.database:
        await seed()
        author = await Author.objects.select_related("books").get(id=1)
        author.books[0].id = 5
        book = pickled(author).books[0]
        await book.update()
        assert sorted(book.id for book in await Book.objects.all()) == [2, 5]


@pytest.mark.asyncio
async def test_pickled_model_built_in_code_keeps_states_of_loaded_children() -> None:
    async with base_ormar_config.database:
        await seed()
        loaded = await Book.objects.exclude_fields(["year", "author"]).get(id=1)
        author = pickled(Author(id=3, name="C", books=[loaded, Book(title="new")]))
        assert [(book._unloaded_fields(), book.persisted) for book in author.books] == [
            ({"year"}, True),
            (NO_FIELDS, False),
        ]
        assert not author.persisted


@pytest.mark.asyncio
async def test_pickled_key_only_parent_stays_key_only() -> None:
    async with base_ormar_config.database:
        await seed()
        book = pickled(await Book.objects.get(id=1))
        assert book.author is not None
        assert (book.author.__pk_only__, book.author.persisted) == (True, False)


@pytest.mark.asyncio
async def test_pickled_key_only_children_stay_key_only() -> None:
    restored = pickled(Author(id=1, name="Ann", books=[1, 2]))
    assert [(book.pk, book.__pk_only__, book.persisted) for book in restored.books] == [
        (1, True, False),
        (2, True, False),
    ]


@pytest.mark.asyncio
async def test_pickled_nested_model_loaded_with_all_columns_is_persisted() -> None:
    async with base_ormar_config.database:
        await seed()
        author = pickled(await Book.objects.select_related("author").get(id=1)).author
        assert author._unloaded_fields() is NO_FIELDS
        assert author.persisted


@pytest.mark.asyncio
async def test_pickled_nested_model_upsert_updates_without_lookup() -> None:
    async with base_ormar_config.database:
        await seed()
        book = pickled(await Author.objects.select_related("books").get(id=1)).books[0]
        await Book.objects.delete(id=book.pk)
        # a model without a row would be looked up and inserted again
        await book.upsert()
        assert [book.id for book in await Book.objects.all()] == [2]


@pytest.mark.asyncio
async def test_pickled_nested_model_with_composite_key_keeps_its_state() -> None:
    async with base_ormar_config.database:
        await Badge.objects.delete(each=True)
        await Member.objects.delete(each=True)
        member = await Member(tenant_id=1, login="ann").save()
        await Badge(id=1, tenant_id=1, label="a", member=member).save()
        badge = await Badge.objects.select_related("member").get(id=1)
        restored = pickled(await Member.objects.select_related("badges").get())
        assert pickled(badge).member.persisted
        assert [
            (badge._unloaded_fields(), badge.persisted) for badge in restored.badges
        ] == [(NO_FIELDS, True)]


@pytest.mark.asyncio
async def test_state_pickled_without_nested_states_loads() -> None:
    async with base_ormar_config.database:
        await seed()
        book = (
            await Book.objects.select_related("author")
            .exclude_fields(["year", "author__bio"])
            .get(id=1)
        )
        state = book.__getstate__()
        del state["__ormar_nested__"]
        restored = Book.__new__(Book)
        restored.__setstate__(state)
        assert restored._unloaded_fields() == {"year"}
        assert restored.author is not None
        assert (restored.author._unloaded_fields(), restored.author.persisted) == (
            NO_FIELDS,
            False,
        )


@pytest.mark.asyncio
async def test_pickled_children_without_keys_keep_their_own_states() -> None:
    async with base_ormar_config.database:
        await seed()
        books = await Book.objects.exclude_fields("year").order_by("id").all()
        for book in books:
            book.pk = None
        restored = pickled(Author(id=9, name="H", books=books))
        assert [book._orm_persisted_key for book in restored.books] == [1, 2]
        await restored.books[0].delete()
        assert [book.id for book in await Book.objects.all()] == [2]


@pytest.mark.asyncio
async def test_pickled_unsaved_parents_keep_states_of_their_children() -> None:
    async with base_ormar_config.database:
        await seed_nested()
        await Review(id=2, text="r2", book=2, author=1).save()
        first = await Review.objects.exclude_fields("text").get(id=1)
        second = await Review.objects.exclude_fields(["text", "author"]).get(id=2)
        author = Author(
            id=7,
            name="C",
            books=[Book(title="x", reviews=[first]), Book(title="y", reviews=[second])],
        )
        restored = pickled(author)
        assert [book.reviews[0]._unloaded_fields() for book in restored.books] == [
            {"text"},
            {"text", "author"},
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize("excluded", [["year"], ["year", "author"], []])
async def test_pickled_list_with_a_row_twice_keeps_the_first_model(
    excluded: list[str],
) -> None:
    async with base_ormar_config.database:
        await seed()
        author = await Author.objects.get(id=1)
        first = await Book.objects.exclude_fields(excluded).get(id=1)
        # listed by hand, ``append()`` keeps a row once
        list.append(author.books, first)
        list.append(author.books, await Book.objects.get(id=1))
        row = await stored_row(first)
        (book,) = pickled(author).books
        assert book._unloaded_fields() == set(excluded) - {"author"}
        assert book.persisted
        await book.update()
        # NULL is not written to columns the first model was loaded without
        assert await stored_row(book) == row


@pytest.mark.asyncio
async def test_pickled_children_with_the_parent_in_their_key_keep_their_state() -> None:
    async with base_ormar_config.database:
        await Slot.objects.delete(each=True)
        await Shelf.objects.delete(each=True)
        shelf = await Shelf(id=1, name="s").save()
        await Slot(shelf=shelf, position=1, label="a").save()
        await Slot(shelf=shelf, position=2, label="b").save()
        loaded = (
            await Shelf.objects.select_related("slots")
            .exclude_fields("slots__label")
            .order_by("slots__position")
            .get(id=1)
        )
        restored = pickled(loaded)
        slots = restored.slots
        assert [(slot._unloaded_fields(), slot.persisted) for slot in slots] == [
            ({"label"}, True),
            ({"label"}, True),
        ]
        await slots[0].update()
        stored = await Slot.objects.order_by("position").all()
        assert [slot.label for slot in stored] == ["a", "b"]
