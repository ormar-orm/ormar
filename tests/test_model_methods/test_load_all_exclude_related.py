import gc
import weakref
from typing import ForwardRef, Optional

import pytest

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config().copy(not_null_defaults=True)


def first_edition() -> int:
    return 1


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="la_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    rank: int = ormar.Integer(default=0)
    nick: Optional[str] = ormar.String(max_length=100, nullable=True)


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="la_profiles")

    id: int = ormar.Integer(primary_key=True)
    bio: str = ormar.String(max_length=100, default="-")
    author: Optional[Author] = ormar.OneToOne(Author, related_name="profile")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="la_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    pages: int = ormar.Integer(default=1)
    note: Optional[str] = ormar.String(max_length=100, nullable=True)
    edition: int = ormar.Integer(default=first_edition, nullable=False)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")


class BookTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="la_books_tags")

    id: int = ormar.Integer(primary_key=True)
    weight: int = ormar.Integer(default=5)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="la_tags")

    id: int = ormar.Integer(primary_key=True)
    label: str = ormar.String(max_length=100)
    color: str = ormar.String(max_length=20, default="red")
    books = ormar.ManyToMany(Book, through=BookTag, related_name="tags")


class Node(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="la_nodes")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    level: int = ormar.Integer(default=0)
    parent = ormar.ForeignKey(ForwardRef("Node"), related_name="children")


Node.update_forward_refs()

create_test_database = init_tests(base_ormar_config)


def refers_to(reference, model) -> bool:
    """A weak back-reference reads the attributes of the very model."""
    marker = object()
    model.__dict__["_identity_marker"] = marker
    try:
        return reference.__dict__.get("_identity_marker") is marker
    finally:
        del model.__dict__["_identity_marker"]


async def create_library() -> tuple[Author, Book, Tag]:
    author = await Author.objects.create(name="Ann", rank=3, nick="a")
    await Profile.objects.create(bio="hi", author=author)
    book = await Book.objects.create(title="Dune", pages=9, note="n", author=author)
    tag = await Tag.objects.create(label="sf", color="blue")
    await tag.books.add(book, weight=7)
    return author, book, tag


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exclude, read",
    [
        pytest.param(
            "books__pages", lambda author: author.books[0].pages, id="reverse"
        ),
        pytest.param(
            "books__note", lambda author: author.books[0].note, id="reverse-nullable"
        ),
        pytest.param(
            "books__edition",
            lambda author: author.books[0].edition,
            id="reverse-callable-default",
        ),
        pytest.param(
            "profile__bio", lambda author: author.profile.bio, id="one-to-one"
        ),
    ],
)
async def test_excluded_field_of_related_model_reads_none(exclude, read):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            author, _, _ = await create_library()
            await author.load_all(exclude=exclude)
            assert read(author) is None
            assert refers_to(author.books[0].author, author)
            assert refers_to(author.profile.author, author)
            assert author.rank == 3


@pytest.mark.asyncio
async def test_excluded_field_of_forward_relation_reads_none():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            _, book, _ = await create_library()
            await book.load_all(exclude="author__rank")
            assert book.author.rank is None
            assert book.author.name == "Ann"
            assert refers_to(book.author.books[0], book)


@pytest.mark.asyncio
async def test_excluded_field_of_many_to_many_keeps_through_model():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            _, _, tag = await create_library()
            await tag.load_all(exclude="books__pages")
            assert tag.books[0].pages is None
            assert tag.books[0].title == "Dune"
            assert tag.books[0].booktag.weight == 7
            assert refers_to(tag.books[0].tags[0], tag)


@pytest.mark.asyncio
async def test_follow_with_excluded_nested_field():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            _, _, tag = await create_library()
            await tag.load_all(
                follow=True, follow_reverse=2, exclude="books__author__rank"
            )
            assert tag.books[0].author.rank is None
            assert tag.books[0].author.name == "Ann"


@pytest.mark.asyncio
async def test_self_reference_with_excluded_field():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Node.objects.create(name="root", level=1)
            await Node.objects.create(name="leaf", level=2, parent=root)
            await root.load_all(exclude="children__level")
            assert root.children[0].level is None
            assert refers_to(root.children[0].parent, root)


@pytest.mark.asyncio
async def test_loaded_copy_is_freed_without_the_cyclic_gc(monkeypatch):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            author, _, _ = await create_library()
            loaded = []
            original_get = ormar.QuerySet.get

            async def tracking_get(queryset, *args, **kwargs):
                instance = await original_get(queryset, *args, **kwargs)
                loaded.append(weakref.ref(instance))
                return instance

            monkeypatch.setattr(ormar.QuerySet, "get", tracking_get)
            gc.collect()
            gc.disable()
            try:
                await author.load_all(exclude="books__pages")
                assert loaded[0]() is None
            finally:
                gc.enable()
            assert refers_to(author.books[0].author, author)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "exclude",
    [pytest.param(None, id="all"), pytest.param("books__pages", id="related")],
)
async def test_load_all_marks_the_model_and_its_relations_saved(exclude):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_library()
            author = await Author.objects.get()
            author.nick = "b"
            await author.load_all(exclude=exclude)
            assert author.saved
            assert [book.saved for book in author.books] == [True]
            assert author.profile.saved


@pytest.mark.asyncio
async def test_load_all_keeps_unsaved_when_an_excluded_field_keeps_its_value():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_library()
            author = await Author.objects.get()
            author.rank = 5
            await author.load_all(exclude="rank")
            assert author.rank == 5
            assert not author.saved


@pytest.mark.asyncio
async def test_load_all_keeps_saved_when_an_excluded_field_keeps_a_saved_value():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_library()
            author = await Author.objects.get()
            await author.load_all(exclude="rank")
            assert author.rank == 3
            assert author.saved
            assert await author.save_related() == 0


@pytest.mark.asyncio
async def test_save_related_after_load_all_writes_nothing():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            _, book, tag = await create_library()
            stale = await Book.objects.get(id=book.id)
            await stale.load_all()
            await book.tags.remove(tag)
            assert await stale.save_related(follow=True) == 0
            assert await BookTag.objects.count() == 0
