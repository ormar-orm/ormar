"""
``save_related()`` writes only the through model columns a many to many child
was loaded with: a column left out by ``exclude_fields()`` or ``fields()``
keeps the value of its row, and a new link gets the default of the column.
"""

import copy
import pickle
from typing import Any, Awaitable, Callable, NamedTuple, Optional

import pytest
from pydantic import ValidationError

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_link_tags")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class BookTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_link_book_tags")

    id: int = ormar.Integer(primary_key=True)
    weight: int = ormar.Integer(default=3, nullable=False)
    rank: Optional[int] = ormar.Integer(default=4, nullable=True)
    note: Optional[str] = ormar.String(max_length=50, nullable=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_link_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50)
    tags = ormar.ManyToMany(Tag, through=BookTag, related_name="books")


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_link_labels")

    id: int = ormar.Integer(primary_key=True)


class BoxLabel(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_link_box_labels")

    id: int = ormar.Integer(primary_key=True)
    side: str = ormar.String(max_length=10)


class Box(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unloaded_link_boxes")

    id: int = ormar.Integer(primary_key=True)
    labels = ormar.ManyToMany(Label, through=BoxLabel, related_name="boxes")


create_test_database = init_tests(base_ormar_config)


class StoredLink(NamedTuple):
    """
    Values of a through model row.
    """

    weight: int
    rank: Optional[int]
    note: Optional[str]


STORED = StoredLink(weight=7, rank=8, note="n")
DEFAULTS = StoredLink(weight=3, rank=4, note=None)


async def seed() -> None:
    """
    Stores two books, the first one linked to a tag with ``STORED`` values.
    """
    await BookTag.objects.delete(each=True)
    await Book.objects.delete(each=True)
    await Tag.objects.delete(each=True)
    tag = await Tag.objects.create(id=1, name="news")
    book = await Book.objects.create(id=1, title="linked")
    await Book.objects.create(id=2, title="other")
    await book.tags.add(tag, **STORED._asdict())


async def stored_link(book_id: int) -> StoredLink:
    """
    :param book_id: key of the book
    :type book_id: int
    :return: values of the only through row of the book
    :rtype: StoredLink
    """
    link = await BookTag.objects.get(book=book_id)
    return StoredLink(weight=link.weight, rank=link.rank, note=link.note)


LOADS: dict[str, Callable[[], Any]] = {
    "select_related": lambda: Book.objects.select_related("tags").exclude_fields(
        ["booktag__weight", "booktag__rank", "booktag__note"]
    ),
    "nested_exclude": lambda: Book.objects.select_related("tags").exclude_fields(
        {"tags": {"booktag": {"weight", "rank", "note"}}}
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("load", LOADS)
async def test_save_related_keeps_unloaded_through_columns(load: str) -> None:
    async with base_ormar_config.database:
        await seed()
        book = await LOADS[load]().get(id=1)
        assert book.tags[0].booktag._unloaded_fields() >= {"weight", "rank", "note"}
        await book.save_related(save_all=True)
        assert await stored_link(book_id=1) == STORED


async def load_through_own_queryset() -> Book:
    """
    :return: the linked book, its tags read by the queryset of the relation
    :rtype: Book
    """
    book = await Book.objects.get(id=1)
    await book.tags.exclude_fields(
        ["booktag__weight", "booktag__rank", "booktag__note"]
    ).all()
    return book


async def reload_without_through_columns() -> Book:
    """
    :return: the linked book, reloaded with its tags by ``load_all()``
    :rtype: Book
    """
    book = await Book.objects.get(id=1)
    return await book.load_all(
        exclude=["tags__booktag__weight", "tags__booktag__rank", "tags__booktag__note"]
    )


OTHER_LOADS: dict[str, Callable[[], Awaitable[ormar.Model]]] = {
    # prefetched tags carry no through model
    "prefetch_related": lambda: (
        Book.objects.prefetch_related("tags")
        .exclude_fields(["booktag__weight", "booktag__rank", "booktag__note"])
        .get(id=1)
    ),
    "fields": lambda: (
        Book.objects.select_related("tags")
        .fields(["id", "title", "tags__id", "tags__name", "booktag__id"])
        .get(id=1)
    ),
    "own_queryset": load_through_own_queryset,
    "load_all": reload_without_through_columns,
    "other_side": lambda: (
        Tag.objects.select_related("books")
        .exclude_fields(["booktag__weight", "booktag__rank", "booktag__note"])
        .get(id=1)
    ),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("load", OTHER_LOADS)
async def test_link_loaded_in_other_ways_keeps_its_values(load: str) -> None:
    async with base_ormar_config.database:
        await seed()
        loaded = await OTHER_LOADS[load]()
        await loaded.save_related(save_all=True)
        assert await stored_link(book_id=1) == STORED


@pytest.mark.asyncio
@pytest.mark.parametrize("load", LOADS)
async def test_new_link_gets_defaults_of_unloaded_through_columns(load: str) -> None:
    async with base_ormar_config.database:
        await seed()
        tag = (await LOADS[load]().get(id=1)).tags[0]
        other = await Book.objects.get(id=2)
        other.tags.append(tag)
        await other.save_related()
        assert await stored_link(book_id=2) == DEFAULTS
        assert await stored_link(book_id=1) == STORED


@pytest.mark.asyncio
async def test_new_link_of_a_reloaded_tag_gets_the_defaults() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await reload_without_through_columns()
        other = await Book.objects.get(id=2)
        other.tags.append(book.tags[0])
        await other.save_related()
        assert await stored_link(book_id=2) == DEFAULTS
        assert await stored_link(book_id=1) == STORED


@pytest.mark.asyncio
async def test_new_link_keeps_loaded_through_columns() -> None:
    async with base_ormar_config.database:
        await seed()
        book = (
            await Book.objects.select_related("tags")
            .exclude_fields("booktag__weight")
            .get(id=1)
        )
        other = await Book.objects.get(id=2)
        other.tags.extend(book.tags)
        await other.save_related()
        assert await stored_link(book_id=2) == STORED._replace(weight=3)


@pytest.mark.asyncio
async def test_unloaded_through_column_assigned_before_save_is_written() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await LOADS["select_related"]().get(id=1)
        book.tags[0].booktag.weight = 9
        book.tags[0].booktag.note = None
        await book.save_related(save_all=True)
        assert await stored_link(book_id=1) == StoredLink(weight=9, rank=8, note=None)


COPIES: dict[str, Callable[[Book], Book]] = {
    "deepcopy": copy.deepcopy,
    "copy": copy.copy,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("rebuild", COPIES)
async def test_copied_model_keeps_unloaded_through_columns(rebuild: str) -> None:
    async with base_ormar_config.database:
        await seed()
        book = COPIES[rebuild](await LOADS["select_related"]().get(id=1))
        await book.save_related(save_all=True)
        assert await stored_link(book_id=1) == STORED


@pytest.mark.asyncio
async def test_pickled_model_keeps_unloaded_nullable_through_columns() -> None:
    async with base_ormar_config.database:
        await seed()
        book = (
            await Book.objects.select_related("tags")
            .exclude_fields(["booktag__rank", "booktag__note"])
            .get(id=1)
        )
        await pickle.loads(pickle.dumps(book)).save_related(save_all=True)
        assert await stored_link(book_id=1) == STORED


@pytest.mark.asyncio
async def test_new_link_without_a_required_through_column_raises() -> None:
    async with base_ormar_config.database:
        label = await Label.objects.create(id=1)
        box = await Box.objects.create(id=1)
        await box.labels.add(label, side="left")
        box = (
            await Box.objects.select_related("labels")
            .exclude_fields("boxlabel")
            .get(id=1)
        )
        await box.save_related(save_all=True)
        other = await Box.objects.create(id=2)
        other.labels.append(box.labels[0])
        with pytest.raises(ValidationError, match="side"):
            await other.save_related()
        links = await BoxLabel.objects.all()
        assert [(link.box.pk, link.side) for link in links] == [(1, "left")]
