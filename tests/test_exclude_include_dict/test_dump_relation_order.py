import json
import os
import subprocess
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import ForwardRef, Optional

import pytest

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_authors")

    id: int = ormar.Integer(primary_key=True)


class Publisher(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_publishers")

    id: int = ormar.Integer(primary_key=True)


class Editor(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_editors")

    id: int = ormar.Integer(primary_key=True)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_tags")

    id: int = ormar.Integer(primary_key=True)


class BookTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_book_tags")

    id: int = ormar.Integer(primary_key=True)
    position: int = ormar.Integer(default=0)


BookRef = ForwardRef("Book")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_books")

    id: int = ormar.Integer(primary_key=True)
    author: Optional[Author] = ormar.ForeignKey(Author)
    title: str = ormar.String(max_length=100, default="")
    publisher: Optional[Publisher] = ormar.ForeignKey(Publisher)
    editor: Optional[Editor] = ormar.ForeignKey(Editor)
    tags = ormar.ManyToMany(Tag, through=BookTag)
    sequel = ormar.ForeignKey(BookRef, related_name="prequels")


Book.update_forward_refs()


class Review(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_reviews")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book)
    author: Optional[Author] = ormar.ForeignKey(Author)


class Release(ormar.Model):
    ormar_config = base_ormar_config.copy(abstract=True)

    editor: Optional[Editor] = ormar.ForeignKey(Editor)
    publisher: Optional[Publisher] = ormar.ForeignKey(Publisher)


class Album(Release):
    ormar_config = base_ormar_config.copy(tablename="order_albums")

    id: int = ormar.Integer(primary_key=True)
    author: Optional[Author] = ormar.ForeignKey(Author)


create_test_database = init_tests(base_ormar_config)


def make_book() -> Book:
    return Book(
        id=1,
        author=Author(id=1),
        publisher=Publisher(id=2),
        editor=Editor(id=3),
        sequel=Book(id=2),
        tags=[Tag(id=4)],
    )


def make_author() -> Author:
    author = Author(id=1)
    author.reviews.append(Review(id=5))
    author.books.append(Book(id=2))
    return author


def make_album() -> Album:
    return Album(
        id=1, author=Author(id=1), publisher=Publisher(id=2), editor=Editor(id=3)
    )


DUMPS: dict[str, Callable[[], list[str]]] = {
    "foreign-keys": lambda: list(make_book().model_dump()),
    "reverse-foreign-keys": lambda: list(make_author().model_dump()),
    "nested-reverse-foreign-key": lambda: list(make_author().model_dump()["books"][0]),
    "self-reference": lambda: list(make_book().model_dump()["sequel"]),
    "inherited": lambda: list(make_album().model_dump()),
    "include": lambda: list(
        make_book().model_dump(include={"id", "editor", "sequel", "author"})
    ),
    "exclude": lambda: list(make_book().model_dump(exclude={"publisher", "tags"})),
    "flatten": lambda: list(make_book().model_dump(flatten_fields={"publisher"})),
    "json": lambda: list(json.loads(make_book().model_dump_json())),
}

BOOK_KEYS = [
    "id",
    "title",
    "author",
    "publisher",
    "editor",
    "tags",
    "sequel",
    "prequels",
    "reviews",
]

EXPECTED_KEYS = {
    "foreign-keys": BOOK_KEYS,
    "reverse-foreign-keys": ["id", "books", "reviews", "albums"],
    "nested-reverse-foreign-key": [
        "id",
        "title",
        "publisher",
        "editor",
        "tags",
        "sequel",
        "prequels",
        "reviews",
    ],
    "self-reference": [
        "id",
        "title",
        "author",
        "publisher",
        "editor",
        "tags",
        "reviews",
    ],
    "inherited": ["id", "editor", "publisher", "author"],
    "include": ["id", "author", "editor", "sequel"],
    "exclude": ["id", "title", "author", "editor", "sequel", "prequels", "reviews"],
    "flatten": BOOK_KEYS,
    "json": BOOK_KEYS,
}


@pytest.mark.parametrize("case", list(DUMPS))
def test_relations_are_dumped_in_declaration_order(case: str):
    assert DUMPS[case]() == EXPECTED_KEYS[case]


def test_relations_are_dumped_in_declaration_order_as_json():
    assert make_book().model_dump_json(exclude={"tags", "prequels", "reviews"}) == (
        '{"id":1,"title":"","author":{"id":1,"reviews":[],"albums":[]},'
        '"publisher":{"id":2,"albums":[]},"editor":{"id":3,"albums":[]},'
        '"sequel":{"id":2,"title":"","author":null,"publisher":null,'
        '"editor":null,"tags":[],"reviews":[]}}'
    )


async def book_tag_keys() -> list[list[str]]:
    book = await Book.objects.select_related("tags").get()
    dump = book.model_dump()
    return [list(dump), list(dump["tags"][0])]


async def tag_book_keys() -> list[list[str]]:
    tag = await Tag.objects.select_related("books").get()
    dump = tag.model_dump()
    return [list(dump), list(dump["books"][0])]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query, expected",
    [
        pytest.param(book_tag_keys, [BOOK_KEYS, ["id", "booktag"]], id="book-tags"),
        pytest.param(
            tag_book_keys,
            [
                ["id", "books"],
                [
                    "id",
                    "title",
                    "author",
                    "publisher",
                    "editor",
                    "sequel",
                    "prequels",
                    "reviews",
                    "booktag",
                ],
            ],
            id="tag-books",
        ),
    ],
)
async def test_many_to_many_with_through_is_dumped_in_declaration_order(
    query: Callable[[], Awaitable[list[list[str]]]], expected: list[list[str]]
):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            tag = await Tag.objects.create(id=4)
            book = await Book.objects.create(id=1)
            await book.tags.add(tag, position=2)

            assert await query() == expected


@pytest.mark.parametrize("seed", ["0", "1", "2", "42", "123"])
def test_relation_order_does_not_depend_on_hash_seed(seed: str):
    script = (
        "import json; "
        "from tests.test_exclude_include_dict.test_dump_relation_order import DUMPS; "
        "print(json.dumps({case: dump() for case, dump in DUMPS.items()}))"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=Path(__file__).parents[2],
        env={**os.environ, "PYTHONHASHSEED": seed},
        capture_output=True,
        text=True,
        check=True,
    )

    assert json.loads(result.stdout.strip().splitlines()[-1]) == EXPECTED_KEYS


def test_relation_registered_after_a_dump_is_dumped():
    local_config = create_config()

    class Room(ormar.Model):
        ormar_config = local_config.copy(tablename="order_rooms")

        id: int = ormar.Integer(primary_key=True)

    class Shelf(ormar.Model):
        ormar_config = local_config.copy(tablename="order_shelves")

        id: int = ormar.Integer(primary_key=True)
        room: Optional[Room] = ormar.ForeignKey(Room)

    before = list(Shelf(id=1).model_dump())

    class Box(ormar.Model):
        ormar_config = local_config.copy(tablename="order_boxes")

        id: int = ormar.Integer(primary_key=True)
        shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="boxes")

    assert (before, list(Shelf(id=1).model_dump())) == (
        ["id", "room"],
        ["id", "room", "boxes"],
    )
