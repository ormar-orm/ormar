import os
import subprocess
import sys
from pathlib import Path
from typing import Optional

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


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_books")

    id: int = ormar.Integer(primary_key=True)
    author: Optional[Author] = ormar.ForeignKey(Author)
    title: str = ormar.String(max_length=100, default="")
    publisher: Optional[Publisher] = ormar.ForeignKey(Publisher)
    editor: Optional[Editor] = ormar.ForeignKey(Editor)


create_test_database = init_tests(base_ormar_config)

EXPECTED_KEYS = ["id", "title", "author", "publisher", "editor"]


def make_book() -> Book:
    return Book(
        id=1, author=Author(id=1), publisher=Publisher(id=2), editor=Editor(id=3)
    )


def test_relations_are_dumped_in_declaration_order():
    book = make_book()

    assert list(book.model_dump()) == EXPECTED_KEYS
    assert book.model_dump_json() == (
        '{"id":1,"title":"","author":{"id":1},"publisher":{"id":2},"editor":{"id":3}}'
    )


def test_relation_order_does_not_depend_on_hash_seed():
    root = Path(__file__).parents[2]
    script = (
        "from tests.test_exclude_include_dict.test_dump_relation_order "
        "import make_book; print(list(make_book().model_dump()))"
    )
    outputs = set()
    for seed in ("0", "2", "42"):
        result = subprocess.run(
            [sys.executable, "-c", script],
            cwd=root,
            env={**os.environ, "PYTHONHASHSEED": seed},
            capture_output=True,
            text=True,
            check=True,
        )
        outputs.add(result.stdout.strip().splitlines()[-1])

    assert outputs == {str(EXPECTED_KEYS)}
