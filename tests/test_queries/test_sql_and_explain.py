from typing import Optional

import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sqx_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)
    extra: Optional[dict] = ormar.JSON(nullable=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sqx_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=20)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def library():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            ann = await Author.objects.create(name="Ann")
            await Book.objects.create(title="a1", author=ann)
            yield ann


@pytest.mark.asyncio
async def test_sql_writes_values_in(library) -> None:
    sql = Author.objects.filter(name="Ann", id__in=[1, 2]).order_by("-id").sql()
    assert "'Ann'" in sql
    assert "IN (1, 2)" in sql
    assert "DESC" in sql.upper()
    assert str(Author.objects.filter(name="Ann").order_by("-id")) == (
        Author.objects.filter(name="Ann").order_by("-id").sql()
    )


@pytest.mark.asyncio
async def test_sql_shows_annotations_and_limit(library) -> None:
    sql = Author.objects.annotate(written=ormar.Count("books")).limit(3).sql()
    assert "count(" in sql.lower()
    assert "LIMIT 3" in sql.upper()


@pytest.mark.asyncio
async def test_sql_keeps_parameters_it_cannot_write_in(library) -> None:
    sql = Author.objects.filter(extra={"a": 1}).sql()
    compared = sql.split("sqx_authors.extra = ")[1]
    assert not compared.startswith("'")
    assert "{" not in sql


@pytest.mark.asyncio
async def test_explain_returns_plan_rows(library) -> None:
    rows = await Author.objects.filter(name="Ann").explain()
    assert rows
    assert all(isinstance(row, dict) for row in rows)


@pytest.mark.asyncio
async def test_relation_proxy_sql_and_explain(library) -> None:
    ann = library
    assert "sqx_books" in ann.books.sql()
    assert await ann.books.explain()
