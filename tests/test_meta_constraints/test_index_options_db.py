"""
Indexes with a method are created on every backend: with the method where the
backend has it (BRIN on PostgreSQL, FULLTEXT on MySQL), as a plain index on
the others.
"""

import pytest
import sqlalchemy

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Article(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="method_articles",
        constraints=[
            ormar.IndexColumns("published", method="brin"),
            ormar.IndexColumns("title", method="fulltext"),
        ],
    )

    id: int = ormar.Integer(primary_key=True)
    published: int = ormar.Integer()
    title: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)

EXPECTED_OPTIONS = {
    "postgresql": {
        "ix_method_articles_published": {"postgresql_using": "brin"},
        "ix_method_articles_title": {},
    },
    "mysql": {
        "ix_method_articles_published": {},
        "ix_method_articles_title": {"mysql_prefix": "FULLTEXT"},
    },
    "sqlite": {
        "ix_method_articles_published": {},
        "ix_method_articles_title": {},
    },
}


def reflected_indexes(sync_connection: sqlalchemy.Connection) -> dict[str, dict]:
    indexes = sqlalchemy.inspect(sync_connection).get_indexes("method_articles")
    return {
        str(index["name"]): {
            key: value
            for key, value in (index.get("dialect_options") or {}).items()
            if key in ("postgresql_using", "mysql_prefix")
        }
        for index in indexes
    }


@pytest.mark.asyncio
async def test_indexes_use_the_method_of_the_backend() -> None:
    async with base_ormar_config.engine.connect() as connection:
        indexes = await connection.run_sync(reflected_indexes)
        dialect_name = connection.dialect.name
    assert indexes == EXPECTED_OPTIONS[dialect_name]


@pytest.mark.asyncio
async def test_rows_are_written_and_read_through_method_indexes() -> None:
    async with base_ormar_config.database:
        await Article.objects.create(published=2026, title="Index methods")
        article = await Article.objects.get(published=2026)
    assert article.title == "Index methods"
