"""
Indexes with a method are created with it: BRIN on PostgreSQL and FULLTEXT on
MySQL. SQLite has no index methods, so there a dialect keyword of PostgreSQL
builds a plain index.
"""

import pytest
import sqlalchemy

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()

BACKEND = base_ormar_config.database.rules.backend_name
INDEXES = {
    "postgresql": [
        ormar.IndexColumns("published", method="brin"),
        ormar.IndexColumns("title"),
    ],
    "mysql": [
        ormar.IndexColumns("published"),
        ormar.IndexColumns("title", method="fulltext"),
    ],
    "sqlite": [
        ormar.IndexColumns("published", postgresql_using="brin"),
        ormar.IndexColumns("title"),
    ],
}


class Article(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="method_articles",
        constraints=INDEXES[BACKEND],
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
    assert indexes == EXPECTED_OPTIONS[BACKEND]


@pytest.mark.asyncio
async def test_rows_are_written_and_read_through_method_indexes() -> None:
    async with base_ormar_config.database:
        await Article.objects.create(published=2026, title="Index methods")
        article = await Article.objects.get(published=2026)
    assert article.title == "Index methods"
