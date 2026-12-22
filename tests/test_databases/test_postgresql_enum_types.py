from enum import Enum

import pytest
import sqlalchemy

import ormar
from tests.lifespan import init_tests
from tests.settings import DATABASE_URL, create_config

base_ormar_config = create_config()

pytestmark = pytest.mark.skipif(
    not DATABASE_URL.startswith("postgresql"),
    reason="named enum types are PostgreSQL types",
)


class PgColor(str, Enum):
    RED = "r"
    BLUE = "b"


class PgPaint(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pg_enum_paints")

    id: int = ormar.Integer(primary_key=True)
    by_name: PgColor = ormar.Enum(enum_class=PgColor)
    by_value: PgColor = ormar.Enum(
        enum_class=PgColor, store_values=True, enum_name="pgcolor_values"
    )


create_test_database = init_tests(base_ormar_config)


@pytest.mark.asyncio
async def test_each_type_name_is_a_type_with_its_labels():
    async with base_ormar_config.database:
        async with base_ormar_config.database.connection() as connection:
            types = await connection.execute(
                sqlalchemy.text(
                    "SELECT t.typname, e.enumlabel FROM pg_type t "
                    "JOIN pg_enum e ON e.enumtypid = t.oid "
                    "WHERE t.typname IN ('pgcolor', 'pgcolor_values') "
                    "ORDER BY t.typname, e.enumsortorder"
                )
            )
            assert [tuple(row) for row in types.fetchall()] == [
                ("pgcolor", "RED"),
                ("pgcolor", "BLUE"),
                ("pgcolor_values", "r"),
                ("pgcolor_values", "b"),
            ]
