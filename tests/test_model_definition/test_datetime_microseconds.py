import datetime
from typing import Optional

import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.schema import CreateTable

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Reading(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dtm_readings")

    id: int = ormar.Integer(primary_key=True)
    taken_at: datetime.datetime = ormar.DateTime()
    taken_at_tz: Optional[datetime.datetime] = ormar.DateTime(
        timezone=True, nullable=True
    )
    clock: datetime.time = ormar.Time()
    created: Optional[datetime.datetime] = ormar.DateTime(
        server_default=sqlalchemy.func.now(), nullable=True
    )


create_test_database = init_tests(base_ormar_config)

TAKEN_AT = datetime.datetime(2026, 12, 19, 10, 0, 0, 700001)
CLOCK = datetime.time(10, 0, 0, 600000)


def column_ddl(dialect: sqlalchemy.Dialect) -> str:
    """CREATE TABLE of the readings on a dialect."""
    return str(CreateTable(Reading.ormar_config.table).compile(dialect=dialect))


def server_dialect(
    server_version_info: tuple[int, ...], is_mariadb: bool = False
) -> sqlalchemy.Dialect:
    """
    MySQL dialect that knows its server version, as it does once connected.

    SQLAlchemy 2.0 brackets a function server default only when it knows the
    server supports it (MySQL 8.0.13+, MariaDB 10.2.1+); an unconnected dialect
    has no version and leaves the brackets out. SQLAlchemy 2.1 brackets it
    unless a connection reports an older server, so with a version set by hand
    the DDL is the same on both.

    Example::

        column_ddl(dialect=server_dialect(server_version_info=(8, 0, 46)))
        # -> "... created DATETIME(6) DEFAULT (now()) ..."
        column_ddl(dialect=mysql.dialect())
        # -> "... created DATETIME(6) DEFAULT now() ..." on SQLAlchemy 2.0

    :param server_version_info: version of the database server
    :type server_version_info: tuple[int, ...]
    :param is_mariadb: whether the server is MariaDB
    :type is_mariadb: bool
    :return: the MySQL dialect with the server version set
    :rtype: sqlalchemy.Dialect
    """
    dialect = mysql.dialect(is_mariadb=is_mariadb)
    dialect.server_version_info = server_version_info
    return dialect


@pytest.mark.parametrize(
    "dialect",
    [
        pytest.param(server_dialect(server_version_info=(8, 0, 46)), id="mysql"),
        pytest.param(
            server_dialect(server_version_info=(10, 11, 0), is_mariadb=True),
            id="mariadb",
        ),
    ],
)
def test_mysql_columns_keep_microseconds(dialect: sqlalchemy.Dialect) -> None:
    ddl = column_ddl(dialect=dialect)

    assert "taken_at DATETIME(6) NOT NULL" in ddl
    assert "taken_at_tz DATETIME(6)" in ddl
    assert "clock TIME(6) NOT NULL" in ddl
    assert "created DATETIME(6) DEFAULT (now())" in ddl


@pytest.mark.parametrize(
    "dialect, expected",
    [
        pytest.param(
            postgresql.dialect(),
            ("taken_at TIMESTAMP WITHOUT TIME ZONE", "clock TIME WITHOUT TIME ZONE"),
            id="postgresql",
        ),
        pytest.param(
            sqlite.dialect(), ("taken_at DATETIME", "clock TIME"), id="sqlite"
        ),
    ],
)
def test_other_databases_keep_their_columns(
    dialect: sqlalchemy.Dialect, expected: tuple[str, str]
) -> None:
    ddl = column_ddl(dialect=dialect)

    assert all(column in ddl for column in expected)


@pytest.mark.asyncio
async def test_saved_values_keep_microseconds() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Reading.objects.create(id=1, taken_at=TAKEN_AT, clock=CLOCK)

            reading = await Reading.objects.get(id=1)

            assert (reading.taken_at, reading.clock) == (TAKEN_AT, CLOCK)


@pytest.mark.asyncio
async def test_filter_by_the_saved_value_finds_the_row() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Reading.objects.create(id=1, taken_at=TAKEN_AT, clock=CLOCK)

            assert await Reading.objects.filter(taken_at=TAKEN_AT).count() == 1
            assert await Reading.objects.filter(clock=CLOCK).count() == 1
            assert (
                await Reading.objects.filter(
                    taken_at__gt=TAKEN_AT - datetime.timedelta(microseconds=1)
                ).count()
                == 1
            )
