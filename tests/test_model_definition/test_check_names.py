from enum import IntEnum

import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.schema import CreateTable

import ormar
from tests.settings import create_config

base_ormar_config = create_config()


class Level(IntEnum):
    LOW = 1
    HIGH = 2


@pytest.mark.parametrize(
    "convention", [{}, {"ck": "ck_%(table_name)s_%(constraint_name)s"}]
)
def test_checks_are_named_after_the_table_and_column(convention):
    metadata = sqlalchemy.MetaData(naming_convention=convention)

    class Named(ormar.Model):
        ormar_config = base_ormar_config.copy(metadata=metadata, tablename="named")

        id: int = ormar.Integer(primary_key=True)
        count: int = ormar.Integer(unsigned=True, name="total")
        level: Level = ormar.Enum(enum_class=Level, store_values=True)

    names = sorted(
        constraint.name
        for constraint in Named.ormar_config.table.constraints
        if isinstance(constraint, sqlalchemy.CheckConstraint)
    )
    assert names == ["ck_named_level_in", "ck_named_total_unsigned"]


class Long(ormar.Model):
    ormar_config = base_ormar_config.copy(
        metadata=sqlalchemy.MetaData(),
        tablename="organization_memberships_history_archive",
    )

    id: int = ormar.Integer(primary_key=True)
    notification_preference_level: Level = ormar.Enum(
        enum_class=Level, store_values=True
    )
    notification_preference_count: int = ormar.Integer(unsigned=True)


@pytest.mark.parametrize("dialect, limit", [(postgresql, 63), (mysql, 64)])
def test_long_check_names_are_truncated_to_the_identifier_limit(dialect, limit):
    ddl = str(CreateTable(Long.ormar_config.table).compile(dialect=dialect.dialect()))
    names = [line.split()[1] for line in ddl.splitlines() if "CHECK" in line]
    # MySQL has unsigned integers, so only the enum needs a check there
    assert len(set(names)) == len(names) == (1 if dialect is mysql else 2)
    assert all(len(name) <= limit for name in names)


def test_long_check_names_are_kept_on_sqlite():
    ddl = str(CreateTable(Long.ormar_config.table).compile(dialect=sqlite.dialect()))
    prefix = "ck_organization_memberships_history_archive_notification_preference"
    assert f"{prefix}_level_in CHECK" in ddl
    assert f"{prefix}_count_unsigned CHECK" in ddl
