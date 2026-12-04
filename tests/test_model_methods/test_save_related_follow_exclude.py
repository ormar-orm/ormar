from typing import Optional

import pytest

import ormar
from tests.lifespan import init_tests
from tests.relation_maps import relation_map_to_dict
from tests.settings import create_config

base_ormar_config = create_config()


class Publisher(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tree_writes_publishers")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Writer(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tree_writes_writers")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    publisher: Optional[Publisher] = ormar.ForeignKey(Publisher)


class Novel(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tree_writes_novels")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    writer: Optional[Writer] = ormar.ForeignKey(Writer)


create_test_database = init_tests(base_ormar_config)


@pytest.mark.asyncio
async def test_save_related_with_exclude_keeps_the_default_map():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            publisher = await Publisher.objects.create(name="Pub")
            writer = await Writer.objects.create(name="Ann", publisher=publisher)
            novel = await Novel.objects.create(title="Book", writer=writer)
            tree = relation_map_to_dict(relation_map=Novel._default_relation_map())

            novel.writer.name = "Bob"
            novel.writer.publisher.name = "Other"
            count = await novel.save_related(follow=True, exclude={"writer"})

            assert count == 0
            assert (
                relation_map_to_dict(relation_map=Novel._default_relation_map()) == tree
            )
            assert (await Writer.objects.get(id=writer.id)).name == "Ann"

            count = await novel.save_related(
                follow=True, exclude={"writer": {"publisher"}}
            )

            assert count == 0
            assert (
                relation_map_to_dict(relation_map=Novel._default_relation_map()) == tree
            )

            count = await novel.save_related(follow=True)
            assert count == 2
            assert (await Publisher.objects.get(id=publisher.id)).name == "Other"
