from typing import ForwardRef

import pytest

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()

NodeRef = ForwardRef("Node")


class Node(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="required_self_nodes")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    parent = ormar.ForeignKey(NodeRef, nullable=False, related_name="children")


Node.update_forward_refs()

EggRef = ForwardRef("Egg")


class Chicken(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="required_cycle_chickens")

    id: int = ormar.Integer(primary_key=True)
    egg = ormar.ForeignKey(
        EggRef, nullable=False, related_name="chickens", db_constraint=False
    )


class Egg(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="required_cycle_eggs")

    id: int = ormar.Integer(primary_key=True)
    chicken = ormar.ForeignKey(
        Chicken, nullable=False, related_name="eggs", db_constraint=False
    )


Chicken.update_forward_refs()


create_test_database = init_tests(base_ormar_config)


def test_required_self_reference_by_key():
    node = Node(name="leaf", parent=1)

    assert node.parent.pk == 1
    assert node.parent.parent is None


def test_required_relation_cycle_by_key():
    chicken = Chicken(egg=1)
    egg = Egg(chicken=2)

    assert chicken.egg.pk == 1
    assert chicken.egg.chicken.pk == -1
    assert chicken.egg.chicken.egg is None
    assert egg.chicken.pk == 2
    assert egg.chicken.egg.pk == -1
    assert egg.chicken.egg.chicken is None


@pytest.mark.asyncio
async def test_required_self_reference_loads_from_db():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Node.objects.create(id=1, name="root", parent=1)
            await Node.objects.create(id=2, name="leaf", parent=root)

            leaf = await Node.objects.get(name="leaf")
            assert leaf.parent.pk == 1

            leaf = await Node.objects.select_related("parent").get(name="leaf")
            assert leaf.parent.name == "root"
            assert leaf.parent.parent.pk == 1
