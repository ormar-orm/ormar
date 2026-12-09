import copy
import json
import pickle
from collections.abc import Awaitable, Callable
from typing import Any, ForwardRef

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

TwigRef = ForwardRef("Twig")


class Twig(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nullable_self_twigs")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    parent = ormar.ForeignKey(TwigRef, nullable=True, related_name="twigs")


Twig.update_forward_refs()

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


def leaf_by_key() -> Node:
    return Node(name="leaf", parent=1)


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(leaf_by_key, id="init"),
        pytest.param(
            lambda: Node.model_validate({"name": "leaf", "parent": 1}),
            id="model-validate",
        ),
        pytest.param(
            lambda: Node.model_validate_json('{"name": "leaf", "parent": 1}'),
            id="model-validate-json",
        ),
        pytest.param(lambda: Node(name="leaf", parent={"id": 1}), id="init-dict"),
        pytest.param(
            lambda: Node(name="leaf", parent={"id": 1, "children": []}),
            id="init-dict-empty-back-reference",
        ),
        pytest.param(
            lambda: Node.model_validate({"name": "leaf", "parent": {"id": 1}}),
            id="model-validate-dict",
        ),
        pytest.param(
            lambda: Node.model_validate_json('{"name": "leaf", "parent": {"id": 1}}'),
            id="model-validate-json-dict",
        ),
        pytest.param(lambda: Node(**leaf_by_key().model_dump()), id="dump-init"),
        pytest.param(lambda: pickle.loads(pickle.dumps(leaf_by_key())), id="pickle"),
        pytest.param(lambda: copy.copy(leaf_by_key()), id="copy"),
        pytest.param(lambda: copy.deepcopy(leaf_by_key()), id="deepcopy"),
        pytest.param(lambda: leaf_by_key().model_copy(deep=True), id="model-copy"),
    ],
)
def test_required_self_reference_by_key(build: Callable[[], Node]):
    node = build()

    assert (node.parent.pk, node.parent.parent) == (1, None)


@pytest.mark.parametrize(
    "dump, expected",
    [
        pytest.param(
            lambda node: node.model_dump(),
            {"id": None, "name": "leaf", "parent": {"id": 1}, "children": []},
            id="model-dump",
        ),
        pytest.param(
            lambda node: json.loads(node.model_dump_json()),
            {"id": None, "name": "leaf", "parent": {"id": 1}, "children": []},
            id="model-dump-json",
        ),
    ],
)
def test_required_self_reference_by_key_dump(
    dump: Callable[[Node], Any], expected: Any
):
    assert dump(leaf_by_key()) == expected


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda: Twig(name="leaf", parent=1), id="init"),
        pytest.param(lambda: Twig(name="leaf", parent={"id": 1}), id="init-dict"),
        pytest.param(
            lambda: Twig.model_validate_json('{"name": "leaf", "parent": {"id": 1}}'),
            id="model-validate-json-dict",
        ),
        pytest.param(
            lambda: Twig(**Twig(name="leaf", parent=1).model_dump()), id="dump-init"
        ),
    ],
)
def test_nullable_self_reference_by_key(build: Callable[[], Twig]):
    twig = build()

    assert (twig.parent.pk, twig.parent.parent) == (1, None)


def test_required_self_reference_nested_model_by_key():
    node = Node(name="leaf", parent=Node(id=1, name="root", parent=2))

    assert (node.parent.parent.pk, node.parent.parent.parent) == (2, None)


@pytest.mark.parametrize(
    "build, path, expected",
    [
        pytest.param(lambda: Chicken(egg=1), ("egg", "id"), 1, id="chicken-egg"),
        pytest.param(
            lambda: Chicken(egg=1),
            ("egg", "chicken", "id"),
            -1,
            id="chicken-egg-placeholder",
        ),
        pytest.param(
            lambda: Chicken(egg=1),
            ("egg", "chicken", "egg"),
            None,
            id="chicken-egg-placeholder-unset",
        ),
        pytest.param(
            lambda: Chicken(egg={"id": 1}),
            ("egg", "chicken", "id"),
            -1,
            id="chicken-egg-dict-placeholder",
        ),
        pytest.param(lambda: Egg(chicken=2), ("chicken", "id"), 2, id="egg-chicken"),
        pytest.param(
            lambda: Egg(chicken=2),
            ("chicken", "egg", "id"),
            -1,
            id="egg-chicken-placeholder",
        ),
        pytest.param(
            lambda: Egg(chicken=2),
            ("chicken", "egg", "chicken"),
            None,
            id="egg-chicken-placeholder-unset",
        ),
    ],
)
def test_required_relation_cycle_by_key(
    build: Callable[[], ormar.Model], path: tuple[str, ...], expected: Any
):
    value: Any = build()
    for field_name in path:
        value = getattr(value, field_name)

    assert value == expected


async def leaf_loaded_by_key() -> tuple[Any, ...]:
    leaf = await Node.objects.get(name="leaf")
    return leaf.parent.pk, leaf.parent.parent


async def leaf_with_parent() -> tuple[Any, ...]:
    leaf = await Node.objects.select_related("parent").get(name="leaf")
    return leaf.parent.name, leaf.parent.parent.pk


async def leaf_with_grandparent() -> tuple[Any, ...]:
    leaf = await Node.objects.select_related("parent__parent").get(name="leaf")
    return leaf.parent.name, leaf.parent.parent.name, leaf.parent.parent.parent.pk


async def root_loaded_by_key() -> tuple[Any, ...]:
    root = await Node.objects.get(name="root")
    return root.parent.pk, root.parent.parent


async def root_with_children() -> tuple[Any, ...]:
    root = await Node.objects.select_related("children").get(name="root")
    return tuple(sorted(child.name for child in root.children))


async def root_with_prefetched_children() -> tuple[Any, ...]:
    root = await Node.objects.prefetch_related("children").get(name="root")
    return tuple(sorted(child.name for child in root.children))


async def loaded_parent_of_leaf() -> tuple[Any, ...]:
    leaf = await Node.objects.get(name="leaf")
    await leaf.parent.load()
    return leaf.parent.name, leaf.parent.parent.pk


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query, expected",
    [
        pytest.param(leaf_loaded_by_key, (1, None), id="get"),
        pytest.param(leaf_with_parent, ("root", 1), id="select-related-parent"),
        pytest.param(
            leaf_with_grandparent,
            ("root", "root", 1),
            id="select-related-parent-parent",
        ),
        pytest.param(root_loaded_by_key, (1, None), id="row-referencing-itself"),
        pytest.param(
            root_with_children, ("leaf", "root"), id="select-related-children"
        ),
        pytest.param(
            root_with_prefetched_children,
            ("leaf", "root"),
            id="prefetch-related-children",
        ),
        pytest.param(loaded_parent_of_leaf, ("root", 1), id="load-parent"),
    ],
)
async def test_required_self_reference_loads_from_db(
    query: Callable[[], Awaitable[tuple[Any, ...]]], expected: tuple[Any, ...]
):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Node.objects.create(id=1, name="root", parent=1)
            await Node.objects.create(id=2, name="leaf", parent=root)

            assert await query() == expected


@pytest.mark.asyncio
async def test_required_relation_cycle_loads_from_db():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Chicken.objects.create(id=1, egg=1)
            await Egg.objects.create(id=1, chicken=1)

            chicken = await Chicken.objects.select_related("egg").get()

            assert (chicken.egg.pk, chicken.egg.chicken.pk) == (1, 1)
