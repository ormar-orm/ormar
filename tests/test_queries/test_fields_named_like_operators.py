from typing import Optional

import pytest
import pytest_asyncio

import ormar
from ormar.exceptions import QueryDefinitionError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()

OPERATOR_NAMES = ["range", "regex", "iregex", "not_in", "contained_by", "in", "gt"]


def models_keyed_by(name):
    """
    Build a model whose primary key and another field are named like operators,
    a child of it and a model linked to it.

    :param name: name of the primary key
    :type name: str
    :return: the model, its child and the linked model
    :rtype: tuple[type[Model], type[Model], type[Model]]
    """
    number = OPERATOR_NAMES.index(name)
    prefix = f"o{number}"
    owner = type(
        f"Own{number}",
        (ormar.Model,),
        {
            "__module__": __name__,
            "__qualname__": f"Own{number}",
            "__annotations__": {name: int, "lt": str},
            "ormar_config": base_ormar_config.copy(tablename=f"{prefix}_own"),
            name: ormar.Integer(primary_key=True),
            "lt": ormar.String(max_length=10, unique=True),
        },
    )
    child = type(
        f"Kid{number}",
        (ormar.Model,),
        {
            "__module__": __name__,
            "__qualname__": f"Kid{number}",
            "__annotations__": {"id": int, name: Optional[owner]},
            "ormar_config": base_ormar_config.copy(tablename=f"{prefix}_kid"),
            "id": ormar.Integer(primary_key=True),
            name: ormar.ForeignKey(owner, related_name="children", nullable=True),
        },
    )
    label = type(
        f"Lab{number}",
        (ormar.Model,),
        {
            "__module__": __name__,
            "__qualname__": f"Lab{number}",
            "__annotations__": {"id": int},
            "ormar_config": base_ormar_config.copy(tablename=f"{prefix}_lab"),
            "id": ormar.Integer(primary_key=True),
            "owners": ormar.ManyToMany(owner, related_name="labels"),
        },
    )
    return owner, child, label


MODELS = {name: models_keyed_by(name=name) for name in OPERATOR_NAMES}

create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(params=OPERATOR_NAMES)
async def rows(request):
    name = request.param
    owner_cls, child_cls, label_cls = MODELS[name]
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            owner = await owner_cls.objects.create(**{name: 3, "lt": "a"})
            await owner_cls.objects.create(**{name: 4, "lt": "b"})
            child = await child_cls.objects.create(**{"id": 1, name: owner})
            label = await label_cls.objects.create(id=1)
            yield name, owner, child, label


@pytest.mark.asyncio
async def test_rows_are_found_by_the_key(rows):
    name, owner, child, label = rows
    owners, children = type(owner).objects, type(child).objects
    assert (await owners.get(pk=3)).lt == "a"
    assert [row.lt for row in await owners.filter(pk__in=[4]).all()] == ["b"]
    assert await children.filter(**{f"{name}__pk": 3}).count() == 1
    assert await children.filter(**{f"{name}__exact": owner}).count() == 1
    assert await children.filter(**{f"{name}__pk": 4}).count() == 0
    await owner.load()
    assert owner.lt == "a"


@pytest.mark.asyncio
async def test_relations_are_read_and_changed(rows):
    name, owner, child, label = rows
    assert [row.id for row in await owner.children.all()] == [1]
    loaded = await type(owner).objects.prefetch_related("children").get(pk=3)
    assert [row.id for row in loaded.children] == [1]
    await label.owners.add(owner)
    assert await label.owners.filter(lt__exact="a").count() == 1
    assert await owner.labels.count() == 1
    await label.owners.remove(owner)
    assert await label.owners.count() == 0
    await owner.children.remove(child)
    assert await owner.children.count() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("keep_reversed, left", [(True, 1), (False, 0)])
async def test_relations_are_cleared(rows, keep_reversed, left):
    name, owner, child, label = rows
    assert await owner.children.clear(keep_reversed=keep_reversed) == 1
    assert await type(child).objects.count() == left
    assert await owner.children.count() == 0
    await label.owners.add(owner)
    assert await label.owners.clear() == 1
    assert await label.owners.count() == 0


@pytest.mark.asyncio
async def test_rows_are_created_or_updated_by_the_key(rows):
    name, owner, child, label = rows
    owners = type(owner).objects
    updated = await owners.update_or_create(**{name: 3, "lt": "c"})
    assert (updated.pk, updated.lt) == (3, "c")
    assert await owners.count() == 2
    found, created = await owners.get_or_create(**{f"{name}__exact": 3})
    assert (found.pk, created) == (3, False)
    made, created = await owners.get_or_create(
        lt__exact="d", _defaults={name: 5, "lt": "e"}
    )
    assert (made.pk, made.lt, created) == (5, "e", True)
    row, created = await owner.children.get_or_create(id__exact=7)
    assert (row.id, created) == (7, True)
    row = await owner.children.update_or_create(id=7)
    assert row.id == 7
    await owners.filter(pk=5).delete()
    assert await owners.filter(pk=5).count() == 0


@pytest.mark.asyncio
async def test_a_row_is_loaded_by_its_unique_field(rows):
    name, owner, child, label = rows
    partial = type(owner).model_construct(lt="a")
    values = await partial._load_by_set_fields()
    assert values[name] == 3


@pytest.mark.parametrize("name", ["range", "regex", "iregex", "not_in", "contained_by"])
def test_a_field_of_a_relation_needs_the_operator(name):
    child_cls = MODELS[name][1]
    with pytest.raises(QueryDefinitionError, match=f"{name}__{name}__exact"):
        child_cls.objects.filter(**{f"{name}__{name}": 3})
