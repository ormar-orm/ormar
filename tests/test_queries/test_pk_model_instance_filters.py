from typing import Any, Callable

import pytest
import pytest_asyncio

import ormar
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.expressions import F, Func
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class User(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pmi_users")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)


class Group(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pmi_groups")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pmi_profiles")

    user: User = ormar.ForeignKey(User, primary_key=True, related_name="profiles")


class Membership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pmi_memberships")

    user: User = ormar.ForeignKey(User, primary_key=True, related_name="memberships")
    group: Group = ormar.ForeignKey(Group, primary_key=True, related_name="memberships")


class Tenant(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="pmi_tenants")

    tid: int = ormar.Integer(primary_key=True, autoincrement=False)
    code: str = ormar.String(max_length=10, primary_key=True)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def rows():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            users = [await User(id=key).save() for key in (1, 2)]
            groups = [await Group(id=key).save() for key in (1, 2)]
            yield {
                "memberships": [
                    await Membership(user=users[0], group=groups[0]).save(),
                    await Membership(user=users[1], group=groups[1]).save(),
                ],
                "profiles": [await Profile(user=user).save() for user in users],
                "tenants": [
                    await Tenant(tid=1, code="a").save(),
                    await Tenant(tid=1, code="b").save(),
                ],
                "users": users,
            }


QuerySetOf = Callable[[dict[str, Any]], Any]

INSTANCE_FILTERS: dict[str, tuple[QuerySetOf, list[Any]]] = {
    "composite_pk": (
        lambda rows: Membership.objects.filter(pk=rows["memberships"][0]),
        [(1, 1)],
    ),
    "composite_pk_in": (
        lambda rows: Membership.objects.filter(pk__in=rows["memberships"]),
        [(1, 1), (2, 2)],
    ),
    "composite_exclude": (
        lambda rows: Membership.objects.exclude(pk=rows["memberships"][0]),
        [(2, 2)],
    ),
    "composite_expression_eq": (
        lambda rows: Membership.objects.filter(Membership.pk == rows["memberships"][1]),
        [(2, 2)],
    ),
    "composite_expression_in": (
        lambda rows: Membership.objects.filter(
            Membership.pk.in_(rows["memberships"][:1])
        ),
        [(1, 1)],
    ),
    "composite_plain_columns": (
        lambda rows: Tenant.objects.filter(pk=rows["tenants"][1]),
        [(1, "b")],
    ),
    "foreign_key_pk_own_instance": (
        lambda rows: Profile.objects.filter(pk=rows["profiles"][1]),
        [(2,)],
    ),
    "foreign_key_pk_related_instance": (
        lambda rows: Profile.objects.filter(pk=rows["users"][0]),
        [(1,)],
    ),
    "foreign_key_pk_in": (
        lambda rows: Profile.objects.filter(
            pk__in=[rows["profiles"][0], rows["users"][1]]
        ),
        [(1,), (2,)],
    ),
    "single_pk_in": (
        lambda rows: User.objects.filter(pk__in=[rows["users"][1]]),
        [(2,)],
    ),
    "single_pk_in_models_and_keys": (
        lambda rows: User.objects.filter(pk__in=(rows["users"][0], 2)),
        [(1,), (2,)],
    ),
    "through_relation_pk": (
        lambda rows: User.objects.filter(memberships__pk=rows["memberships"][1]),
        [(2,)],
    ),
}


def key_of(model: ormar.Model) -> tuple[Any, ...]:
    """Values of the key columns of a model."""
    return model.ormar_config.pk.column_parts(data=model)


@pytest.mark.asyncio
@pytest.mark.parametrize("name", INSTANCE_FILTERS, ids=list(INSTANCE_FILTERS))
async def test_model_instance_as_pk_filter_value(rows, name):
    queryset_of, expected = INSTANCE_FILTERS[name]

    found = await queryset_of(rows).all()

    assert sorted(key_of(model) for model in found) == expected


@pytest.mark.asyncio
async def test_get_and_delete_take_a_composite_key_instance(rows):
    membership = rows["memberships"][0]

    assert (await Membership.objects.get(pk=membership)).pk == membership.pk
    assert await Membership.objects.delete(pk=membership) == 1
    assert await Membership.objects.count() == 1


@pytest.mark.asyncio
async def test_composite_key_refuses_a_model_of_another_class(rows):
    with pytest.raises(QueryDefinitionError, match="primary key has fields"):
        await Tenant.objects.get(pk=rows["users"][0])


@pytest.mark.asyncio
async def test_composite_key_instance_without_all_parts_raises(rows):
    partial = Membership.model_construct(user=rows["users"][0])

    with pytest.raises(QueryDefinitionError, match="cannot contain None"):
        await Membership.objects.get(pk=partial)


@pytest.mark.asyncio
async def test_pk_in_an_expression_is_left_to_the_filter(rows):
    with pytest.raises(QueryDefinitionError, match="not 'id__in'"):
        await User.objects.filter(pk__in=Func("abs", F("id"))).all()


def test_key_to_dict_takes_an_instance():
    tenant = Tenant(tid=3, code="c")

    assert Tenant.ormar_config.pk.to_dict(value=tenant) == {"tid": 3, "code": "c"}
