import datetime
import uuid
from typing import Any, Optional

import pydantic
import pytest

import ormar
from ormar.exceptions import QueryDefinitionError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_members")

    tenant_id: int = ormar.Integer(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)


class Team(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_teams")

    id: int = ormar.Integer(primary_key=True)


class Membership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_memberships")

    tenant_id: int = ormar.Integer(primary_key=True)
    member: Member = ormar.ForeignKey(
        Member,
        primary_key=True,
        columns={"tenant_id": "tenant_id", "login": "member_login"},
        related_name="memberships",
    )
    team: Team = ormar.ForeignKey(Team, primary_key=True, related_name="memberships")


class Shift(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_shifts")

    id: int = ormar.Integer(primary_key=True)
    membership: Optional[Membership] = ormar.ForeignKey(
        Membership, related_name="shifts"
    )


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_profiles")

    member: Member = ormar.ForeignKey(Member, primary_key=True, related_name="profiles")


class Settings(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_settings")

    profile: Profile = ormar.ForeignKey(
        Profile, primary_key=True, related_name="settings"
    )


class Widget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_widgets")

    id: int = ormar.Integer(primary_key=True)
    settings: Settings = ormar.ForeignKey(
        Settings, related_name="widgets", nullable=False
    )


class Product(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="ckv_products",
        constraints=[ormar.UniqueColumns("tenant_id", "sku")],
    )

    id: int = ormar.Integer(primary_key=True)
    tenant_id: int = ormar.Integer()
    sku: str = ormar.String(max_length=10)


class Stock(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_stock")

    id: int = ormar.Integer(primary_key=True)
    product: Optional[Product] = ormar.ForeignKey(
        Product, to_field=["tenant_id", "sku"], related_name="stock"
    )


class UuidMember(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_uuid_members")

    tenant_id: uuid.UUID = ormar.UUID(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)


class UuidMembership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_uuid_memberships")

    tenant_id: uuid.UUID = ormar.UUID(primary_key=True)
    member: UuidMember = ormar.ForeignKey(
        UuidMember,
        primary_key=True,
        columns={"tenant_id": "tenant_id", "login": "member_login"},
        related_name="memberships",
    )
    team: int = ormar.Integer(primary_key=True)


class DayMember(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_day_members")

    day: datetime.date = ormar.Date(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)


class DayMembership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_day_memberships")

    day: datetime.date = ormar.Date(primary_key=True)
    member: DayMember = ormar.ForeignKey(
        DayMember,
        primary_key=True,
        columns={"day": "day", "login": "member_login"},
        related_name="memberships",
    )
    team: int = ormar.Integer(primary_key=True)


class Seat(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_seats")

    member: Member = ormar.ForeignKey(Member, primary_key=True, related_name="seats")
    team: Team = ormar.ForeignKey(Team, primary_key=True, related_name="seats")


class SeatUse(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckv_seat_uses")

    id: int = ormar.Integer(primary_key=True)
    seat: Optional[Seat] = ormar.ForeignKey(Seat, related_name="uses")


create_test_database = init_tests(base_ormar_config)

TENANT = uuid.UUID("12345678-1234-5678-1234-567812345678")
DAY = datetime.date(2026, 1, 1)

MEMBERSHIP_KEY = (1, "alice", 2)

MEMBERSHIP_KEYS = [
    pytest.param(MEMBERSHIP_KEY, id="flat"),
    pytest.param((1, (1, "alice"), 2), id="member_key"),
    pytest.param([1, [1, "alice"], 2], id="json_lists"),
    pytest.param((1, {"tenant_id": 1, "login": "alice"}, 2), id="member_dict"),
    pytest.param((1, Member(tenant_id=1, login="alice"), Team(id=2)), id="models"),
]

WRONG_MEMBERSHIP_KEYS = [
    pytest.param((1, "alice"), id="too_short"),
    pytest.param((1, "alice", 2, 9), id="too_long"),
    pytest.param((1, (1, "alice", "x"), 2), id="member_key_too_long"),
    pytest.param(((1,), "alice", 2), id="column_tuple"),
    pytest.param((1, (2, "alice"), 2), id="shared_column_mismatch_key"),
    pytest.param(
        (1, {"tenant_id": 2, "login": "alice"}, 2), id="shared_column_mismatch_dict"
    ),
    pytest.param(
        (1, Member(tenant_id=2, login="alice"), 2), id="shared_column_mismatch_model"
    ),
]


async def create_rows() -> None:
    """Creates one membership with a shift and one widget with its chain."""
    member = await Member.objects.create(tenant_id=1, login="alice")
    team = await Team.objects.create(id=2)
    membership = await Membership.objects.create(tenant_id=1, member=member, team=team)
    await Shift.objects.create(id=1, membership=membership)
    profile = await Profile.objects.create(member=member)
    settings = await Settings.objects.create(profile=profile)
    await Widget.objects.create(id=1, settings=settings)
    product = await Product.objects.create(id=1, tenant_id=1, sku="ab")
    await Stock.objects.create(id=1, product=product)


@pytest.mark.parametrize("key", MEMBERSHIP_KEYS)
def test_init_takes_the_key(key: Any) -> None:
    shift = Shift(id=1, membership=key)

    assert shift.membership is not None
    assert shift.membership.__pk_only__
    assert shift.membership.pk == MEMBERSHIP_KEY


@pytest.mark.parametrize("key", MEMBERSHIP_KEYS)
def test_setattr_takes_the_key(key: Any) -> None:
    shift = Shift(id=1, membership=(3, "bob", 4))
    shift.membership = key

    assert shift.membership is not None
    assert shift.membership.pk == MEMBERSHIP_KEY


def test_validate_json_takes_the_key_with_nested_lists() -> None:
    shift = Shift.model_validate_json('{"id": 1, "membership": [1, [1, "alice"], 2]}')

    assert shift.membership is not None
    assert shift.membership.pk == MEMBERSHIP_KEY


@pytest.mark.parametrize(
    "key",
    [
        pytest.param(((1, "alice"),), id="field_key"),
        pytest.param((1, "alice"), id="flat"),
    ],
)
def test_init_takes_the_key_of_a_key_made_of_a_foreign_key(key: Any) -> None:
    widget = Widget(id=1, settings=key)

    assert widget.settings.pk == (1, "alice")


@pytest.mark.parametrize("key", WRONG_MEMBERSHIP_KEYS)
def test_init_with_a_wrong_key_raises(key: Any) -> None:
    with pytest.raises(QueryDefinitionError, match="give one value per column"):
        Shift(id=1, membership=key)


@pytest.mark.asyncio
@pytest.mark.parametrize("key", MEMBERSHIP_KEYS)
async def test_filters_take_the_key(key: Any) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            assert [
                shift.id for shift in await Shift.objects.filter(membership=key).all()
            ] == [1]
            assert await Shift.objects.filter(membership__in=[key]).count() == 1
            assert await Shift.objects.exclude(membership=key).count() == 0
            assert (await Membership.objects.get(pk=key)).pk == MEMBERSHIP_KEY


@pytest.mark.asyncio
@pytest.mark.parametrize("key", WRONG_MEMBERSHIP_KEYS)
@pytest.mark.parametrize(
    "query",
    [
        pytest.param(
            lambda key: Shift.objects.filter(membership=key).all(), id="filter"
        ),
        pytest.param(
            lambda key: Shift.objects.filter(membership__in=[key]).all(), id="in"
        ),
        pytest.param(lambda key: Membership.objects.get(pk=key), id="get"),
    ],
)
async def test_filters_with_a_wrong_key_raise(key: Any, query: Any) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            with pytest.raises(QueryDefinitionError, match="give one value per column"):
                await query(key)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key",
    [
        pytest.param(((1, "alice"),), id="field_key"),
        pytest.param((1, "alice"), id="flat"),
    ],
)
async def test_filter_takes_the_key_of_a_key_made_of_a_foreign_key(key: Any) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            assert await Widget.objects.filter(settings=key).count() == 1


@pytest.mark.asyncio
async def test_filter_on_columns_other_than_the_key_takes_their_values() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            assert await Stock.objects.filter(product=(1, "ab")).count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key",
    [
        pytest.param((1,), id="too_short"),
        pytest.param((1, "ab", 3), id="too_long"),
        pytest.param((1, ("ab",)), id="column_tuple"),
        pytest.param(1, id="scalar"),
    ],
)
async def test_filter_on_columns_other_than_the_key_with_a_wrong_value_raises(
    key: Any,
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            with pytest.raises(QueryDefinitionError, match="one value per column"):
                await Stock.objects.filter(product=key).all()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        pytest.param(
            lambda key: Shift.objects.filter(membership=key).all(), id="filter"
        ),
        pytest.param(lambda key: Membership.objects.get(pk=key), id="get"),
    ],
)
async def test_key_dict_with_a_mismatched_shared_column_raises(query: Any) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            with pytest.raises(QueryDefinitionError, match="give one value per column"):
                await query({"tenant_id": 1, "member": (2, "alice"), "team": 2})


@pytest.mark.parametrize(
    "key",
    [
        pytest.param((1,), id="too_short"),
        pytest.param((1, "ab", 3), id="too_long"),
    ],
)
def test_init_on_columns_other_than_the_key_with_a_wrong_value_raises(
    key: Any,
) -> None:
    with pytest.raises(QueryDefinitionError, match="one value per column"):
        Stock(id=1, product=key)


def test_init_on_columns_other_than_the_key_takes_their_values() -> None:
    stock = Stock(id=1, product=(1, "ab"))

    assert stock.product is not None
    assert (stock.product.tenant_id, stock.product.sku) == (1, "ab")


@pytest.mark.parametrize(
    "key, parts",
    [
        pytest.param(
            {"tenant_id": "1", "member": (1, "alice"), "team": 2},
            ("1", "alice", 2),
            id="dict",
        ),
        pytest.param(("1", (1, "alice"), 2), ("1", "alice", 2), id="fields"),
        pytest.param(
            {"tenant_id": 1, "member": ("1", "alice"), "team": 2},
            (1, "alice", 2),
            id="part",
        ),
    ],
)
def test_shared_column_values_compare_as_the_column_type(
    key: Any, parts: tuple
) -> None:
    assert Membership.ormar_config.pk.flat_parts(value=key) == parts


@pytest.mark.asyncio
async def test_shared_column_value_the_column_type_does_not_take_raises() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            with pytest.raises(QueryDefinitionError, match="give one value per column"):
                await Membership.objects.get(
                    pk={"tenant_id": "x", "member": (1, "alice"), "team": 2}
                )


@pytest.mark.parametrize(
    "key_model, key",
    [
        pytest.param(
            UuidMembership,
            {"tenant_id": str(TENANT), "member": (TENANT, "a"), "team": 1},
            id="uuid_str_dict",
        ),
        pytest.param(
            UuidMembership,
            (str(TENANT), (TENANT, "a"), 1),
            id="uuid_str_fields",
        ),
        pytest.param(
            UuidMembership,
            (TENANT, UuidMember(tenant_id=TENANT, login="a"), 1),
            id="uuid_model",
        ),
        pytest.param(
            UuidMembership,
            {"tenant_id": TENANT, "member": (str(TENANT), "a"), "team": 1},
            id="uuid_str_part",
        ),
        pytest.param(
            DayMembership,
            {"day": "2026-01-01", "member": (DAY, "a"), "team": 1},
            id="date_str_dict",
        ),
        pytest.param(
            DayMembership,
            ("2026-01-01", DayMember(day=DAY, login="a"), 1),
            id="date_str_model",
        ),
    ],
)
def test_shared_column_values_compare_as_the_field_type(
    key_model: type[ormar.Model], key: Any
) -> None:
    assert len(key_model.ormar_config.pk.flat_parts(value=key)) == 3


@pytest.mark.parametrize(
    "key",
    [
        pytest.param({"tenant_id": 1.9, "member": (1, "alice"), "team": 2}, id="float"),
        pytest.param(
            {"tenant_id": TENANT, "member": (str(uuid.uuid4()), "a"), "team": 1},
            id="other_uuid",
        ),
    ],
)
def test_shared_column_values_that_differ_as_the_field_type_raise(key: Any) -> None:
    key_model = UuidMembership if key["tenant_id"] == TENANT else Membership
    with pytest.raises(QueryDefinitionError, match="give one value per column"):
        key_model.ormar_config.pk.flat_parts(value=key)


MEMBERSHIP_KEY_DICTS = [
    pytest.param({"tenant_id": 1, "member": (1, "alice"), "team": 2}, id="member_key"),
    pytest.param(
        {"tenant_id": 1, "member": {"tenant_id": 1, "login": "alice"}, "team": 2},
        id="member_dict",
    ),
    pytest.param(
        {
            "tenant_id": 1,
            "member": Member(tenant_id=1, login="alice"),
            "team": Team(id=2),
        },
        id="models",
    ),
    pytest.param(
        {"tenant_id": 1, "member": (1, "alice"), "team": 2, "shifts": []},
        id="back_reference",
    ),
]

WRONG_MEMBERSHIP_KEY_DICTS = [
    pytest.param(
        {"tenant_id": 1, "member": (2, "alice"), "team": 2}, id="shared_column_key"
    ),
    pytest.param(
        {"tenant_id": 1, "member": {"tenant_id": 2, "login": "alice"}, "team": 2},
        id="shared_column_dict",
    ),
    pytest.param(
        {"tenant_id": 1, "member": Member(tenant_id=2, login="alice"), "team": 2},
        id="shared_column_model",
    ),
    pytest.param(
        {"tenant_id": 1, "member": (2, "alice"), "team": 2, "shifts": []},
        id="shared_column_back_reference",
    ),
    pytest.param({"tenant_id": 1, "member": (1,), "team": 2}, id="member_too_short"),
    pytest.param(
        {"tenant_id": 1, "member": (1, "alice", "x"), "team": 2},
        id="member_too_long",
    ),
]

SINGLE_VALUE_MEMBERSHIP_KEY_DICTS = [
    pytest.param({"tenant_id": 1, "member": "alice", "team": 2}, id="str"),
    pytest.param({"tenant_id": 1, "member": "1a", "team": 2}, id="str_of_parts"),
    pytest.param({"tenant_id": 1, "member": 5, "team": 2}, id="int"),
]


def set_membership(key: Any) -> tuple[Any, Any]:
    """Assigns the key to the membership of a shift."""
    shift = Shift(id=1)
    shift.membership = key
    return shift, shift.membership


def update_membership(key: Any) -> tuple[Any, Any]:
    """Sets the key as the membership of a shift with ``update_from_dict``."""
    shift = Shift(id=1).update_from_dict({"membership": key})
    return shift, shift.membership


def list_membership(key: Any) -> tuple[Any, Any]:
    """Lists the key under the memberships of a team."""
    team = Team(id=2, memberships=[key])
    return team, team.memberships[0]


KEY_DICT_PATHS = [
    pytest.param(
        lambda key: (shift := Shift(id=1, membership=key), shift.membership),
        id="init",
    ),
    pytest.param(
        lambda key: (
            shift := Shift.model_validate({"id": 1, "membership": key}),
            shift.membership,
        ),
        id="model_validate",
    ),
    pytest.param(list_membership, id="reverse_list"),
    pytest.param(set_membership, id="setattr"),
    pytest.param(update_membership, id="update_from_dict"),
]


@pytest.mark.parametrize("key", MEMBERSHIP_KEY_DICTS)
@pytest.mark.parametrize("path", KEY_DICT_PATHS)
def test_key_dict_takes_the_key(key: Any, path: Any) -> None:
    _, membership = path(key)

    assert membership.__pk_only__
    assert membership.pk == MEMBERSHIP_KEY


@pytest.mark.parametrize("key", WRONG_MEMBERSHIP_KEY_DICTS)
@pytest.mark.parametrize("path", KEY_DICT_PATHS)
def test_key_dict_with_a_wrong_key_raises(key: Any, path: Any) -> None:
    with pytest.raises(QueryDefinitionError, match="give one value per column"):
        path(key)


@pytest.mark.parametrize("path", KEY_DICT_PATHS)
def test_key_dict_with_a_mismatched_shared_column_names_the_column(path: Any) -> None:
    with pytest.raises(QueryDefinitionError, match="column tenant_id gets 1 and 2"):
        path({"tenant_id": 1, "member": (2, "alice"), "team": 2})


@pytest.mark.parametrize("key", SINGLE_VALUE_MEMBERSHIP_KEY_DICTS)
@pytest.mark.parametrize("path", KEY_DICT_PATHS)
def test_key_dict_with_a_single_value_for_several_columns_is_invalid(
    key: Any, path: Any
) -> None:
    with pytest.raises(pydantic.ValidationError, match="member"):
        path(key)


@pytest.mark.parametrize(
    "key",
    [
        pytest.param({"tenant_id": "abc", "member": (1, "alice"), "team": 2}, id="str"),
        pytest.param({"tenant_id": 1.9, "member": (1, "alice"), "team": 2}, id="float"),
        pytest.param({"tenant_id": [1], "member": (1, "alice"), "team": 2}, id="list"),
        pytest.param(
            {"tenant_id": 1, "member": (1, "alice"), "team": (2, 3)}, id="team"
        ),
    ],
)
@pytest.mark.parametrize("path", KEY_DICT_PATHS)
def test_key_dict_with_a_value_of_the_wrong_type_is_invalid(
    key: Any, path: Any
) -> None:
    with pytest.raises(pydantic.ValidationError):
        path(key)


def test_mismatched_shared_column_error_shows_the_given_dict() -> None:
    with pytest.raises(QueryDefinitionError, match="'login': 'alice'"):
        Shift(
            id=1,
            membership={
                "tenant_id": 1,
                "member": {"tenant_id": 2, "login": "alice"},
                "team": 2,
            },
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "query",
    [
        pytest.param(
            lambda key: Shift.objects.filter(membership=key).all(), id="filter"
        ),
        pytest.param(lambda key: Membership.objects.get(pk=key), id="get"),
    ],
)
@pytest.mark.parametrize("key", SINGLE_VALUE_MEMBERSHIP_KEY_DICTS)
async def test_filter_with_a_single_value_for_several_columns_raises(
    key: Any, query: Any
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            with pytest.raises(QueryDefinitionError, match="give one value per column"):
                await query(key)


def test_validate_json_key_dict_with_a_mismatched_shared_column_raises() -> None:
    with pytest.raises(QueryDefinitionError, match="give one value per column"):
        Shift.model_validate_json(
            '{"id": 1, "membership": {"tenant_id": 1, "member": [2, "alice"], '
            '"team": 2}}'
        )


@pytest.mark.parametrize(
    "member, key",
    [
        pytest.param(
            Member(tenant_id=1, login="alice"),
            {"tenant_id": "1", "member": (1, "alice"), "team": 2},
            id="int_str",
        ),
        pytest.param(
            UuidMember(tenant_id=TENANT, login="a"),
            {"tenant_id": str(TENANT), "member": (TENANT, "a"), "team": 1},
            id="uuid_str",
        ),
        pytest.param(
            DayMember(day=DAY, login="a"),
            {"day": "2026-01-01", "member": (DAY, "a"), "team": 1},
            id="date_str",
        ),
    ],
)
def test_key_dict_values_compare_as_the_field_type(
    member: ormar.Model, key: Any
) -> None:
    member.memberships = [key]

    assert member.memberships[0].__pk_only__


@pytest.mark.asyncio
async def test_saving_with_a_mismatched_key_dict_writes_nothing() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()

            with pytest.raises(QueryDefinitionError, match="give one value per column"):
                await Shift.objects.create(
                    id=2, membership={"tenant_id": 1, "member": (2, "alice"), "team": 2}
                )
            assert await Shift.objects.count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key, error",
    [
        pytest.param(
            {"tenant_id": 1, "member": (2, "alice"), "team": 2},
            QueryDefinitionError,
            id="mismatched",
        ),
        pytest.param(
            {"tenant_id": 1, "member": (1,), "team": 2},
            QueryDefinitionError,
            id="too_short",
        ),
        pytest.param(
            {"tenant_id": 1, "member": "alice", "team": 2},
            pydantic.ValidationError,
            id="single",
        ),
    ],
)
@pytest.mark.parametrize("method", ["add", "remove"])
async def test_add_and_remove_with_a_wrong_key_dict_raise_and_write_nothing(
    key: Any, error: type[Exception], method: str
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_rows()
            team = await Team.objects.select_related("memberships").get(id=2)

            with pytest.raises(error, match="give one value per column|member"):
                await getattr(team.memberships, method)(key)
            assert len(team.memberships) == 1
            assert await Membership.objects.count() == 1


@pytest.mark.parametrize(
    "key",
    [
        pytest.param({"member": (1,), "team": 2}, id="member_too_short"),
        pytest.param({"member": (1, "alice", "x"), "team": 2}, id="member_too_long"),
    ],
)
def test_key_dict_of_a_key_without_shared_columns_with_a_wrong_key_raises(
    key: Any,
) -> None:
    with pytest.raises(QueryDefinitionError, match="give one value per column"):
        SeatUse(id=1, seat=key)


def test_key_dict_of_a_key_without_shared_columns_takes_the_key() -> None:
    seat_use = SeatUse(id=1, seat={"member": (1, "alice"), "team": 2})

    assert seat_use.seat is not None
    assert seat_use.seat.pk == (1, "alice", 2)


@pytest.mark.parametrize(
    "key",
    [
        pytest.param({"member": "a", "team": 2}, id="str"),
        pytest.param({"member": "ab", "team": 2}, id="str_of_parts"),
    ],
)
def test_key_dict_of_a_key_without_shared_columns_with_a_single_value_is_invalid(
    key: Any,
) -> None:
    with pytest.raises(pydantic.ValidationError, match="member"):
        SeatUse(id=1, seat=key)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "key",
    [
        pytest.param({"member": "a", "team": 2}, id="str"),
        pytest.param({"member": "ab", "team": 2}, id="str_of_parts"),
    ],
)
async def test_filter_on_a_key_without_shared_columns_with_a_single_value_raises(
    key: Any,
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            with pytest.raises(QueryDefinitionError, match="give one value per column"):
                await SeatUse.objects.filter(seat=key).all()
