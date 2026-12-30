"""
A composite key given for a relation has its values converted to the types of
the key fields, however it is given: as a dict or a tuple, at init, on
assignment, in a relation list or to ``add()`` and ``remove()``.
"""

import datetime
import enum
import json
import uuid
import weakref
from typing import Any, Callable, Optional

import pydantic
import pytest

import ormar
from ormar.exceptions import QueryDefinitionError, RelationshipInstanceError
from ormar.fields import ForeignKeyField
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()
create_test_database = init_tests(base_ormar_config)

CODE = uuid.UUID("12345678-1234-5678-1234-567812345678")
DAY = datetime.date(2024, 1, 2)


class LineColor(enum.Enum):
    red = "r"
    blue = "b"


class Hub(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_hubs")

    id: int = ormar.Integer(primary_key=True)


class Order(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_orders")

    tenant: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True)
    hub: Optional[Hub] = ormar.ForeignKey(Hub, related_name="orders")


class Line(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_lines")

    id: int = ormar.Integer(primary_key=True)
    target: Optional[Order] = ormar.ForeignKey(Order, related_name="lines")


class Board(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_boards")

    id: int = ormar.Integer(primary_key=True)
    orders = ormar.ManyToMany(Order, related_name="boards")


class Typed(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_typed")

    code: uuid.UUID = ormar.UUID(primary_key=True)
    text_code: uuid.UUID = ormar.UUID(primary_key=True, uuid_format="string")
    name: str = ormar.String(max_length=10, primary_key=True)
    color: LineColor = ormar.Enum(enum_class=LineColor, primary_key=True)
    day: datetime.date = ormar.Date(primary_key=True)


class TypedLine(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_typed_lines")

    id: int = ormar.Integer(primary_key=True)
    target: Optional[Typed] = ormar.ForeignKey(Typed, related_name="lines")


class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_members")

    tenant_id: int = ormar.Integer(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)


class Team(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_teams")

    id: int = ormar.Integer(primary_key=True)

    @pydantic.model_validator(mode="before")
    @classmethod
    def refuse_bare_keys(cls, values: Any) -> Any:
        assert isinstance(values, dict), "a key must not reach the validators"
        return values


class Membership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_memberships")

    tenant_id: int = ormar.Integer(primary_key=True)
    member: Member = ormar.ForeignKey(
        Member,
        primary_key=True,
        columns={"tenant_id": "tenant_id", "login": "member_login"},
        related_name="memberships",
    )
    team: Team = ormar.ForeignKey(Team, primary_key=True, related_name="memberships")


class Shift(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_shifts")

    id: int = ormar.Integer(primary_key=True)
    target: Optional[Membership] = ormar.ForeignKey(Membership, related_name="shifts")


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_profiles")

    member: Member = ormar.ForeignKey(Member, primary_key=True, related_name="profiles")


class Badge(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_badges")

    membership: Membership = ormar.ForeignKey(
        Membership, primary_key=True, related_name="badges"
    )


class Scan(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_scans")

    id: int = ormar.Integer(primary_key=True)
    target: Optional[Badge] = ormar.ForeignKey(Badge, related_name="scans")


class Seat(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_seats")

    member: Member = ormar.ForeignKey(Member, primary_key=True, related_name="seats")
    number: int = ormar.Integer(primary_key=True)


class Ticket(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_tickets")

    seat: Seat = ormar.ForeignKey(Seat, primary_key=True, related_name="tickets")


class TicketScan(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_ticket_scans")

    id: int = ormar.Integer(primary_key=True)
    target: Optional[Ticket] = ormar.ForeignKey(Ticket, related_name="scans")


class Watch(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_watches")

    id: int = ormar.Integer(primary_key=True)
    shifts = ormar.ManyToMany(Shift, related_name="watches")
    memberships = ormar.ManyToMany(Membership, related_name="watches")


class Widget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_widgets")

    id: int = ormar.Integer(primary_key=True)
    target: Optional[Profile] = ormar.ForeignKey(Profile, related_name="widgets")


class Product(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="ckt_products", constraints=[ormar.UniqueColumns("shop", "sku")]
    )

    id: int = ormar.Integer(primary_key=True)
    shop: int = ormar.Integer()
    sku: int = ormar.Integer()


class Stock(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_stock")

    id: int = ormar.Integer(primary_key=True)
    target: Optional[Product] = ormar.ForeignKey(
        Product, to_field=["shop", "sku"], related_name="stock"
    )


class Box(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_boxes")

    id: int = ormar.Integer(primary_key=True)


class Item(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_items")

    id: int = ormar.Integer(primary_key=True)
    target: Optional[Box] = ormar.ForeignKey(Box, related_name="items")


class Binder(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_binders")

    id: int = ormar.Integer(primary_key=True)


class Page(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_pages")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)
    binder: Binder = ormar.ForeignKey(Binder, nullable=False, related_name="pages")


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_notes")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)
    binder: Optional[Binder] = ormar.ForeignKey(Binder, related_name="notes")


class LabelLink(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_label_links")

    id: int = ormar.Integer(primary_key=True)
    sort: Optional[int] = ormar.Integer(nullable=True)


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ckt_labels")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)
    binders = ormar.ManyToMany(Binder, through=LabelLink, related_name="labels")


def by_setattr(model: type[ormar.Model], key: Any) -> Any:
    """Assigns the key to the foreign key of a model."""
    instance: Any = model(id=1)
    instance.target = key
    return instance.target


def by_related_model_of(model: type[ormar.Model], key: Any) -> Any:
    """Builds the related model as ``add()`` and ``remove()`` do."""
    field: Any = model.ormar_config.model_fields["target"]
    return field.related_model_of(value=key, parent=model(id=1))


PATHS: dict[str, Callable[[Any, Any], Any]] = {
    "init": lambda model, key: model(id=1, target=key).target,
    "model_validate": lambda model, key: (
        model.model_validate({"id": 1, "target": key}).target
    ),
    "setattr": by_setattr,
    "update_from_dict": lambda model, key: (
        model(id=1).update_from_dict({"target": key}).target
    ),
    "model_construct": lambda model, key: (
        model.model_construct(id=1, target=key).target
    ),
    "related_model_of": by_related_model_of,
}

KEYS = {
    "dict": (Line, {"tenant": "1", "number": "2"}, (1, 2)),
    "tuple": (Line, ("1", "2"), (1, 2)),
    "bool_and_float": (Line, (True, 2.0), (1, 2)),
    "one_value": (Line, (1, "2"), (1, 2)),
    "types_dict": (
        TypedLine,
        {
            "code": str(CODE),
            "text_code": str(CODE),
            "name": "a",
            "color": "r",
            "day": "2024-01-02",
        },
        (CODE, CODE, "a", LineColor.red, DAY),
    ),
    "types_tuple": (
        TypedLine,
        (str(CODE), CODE.hex, "a", "r", "2024-01-02"),
        (CODE, CODE, "a", LineColor.red, DAY),
    ),
    "types_as_given": (
        TypedLine,
        (CODE, CODE, "a", LineColor.red, DAY),
        (CODE, CODE, "a", LineColor.red, DAY),
    ),
    "foreign_key_dict": (
        Shift,
        {"tenant_id": "1", "member": ("1", "alice"), "team": "2"},
        (1, "alice", 2),
    ),
    "foreign_key_nested_dicts": (
        Shift,
        {
            "tenant_id": "1",
            "member": {"tenant_id": "1", "login": "alice"},
            "team": {"id": "2"},
        },
        (1, "alice", 2),
    ),
    "foreign_key_shared_column": (
        Shift,
        {"tenant_id": 1, "member": ("1", "alice"), "team": 2},
        (1, "alice", 2),
    ),
    "foreign_key_column_tuple": (Shift, ("1", "alice", "2"), (1, "alice", 2)),
    "foreign_key_field_tuple": (Shift, ("1", ("1", "alice"), "2"), (1, "alice", 2)),
    "foreign_key_models": (
        Shift,
        ("1", Member(tenant_id=1, login="alice"), Team(id=2)),
        (1, "alice", 2),
    ),
    "key_of_one_foreign_key_dict": (Widget, {"member": ("1", "alice")}, (1, "alice")),
    "key_of_one_foreign_key_tuple": (Widget, ("1", "alice"), (1, "alice")),
    "single_column_dict": (Item, {"id": "1"}, 1),
    "nested_field_tuple": (
        Scan,
        {"membership": (1, (1, "alice"), 2)},
        (1, "alice", 2),
    ),
    "nested_field_tuple_converted": (
        Scan,
        {"membership": ["1", ("1", "alice"), "2"]},
        (1, "alice", 2),
    ),
    "nested_field_tuple_no_shared_column": (
        TicketScan,
        {"seat": (("1", "alice"), 7)},
        (1, "alice", 7),
    ),
}


@pytest.mark.parametrize("case", KEYS)
@pytest.mark.parametrize("path", PATHS)
def test_key_values_get_the_types_of_the_key_fields(path: str, case: str) -> None:
    model, key, expected = KEYS[case]

    related = PATHS[path](model, key)

    assert repr(related.pk) == repr(expected)
    assert related.__pk_only__


@pytest.mark.parametrize("path", PATHS)
def test_every_field_of_a_shared_column_is_converted(path: str) -> None:
    key = {"tenant_id": 1, "member": ("1", "alice"), "team": 2}

    assert repr(PATHS[path](Shift, key).member.pk) == "(1, 'alice')"


@pytest.mark.parametrize(
    "key",
    [pytest.param({"shop": "1", "sku": "2"}, id="dict"), ("1", "2")],
)
@pytest.mark.parametrize("path", PATHS)
def test_key_of_several_unique_fields_is_converted(path: str, key: Any) -> None:
    related = PATHS[path](Stock, key)

    assert repr((related.shop, related.sku)) == "(1, 2)"


@pytest.mark.parametrize(
    "key",
    [pytest.param({"tenant": "1", "number": "2"}, id="dict"), ["1", "2"]],
)
def test_json_key_is_converted(key: Any) -> None:
    line = Line.model_validate_json(json.dumps({"id": 1, "target": key}))

    assert line.target is not None
    assert repr(line.target.pk) == "(1, 2)"


WRONG_KEYS = {
    "dict": (Line, {"tenant": "x", "number": 2}),
    "tuple": (Line, ("x", 2)),
    "float": (Line, (1.5, 2)),
    "int_for_string": (TypedLine, (CODE, CODE, 5, LineColor.red, DAY)),
    "enum_name": (TypedLine, (CODE, CODE, "a", "red", DAY)),
    "foreign_key_dict": (
        Shift,
        {"tenant_id": 1, "member": (1, "alice"), "team": "x"},
    ),
    "foreign_key_dict_shared_column": (
        Shift,
        {"tenant_id": "x", "member": ("x", "alice"), "team": 2},
    ),
    "foreign_key_nested_value": (
        Shift,
        {"tenant_id": 1, "member": (1, 5), "team": 2},
    ),
    "foreign_key_column_tuple": (Shift, (1, "alice", "x")),
    "foreign_key_field_tuple": (Shift, ("x", ("x", "alice"), 2)),
    "key_of_one_foreign_key": (Widget, ("x", "alice")),
    "unique_fields": (Stock, ("x", 2)),
    "single_column_dict": (Item, {"id": "x"}),
}


@pytest.mark.parametrize("case", WRONG_KEYS)
@pytest.mark.parametrize("path", PATHS)
def test_key_value_of_another_type_is_invalid(path: str, case: str) -> None:
    model, key = WRONG_KEYS[case]

    with pytest.raises(pydantic.ValidationError):
        PATHS[path](model, key)


@pytest.mark.parametrize(
    "key", [pytest.param({"tenant": "x", "number": 2}, id="dict"), ("x", 2)]
)
def test_refused_key_leaves_the_relation_as_it_was(key: Any) -> None:
    line = Line(id=1, target=(3, 4))

    with pytest.raises(pydantic.ValidationError, match="tenant"):
        line.target = key

    assert line.target is not None
    assert line.target.pk == (3, 4)


@pytest.mark.parametrize(
    "key",
    [pytest.param({"member": ("1",)}, id="dict"), pytest.param((1,), id="tuple")],
)
@pytest.mark.parametrize("path", PATHS)
def test_too_short_key_of_one_foreign_key_does_not_match(path: str, key: Any) -> None:
    with pytest.raises(QueryDefinitionError):
        PATHS[path](Widget, key)


@pytest.mark.parametrize("path", PATHS)
def test_key_with_a_missing_part_stays_unset(path: str) -> None:
    related = PATHS[path](Line, (None, "2"))

    assert related.pk is None
    assert related.number == "2"


@pytest.mark.parametrize("path", PATHS)
def test_single_key_of_another_type_is_refused(path: str) -> None:
    # raised while pydantic validates, the error becomes a ValidationError
    validated = path == "model_validate"
    error = pydantic.ValidationError if validated else RelationshipInstanceError
    with pytest.raises(error, match="passed as a parameter"):
        PATHS[path](Item, "x")


@pytest.mark.parametrize("owner", [Hub, Board])
@pytest.mark.parametrize(
    "key",
    [
        pytest.param({"tenant": "1", "number": "2"}, id="dict"),
        pytest.param(("1", "2"), id="tuple"),
    ],
)
def test_keys_in_relation_lists_are_converted(owner: Any, key: Any) -> None:
    assigned = owner(id=1)
    assigned.orders = [key]

    assert repr(owner(id=1, orders=[key]).orders[0].pk) == "(1, 2)"
    assert repr(assigned.orders[0].pk) == "(1, 2)"


@pytest.mark.parametrize("sort", [None, {"id": 7}])
def test_key_dict_with_a_through_model_is_converted(sort: Any) -> None:
    board = Board(id=1, orders=[{"tenant": "1", "number": "2", "boardorder": sort}])

    assert repr(board.orders[0].pk) == "(1, 2)"


def test_converted_key_equals_the_related_model() -> None:
    line = Line(id=1)
    line.target = {"tenant": "1", "number": "2"}  # type: ignore[assignment]

    assert line.target == Order(tenant=1, number=2)


SAVED_KEYS = {
    "dict": (Line, {"tenant": "1", "number": "2"}, (1, 2)),
    "tuple": (Line, ("1", "2"), (1, 2)),
    "types": (
        TypedLine,
        (str(CODE), str(CODE), "a", "r", "2024-01-02"),
        (CODE, CODE, "a", LineColor.red, DAY),
    ),
    "foreign_key": (Shift, ("1", "alice", "2"), (1, "alice", 2)),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", SAVED_KEYS)
async def test_converted_key_is_saved(case: str) -> None:
    model, key, expected = SAVED_KEYS[case]
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Order(tenant=1, number=2).save()
            await Typed(
                code=CODE, text_code=CODE, name="a", color=LineColor.red, day=DAY
            ).save()
            await Member(tenant_id=1, login="alice").save()
            await Team(id=2).save()
            await Membership(tenant_id=1, member=(1, "alice"), team=2).save()

            instance: Any = model(id=1)
            instance.target = key
            await instance.save()

            loaded: Any = await model.objects.get(id=1)
            assert repr(loaded.target.pk) == repr(expected)
            assert loaded.target == instance.target


@pytest.mark.asyncio
@pytest.mark.parametrize("owner", [Hub, Board])
@pytest.mark.parametrize(
    "key",
    [
        pytest.param({"tenant": "1", "number": "2"}, id="dict"),
        pytest.param(("1", "2"), id="tuple"),
    ],
)
async def test_add_and_remove_convert_the_key(owner: Any, key: Any) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Order(tenant=1, number=2).save()
            parent = await owner(id=1).save()

            await parent.orders.add(key)
            assert repr([order.pk for order in parent.orders]) == "[(1, 2)]"
            loaded = await owner.objects.select_related("orders").get(id=1)
            assert loaded.orders[0].pk == (1, 2)

            await loaded.orders.remove(key)
            assert len(loaded.orders) == 0
            assert await owner.objects.filter(orders__tenant=1).count() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["add", "remove"])
@pytest.mark.parametrize("owner", [Hub, Board])
@pytest.mark.parametrize(
    "key", [pytest.param({"tenant": "x", "number": 2}, id="dict"), ("x", 2)]
)
async def test_add_and_remove_refuse_a_key_of_another_type(
    owner: Any, method: str, key: Any
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Order(tenant=1, number=2).save()
            parent = await owner(id=1).save()
            await parent.orders.add((1, 2))

            with pytest.raises(pydantic.ValidationError, match="tenant"):
                await getattr(parent.orders, method)(key)

            assert [order.pk for order in parent.orders] == [(1, 2)]
            assert await owner.objects.filter(orders__tenant=1).count() == 1


@pytest.mark.asyncio
async def test_remove_of_a_dict_without_the_whole_key_is_refused() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            hub: Any = await Hub(id=1).save()

            with pytest.raises(RelationshipInstanceError):
                await hub.orders.remove({"tenant": 1})


@pytest.mark.parametrize("team", [2, "2"])
@pytest.mark.parametrize("path", PATHS)
def test_model_given_in_a_key_dict_stays_that_model(path: str, team: Any) -> None:
    member = Member(tenant_id=1, login="alice")

    related = PATHS[path](Shift, {"tenant_id": 1, "member": member, "team": team})

    assert repr(related.pk) == "(1, 'alice', 2)"
    assert related.member == member
    assert not related.member.__pk_only__


def by_init(model: type[ormar.Model], children: list) -> None:
    """Gives the children to a new parent."""
    model(id=2, orders=children)


def by_assignment(model: type[ormar.Model], children: list) -> None:
    """Assigns the children to an existing parent."""
    parent: Any = model(id=2)
    parent.orders = children


def by_update_from_dict(model: type[ormar.Model], children: list) -> None:
    """Updates an existing parent with the children."""
    model(id=2).update_from_dict({"orders": children})


@pytest.mark.parametrize("give", [by_init, by_assignment, by_update_from_dict])
@pytest.mark.parametrize("owner", [Hub, Board])
@pytest.mark.parametrize(
    "wrong, error",
    [
        pytest.param(("x", 1), pydantic.ValidationError, id="tuple"),
        pytest.param({"tenant": "x", "number": 1}, pydantic.ValidationError, id="dict"),
        pytest.param((1,), QueryDefinitionError, id="too_short"),
        pytest.param("x", RelationshipInstanceError, id="single"),
    ],
)
def test_refused_key_in_a_list_links_no_child(
    give: Callable[[Any, list], None], owner: Any, wrong: Any, error: type[Exception]
) -> None:
    order = Order(tenant=1, number=2, hub=1)

    with pytest.raises(error):
        give(owner, [order, wrong])

    assert order.hub is not None and order.hub.pk == 1
    assert len(order.boards) == 0  # type: ignore[attr-defined]


def full_page(parent: Any) -> dict:
    """A page that gets its required binder from the list it is given in."""
    return {"id": 2, "name": "full"}


def full_page_of(parent: Any) -> dict:
    """A page that names its binder."""
    return {"id": 2, "name": "full", "binder": parent}


def full_page_of_proxy(parent: Any) -> dict:
    """A page that names its binder by a weak proxy, as a loaded page holds it."""
    return {"id": 2, "name": "full", "binder": weakref.proxy(parent)}


def linked_label_of(parent: Any) -> dict:
    """The key of a label with the values of its link, that lists its binder."""
    return {"id": 2, "binders": [parent], "labellink": {"sort": 2}}


def full_label_of(parent: Any) -> dict:
    """A label that lists its binder."""
    return {"id": 2, "name": "full", "binders": [parent]}


@pytest.mark.parametrize("give", ["assignment", "update_from_dict"])
@pytest.mark.parametrize(
    "relation, first, full",
    [
        pytest.param("pages", 1, full_page, id="required"),
        pytest.param("pages", {"id": 1}, full_page_of, id="required_given"),
        pytest.param("notes", 1, full_page_of, id="nullable_given"),
        pytest.param("pages", 1, full_page_of_proxy, id="required_proxy"),
        pytest.param("notes", 1, full_page_of_proxy, id="nullable_proxy"),
        pytest.param("labels", 1, full_label_of, id="many_to_many_given"),
        pytest.param("labels", 1, linked_label_of, id="many_to_many_through"),
    ],
)
def test_children_keep_the_order_of_the_list(
    give: str, relation: str, first: Any, full: Callable[[Any], dict]
) -> None:
    binder = Binder(id=1)
    children = [first, full(binder), 3]

    if give == "assignment":
        setattr(binder, relation, children)
    else:
        binder.update_from_dict({relation: children})

    assert [child.pk for child in getattr(binder, relation)] == [1, 2, 3]


def test_children_given_at_init_keep_the_order_of_the_list() -> None:
    binder: Any = Binder(id=1, pages=[1, {"id": 2, "name": "full"}, 3])

    assert [page.pk for page in binder.pages] == [1, 2, 3]


def test_first_of_the_same_children_in_a_list_is_kept() -> None:
    page = Page(id=1, name="first", binder=9)
    binder: Any = Binder(id=1)

    binder.pages = [page, {"id": 1, "name": "second"}]

    assert [child.name for child in binder.pages] == ["first"]


@pytest.mark.parametrize(
    "refused, error, linked",
    [
        pytest.param("x", RelationshipInstanceError, [], id="key"),
        pytest.param({"id": "x"}, pydantic.ValidationError, [], id="key_dict"),
        pytest.param(
            {"id": 3, "name": "x" * 21}, pydantic.ValidationError, [1, 2], id="full"
        ),
    ],
)
def test_children_linked_before_a_refused_one(
    refused: Any, error: type[Exception], linked: list
) -> None:
    binder: Any = Binder(id=1)

    with pytest.raises(error):
        binder.pages = [1, {"id": 2, "name": "full"}, refused]

    assert [page.pk for page in binder.pages] == linked


async def create_membership_rows() -> None:
    """Saves a shift and a scan of the membership (1, "alice", 2)."""
    await Member(tenant_id=1, login="alice").save()
    await Team(id=2).save()
    membership = await Membership(tenant_id=1, member=(1, "alice"), team=2).save()
    await Badge(membership=membership).save()
    shift = await Shift(id=1, target=(1, "alice", 2)).save()
    await Scan(id=1, target=(1, "alice", 2)).save()
    watch: Any = await Watch(id=1).save()
    await watch.shifts.add(shift)
    await watch.memberships.add(membership)


LOADS: dict[str, Callable[[], Any]] = {
    "all": lambda: Shift.objects.all(),
    "get": lambda: Shift.objects.get(id=1),
    "load": lambda: Shift(id=1).load(),
    "fields": lambda: Shift.objects.fields(["id", "target"]).all(),
    "nested_key": lambda: Scan.objects.all(),
    "select_related": lambda: Scan.objects.select_related("target__membership").all(),
    "prefetch_related": lambda: Scan.objects.prefetch_related(
        "target__membership__member"
    ).all(),
    "reverse_select": lambda: Membership.objects.select_related("shifts").all(),
    "reverse_prefetch": lambda: Membership.objects.prefetch_related("shifts").all(),
    "many_to_many_select": lambda: Watch.objects.select_related(
        ["shifts", "memberships"]
    ).all(),
    "many_to_many_prefetch": lambda: Watch.objects.prefetch_related(
        ["shifts", "memberships__member"]
    ).all(),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("load", LOADS)
async def test_keys_from_the_database_are_not_converted(
    load: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    converted = []
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await create_membership_rows()

            def record(self: ForeignKeyField, value: Any) -> Any:
                converted.append(value)
                return value

            monkeypatch.setattr(ForeignKeyField, "typed_key", record)
            assert await LOADS[load]()
            assert [shift async for shift in Shift.objects.iterate()]

    # keys of one column go through too, they are returned as given
    assert [key for key in converted if isinstance(key, tuple)] == []


def test_key_read_from_the_database_keeps_a_value_of_another_type() -> None:
    field: Any = Scan.ormar_config.model_fields["target"]

    badge = field.construct_key_only_model(value=("x", "alice", 2))

    assert badge.pk == ("x", "alice", 2)
    assert badge.membership.member.pk == ("x", "alice")
