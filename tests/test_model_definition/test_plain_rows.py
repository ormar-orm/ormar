import dataclasses
import datetime
import decimal
import enum
import pickle
import uuid
from typing import Optional

import pydantic
import pytest
import pytest_asyncio

import ormar
from ormar.models.excludable import ExcludableItems
from ormar.models.row_registry import RowRegistry
from tests import cross_check
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Color(enum.Enum):
    RED = "red"
    BLUE = "blue"


class Item(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="plain_items")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100, name="item_title")
    amount: decimal.Decimal = ormar.Decimal(max_digits=10, decimal_places=2)
    flag: bool = ormar.Boolean(default=True)
    stamp: Optional[datetime.datetime] = ormar.DateTime(
        default=datetime.datetime(2020, 1, 1)
    )
    payload: Optional[dict] = ormar.JSON(default={})
    uid: Optional[uuid.UUID] = ormar.UUID(default=uuid.UUID(int=7))
    color: Optional[Color] = ormar.Enum(enum_class=Color, default=Color.RED)
    note: Optional[str] = ormar.String(max_length=100, nullable=True)


class Pair(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="plain_pairs")

    left: int = ormar.Integer(primary_key=True, autoincrement=False)
    right: int = ormar.Integer(primary_key=True, autoincrement=False)
    label: str = ormar.String(max_length=20)


class Snapshotted(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="plain_snapshotted", partial_updates=True
    )

    id: int = ormar.Integer(primary_key=True)
    data: Optional[dict] = ormar.JSON(default={})


class Owner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="plain_owners")

    id: int = ormar.Integer(primary_key=True)


class Pet(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="plain_pets")

    id: int = ormar.Integer(primary_key=True)
    owner: Optional[Owner] = ormar.ForeignKey(Owner)


class Stripped(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="plain_stripped")
    model_config = pydantic.ConfigDict(str_strip_whitespace=True)

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def connected():
    async with base_ormar_config.database:
        yield


class Counter:
    def __init__(self, original):
        self.original = original
        self.calls = 0

    def __call__(self, *args, **kwargs):
        self.calls += 1
        return self.original(*args, **kwargs)


def count_plain_rows(monkeypatch, model):
    counter = Counter(model._from_plain_rows)
    monkeypatch.setattr(model, "_from_plain_rows", counter)
    return counter


def plan_of(model, excludable=None):
    model.trusted_row_construction()
    return model.get_or_build_row_plan(
        table_prefix="", excludable=excludable or ExcludableItems(), plan_cache={}
    )


def item_row(pk, **values):
    return {
        "id": pk,
        "item_title": "t",
        "amount": decimal.Decimal("1.50"),
        "flag": True,
        "stamp": datetime.datetime(2020, 1, 1),
        "payload": {"a": [1]},
        "uid": uuid.UUID(int=pk),
        "color": Color.BLUE,
        "note": None,
        **values,
    }


def state(instance):
    values = cross_check.internal_state(instance=instance)
    assert isinstance(values.pop("__ormar_excludable__"), ExcludableItems)
    return values


def test_cross_check_compares_every_slot():
    slots = {
        name
        for klass in ormar.Model.__mro__
        for name in getattr(klass, "__slots__", ())
    }
    assert set(cross_check.INTERNAL_ATTRIBUTES) == slots - {
        "__dict__",
        "__weakref__",
        "_orm",
    }
    assert {"_orm_saved", "__pydantic_private__"} <= slots


def test_plain_rows_need_plain_values_in_field_order():
    assert Item._plain_rows(plan=plan_of(Item)) is True
    assert Pair._plain_rows(plan=plan_of(Pair)) is True
    plan = plan_of(Item)
    reordered = dataclasses.replace(
        plan, column_mappings=tuple(reversed(plan.column_mappings))
    )
    assert Item._plain_rows(plan=reordered) is False
    for model in (Snapshotted, Owner, Pet, Stripped):
        assert model._plain_rows(plan=plan_of(model)) is False, model.__name__


def test_plain_rows_need_all_fields_without_exclusions():
    excluded = ExcludableItems()
    excluded.build(items=["note"], model_cls=Item, slot="exclude")
    assert Item._plain_rows(plan=plan_of(Item, excluded)) is False
    included = ExcludableItems()
    included.build(items=["id", "title", "amount"], model_cls=Item)
    assert Item._plain_rows(plan=plan_of(Item, included)) is False


def test_plain_rows_wait_for_reset_trust(monkeypatch):
    plan = plan_of(Item)
    monkeypatch.setattr(Item, "_trusted_rows", None)
    assert Item._plain_rows(plan=plan) is False
    assert Item.trusted_row_construction() is True
    assert Item._plain_rows(plan=plan) is True


def test_plain_rows_keep_first_of_duplicate_pks_and_field_order():
    excludable = ExcludableItems()
    rows = [
        dict(reversed(list(item_row(1).items()))),
        item_row(1, item_title="dup"),
        item_row(2),
    ]
    built = Item.from_flat_rows(rows, excludable, {}, None)
    assert [(item.id, item.title) for item in built] == [(1, "t"), (2, "t")]
    assert all(list(item.__dict__) == list(Item.model_fields) for item in built)
    assert all(item.__ormar_excludable__ is excludable for item in built)
    pairs = Pair.from_flat_rows(
        [
            {"left": 1, "right": 1, "label": "a"},
            {"left": 1, "right": 1, "label": "dup"},
            {"left": 1, "right": 2, "label": "b"},
        ],
        excludable,
        {},
        None,
    )
    assert [(pair.pk, pair.label) for pair in pairs] == [
        ((1, 1), "a"),
        ((1, 2), "b"),
    ]
    pets = Pet.from_flat_rows(
        [{"id": 1, "owner": 5}, {"id": 1, "owner": 6}, {"id": 2, "owner": None}],
        excludable,
        {},
        RowRegistry(),
    )
    assert [(pet.id, pet.owner and pet.owner.pk) for pet in pets] == [
        (1, 5),
        (2, None),
    ]


async def load_fast_and_slow(monkeypatch, model, query):
    """Load the same rows through the plain rows loop and through
    ``_construct_from_row``."""
    counter = count_plain_rows(monkeypatch, model)
    fast = await query()
    assert counter.calls == 1
    with monkeypatch.context() as patched:
        patched.setattr(model, "_plain_rows", classmethod(lambda cls, plan: False))
        slow = await query()
    assert counter.calls == 1
    return fast, slow


@pytest.mark.asyncio
async def test_plain_rows_match_regular_rows(connected, monkeypatch):
    async with base_ormar_config.database.transaction(force_rollback=True):
        await Item.objects.create(title="a", amount=decimal.Decimal("1.25"))
        await Item.objects.create(
            title="b",
            amount=decimal.Decimal("2"),
            flag=False,
            payload={"k": [1, {"x": None}]},
            color=Color.BLUE,
            note="n",
        )
        await Pair.objects.bulk_create(
            [Pair(left=1, right=2, label="p"), Pair(left=2, right=1, label="q")]
        )
        for model, order in ((Item, "id"), (Pair, "left")):
            fast, slow = await load_fast_and_slow(
                monkeypatch, model, model.objects.order_by(order).all
            )
            assert len(fast) == len(slow) == 2
            for plain, regular in zip(fast, slow):
                assert plain.__dict__ == regular.__dict__
                assert cross_check.value_types(
                    values=plain.__dict__
                ) == cross_check.value_types(values=regular.__dict__)
                assert state(plain) == state(regular)
                assert plain == regular and hash(plain) == hash(regular)
                assert plain.pk == regular.pk and plain.saved and regular.saved
                assert plain.model_dump() == regular.model_dump()
                assert plain.model_dump_json() == regular.model_dump_json()
                assert plain.model_dump(exclude={"note"}) == regular.model_dump(
                    exclude={"note"}
                )
                restored = pickle.loads(pickle.dumps(plain))
                assert restored.model_dump() == regular.model_dump()
                assert plain.model_copy().model_dump() == regular.model_dump()


@pytest.mark.asyncio
async def test_plain_rows_behave_like_regular_rows(connected, monkeypatch):
    async with base_ormar_config.database.transaction(force_rollback=True):
        await Item.objects.create(title="a", amount=decimal.Decimal("1"))
        [plain], [regular] = await load_fast_and_slow(
            monkeypatch, Item, Item.objects.all
        )
        for instance in (plain, regular):
            instance.payload["added"] = True
            instance.title = "changed"
            assert not instance.saved
            await instance.update()
            assert instance.saved
            instance.__dict__["title"] = "stale"
            await instance.load()
            assert instance.title == "changed"
            assert instance.payload == {"added": True}
            instance.note = "noted"
            await instance.update()
        assert state(plain) == state(regular)
        assert plain.model_dump() == regular.model_dump()
        loaded = await Item.objects.get()
        assert loaded.note == "noted" and loaded.payload == {"added": True}
        await plain.delete()
        assert not plain.saved
        assert await Item.objects.count() == 0
        await regular.save()
        assert await Item.objects.get() == plain


@pytest.mark.asyncio
async def test_aliased_columns_and_defaults_use_plain_rows(connected, monkeypatch):
    async with base_ormar_config.database.transaction(force_rollback=True):
        await Item.objects.create(title="aliased", amount=decimal.Decimal("3"))
        counter = count_plain_rows(monkeypatch, Item)
        item = await Item.objects.get()
        assert counter.calls == 1
        assert item.title == "aliased" and item.flag is True
        assert item.color is Color.RED and item.uid == uuid.UUID(int=7)
        assert item.stamp == datetime.datetime(2020, 1, 1)
        items = [i async for i in Item.objects.iterate()]
        assert items == [item]


@pytest.mark.asyncio
async def test_other_rows_skip_plain_rows(connected, monkeypatch):
    async with base_ormar_config.database.transaction(force_rollback=True):
        await Item.objects.create(title="a", amount=decimal.Decimal("1"), note="n")
        owner = await Owner.objects.create()
        await Pet.objects.create(owner=owner)
        await Snapshotted.objects.create(data={"a": 1})
        counters = [
            count_plain_rows(monkeypatch, model)
            for model in (Item, Owner, Pet, Snapshotted)
        ]

        excluded = await Item.objects.exclude_fields(["note"]).get()
        assert excluded.note is None and excluded.title == "a"
        assert excluded.__pydantic_fields_set__ == set(Item.model_fields) - {"note"}
        selected = await Item.objects.fields(["id", "title", "amount"]).get()
        assert selected.flag is None and selected.amount == decimal.Decimal("1")

        pet = await Pet.objects.get()
        assert pet.owner.pk == owner.pk and pet in pet.owner.pets
        loaded_owner = await Owner.objects.select_related("pets").get()
        assert loaded_owner.pets[0].pk == pet.pk

        snapshotted = await Snapshotted.objects.get()
        assert snapshotted.__json_snapshot__ is not None
        snapshotted.data["a"] = 2
        await snapshotted.update()
        assert (await Snapshotted.objects.get()).data == {"a": 2}
        assert [counter.calls for counter in counters] == [0, 0, 0, 0]


def tampered(change):
    original = cross_check.ORIGINAL_FROM_PLAIN_ROWS

    def build(cls, rows, plan, excludable):
        instances = original(cls, rows=rows, plan=plan, excludable=excludable)
        if change is None:
            return instances[:-1]
        for instance in instances:
            change(instance)
        return instances

    return build


@pytest.mark.parametrize(
    "change",
    [
        lambda item: item.__dict__.update(title="tampered"),
        lambda item: item.__dict__.update(flag=int(item.flag)),
        lambda item: object.__setattr__(item, "_orm_saved", False),
        lambda item: object.__setattr__(item, "__pydantic_fields_set__", {"id"}),
        lambda item: object.__setattr__(item, "__ormar_excludable__", None),
        lambda item: object.__setattr__(item, "_orm_persisted", False),
        lambda item: object.__delattr__(item, "__cached_hash__"),
        lambda item: object.__setattr__(
            item, "__dict__", dict(reversed(list(item.__dict__.items())))
        ),
        None,
    ],
    ids=[
        "value",
        "type",
        "saved",
        "fields_set",
        "excludable",
        "persisted",
        "unset_slot",
        "field_order",
        "count",
    ],
)
@pytest.mark.asyncio
async def test_cross_check_detects_plain_rows_mismatch(connected, monkeypatch, change):
    monkeypatch.setattr(cross_check, "ENABLED", True)
    async with base_ormar_config.database.transaction(force_rollback=True):
        await Item.objects.create(title="a", amount=decimal.Decimal("1"))
        monkeypatch.setattr(
            cross_check, "ORIGINAL_FROM_PLAIN_ROWS", tampered(change=change)
        )
        with pytest.raises(AssertionError, match=r"\(plain rows\)"):
            await Item.objects.all()


@pytest.mark.asyncio
async def test_plain_rows_skip_construct_from_row(connected, monkeypatch):
    monkeypatch.setattr(cross_check, "ENABLED", False)
    async with base_ormar_config.database.transaction(force_rollback=True):
        await Item.objects.create(title="a", amount=decimal.Decimal("1"))
        counter = Counter(Item._construct_from_row)
        monkeypatch.setattr(Item, "_construct_from_row", counter)
        [item] = await Item.objects.all()
        assert counter.calls == 0 and item.saved
