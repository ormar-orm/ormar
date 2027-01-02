import contextlib
import datetime
import enum
import weakref
from typing import Optional

import pytest
import pytest_asyncio
from sqlalchemy.exc import DBAPIError

import ormar
from ormar import F
from ormar.queryset.templates import template_cache_for
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class IltLevel(enum.IntEnum):
    LOW = 1
    HIGH = 2


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ilt_shelves")

    id: int = ormar.Integer(primary_key=True)


class Reading(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ilt_readings")

    id: int = ormar.Integer(primary_key=True)
    score: int = ormar.Integer()
    day: datetime.date = ormar.Date()
    level: IltLevel = ormar.Enum(enum_class=IltLevel)
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="readings")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def readings():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            template_cache_for(model_cls=Reading).clear()
            await Reading.objects.create(
                id=1, score=1, day=datetime.date(2020, 1, 2), level=IltLevel.LOW
            )
            yield


async def found(**kwargs):
    return await Reading.objects.filter(**kwargs).values_list("id", flatten=True)


@pytest.mark.asyncio
async def test_a_list_of_texts_leaves_the_next_list_of_dates_alone(readings):
    # PostgreSQL refuses to compare a date with a text
    with contextlib.suppress(DBAPIError):
        async with base_ormar_config.database.transaction():
            await found(day__in=["2020-01-02"])
    assert await found(day__in=[datetime.date(2020, 1, 2)]) == [1]


@pytest.mark.asyncio
async def test_a_float_is_not_cut_to_the_integers_of_the_list_before(readings):
    assert await found(score__in=[1]) == [1]
    assert await found(score__in=[1.5]) == []


@pytest.mark.asyncio
async def test_lists_of_one_type_share_a_statement(readings):
    def statement(scores):
        queryset = Reading.objects.filter(score__in=scores)
        return queryset.build_select_template().statement

    assert statement(scores=[1, 2]) is statement(scores=[3])
    assert statement(scores=[1, 2]) is not statement(scores=[1.5])


@pytest.mark.asyncio
async def test_raw_values_of_an_enum_leave_the_next_list_of_members_alone(readings):
    # PostgreSQL refuses to compare an enum with a number
    with contextlib.suppress(DBAPIError):
        async with base_ormar_config.database.transaction():
            await found(level__in=[1])
    assert await found(level__in=[IltLevel.LOW]) == [1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "values",
    [
        lambda: {1},
        lambda: frozenset([1]),
        lambda: {1: "a"}.keys(),
        lambda: {"a": 1}.values(),
        lambda: (value for value in [1]),
        lambda: (1,),
    ],
    ids=["set", "frozenset", "keys", "values", "generator", "tuple"],
)
async def test_in_takes_every_collection_with_and_without_a_kept_statement(
    readings, values
):
    assert await found(score__in=values()) == [1]
    assert await found(score__in=values()) == [1]
    assert await found(pk__in=values()) == [1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "group",
    [
        lambda: ormar.or_(score__in=(value for value in [1])),
        lambda: Reading.score.in_(value for value in [1]),  # type: ignore[attr-defined]
        lambda: F("score").in_(value for value in [1]),
    ],
    ids=["or_", "field", "F"],
)
async def test_a_group_with_a_generator_matches_the_same_rows_again(readings, group):
    condition = group()
    assert await Reading.objects.filter(condition).count() == 1
    assert await Reading.objects.filter(condition).count() == 1
    assert await Reading.objects.exclude(condition).delete() == 0
    assert await Reading.objects.count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "values",
    [
        lambda reading: (item for item in [reading]),
        lambda reading: {1: reading}.values(),
    ],
    ids=["generator", "dictionary view"],
)
async def test_pk_in_takes_models_of_every_collection(readings, values):
    reading = await Reading.objects.get()
    assert await found(pk__in=values(reading)) == [1]


@pytest.mark.asyncio
async def test_a_group_with_a_dictionary_view_filters_a_prefetch(readings):
    shelf = await Shelf.objects.create(id=1)
    await Reading.objects.update(each=True, shelf=shelf)
    queryset = Reading.objects.filter(ormar.or_(score__in={1: "a"}.keys()))
    shelves = await Shelf.objects.prefetch_related(
        ormar.Prefetch("readings", queryset=queryset)
    ).all()
    assert [reading.id for reading in shelves[0].readings] == [1]


@pytest.mark.asyncio
async def test_filter_groups_take_a_weakly_held_model(readings):
    held = await Reading.objects.get()
    reading = weakref.proxy(held)
    for condition in (ormar.or_(id=reading), Reading.id == reading, F("id") == reading):
        assert await Reading.objects.filter(condition).count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition", [{"score": {1}}, {"score__exact": {1}}], ids=["plain", "exact"]
)
async def test_a_set_is_no_single_value(readings, condition):
    for refused in (ormar.and_(**condition), F("score") == {1}):
        with pytest.raises((TypeError, DBAPIError, LookupError)):
            async with base_ormar_config.database.transaction():
                await Reading.objects.exclude(refused).delete()
    with pytest.raises((TypeError, DBAPIError, LookupError)):
        async with base_ormar_config.database.transaction():
            await Reading.objects.exclude(**condition).delete()
