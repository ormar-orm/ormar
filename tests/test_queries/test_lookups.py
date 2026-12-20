import datetime
import time
from typing import Optional

import pytest
import pytest_asyncio

import ormar
from ormar import F
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.templates import template_cache_for
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Venue(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="lk_venues")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    opened: Optional[datetime.date] = ormar.Date(nullable=True)


class Event(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="lk_events")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    day: Optional[datetime.date] = ormar.Date(nullable=True)
    starts: Optional[datetime.datetime] = ormar.DateTime(nullable=True)
    doors: Optional[datetime.time] = ormar.Time(nullable=True)
    stamp: Optional[datetime.datetime] = ormar.DateTime(nullable=True, timezone=True)
    score: int = ormar.Integer(default=0, nullable=False)
    venue: Optional[Venue] = ormar.ForeignKey(Venue)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def events():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            hall = await Venue.objects.create(
                name="Hall", opened=datetime.date(1999, 5, 1)
            )
            await Event.objects.create(
                name="Alpha",
                day=datetime.date(2020, 5, 3),
                starts=datetime.datetime(2020, 5, 3, 10, 30, 15),
                doors=datetime.time(10, 30, 15),
                score=1,
                venue=hall,
            )
            await Event.objects.create(
                name="beta",
                day=datetime.date(2021, 12, 31),
                starts=datetime.datetime(2021, 12, 31, 23, 59, 59),
                doors=datetime.time(23, 59, 59),
                score=5,
            )
            await Event.objects.create(name="Gamma_1", score=9)
            yield


async def names(queryset):
    return sorted(event.name for event in await queryset.all())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"score__not_in": [1]}, ["Gamma_1", "beta"]),
        ({"score__not_in": []}, ["Alpha", "Gamma_1", "beta"]),
        ({"day__not_in": [datetime.date(2020, 5, 3)]}, ["beta"]),
        ({"score__range": (1, 5)}, ["Alpha", "beta"]),
        ({"score__range": [6, 9]}, ["Gamma_1"]),
        (
            {"day__range": (datetime.date(2020, 1, 1), datetime.date(2020, 12, 31))},
            ["Alpha"],
        ),
        ({"name__regex": "^[A-Z]"}, ["Alpha", "Gamma_1"]),
        ({"name__regex": "^a"}, []),
        ({"name__regex": "_[0-9]$"}, ["Gamma_1"]),
        ({"name__iregex": "^(a|B)"}, ["Alpha", "beta"]),
        ({"score__in": [1, None]}, ["Alpha"]),
        ({"score__not_in": [1, None]}, ["Gamma_1", "beta"]),
        ({"score__in": [None]}, []),
        ({"day__not_in": []}, ["Alpha", "Gamma_1", "beta"]),
        ({"day__not_in": [None]}, ["Alpha", "Gamma_1", "beta"]),
        ({"score__range": (5, 1)}, []),
        ({"venue__name__iregex": "^h"}, ["Alpha"]),
    ],
)
async def test_lookups(events, kwargs, expected):
    assert await names(queryset=Event.objects.filter(**kwargs)) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"day__year": 2020}, ["Alpha"]),
        ({"day__month": 12}, ["beta"]),
        ({"day__day__gte": 3}, ["Alpha", "beta"]),
        ({"day__week_day": 1}, ["Alpha"]),
        ({"day__week_day": 6}, ["beta"]),
        ({"day__iso_week_day": 7}, ["Alpha"]),
        ({"day__iso_week_day": 5}, ["beta"]),
        ({"starts__iso_week_day__lt": 6}, ["beta"]),
        ({"day__year__in": [2019, 2021]}, ["beta"]),
        ({"day__year__range": (2019, 2020)}, ["Alpha"]),
        ({"day__year__not_in": [2020]}, ["beta"]),
        ({"starts__year": 2021}, ["beta"]),
        ({"starts__hour": 10}, ["Alpha"]),
        ({"starts__minute__gt": 30}, ["beta"]),
        ({"starts__second": 15}, ["Alpha"]),
        ({"starts__date": datetime.date(2021, 12, 31)}, ["beta"]),
        ({"starts__date__lt": datetime.date(2021, 1, 1)}, ["Alpha"]),
        ({"doors__hour": 23}, ["beta"]),
        ({"doors__minute": 30}, ["Alpha"]),
        ({"doors__second__lte": 15}, ["Alpha"]),
        ({"venue__opened__year": 1999}, ["Alpha"]),
        ({"day__year": F("score") + 2019}, ["Alpha"]),
        ({"day__year__isnull": True}, ["Gamma_1"]),
        ({"day__year__gt": 2020}, ["beta"]),
        ({"day__year__gte": 2021}, ["beta"]),
        ({"day__year__lt": 2021}, ["Alpha"]),
        ({"day__year__lte": 2020}, ["Alpha"]),
        ({"day__year__ne": 2020}, ["beta"]),
        ({"starts__year__lt": 2021}, ["Alpha"]),
        ({"starts__year__lte": 2021}, ["Alpha", "beta"]),
        ({"starts__date": datetime.datetime(2020, 5, 3, 22, 0)}, ["Alpha"]),
        ({"starts__date__gte": datetime.date(2021, 12, 31)}, ["beta"]),
    ],
)
async def test_date_parts(events, kwargs, expected):
    assert await names(queryset=Event.objects.filter(**kwargs)) == expected


@pytest.mark.asyncio
async def test_lookups_exclude_and_python_style(events):
    assert await names(queryset=Event.objects.exclude(day__year=2020)) == ["beta"]
    assert await names(queryset=Event.objects.filter(Event.score.not_in([1, 5]))) == [
        "Gamma_1"
    ]
    assert await names(queryset=Event.objects.filter(Event.score.range(2, 9))) == [
        "Gamma_1",
        "beta",
    ]
    assert await names(queryset=Event.objects.filter(Event.name.regex("^b"))) == [
        "beta"
    ]
    assert await names(queryset=Event.objects.filter(Event.name.iregex("^B"))) == [
        "beta"
    ]
    assert await names(queryset=Event.objects.filter(F("score").not_in([1, 9]))) == [
        "beta"
    ]
    assert await names(
        queryset=Event.objects.filter(id__not_in=Event.objects.filter(score__gt=3))
    ) == ["Alpha"]


@pytest.mark.asyncio
async def test_lookups_share_statements_by_shape(events):
    template_cache_for(model_cls=Event).clear()

    def template(**kwargs):
        return Event.objects.filter(**kwargs).build_select_template()

    first = template(score__range=(1, 2))
    assert template(score__range=(3, 4)).statement is first.statement
    assert first.params == {"ormar_p0_0": 1, "ormar_p0_1": 2}
    assert template(score__range=(1.5, 4)).statement is not first.statement
    year = template(day__year=2020)
    assert template(day__year=2021).statement is year.statement
    assert template(day__month=5).statement is not year.statement
    listed = template(score__not_in=[1])
    assert template(score__not_in=[1, 2, 3]).statement is listed.statement
    assert template(score__in=[1]).statement is not listed.statement
    assert await names(queryset=Event.objects.filter(score__range=(3, 9))) == [
        "Gamma_1",
        "beta",
    ]


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"score__range": (1,)}, "two ends"),
        ({"score__range": (1, None)}, "two ends"),
        ({"score__range": 5}, "two ends"),
        ({"score__range": (F("score"), 3)}, "two ends"),
        ({"name__regex": None}, "isnull"),
        ({"name__iregex": None}, "isnull"),
        ({"day__hour": 1}, "no part of the date field"),
        ({"doors__year": 1}, "no part of the time field"),
        ({"day__date": datetime.date(2020, 1, 1)}, "no part of the date field"),
        ({"score__day__year": 1}, "not a relation"),
    ],
)
def test_lookup_errors(kwargs, message):
    with pytest.raises(QueryDefinitionError, match=message):
        Event.objects.filter(**kwargs)


@pytest.mark.asyncio
async def test_exists_on_a_filtered_relation_of_an_instance(events):
    hall = await Venue.objects.get(name="Hall")
    assert await hall.events.filter(score=1).exists()
    assert not await hall.events.filter(score=5).exists()
    assert await hall.events.filter(day__year=2020).exists()
    assert not await hall.events.exclude(name="Alpha").exists()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, sql, params",
    [
        (
            {"day__year": 2020},
            "lk_events.day >= :ormar_p0_0 AND lk_events.day < :ormar_p0_1",
            {
                "ormar_p0_0": datetime.date(2020, 1, 1),
                "ormar_p0_1": datetime.date(2021, 1, 1),
            },
        ),
        (
            {"starts__year__gt": 2020},
            "lk_events.starts >= :ormar_p0_0",
            {"ormar_p0_0": datetime.datetime(2021, 1, 1)},
        ),
        (
            {"day__year__lt": 2020},
            "lk_events.day < :ormar_p0_1",
            {"ormar_p0_1": datetime.date(2020, 1, 1)},
        ),
        (
            {"starts__date": datetime.date(2020, 5, 3)},
            "lk_events.starts >= :ormar_p0_0 AND lk_events.starts < :ormar_p0_1",
            {
                "ormar_p0_0": datetime.datetime(2020, 5, 3),
                "ormar_p0_1": datetime.datetime(2020, 5, 4),
            },
        ),
    ],
)
async def test_year_and_date_compare_the_bare_column(events, kwargs, sql, params):
    template = Event.objects.filter(**kwargs).build_select_template()
    assert sql in str(template.statement)
    assert template.params == params


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs",
    [
        {"day__year": 9999},
        {"day__year": 0},
        {"day__year__lte": 9999},
        {"starts__date": datetime.date(9999, 12, 31)},
        {"starts__date": "2021-12-31"},
        {"day__year": 2024.5},
    ],
)
async def test_values_without_bounds_use_the_function_form(events, kwargs):
    template = Event.objects.filter(**kwargs).build_select_template()
    assert " < " not in str(template.statement)
    assert (
        "EXTRACT" in str(template.statement).upper()
        or "CAST" in str(template.statement).upper()
    )


@pytest.mark.asyncio
async def test_bounds_and_function_form_get_their_own_statements(events):
    template_cache_for(model_cls=Event).clear()
    bounded = Event.objects.filter(day__year=2020).build_select_template()
    unbounded = Event.objects.filter(day__year=9999).build_select_template()
    assert bounded.statement is not unbounded.statement
    assert await names(queryset=Event.objects.filter(day__year=9999)) == []


@pytest.mark.asyncio
async def test_year_of_an_aware_timestamp_ignores_the_client_time_zone(
    events, monkeypatch
):
    utc = datetime.timezone.utc
    await Event.objects.create(
        name="eve", stamp=datetime.datetime(2023, 12, 31, 23, 30, tzinfo=utc)
    )
    await Event.objects.create(
        name="dawn", stamp=datetime.datetime(2024, 1, 1, 0, 30, tzinfo=utc)
    )
    expected = await names(queryset=Event.objects.filter(stamp__year__in=[2024]))
    monkeypatch.setenv("TZ", "Asia/Tokyo")
    time.tzset()
    try:
        assert await names(queryset=Event.objects.filter(stamp__year=2024)) == (
            expected
        )
        assert await names(
            queryset=Event.objects.filter(stamp__date=datetime.date(2024, 1, 1))
        ) == await names(
            queryset=Event.objects.filter(stamp__date__in=[datetime.date(2024, 1, 1)])
        )
    finally:
        # restore the TZ the process had, then make the process read it
        monkeypatch.undo()
        time.tzset()
