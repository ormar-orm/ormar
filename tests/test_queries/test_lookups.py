import datetime
import enum
import time
import uuid
from decimal import Decimal
from typing import Optional

import pytest
import pytest_asyncio

import ormar
from ormar import F
from ormar.exceptions import QueryDefinitionError
from ormar.fields.base import values_of_one_type
from ormar.queryset.actions.date_parts import date_part_of
from ormar.queryset.templates import template_cache_for
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class LookupKind(enum.Enum):
    GIG = "gig"
    TALK = "talk"


class Venue(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="lk_venues")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    opened: Optional[datetime.date] = ormar.Date(nullable=True, name="opened_on")
    range: Optional[int] = ormar.Integer(nullable=True)


class Price(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="lk_prices")

    id: int = ormar.Integer(primary_key=True)
    ratio: Optional[float] = ormar.Float(nullable=True)
    cost: Optional[Decimal] = ormar.Decimal(
        nullable=True, max_digits=8, decimal_places=2
    )
    count: Optional[int] = ormar.Integer(nullable=True)


class Event(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="lk_events")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    day: Optional[datetime.date] = ormar.Date(nullable=True)
    starts: Optional[datetime.datetime] = ormar.DateTime(nullable=True)
    doors: Optional[datetime.time] = ormar.Time(nullable=True)
    stamp: Optional[datetime.datetime] = ormar.DateTime(nullable=True, timezone=True)
    score: int = ormar.Integer(default=0, nullable=False)
    code: Optional[uuid.UUID] = ormar.UUID(nullable=True)
    kind: Optional[LookupKind] = ormar.Enum(enum_class=LookupKind, nullable=True)
    venue: Optional[Venue] = ormar.ForeignKey(Venue)
    secret_day: Optional[datetime.date] = ormar.Date(
        nullable=True,
        encrypt_secret="secret",
        encrypt_backend=ormar.EncryptBackends.FERNET,
    )
    secret_name: Optional[str] = ormar.String(
        max_length=100,
        nullable=True,
        encrypt_secret="secret",
        encrypt_backend=ormar.EncryptBackends.FERNET,
    )


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def events():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            hall = await Venue.objects.create(
                name="Hall", opened=datetime.date(1999, 5, 1), range=70
            )
            await Event.objects.create(
                name="Alpha",
                day=datetime.date(2020, 5, 3),
                starts=datetime.datetime(2020, 5, 3, 10, 30, 15),
                doors=datetime.time(10, 30, 15),
                score=1,
                code=uuid.UUID(int=0xAB << 120),
                kind=LookupKind.GIG,
                venue=hall,
            )
            await Event.objects.create(
                name="beta",
                day=datetime.date(2021, 12, 31),
                starts=datetime.datetime(2021, 12, 31, 23, 59, 59, 999999),
                doors=datetime.time(23, 59, 59, 999999),
                score=5,
                kind=LookupKind.TALK,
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
        ({"score__in": [None]}, []),
        ({"day__not_in": []}, ["Alpha", "Gamma_1", "beta"]),
        ({"score__range": (5, 1)}, []),
        ({"venue__name__iregex": "^h"}, ["Alpha"]),
        ({"kind__not_in": ["gig"]}, ["beta"]),
        ({"kind__not_in": ["TALK"]}, ["Alpha"]),
        ({"code__regex": "^ab0+$"}, ["Alpha"]),
        ({"venue__range__exact": 70}, ["Alpha"]),
        ({"venue__range__range": (70, 80)}, ["Alpha"]),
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
        ({"starts__week_day": 6}, ["beta"]),
        ({"starts__second": 59}, ["beta"]),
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
        ({"starts__date__gte": datetime.datetime(2021, 12, 31, 22)}, ["beta"]),
        ({"starts__date__in": [datetime.datetime(2020, 5, 3), None]}, ["Alpha"]),
        ({"venue__opened_on__year": 1999}, ["Alpha"]),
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
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"score__in": [1, None]}, []),
        ({"score__in": [None]}, []),
        ({"score__in": []}, ["Alpha", "Gamma_1", "beta"]),
        ({"kind__in": ["GIG", None]}, []),
        ({"score__not_in": [1]}, ["Alpha"]),
        ({"score__range": (1, 5)}, ["Gamma_1"]),
        ({"name__regex": "^[A-Z]"}, ["beta"]),
    ],
)
async def test_lookups_in_exclude(events, kwargs, expected):
    assert await names(queryset=Event.objects.exclude(**kwargs)) == expected


@pytest.mark.asyncio
async def test_lookups_on_a_relation(events):
    hall = await Venue.objects.get(name="Hall")
    club = await Venue.objects.create(name="Club")
    await Event.objects.create(name="delta", venue=club)
    assert await names(queryset=Event.objects.filter(venue__not_in=[hall])) == ["delta"]
    assert await names(
        queryset=Event.objects.filter(venue__pk__range=(hall, hall))
    ) == ["Alpha"]
    assert await names(queryset=Event.objects.filter(venue__pk__not_in=[club])) == [
        "Alpha"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operator, value",
    [
        ("not_in", lambda venue: [venue, Venue(name="new")]),
        ("not_in", lambda venue: [Venue(name="new")]),
        ("pk__range", lambda venue: (venue, Venue(name="new"))),
    ],
)
async def test_models_without_a_key_raise(events, operator, value):
    hall = await Venue.objects.get(name="Hall")
    with pytest.raises(QueryDefinitionError, match="takes no None and no model"):
        await Event.objects.filter(**{f"venue__{operator}": value(hall)}).delete()
    assert await Event.objects.count() == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method, kwargs, left",
    [
        ("exclude", {"score__in": [None]}, 3),
        ("exclude", {"score__in": [1, None]}, 3),
        ("exclude", {"venue__in": [Venue(name="new")]}, 3),
        ("exclude", {"score__in": []}, 0),
        ("filter", {"score__not_in": []}, 0),
        ("filter", {"score__not_in": [1]}, 1),
        ("filter", {"score__not_in": [1.5, 1]}, 1),
    ],
)
async def test_delete_by_lists(events, method, kwargs, left):
    await getattr(Event.objects, method)(**kwargs).delete()
    assert await Event.objects.count() == left


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "values, found",
    [
        ([2, 1.5], [1.5, 2]),
        ([Decimal("1.5"), 2], [1.5, 2]),
        ([2, Decimal("0.25")], [0.25, 2]),
        ([Decimal("2"), 1.5], [1.5, 2]),
        ([2, 0.25], [0.25, 2]),
        ([True, 2], [1, 2]),
        ([1, 1.25, Decimal("1.5"), None], [1, 1.5]),
        ([None, 1.5], [1.5]),
    ],
)
@pytest.mark.parametrize("field", ["ratio", "cost", "count"])
async def test_lists_of_mixed_numbers(events, field, values, found):
    stored = [0.25, 1, 1.5, 2, 3]
    if field == "count":
        stored, found = [1, 2, 3], [number for number in found if number % 1 == 0]
    for number in stored:
        await Price.objects.create(**{field: number})
    for listed in (values, values[::-1]):
        matched = Price.objects.filter(**{f"{field}__in": listed})
        assert [
            float(row)
            for row in await matched.order_by(field).values_list(field, flatten=True)
        ] == found
        present = [number for number in listed if number is not None]
        others = Price.objects.filter(**{f"{field}__not_in": present})
        assert [
            float(row)
            for row in await others.order_by(field).values_list(field, flatten=True)
        ] == [number for number in stored if number not in found]


def test_numbers_of_one_type_keep_their_decimal_digits():
    numbers = [2, 0.1, Decimal("1.50"), None]
    types = {int, float, Decimal, type(None)}
    assert values_of_one_type(values=numbers, value_types=types) == [
        Decimal("2"),
        Decimal("0.1"),
        Decimal("1.50"),
        None,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs",
    [
        {"score__not_in": [5]},
        {"score__range": (1, 2)},
        {"name__regex": "^A"},
        {"name__iregex": "^a"},
        {"code__regex": "^ab"},
        {"day__year": 2020},
        {"starts__month": 5},
        {"starts__date": datetime.date(2020, 5, 3)},
    ],
)
async def test_lookups_in_prefetch_and_when(events, kwargs):
    venue = await Venue.objects.prefetch_related(
        ormar.Prefetch("events", queryset=Event.objects.filter(**kwargs))
    ).get(name="Hall")
    assert [event.name for event in venue.events] == ["Alpha"]
    matched = ormar.Case(
        ormar.When(ormar.and_(name="Alpha"), **kwargs, then=1), default=0
    )
    assert await names(queryset=Event.objects.filter(matched == 1)) == ["Alpha"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operator, expected",
    [("in", []), ("not_in", ["Alpha", "Gamma_1", "beta"])],
)
async def test_lists_of_other_types_do_not_share_statements(events, operator, expected):
    key = f"score__{operator}"
    template_cache_for(model_cls=Event).clear()
    await Event.objects.filter(**{key: [1]}).all()
    assert await names(queryset=Event.objects.filter(**{key: [1.5]})) == expected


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
        ({"score__range": (F("score"), 3)}, "F is no value to bind"),
        ({"score__range": F("score")}, "range two values"),
        ({"score__range": Event.objects}, "compared by __in and __not_in"),
        ({"name__regex": None}, "as a string, got None"),
        ({"name__iregex": 5}, "as a string, got 5"),
        ({"name__regex": F("name")}, "regex and iregex a string"),
        ({"range": 5}, "range__exact"),
        ({"score__not_in": [1, None]}, "takes no None"),
        ({"venue__range": 5}, "venue__range__exact"),
        ({"venue__range": (1, 2)}, "venue__pk__range"),
        ({"score__regex": "1"}, "compares text"),
        ({"kind__iregex": "g"}, "compares text"),
        ({"venue__regex": "1"}, "compares text"),
        ({"name__regex": "a", "day__year__regex": "2"}, "compares text"),
        ({"day__year__contains": "20"}, "compares text"),
        ({"starts__date__iexact": "20"}, "compares text"),
        ({"day__year": "2020"}, "compared with numbers, got '2020'"),
        ({"day__year": True}, "compared with numbers"),
        ({"day__month__in": [1, "2"]}, "compared with numbers"),
        ({"day__month__range": (1, "2")}, "compared with numbers"),
        ({"starts__date": "2021-12-31"}, "compared with dates"),
        ({"secret_day__year": 2020}, "encrypted"),
        ({"secret_name__regex": "a"}, "compares text"),
        ({"day__hour": 1}, "no part of the date field"),
        ({"doors__year": 1}, "no part of the time field"),
        ({"day__date": datetime.date(2020, 1, 1)}, "no part of the date field"),
    ],
)
def test_lookup_errors(kwargs, message):
    with pytest.raises(QueryDefinitionError, match=message):
        Event.objects.filter(**kwargs)


@pytest.mark.parametrize(
    "path",
    [
        ["name", "year"],
        ["venue", "year"],
        ["missing", "year"],
        ["score", "day", "year"],
        ["missing", "day", "year"],
    ],
)
def test_paths_without_a_date_field_have_no_date_part(path):
    assert date_part_of(model=Event, path=path) is None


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
            "lk_events.day < :ormar_p0_0",
            {"ormar_p0_0": datetime.date(2020, 1, 1)},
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
