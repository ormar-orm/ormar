import contextlib
import datetime

import pytest
import pytest_asyncio
from sqlalchemy.exc import DBAPIError

import ormar
from ormar.queryset.templates import template_cache_for
from ormar.queryset.templates.cache_keys import first_listed
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Reading(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ilt_readings")

    id: int = ormar.Integer(primary_key=True)
    score: int = ormar.Integer()
    day: datetime.date = ormar.Date()


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def readings():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            template_cache_for(model_cls=Reading).clear()
            await Reading.objects.create(id=1, score=1, day=datetime.date(2020, 1, 2))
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


@pytest.mark.parametrize(
    "values, first", [([3, 4], 3), ((5,), 5), ([], None), ({7: "a"}.keys(), 7)]
)
def test_first_listed_value(values, first):
    assert first_listed(values=values) == first


def test_a_generator_is_left_unread():
    values = (value for value in [1, 2])
    assert first_listed(values=values) is None
    assert list(values) == [1, 2]
