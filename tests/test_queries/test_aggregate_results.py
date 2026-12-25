import datetime
import decimal
from typing import Any, Optional, assert_type

import pytest
import pytest_asyncio

import ormar
from ormar import Avg
from ormar.exceptions import QueryDefinitionError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Shop(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggres_shops")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    rank: int = ormar.Integer()


class Sale(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggres_sales")

    id: int = ormar.Integer(primary_key=True)
    items: int = ormar.Integer()
    volume: int = ormar.BigInteger()
    weight: float = ormar.Float()
    price: decimal.Decimal = ormar.Decimal(max_digits=10, decimal_places=2)
    day: datetime.date = ormar.Date()
    sold_at: datetime.datetime = ormar.DateTime()
    note: Optional[str] = ormar.String(max_length=100, nullable=True)
    shop: Optional[Shop] = ormar.ForeignKey(Shop, related_name="sales")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True)
async def sample_data():
    async with base_ormar_config.database:
        await Sale.objects.delete(each=True)
        await Shop.objects.delete(each=True)
        shop = await Shop(name="corner", rank=3).save()
        for number in (1, 2):
            await Sale(
                items=number,
                volume=number * 10,
                weight=number + 0.5,
                price=decimal.Decimal(f"{number}.25"),
                day=datetime.date(2020 + number, 1, 1),
                sold_at=datetime.datetime(2020 + number, 1, 1, 12),
                shop=shop,
            ).save()
        await Shop(name="empty", rank=5).save()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "func_name, column, expected",
    [
        pytest.param("sum", "items", 3, id="sum-integer"),
        pytest.param("sum", "volume", 30, id="sum-big-integer"),
        pytest.param("sum", "weight", 4.0, id="sum-float"),
        pytest.param("sum", "price", decimal.Decimal("3.50"), id="sum-decimal"),
        pytest.param("avg", "items", 1.5, id="avg-integer"),
        pytest.param("avg", "volume", 15.0, id="avg-big-integer"),
        pytest.param("avg", "weight", 2.0, id="avg-float"),
        pytest.param("avg", "price", decimal.Decimal("1.75"), id="avg-decimal"),
        pytest.param("max", "items", 2, id="max-integer"),
        pytest.param("max", "price", decimal.Decimal("2.25"), id="max-decimal"),
        pytest.param("max", "day", datetime.date(2022, 1, 1), id="max-date"),
        pytest.param(
            "min", "sold_at", datetime.datetime(2021, 1, 1, 12), id="min-datetime"
        ),
        pytest.param("min", "weight", 1.5, id="min-float"),
    ],
)
async def test_aggregates_have_the_type_of_the_field(func_name, column, expected):
    async with base_ormar_config.database:
        result = await getattr(Sale.objects, func_name)(column)
        assert (type(result), result) == (type(expected), expected)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "column, expected",
    [
        pytest.param("items", 0, id="integer"),
        pytest.param("weight", 0.0, id="float"),
        pytest.param("price", decimal.Decimal("0"), id="decimal"),
    ],
)
async def test_sum_of_no_rows_is_zero_of_the_field_type(column, expected):
    async with base_ormar_config.database:
        result = await Sale.objects.filter(items__gt=10).sum(column)
        assert (type(result), result) == (type(expected), expected)


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", ["avg", "max", "min"])
async def test_other_aggregates_of_no_rows_are_none(func_name):
    async with base_ormar_config.database:
        queryset = Sale.objects.filter(items__gt=10)
        assert await getattr(queryset, func_name)("items") is None


@pytest.mark.asyncio
async def test_sum_of_no_related_rows_is_zero():
    async with base_ormar_config.database:
        queryset = Shop.objects.filter(name="empty")
        assert await queryset.sum(["rank", "sales__items"]) == {
            "rank": 5,
            "sales__items": 0,
        }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset, column, expected",
    [
        pytest.param(
            lambda: Sale.objects.exclude_fields("items"), "items", 3, id="excluded"
        ),
        pytest.param(
            lambda: Sale.objects.fields("weight"), "items", 3, id="not-in-fields"
        ),
        pytest.param(
            lambda: Sale.objects.select_related("shop").exclude_fields("shop__rank"),
            "shop__rank",
            6,
            id="excluded-related",
        ),
        pytest.param(
            lambda: Sale.objects.exclude_fields("shop"),
            "shop__rank",
            6,
            id="excluded-relation",
        ),
        pytest.param(
            lambda: Sale.objects.fields(["shop__name"]),
            "shop__rank",
            6,
            id="other-related-field",
        ),
    ],
)
async def test_aggregates_read_columns_left_out_of_the_fields(
    queryset, column, expected
):
    async with base_ormar_config.database:
        assert await queryset().sum(column) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "method, expected",
    [pytest.param("count", 2, id="count"), pytest.param("exists", True, id="exists")],
)
async def test_count_and_exists_ignore_the_fields(method, expected):
    async with base_ormar_config.database:
        queryset = Sale.objects.fields("weight").exclude_fields("weight")
        assert await getattr(queryset, method)() == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "columns, expected",
    [
        pytest.param(lambda: Sale.items, 3, id="accessor"),
        pytest.param(
            lambda: Sale.shop.rank,  # type: ignore[union-attr]
            6,
            id="related-accessor",
        ),
        pytest.param(
            lambda: [Sale.items, "volume"],
            {"items": 3, "volume": 30},
            id="list-of-accessor-and-path",
        ),
    ],
)
async def test_aggregates_take_field_accessors(columns, expected):
    async with base_ormar_config.database:
        assert await Sale.objects.sum(columns()) == expected


@pytest.mark.asyncio
async def test_aggregates_of_accessors_are_typed_as_the_field() -> None:
    async with base_ormar_config.database:
        shop = await Shop.objects.get(name="corner")
        assert assert_type(await Sale.objects.sum(Sale.items), int) == 3
        assert assert_type(
            await Sale.objects.sum(Sale.price), decimal.Decimal
        ) == decimal.Decimal("3.50")
        assert assert_type(await Sale.objects.avg(Sale.weight), Optional[float]) == 2.0
        assert assert_type(
            await Sale.objects.avg(Sale.price), Optional[decimal.Decimal]
        ) == decimal.Decimal("1.75")
        assert assert_type(
            await Sale.objects.max(Sale.day), Optional[datetime.date]
        ) == datetime.date(2022, 1, 1)
        assert assert_type(await Sale.objects.min(Sale.note), Optional[str]) is None
        assert assert_type(await Sale.objects.sum("items"), Any) == 3
        assert await shop.sales.sum(Sale.items) == 3
        assert await shop.sales.avg(Sale.items) == 1.5
        assert await shop.sales.max(Sale.day) == datetime.date(2022, 1, 1)
        assert await shop.sales.min(Sale.day) == datetime.date(2021, 1, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path, expected",
    [
        pytest.param("sales__weight", 2.0, id="float"),
        pytest.param("sales__items", 1.5, id="integer"),
        pytest.param("sales__price", decimal.Decimal("1.75"), id="decimal"),
    ],
)
async def test_annotated_average_follows_the_field_type(path, expected):
    async with base_ormar_config.database:
        rows = await Shop.objects.annotate(average=Avg(path)).values_list(
            ["name", "average"]
        )
        assert sorted(rows) == [("corner", expected), ("empty", None)]
        assert type(sorted(rows)[0][1]) is type(expected)


@pytest.mark.asyncio
async def test_average_of_decimal_field_keeps_its_precision():
    async with base_ormar_config.database:
        await Sale.objects.filter(items=2).update(price=decimal.Decimal("2.00"))
        await Sale.objects.filter(items=1).update(price=decimal.Decimal("1.00"))
        await Sale(
            items=3,
            volume=1,
            weight=1.0,
            price=decimal.Decimal("1.00"),
            day=datetime.date(2020, 1, 1),
            sold_at=datetime.datetime(2020, 1, 1),
        ).save()
        result = await Sale.objects.avg("price")
        assert isinstance(result, decimal.Decimal)
        assert abs(result - decimal.Decimal(4) / 3) < decimal.Decimal("1e-5")
        assert len(str(result).split(".")[1]) > 5


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", ["sum", "avg", "max", "min"])
async def test_aggregate_of_no_columns_raises(func_name):
    async with base_ormar_config.database:
        with pytest.raises(QueryDefinitionError, match="at least one column"):
            await getattr(Sale.objects, func_name)([])


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "expression, expected",
    [
        pytest.param(lambda: Avg("sales__items") * 2, 3.0, id="integer-times"),
        pytest.param(lambda: Avg("sales__items") + 1, 2.5, id="integer-plus"),
        pytest.param(lambda: Avg("sales__weight") * 2, 4.0, id="float-times"),
        pytest.param(lambda: Avg("sales__weight") + 1, 3.0, id="float-plus"),
    ],
)
async def test_arithmetic_on_average_is_a_float(expression, expected):
    async with base_ormar_config.database:
        rows = await (
            Shop.objects.filter(name="corner")
            .annotate(value=expression())
            .values_list("value", flatten=True)
        )
        assert (type(rows[0]), rows[0]) == (float, expected)
