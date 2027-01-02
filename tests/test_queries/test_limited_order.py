"""
Orders of querysets with a limit or an offset decide which rows are read: the
main models of joined relations, limited in a sub query, and the rows of
aggregates.
"""

from typing import Any, Optional

import pytest
import pytest_asyncio

import ormar
from ormar import Count, NullsOrdering
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="lor_authors")

    id: int = ormar.Integer(primary_key=True, name="row-key")
    name: str = ormar.String(max_length=20)
    city: Optional[str] = ormar.String(max_length=20, nullable=True)
    position: int = ormar.Integer(name="sort-order")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="lor books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=20)
    year: Optional[int] = ormar.Integer(nullable=True)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")


create_test_database = init_tests(base_ormar_config)

FIRST, LAST = NullsOrdering.FIRST, NullsOrdering.LAST
CITY: Any = Author.city
AUTHOR: Any = Book.author
BOOKS: Any = Author.books  # type: ignore[attr-defined]


@pytest_asyncio.fixture(autouse=True)
async def library():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            for index, (name, city, position, books) in enumerate(
                [("ann", "Rome", 3, 2), ("bob", None, 1, 3), ("cid", "Bonn", 2, 1)],
                start=1,
            ):
                author = await Author.objects.create(
                    id=index, name=name, city=city, position=position
                )
                for number in range(books):
                    await Book.objects.create(title=f"{name}{number}", author=author)
            yield


async def names(queryset: Any) -> list[str]:
    """Names of the authors the queryset reads, in order"""
    return [author.name for author in await queryset.all()]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order, expected",
    [
        pytest.param(CITY.asc(FIRST), ["bob", "cid", "ann"], id="asc_first"),
        pytest.param(CITY.asc(LAST), ["cid", "ann", "bob"], id="asc_last"),
        pytest.param(CITY.desc(FIRST), ["bob", "ann", "cid"], id="desc_first"),
        pytest.param(CITY.desc(LAST), ["ann", "cid", "bob"], id="desc_last"),
    ],
)
async def test_nulls_ordering_chooses_limited_models(
    order: Any, expected: list
) -> None:
    queryset = Author.objects.select_related("books").order_by(order)
    assert await names(queryset.limit(2)) == expected[:2]
    assert await names(queryset.offset(1)) == expected[1:]
    assert (await queryset.first()).name == expected[0]
    assert (await queryset.last()).name == expected[-1]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "nulls_ordering, expected",
    [pytest.param(FIRST, "bob", id="first"), pytest.param(LAST, "cid", id="last")],
)
async def test_nulls_ordering_of_related_field_chooses_limited_models(
    nulls_ordering: NullsOrdering, expected: str
) -> None:
    books = (
        await Book.objects.select_related("author")
        .order_by(AUTHOR.city.asc(nulls_ordering))
        .limit(1)
        .all()
    )
    assert [book.title[:3] for book in books] == [expected]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "orders, expected",
    [
        pytest.param(["-name", "name"], ["cid", "bob"], id="field"),
        pytest.param(["-pk", "pk"], ["cid", "bob"], id="primary_key"),
    ],
)
async def test_first_of_opposite_orders_chooses_limited_models(
    orders: list, expected: list
) -> None:
    queryset = Author.objects.select_related("books").order_by(orders)
    assert await names(queryset.limit(2)) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first, second, expected",
    [
        pytest.param(FIRST, LAST, "bob", id="nulls_first"),
        pytest.param(LAST, FIRST, "cid", id="nulls_last"),
    ],
)
async def test_first_nulls_ordering_of_one_field_counts(
    first: NullsOrdering, second: NullsOrdering, expected: str
) -> None:
    queryset = Author.objects.order_by([CITY.asc(first), CITY.asc(second)])
    assert (await queryset.first()).name == expected
    assert (await queryset.select_related("books").first()).name == expected


@pytest.mark.asyncio
async def test_limited_models_ordered_by_column_that_needs_quoting() -> None:
    queryset = Author.objects.select_related("books").order_by("position")
    assert await names(queryset.limit(2)) == ["bob", "cid"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "limited, expected",
    [
        pytest.param(lambda queryset: queryset.limit(1), 2, id="limit"),
        pytest.param(lambda queryset: queryset.offset(1), 4, id="offset"),
        pytest.param(lambda queryset: queryset[-1:], 1, id="negative_slice"),
        pytest.param(
            lambda queryset: queryset.select_related("books").limit(1),
            2,
            id="joined_relation",
        ),
        pytest.param(
            lambda queryset: queryset.fields(["name"]).limit(1), 2, id="fields"
        ),
        pytest.param(lambda queryset: queryset, 6, id="all_rows"),
    ],
)
async def test_order_by_annotation_chooses_rows_of_aggregates(
    limited: Any, expected: int
) -> None:
    ordered = Author.objects.annotate(written=Count("books")).order_by("written")
    queryset = limited(ordered)
    assert await queryset.sum("position") == expected
    assert await queryset.exists()
    assert await queryset.count() == len(await queryset.values())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order, expected",
    [
        pytest.param(BOOKS.year.asc(FIRST), ["bob", "cid"], id="asc_first"),
        pytest.param(BOOKS.year.desc(FIRST), ["bob", "ann"], id="desc_first"),
        pytest.param(BOOKS.year.asc(LAST), ["cid", "bob"], id="asc_last"),
        pytest.param(BOOKS.year.desc(LAST), ["ann", "bob"], id="desc_last"),
    ],
)
async def test_one_null_among_related_rows_places_the_model(
    order: Any, expected: list
) -> None:
    for title, year in (
        *(("ann0", 9), ("ann1", 8), ("cid0", 1)),
        *(("bob0", 3), ("bob1", 5)),  # bob2 has no year
    ):
        await Book.objects.filter(title=title).update(year=year)
    queryset = Author.objects.select_related("books").order_by(order)
    everyone = list(dict.fromkeys(await names(queryset)))
    assert everyone[:2] == expected
    assert await names(queryset.limit(2)) == expected
