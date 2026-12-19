import decimal
from typing import Any, Optional

import pytest
import pytest_asyncio

import ormar
from ormar import Avg, Case, Coalesce, Count, F, Func, Max, Min, Sum, When
from ormar.exceptions import QueryDefinitionError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="grp_countries")

    id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=5)


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="grp_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)
    fee: int = ormar.Integer(default=0)
    country: Optional[Country] = ormar.ForeignKey(Country, related_name="authors")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="grp_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=20)
    year: int = ormar.Integer()
    price: Optional[int] = ormar.Integer(nullable=True)
    extra: Optional[dict] = ormar.JSON(nullable=True)
    author: Optional[Author] = ormar.ForeignKey(
        Author, nullable=True, related_name="books"
    )


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def library():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            pl = await Country.objects.create(code="pl")
            de = await Country.objects.create(code="de")
            ann = await Author.objects.create(name="Ann", fee=10, country=pl)
            bob = await Author.objects.create(name="Bob", fee=20, country=de)
            cid = await Author.objects.create(name="Cid", fee=30, country=de)
            for title, year, price, author in (
                ("a1", 2000, 10, ann),
                ("a2", 2010, 30, ann),
                ("b1", 2005, None, bob),
                ("b2", 2005, 15, bob),
                ("c1", 1991, 5, cid),
            ):
                await Book.objects.create(
                    title=title, year=year, price=price, author=author, extra={"y": 1}
                )
            yield ann


def per_author() -> Any:
    return Book.objects.group_by("author__name").annotate(
        books=Count("id"), newest=Max("year")
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(
            lambda: per_author().order_by("author__name").values(),
            [
                {"author__name": "Ann", "books": 2, "newest": 2010},
                {"author__name": "Bob", "books": 2, "newest": 2005},
                {"author__name": "Cid", "books": 1, "newest": 1991},
            ],
            id="values",
        ),
        pytest.param(
            lambda: (
                per_author()
                .having(books__gt=1)
                .order_by("-newest")
                .values_list(["author__name", "books"])
            ),
            [("Ann", 2), ("Bob", 2)],
            id="having_gt",
        ),
        pytest.param(
            lambda: per_author().having(books=1).values_list("newest", flatten=True),
            [1991],
            id="having_exact_returns_named_only",
        ),
        pytest.param(
            lambda: (
                per_author()
                .having(author__name__in=["Ann", "Cid"])
                .having(newest__gte=2000)
                .values_list("author__name", flatten=True)
            ),
            ["Ann"],
            id="having_group_field_and_chained",
        ),
        pytest.param(
            lambda: (
                per_author()
                .having(books__ne=2, newest__lt=2000, newest__lte=1991)
                .values_list("books", flatten=True)
            ),
            [1],
            id="having_ne_lt_lte",
        ),
        pytest.param(
            lambda: (
                Book.objects.group_by("author__name")
                .annotate(cheapest=Min("price"))
                .having(cheapest__isnull=False)
                .order_by("-cheapest")
                .values_list(["author__name", "cheapest"])
            ),
            [("Bob", 15), ("Ann", 10), ("Cid", 5)],
            id="having_isnull_false",
        ),
        pytest.param(
            lambda: (
                Book.objects.group_by("title")
                .annotate(top=Max("price"))
                .having(top__isnull=True)
                .values_list("title", flatten=True)
            ),
            ["b1"],
            id="having_isnull_true",
        ),
        pytest.param(
            lambda: (
                Book.objects.group_by("author__country__code")
                .annotate(
                    books=Count("id"),
                    authors=Count("author__id", distinct=True),
                    fees=Sum("author__fee"),
                )
                .order_by("author__country__code")
                .values()
            ),
            [
                {"author__country__code": "de", "books": 3, "authors": 2, "fees": 70},
                {"author__country__code": "pl", "books": 2, "authors": 1, "fees": 20},
            ],
            id="related_fields_and_distinct_count",
        ),
        pytest.param(
            lambda: (
                Book.objects.filter(year__gt=1995)
                .group_by(["author__country__code", "year"])
                .annotate(books=Count("id"))
                .order_by(["-books", "year"])
                .limit(2)
                .values_list(["year", "author__country__code", "books"])
            ),
            [(2005, "de", 2), (2000, "pl", 1)],
            id="filtered_several_fields_limited",
        ),
        pytest.param(
            lambda: (
                Book.objects.annotate(decade=Func("floor", F("year") * 0.1))
                .group_by("decade")
                .annotate(books=Count("id"))
                .order_by("decade")
                .values_list("books", flatten=True)
            ),
            [1, 3, 1],
            id="grouped_by_annotation",
        ),
        pytest.param(
            lambda: (
                Book.objects.group_by("year")
                .annotate(
                    label=Case(When(year__gt=2004, then=Count("id")), default=0),
                    twice=Count("id") * 2,
                )
                .order_by("year")
                .values_list(["year", "label", "twice"])
            ),
            [(1991, 0, 2), (2000, 0, 2), (2005, 2, 4), (2010, 1, 2)],
            id="aggregates_in_expressions",
        ),
        pytest.param(
            lambda: (
                Book.objects.group_by("author__name")
                .distinct()
                .order_by("author__name")
                .values_list("author__name", flatten=True)
            ),
            ["Ann", "Bob", "Cid"],
            id="with_distinct",
        ),
        pytest.param(
            lambda: (
                Book.objects.distinct(on="author")
                .order_by("-year")
                .group_by("year")
                .annotate(books=Count("id"))
                .values_list(["year", "books"])
            ),
            [(2010, 1), (2005, 1), (1991, 1)],
            id="grouping_kept_rows",
        ),
    ],
)
async def test_group_by_values(library, build: Any, expected: list) -> None:
    assert await build() == expected


@pytest.mark.asyncio
async def test_group_by_function_of_aggregate(library) -> None:
    rows = await (
        Book.objects.group_by("title")
        .annotate(top=Coalesce(Max("price"), 0))
        .having(top__lt=10)
        .order_by("title")
        .values_list(["title", "top"])
    )
    assert rows == [("b1", 0), ("c1", 5)]


@pytest.mark.asyncio
async def test_group_by_without_annotations(library) -> None:
    years = (
        await Book.objects.group_by("year")
        .order_by("-year")
        .values_list("year", flatten=True)
    )
    assert years == [2010, 2005, 2000, 1991]


@pytest.mark.asyncio
async def test_group_by_aggregate_types(library) -> None:
    rows = await (
        Book.objects.group_by("author__name")
        .annotate(total=Sum("year"), average=Avg("year"))
        .order_by("author__name")
        .values()
    )
    assert [row["total"] for row in rows] == [4010, 4010, 1991]
    assert all(isinstance(row["total"], int) for row in rows)
    assert [row["average"] for row in rows] == [2005, 2005, 1991]
    assert all(isinstance(row["average"], decimal.Decimal) for row in rows)


@pytest.mark.asyncio
async def test_group_by_count_and_exists(library) -> None:
    assert await per_author().count() == 3
    assert await per_author().having(books=2).count() == 2
    assert await per_author().having(books__gt=1).exists()
    assert not await per_author().having(books__gt=2).exists()


@pytest.mark.asyncio
async def test_group_by_relation_proxy(library) -> None:
    ann = library
    rows = await (
        ann.books.group_by("author").annotate(books=Count("id")).values_list("books")
    )
    assert rows == [(2,)]
    rows = (
        await ann.books.group_by("author")
        .annotate(books=Count("id"))
        .having(books__gt=2)
        .values()
    )
    assert rows == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "read",
    [
        pytest.param(lambda queryset: queryset.all(), id="all"),
        pytest.param(lambda queryset: queryset.get(), id="get"),
        pytest.param(lambda queryset: queryset.max("year"), id="aggregate"),
        pytest.param(lambda queryset: queryset.delete(each=True), id="delete"),
        pytest.param(lambda queryset: queryset.update(each=True, year=1), id="update"),
        pytest.param(lambda queryset: queryset.values(["title"]), id="ungrouped_field"),
        pytest.param(
            lambda queryset: queryset.order_by("year").values(),
            id="order_by_ungrouped_field",
        ),
    ],
)
async def test_group_by_rejects(library, read: Any) -> None:
    with pytest.raises(QueryDefinitionError):
        await read(per_author())


@pytest.mark.parametrize(
    "build, message",
    [
        pytest.param(lambda: Book.objects.group_by([]), "at least one", id="empty"),
        pytest.param(
            lambda: Book.objects.annotate(books=Count("id")),
            "has to start with a reverse",
            id="aggregate_of_rows_without_group_by",
        ),
        pytest.param(
            lambda: Author.objects.annotate(written=Count("books")).group_by("name"),
            "not grouped",
            id="annotation_before_not_grouped",
        ),
        pytest.param(
            lambda: Book.objects.group_by("author").annotate(next=F("year") + 1),
            "outside of an aggregate",
            id="ungrouped_field_in_annotation",
        ),
        pytest.param(
            lambda: Author.objects.group_by("name").annotate(
                written=Count("books__id")
            ),
            "group the queryset of the related model",
            id="reverse_relation",
        ),
        pytest.param(
            lambda: Book.objects.group_by("author").annotate(
                books=Count("id").filter(year=1)
            ),
            "filter the queryset",
            id="aggregate_filter",
        ),
        pytest.param(
            lambda: Book.objects.group_by("books"), "has no field", id="unknown"
        ),
        pytest.param(
            lambda: Book.objects.group_by("author__books"),
            "reverse or many to many",
            id="reverse_field",
        ),
        pytest.param(
            lambda: Book.objects.having(year=1), "groups of group_by", id="no_group"
        ),
        pytest.param(
            lambda: per_author().having(title=1), "neither", id="having_unknown_name"
        ),
        pytest.param(
            lambda: per_author().having(books__contains=1),
            "is not one of",
            id="having_operator",
        ),
        pytest.param(
            lambda: Book.objects.group_by("author").group_by("year"),
            "once per queryset",
            id="group_by_twice",
        ),
        pytest.param(
            lambda: Book.objects.group_by("author").annotate(
                recent=Case(When(year__gt=2000, then=Count("id")), default=0)
            ),
            "outside of an aggregate",
            id="ungrouped_field_in_condition",
        ),
    ],
)
def test_group_by_definition_errors(build: Any, message: str) -> None:
    with pytest.raises(QueryDefinitionError, match=message):
        build()


def test_group_by_changes_the_statement_cache_key() -> None:
    keys = {
        queryset.select_cache_key(variant=(), limit=None, offset=None, order_bys=None)
        for queryset in (
            Book.objects.group_by("author"),
            Book.objects.group_by("year"),
            Book.objects.group_by("year").having(year=1),
            Book.objects.group_by("year").having(year__gt=1),
            Book.objects.group_by("year").having(year__isnull=True),
            Book.objects.group_by("year").having(year__isnull=False),
        )
    }
    assert len(keys) == 6


@pytest.mark.asyncio
async def test_group_by_prefetch_queryset_raises(library) -> None:
    with pytest.raises(QueryDefinitionError, match="group_by"):
        await Author.objects.prefetch_related(
            ormar.Prefetch("books", queryset=Book.objects.group_by("year"))
        ).all()


@pytest.mark.asyncio
async def test_group_by_annotation_named_like_a_joined_column(library) -> None:
    rows = await (
        Book.objects.annotate(fee=F("price") + 0)
        .group_by("fee")
        .annotate(fees=Sum("author__fee"))
        .having(fee__isnull=False)
        .order_by("fee")
        .values_list(["fee", "fees"])
    )
    assert rows == [(5, 30), (10, 10), (15, 20), (30, 10)]


@pytest.mark.asyncio
async def test_group_by_json_field(library) -> None:
    rows = await (
        Book.objects.group_by("extra").annotate(books=Count("id")).values_list()
    )
    assert rows == [({"y": 1}, 5)]


@pytest.mark.asyncio
async def test_having_compares_like_filter(library) -> None:
    ann = library
    await Book.objects.create(title="n1", year=1991, author=None)
    per_author_id = Book.objects.group_by("author").annotate(books=Count("id"))
    assert await per_author_id.having(author=None).values_list("books") == [(1,)]
    assert await per_author_id.having(author=ann).values_list("books") == [(2,)]
    assert await per_author_id.having(author__in=[ann]).values_list("books") == [(2,)]
    assert await per_author_id.having(author__ne=None).count() == 3


def test_having_none_changes_the_statement_cache_key() -> None:
    grouped = Book.objects.group_by("author").annotate(books=Count("id"))
    keys = {
        queryset.select_cache_key(variant=(), limit=None, offset=None, order_bys=None)
        for queryset in (grouped.having(author=None), grouped.having(author=1))
    }
    assert len(keys) == 2
