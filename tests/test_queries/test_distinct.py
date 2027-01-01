from typing import Any, Optional

import pytest
import pytest_asyncio
import sqlalchemy
from sqlalchemy.dialects import postgresql

import ormar
from ormar import Count
from ormar.databases.dialects import DialectRules, PostgresRules
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.order_action import OrderAction
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dst_countries")

    id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=5)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dst_tags")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dst_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)
    city: Optional[str] = ormar.String(max_length=20, nullable=True)
    extra: Optional[dict] = ormar.JSON(nullable=True)
    country: Optional[Country] = ormar.ForeignKey(
        Country, nullable=True, related_name="authors"
    )
    tags: Optional[list[Tag]] = ormar.ManyToMany(Tag, related_name="authors")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dst_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=20)
    year: int = ormar.Integer()
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dst_shelves")

    code: str = ormar.String(max_length=10, primary_key=True)
    number: int = ormar.Integer(primary_key=True)
    room: str = ormar.String(max_length=10)
    size: int = ormar.Integer()


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def library():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            pl = await Country.objects.create(code="pl")
            de = await Country.objects.create(code="de")
            red = await Tag.objects.create(name="red")
            blue = await Tag.objects.create(name="blue")
            ann = await Author.objects.create(
                name="Ann", city="Krakow", country=pl, extra={"a": 1}
            )
            bob = await Author.objects.create(
                name="Bob", city=None, country=de, extra={"a": 1}
            )
            cid = await Author.objects.create(name="Cid", city="Krakow", country=de)
            await Author.objects.create(name="Dan", city=None, country=pl)
            await ann.tags.add(red)
            await ann.tags.add(blue)
            await bob.tags.add(red)
            for title, year, author in (
                ("a1", 2000, ann),
                ("a2", 2010, ann),
                ("b1", 2005, bob),
                ("b2", 2005, bob),
                ("c1", 1990, cid),
            ):
                await Book.objects.create(title=title, year=year, author=author)
            for code, number, room, size in (
                ("A", 1, "north", 3),
                ("A", 2, "north", 5),
                ("B", 1, "south", 4),
            ):
                await Shelf.objects.create(
                    code=code, number=number, room=room, size=size
                )
            yield


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(
            lambda: (
                Book.objects.distinct()
                .order_by("year")
                .values_list("year", flatten=True)
            ),
            [1990, 2000, 2005, 2010],
            id="values_list_flatten",
        ),
        pytest.param(
            lambda: (
                Author.objects.distinct()
                .order_by(
                    OrderAction(
                        order_str="-city", model_cls=Author, nulls_ordering="last"
                    )
                )
                .values("city")
            ),
            [{"city": "Krakow"}, {"city": None}],
            id="nulls_last",
        ),
        pytest.param(
            lambda: (
                Author.objects.distinct()
                .order_by(
                    OrderAction(
                        order_str="city", model_cls=Author, nulls_ordering="first"
                    )
                )
                .values_list("city", flatten=True)
            ),
            [None, "Krakow"],
            id="nulls_first",
        ),
        pytest.param(
            lambda: (
                Author.objects.filter(books__year__gt=1995)
                .distinct()
                .order_by("-name")
                .values_list("name", flatten=True)
            ),
            ["Bob", "Ann"],
            id="rows_repeated_by_reverse_filter",
        ),
        pytest.param(
            lambda: (
                Author.objects.filter(city__isnull=False)
                .distinct()
                .order_by(["country__code", "city"])
                .values_list(["city", "country__code"])
            ),
            [("Krakow", "de"), ("Krakow", "pl")],
            id="related_field",
        ),
        pytest.param(
            lambda: (
                Book.objects.distinct()
                .order_by("-year")
                .limit(2)
                .offset(1)
                .values_list("year", flatten=True)
            ),
            [2005, 2000],
            id="limit_offset_after_distinct",
        ),
        pytest.param(
            lambda: (
                Author.objects.annotate(books_count=Count("books"))
                .distinct()
                .order_by("-books_count")
                .values_list("books_count", flatten=True)
            ),
            [2, 1, 0],
            id="annotation_only",
        ),
        pytest.param(
            lambda: (
                Author.objects.annotate(books_count=Count("books"))
                .distinct()
                .order_by(["country__code", "books_count"])
                .values_list(["country__code", "books_count"])
            ),
            [("de", 1), ("de", 2), ("pl", 0), ("pl", 2)],
            id="field_and_annotation",
        ),
        pytest.param(
            lambda: Shelf.objects.distinct().order_by("room").values("room"),
            [{"room": "north"}, {"room": "south"}],
            id="composite_key_model",
        ),
    ],
)
async def test_distinct_values(library, build: Any, expected: list) -> None:
    assert await build() == expected


@pytest.mark.asyncio
async def test_distinct_values_without_order_returns_each_value_once(library) -> None:
    cities = await Author.objects.distinct().values_list("city", flatten=True)
    assert sorted(cities, key=str) == ["Krakow", None]


@pytest.mark.asyncio
async def test_distinct_values_random_order(library) -> None:
    years = await (
        Book.objects.distinct().order_by("?").values_list("year", flatten=True)
    )
    assert sorted(years) == [1990, 2000, 2005, 2010]


@pytest.mark.asyncio
async def test_distinct_values_of_many_to_many_without_through(library) -> None:
    names = await (
        Author.objects.filter(tags__name__in=["red", "blue"])
        .distinct()
        .order_by("tags__name")
        .values_list("tags__name", flatten=True, exclude_through=True)
    )
    assert names == ["blue", "red"]


@pytest.mark.asyncio
async def test_distinct_values_order_by_field_not_returned_raises(library) -> None:
    with pytest.raises(QueryDefinitionError, match="ordered by the returned fields"):
        await Author.objects.distinct().order_by("name").values("city")


@pytest.mark.asyncio
async def test_distinct_does_not_change_models_or_count(library) -> None:
    authors = await Author.objects.filter(books__year__gt=1995).distinct().all()
    assert [author.name for author in authors] == ["Ann", "Bob"]
    assert await Author.objects.distinct().count() == 4


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(
            lambda: (
                Book.objects.distinct(on="author")
                .order_by("-year")
                .values_list("title", flatten=True)
            ),
            ["a2", "b1", "c1"],
            id="newest_per_author_ties_by_pk",
        ),
        pytest.param(
            lambda: (
                Book.objects.distinct(on=["author"])
                .order_by("year")
                .values_list("title", flatten=True)
            ),
            ["c1", "a1", "b1"],
            id="oldest_per_author",
        ),
        pytest.param(
            lambda: (
                Book.objects.distinct(on=["author__country"])
                .order_by("-year")
                .values_list(["title", "author__country__code"])
            ),
            [("a2", "pl"), ("b1", "de")],
            id="related_field_joined",
        ),
        pytest.param(
            lambda: (
                Book.objects.filter(year__lt=2010)
                .distinct(on="author")
                .order_by("-year")
                .values_list("title", flatten=True)
            ),
            ["b1", "a1", "c1"],
            id="filtered_first",
        ),
        pytest.param(
            lambda: (
                Shelf.objects.distinct(on="room")
                .order_by("-size")
                .values_list(["code", "number"])
            ),
            [("A", 2), ("B", 1)],
            id="composite_key",
        ),
        pytest.param(
            lambda: Shelf.objects.distinct(on="pk").values_list("size", flatten=True),
            [3, 5, 4],
            id="pk_expanded",
        ),
        pytest.param(
            lambda: (
                Author.objects.annotate(books_count=Count("books"))
                .distinct(on="country")
                .order_by("-books_count")
                .values_list(["name", "books_count"])
            ),
            [("Ann", 2), ("Bob", 2)],
            id="annotation_order",
        ),
        pytest.param(
            lambda: (
                Author.objects.distinct(on="extra")
                .order_by("name")
                .values_list("name", flatten=True)
            ),
            ["Ann", "Cid"],
            id="json_field",
        ),
        pytest.param(
            lambda: (
                Book.objects.distinct(on=[Book.author])
                .order_by("-year")
                .values_list("title", flatten=True)
            ),
            ["a2", "b1", "c1"],
            id="field_accessor",
        ),
        pytest.param(
            lambda: (
                Book.objects.select_related("author__country")
                .distinct(on="year")
                .order_by(["-author__name", "year"])
                .values_list("title", flatten=True)
            ),
            ["c1", "b1", "a1", "a2"],
            id="values_ordered_by_part_of_a_joined_path",
        ),
    ],
)
async def test_distinct_on(library, build: Any, expected: list) -> None:
    assert await build() == expected


@pytest.mark.asyncio
async def test_distinct_on_reads_kept_rows_only(library) -> None:
    newest = Book.objects.distinct(on="author").order_by("-year")
    assert await newest.count() == 3
    assert await newest.exists()
    assert await newest.min("year") == 1990
    assert await newest.sum("year") == 2010 + 2005 + 1990
    assert [book.title for book in await newest.limit(2).all()] == ["a2", "b1"]
    assert (await newest.get()).title == "a2"
    assert [book.title async for book in newest.iterate()] == ["a2", "b1", "c1"]


@pytest.mark.asyncio
async def test_distinct_on_keeps_the_same_rows_read_in_another_order(library) -> None:
    newest = Book.objects.distinct(on="author").order_by("-year")
    assert (await newest.exclude(title="c1").last()).title == "b1"
    assert [book.title for book in await newest[-2:].all()] == ["b1", "c1"]
    assert (await Author.objects.distinct(on="city").get()).name == "Bob"


@pytest.mark.asyncio
async def test_distinct_on_ties_go_to_the_lowest_primary_key(library) -> None:
    ann = await Author.objects.get(name="Ann")
    await Book.objects.create(title="a3", year=1990, author=ann)
    oldest = await (
        Book.objects.distinct(on="author__city").order_by("year").values("title")
    )
    assert oldest == [{"title": "c1"}, {"title": "b1"}]


@pytest.mark.asyncio
async def test_distinct_on_random_order_with_limited_join(library) -> None:
    books = await (
        Book.objects.select_related("author")
        .distinct(on="author")
        .order_by("?")
        .limit(5)
        .all()
    )
    assert sorted(book.title[0] for book in books) == ["a", "b", "c"]


@pytest.mark.asyncio
async def test_distinct_on_aggregate_of_excluded_field(library) -> None:
    newest = Book.objects.exclude_fields("year").distinct(on="author")
    assert await newest.order_by("-year").sum("year") == 2010 + 2005 + 1990


@pytest.mark.asyncio
async def test_distinct_on_order_by_relation_not_joined_raises(library) -> None:
    with pytest.raises(QueryDefinitionError, match="select_related.'author'"):
        await Book.objects.distinct(on="year").order_by("author__name").all()


@pytest.mark.asyncio
async def test_distinct_values_cannot_be_locked(library) -> None:
    with pytest.raises(QueryDefinitionError, match="cannot lock the values"):
        await Author.objects.distinct().select_for_update().values("city")


@pytest.mark.asyncio
async def test_distinct_values_without_fields_raises(library) -> None:
    nothing = Country.objects.exclude_fields(["id", "code"])
    with pytest.raises(QueryDefinitionError, match="returns no field"):
        await nothing.distinct().values()


@pytest.mark.asyncio
async def test_distinct_on_with_annotation_order_in_aggregates(library) -> None:
    most_books = (
        Author.objects.annotate(books_count=Count("books"))
        .distinct(on="country")
        .order_by(["-books_count", "-name"])
    )
    assert await most_books.count() == 2
    assert await most_books.max("name") == "Bob"


@pytest.mark.asyncio
async def test_distinct_on_paginated_select_related(library) -> None:
    authors = (
        await Author.objects.select_related("books")
        .distinct(on="city")
        .order_by("-name")
        .limit(5)
        .all()
    )
    assert [(author.name, len(author.books)) for author in authors] == [
        ("Dan", 0),
        ("Cid", 1),
    ]


@pytest.mark.asyncio
async def test_distinct_on_relation_proxy(library) -> None:
    ann = await Author.objects.get(name="Ann")
    books = await ann.books.distinct(on="author").order_by("-year").all()
    assert [book.title for book in books] == ["a2"]


@pytest.mark.asyncio
async def test_distinct_on_select_for_update(library) -> None:
    async with base_ormar_config.database.transaction():
        books = (
            await Book.objects.distinct(on="author")
            .order_by("-year")
            .select_for_update()
            .all()
        )
    assert [book.title for book in books] == ["a2", "b1", "c1"]


@pytest.mark.parametrize(
    "on, message",
    [
        pytest.param("-year", "takes field names", id="direction"),
        pytest.param("?", "takes field names", id="random"),
        pytest.param("", "takes field names", id="empty_name"),
        pytest.param([], "at least one field", id="no_fields"),
        pytest.param(["year", 3], "takes field names", id="not_a_string"),
        pytest.param("nope", "has no field 'nope'", id="unknown_field"),
        pytest.param("nope__name", "follows no relation", id="unknown_relation"),
        pytest.param("author__books__year", "reverse or many to many", id="reverse"),
        pytest.param("author__tags", "reverse or many to many", id="many_to_many"),
    ],
)
def test_distinct_on_rejects(on: Any, message: str) -> None:
    with pytest.raises(QueryDefinitionError, match=message):
        Book.objects.distinct(on=on)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "write",
    [
        pytest.param(lambda queryset: queryset.delete(each=True), id="delete"),
        pytest.param(lambda queryset: queryset.update(each=True, year=1), id="update"),
        pytest.param(
            lambda queryset: queryset.update_returning(each=True, year=1),
            id="update_returning",
        ),
    ],
)
async def test_distinct_on_writes_raise(library, write: Any) -> None:
    with pytest.raises(QueryDefinitionError, match="do not apply distinct"):
        await write(Book.objects.distinct(on="author"))
    assert await Book.objects.count() == 5


def test_distinct_changes_the_statement_cache_key() -> None:
    keys = {
        queryset.select_cache_key(variant=(), limit=None, offset=None, order_bys=None)
        for queryset in (
            Book.objects,
            Book.objects.distinct(),
            Book.objects.distinct(on="author"),
            Book.objects.distinct(on="year"),
        )
    }
    assert len(keys) == 4


@pytest.mark.asyncio
async def test_distinct_prefetch_queryset_raises(library) -> None:
    with pytest.raises(QueryDefinitionError, match="distinct"):
        await Author.objects.prefetch_related(
            ormar.Prefetch("books", queryset=Book.objects.distinct(on="year"))
        ).all()


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda: Book.objects.distinct().distinct(on="year"), id="on"),
        pytest.param(lambda: Book.objects.distinct(on="year").distinct(), id="plain"),
        pytest.param(
            lambda: Book.objects.distinct(on="year").distinct(on="author"),
            id="other_fields",
        ),
    ],
)
def test_distinct_twice_differently_raises(build: Any) -> None:
    with pytest.raises(QueryDefinitionError, match="once per queryset"):
        build()


def test_distinct_twice_the_same_way() -> None:
    assert Book.objects.distinct(on="year").distinct(on=["year"])._shape == (
        Book.objects.distinct(on="year")._shape
    )


@pytest.mark.asyncio
async def test_distinct_values_of_json_field(library) -> None:
    extras = await (
        Author.objects.filter(extra__isnull=False)
        .distinct()
        .values_list("extra", flatten=True)
    )
    assert extras == [{"a": 1}]


@pytest.mark.parametrize(
    "column_type, cast",
    [
        pytest.param(sqlalchemy.JSON(), True, id="json"),
        pytest.param(postgresql.JSONB(), False, id="jsonb"),
        pytest.param(sqlalchemy.Integer(), False, id="other"),
    ],
)
def test_postgres_compares_json_as_jsonb(column_type: Any, cast: bool) -> None:
    column = sqlalchemy.column("extra", type_=column_type).label("extra")
    compared = PostgresRules(backend_name="postgresql").comparable_column(column=column)
    assert compared.key == "extra"
    assert ("CAST" in str(compared.compile(dialect=postgresql.dialect()))) == cast


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, expected",
    [
        pytest.param(
            lambda: (
                Author.objects.filter(books__year__gt=1995)
                .distinct(on="country")
                .order_by("name")
                .values_list("name", flatten=True)
            ),
            ["Ann", "Bob"],
            id="reverse_filter",
        ),
        pytest.param(
            lambda: (
                Author.objects.filter(tags__name__in=["red", "blue"])
                .distinct(on="country")
                .order_by("-name")
                .values_list(["name", "country__code"])
            ),
            [("Bob", "de"), ("Ann", "pl")],
            id="many_to_many_filter_and_related_field",
        ),
        pytest.param(
            lambda: (
                Author.objects.filter(books__year__gt=1995)
                .annotate(written=Count("books"))
                .distinct(on="country")
                .order_by("-written")
                .values_list(["name", "written"])
            ),
            [("Ann", 2), ("Bob", 2)],
            id="annotation",
        ),
    ],
)
async def test_distinct_on_values_return_each_kept_row_once(
    library, build: Any, expected: list
) -> None:
    assert await build() == expected


def test_other_databases_compare_json_as_it_is() -> None:
    column = sqlalchemy.column("extra", type_=sqlalchemy.JSON()).label("extra")
    assert DialectRules(backend_name="mysql").comparable_column(column=column) is column
