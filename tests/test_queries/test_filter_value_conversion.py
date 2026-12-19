import enum
import weakref
from typing import Optional

import pytest
import pytest_asyncio

import ormar
from ormar import Case, F, When
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.filter_action import filter_value_of
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class FvcKind(str, enum.Enum):
    POEM = "poem"
    NOVEL = "novel"


class FvcSize(enum.IntEnum):
    SMALL = 1
    LARGE = 2


class FvcLevel(enum.Enum):
    LOW = 10
    HIGH = 20


class FvcGrade(enum.Enum):
    POOR = 3
    GOOD = 4


class FvcSwap(enum.Enum):
    A = "B"
    B = "X"


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="fvc_countries")

    id: int = ormar.Integer(primary_key=True)
    iso: str = ormar.String(max_length=2, unique=True)


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="fvc_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    country: Optional[Country] = ormar.ForeignKey(Country, to_field="iso")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="fvc_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    author: Optional[Author] = ormar.ForeignKey(Author)
    kind: Optional[FvcKind] = ormar.Enum(enum_class=FvcKind, nullable=True)
    size: Optional[FvcSize] = ormar.Enum(enum_class=FvcSize, nullable=True)
    level: Optional[FvcLevel] = ormar.Enum(enum_class=FvcLevel, nullable=True)
    grade: Optional[FvcGrade] = ormar.Enum(
        enum_class=FvcGrade, nullable=True, store_values=True
    )
    score: int = ormar.Integer(default=0)
    swap: Optional[FvcSwap] = ormar.Enum(
        enum_class=FvcSwap, nullable=True, store_values=True
    )


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def library():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            poland = await Country.objects.create(iso="PL")
            france = await Country.objects.create(iso="FR")
            ann = await Author.objects.create(name="Ann", country=poland)
            bob = await Author.objects.create(name="Bob", country=france)
            cid = await Author.objects.create(name="Cid")
            await Book.objects.create(
                title="a",
                author=ann,
                kind=FvcKind.POEM,
                size=FvcSize.SMALL,
                level=FvcLevel.LOW,
                grade=FvcGrade.POOR,
                swap=FvcSwap.A,
            )
            await Book.objects.create(
                title="b",
                author=bob,
                kind=FvcKind.NOVEL,
                size=FvcSize.LARGE,
                level=FvcLevel.HIGH,
                grade=FvcGrade.GOOD,
                swap=FvcSwap.B,
            )
            await Book.objects.create(title="c", author=cid)
            yield {"ann": ann, "bob": bob, "cid": cid, "PL": poland, "FR": france}


async def titles(queryset):
    return sorted(book.title for book in await queryset.all())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, expected",
    [
        (lambda m: Book.objects.filter(author__in=[m["ann"], m["bob"]]), ["a", "b"]),
        (lambda m: Book.objects.filter(author__in=[m["ann"], m["cid"].id]), ["a", "c"]),
        (lambda m: Book.objects.exclude(author__in=[m["ann"]]), ["b", "c"]),
        (lambda m: Book.objects.filter(Book.author.in_([m["bob"]])), ["b"]),  # type: ignore[union-attr]
        (lambda m: Book.objects.filter(author__pk__in=[m["cid"]]), ["c"]),
        (
            lambda m: Book.objects.filter(author__country__in=[m["PL"], m["FR"]]),
            ["a", "b"],
        ),
        (lambda m: Book.objects.filter(author__country=m["FR"]), ["b"]),
    ],
)
async def test_models_in_in_lists_are_bound_by_the_key_they_are_referenced_by(
    library, build, expected
):
    assert await titles(queryset=build(library)) == expected


@pytest.mark.asyncio
async def test_when_condition_binds_models_of_an_in_list(library):
    updated = await Book.objects.update(
        each=True,
        score=Case(
            When(author__in=[library["ann"], library["cid"]], then=7), default=1
        ),
    )
    assert updated == 3
    scores = await Book.objects.order_by("title").values_list("score", flatten=True)
    assert scores == [7, 1, 7]


@pytest.mark.asyncio
async def test_when_condition_with_models_in_a_filter_value(library):
    ranked = Case(When(author__in=[library["bob"]], then=5), default=0)
    assert await titles(queryset=Book.objects.filter(score__lt=ranked)) == ["b"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"kind": "poem"}, ["a"]),
        ({"kind": "NOVEL"}, ["b"]),
        ({"kind": FvcKind.NOVEL}, ["b"]),
        ({"kind__in": ["poem", "NOVEL"]}, ["a", "b"]),
        ({"size": 1}, ["a"]),
        ({"size": "LARGE"}, ["b"]),
        ({"size__in": [1, 2]}, ["a", "b"]),
        ({"size__ne": 1}, ["b"]),
        ({"level": 20}, ["b"]),
        ({"level": "LOW"}, ["a"]),
        ({"level__in": [10, FvcLevel.HIGH]}, ["a", "b"]),
        ({"grade": 4}, ["b"]),
        ({"grade": "POOR"}, ["a"]),
        ({"grade__in": [3]}, ["a"]),
        ({"kind": None}, ["c"]),
        ({"swap": "B"}, ["a"]),
        ({"swap": "X"}, ["b"]),
        ({"swap": "A"}, ["a"]),
        ({"swap__in": ["B", "X"]}, ["a", "b"]),
    ],
)
async def test_enum_filters_take_member_values_and_names(library, kwargs, expected):
    assert await titles(queryset=Book.objects.filter(**kwargs)) == expected


@pytest.mark.asyncio
async def test_enum_raw_values_in_when_conditions(library):
    await Book.objects.update(
        each=True, score=Case(When(level__in=[20], then=9), default=0)
    )
    assert await titles(queryset=Book.objects.filter(score=9)) == ["b"]


@pytest.mark.asyncio
async def test_enum_raw_values_compared_with_expressions(library):
    assert await titles(queryset=Book.objects.filter(F("size") == 2)) == ["b"]


@pytest.mark.parametrize(
    "kwargs",
    [{"score__bogus": 1}, {"title__year": 1}, {"author__name__not_a_lookup": "x"}],
)
def test_a_lookup_the_field_does_not_have_names_the_field(kwargs):
    with pytest.raises(QueryDefinitionError, match="not a relation"):
        Book.objects.filter(**kwargs)


@pytest.mark.parametrize(
    "value, expected",
    [("unknown", "unknown"), (7, 7), ("poem", FvcKind.POEM), (None, None)],
)
def test_values_no_member_has_are_bound_as_given(value, expected):
    field = Book.ormar_config.model_fields["kind"]
    assert filter_value_of(field=field, value=value) == expected


@pytest.mark.asyncio
async def test_in_reads_a_generator_once(library):
    names = (name for name in ["a", "c"])
    assert await titles(queryset=Book.objects.filter(title__in=names)) == ["a", "c"]
    authors = (author for author in [library["ann"], library["bob"]])
    assert await titles(queryset=Book.objects.filter(author__in=authors)) == [
        "a",
        "b",
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, expected",
    [
        ({"kind__iexact": None}, ["c"]),
        ({"kind__iexact": "POEM"}, ["a"]),
        ({"score__iexact": 0}, ["a", "b", "c"]),
        ({"title__iexact": "A"}, ["a"]),
    ],
)
async def test_iexact_takes_none_and_non_text_columns(library, kwargs, expected):
    assert await titles(queryset=Book.objects.filter(**kwargs)) == expected


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"title__in": None}, "takes a list"),
        ({"title__in": 5}, "takes a list"),
        ({"title__in": "ab"}, "takes a list"),
        ({"author__bogus": 1}, "'bogus' is no field of Author"),
        ({"bogus": 1}, "'bogus' is no field of Book"),
        ({"bogus__name": 1}, "'bogus' is no field of Book"),
    ],
)
def test_filter_definition_errors(kwargs, message):
    with pytest.raises(QueryDefinitionError, match=message):
        Book.objects.filter(**kwargs)


@pytest.mark.asyncio
async def test_models_in_a_list_of_a_plain_field_bind_their_keys(library):
    found = await Author.objects.filter(
        id__in=[library["ann"], library["bob"].id]
    ).all()
    assert sorted(author.name for author in found) == ["Ann", "Bob"]


@pytest.mark.asyncio
async def test_models_of_a_relation_list_bind_their_keys(library):
    book = await Book.objects.select_related("author").get(title="a")
    books = list(book.author.books)
    assert any(isinstance(item, weakref.ProxyType) for item in books)
    assert await titles(queryset=Book.objects.filter(id__in=books)) == ["a"]
