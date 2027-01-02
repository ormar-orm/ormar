import contextlib
import enum
import weakref
from typing import Optional

import pytest
import pytest_asyncio
from sqlalchemy.exc import DBAPIError

import ormar
from ormar import Case, F, Func, When
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.templates import template_cache_for
from tests.lifespan import init_tests
from tests.settings import DATABASE_URL, create_config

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


class FvcTags(enum.Enum):
    RED = ["r"]
    BLUE = ("b",)


class FvcPaint(enum.Enum):
    WHITE = "w"
    SNOW = "w"
    BLACK = "k"


class FvcPriority(enum.IntEnum):
    LOW = 1
    HIGH = 2


class FvcStrict(enum.Enum):
    YES = "y"

    # fails for a value that is no name either, a filter must not call it
    _missing_ = classmethod(lambda cls, value: cls[value.upper()])


class FvcAccess(enum.Flag):
    READ = 1
    WRITE = 2
    FULL = 3


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="fvc_shelves")

    size: FvcSize = ormar.Enum(enum_class=FvcSize, primary_key=True)


class Item(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="fvc_items")

    id: int = ormar.Integer(primary_key=True)
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf)
    tags: FvcTags = ormar.Enum(enum_class=FvcTags)
    paint: FvcPaint = ormar.Enum(
        enum_class=FvcPaint,
        name="paint_column",
        enum_name="fvcmarked",
        values_callable=lambda paint: [f"{member.value}!" for member in paint],
    )
    gloss: FvcPaint = ormar.Enum(enum_class=FvcPaint, enum_name="fvcgloss")
    priority: FvcPriority = ormar.Enum(enum_class=FvcPriority, store_values=True)
    strict: FvcStrict = ormar.Enum(enum_class=FvcStrict)
    access: FvcAccess = ormar.Enum(enum_class=FvcAccess)


class Slot(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="fvc_slots")

    size: FvcSize = ormar.Enum(enum_class=FvcSize, primary_key=True)
    number: int = ormar.Integer(primary_key=True)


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
        (lambda m: Book.objects.filter(author__country__iexact=m["PL"]), ["a"]),
        (
            lambda m: Book.objects.filter(
                Func("abs", F("id")) == Book(id=0, title="z")
            ),
            [],
        ),
    ],
    ids=[
        "models",
        "a model and a key",
        "exclude",
        "field accessor",
        "pk of the relation",
        "to_field list",
        "to_field",
        "iexact",
        "expression",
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
    ids=str,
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


@pytest.mark.asyncio
async def test_a_queryset_run_again_binds_the_key_a_model_has_then(library):
    dan = Author(name="Dan")
    one = Book.objects.filter(author=dan)
    listed = Book.objects.filter(author__in=[dan])
    assert await titles(queryset=one) == []
    assert await titles(queryset=listed) == []
    await dan.save()
    await Book.objects.create(title="d", author=dan)
    assert await titles(queryset=one) == ["d"]
    assert await titles(queryset=listed) == ["d"]
    assert await titles(queryset=listed.order_by("id")) == ["d"]


@pytest.mark.asyncio
async def test_in_keeps_the_values_it_was_given(library):
    names = ["a"]
    queryset = Book.objects.filter(title__in=names)
    names.append("b")
    assert await titles(queryset=queryset) == ["a"]


def unknown_member():
    """A PostgreSQL enum type rejects a value it lacks, others find no row."""
    rejected = pytest.raises(DBAPIError, match="invalid input value for enum")
    is_postgres = DATABASE_URL.startswith("postgresql")
    return rejected if is_postgres else contextlib.nullcontext()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first, expected",
    [(["bogus"], []), ([7], []), ([7, 1], ["a"]), ([1, 7], ["a"])],
    ids=str,
)
async def test_a_value_no_member_has_leaves_the_next_query_alone(
    library, first, expected
):
    template_cache_for(model_cls=Book).clear()
    with unknown_member():
        async with base_ormar_config.database.transaction():
            assert await titles(Book.objects.filter(size__in=first)) == expected
    assert await titles(queryset=Book.objects.filter(size__in=["SMALL"])) == ["a"]
    members = [FvcSize.SMALL, FvcSize.LARGE]
    assert await titles(queryset=Book.objects.filter(size__in=members)) == ["a", "b"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset",
    [
        Book.objects.filter(size=7),
        Book.objects.filter(size="bogus"),
        Item.objects.filter(strict="bogus"),
    ],
    ids=["number", "text", "enum with _missing_"],
)
async def test_a_single_value_no_member_has_finds_nothing(library, queryset):
    with unknown_member():
        async with base_ormar_config.database.transaction():
            assert await queryset.all() == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kwargs, found",
    [
        ({"tags": ["r"]}, True),
        ({"tags": ("b",)}, False),
        ({"paint": "SNOW"}, True),
        ({"paint": "w"}, True),
        ({"paint": "w!"}, True),
        ({"paint": "k!"}, False),
        ({"paint_column": "w"}, True),
        ({"gloss": "SNOW"}, True),
        ({"gloss": "k"}, False),
        ({"priority": "LOW"}, True),
        ({"priority": 2}, False),
        ({"priority": 7}, False),
        ({"strict": "y"}, True),
        ({"access": 3}, True),
        ({"access": "FULL"}, True),
        ({"access": 1}, False),
        ({"shelf": 1}, True),
        ({"shelf": "LARGE"}, False),
        ({"shelf__in": [1, 2]}, True),
        ({"shelf__in": [FvcSize.LARGE]}, False),
        ({"shelf__pk": 1}, True),
    ],
    ids=str,
)
async def test_enum_columns_of_every_kind(kwargs, found):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            shelf = await Shelf.objects.create(size=FvcSize.SMALL)
            await Item.objects.create(
                shelf=shelf,
                tags=FvcTags.RED,
                paint=FvcPaint.WHITE,
                gloss=FvcPaint.WHITE,
                priority=FvcPriority.LOW,
                strict=FvcStrict.YES,
                access=FvcAccess.FULL,
            )
            assert await Item.objects.filter(**kwargs).exists() is found


@pytest.mark.asyncio
async def test_an_enum_in_a_composite_key():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            slot = await Slot.objects.create(size=FvcSize.SMALL, number=1)
            await Slot.objects.create(size=FvcSize.LARGE, number=1)
            keys = (key for key in [(FvcSize.SMALL, 1)])
            assert await Slot.objects.filter(pk__in=keys).all() == [slot]
            assert await Slot.objects.filter(pk=slot).all() == [slot]


@pytest.mark.asyncio
async def test_a_filter_group_with_a_generator_can_be_used_again(library):
    group = ormar.or_(title__in=(name for name in ["a", "b"]))
    assert await titles(queryset=Book.objects.filter(group)) == ["a", "b"]
    assert await titles(queryset=Book.objects.exclude(group)) == ["c"]
    compared = F("title").in_(name for name in ["a", "b"])
    assert await titles(queryset=Book.objects.filter(compared)) == ["a", "b"]
    assert await titles(queryset=Book.objects.exclude(compared)) == ["c"]


@pytest.mark.parametrize(
    "kwargs, message",
    [
        ({"title__in": None}, "title__in takes a list of values, got None"),
        ({"title__in": 5}, "title__in takes a list of values, got 5"),
        ({"title__in": "ab"}, "title__in takes a list of values, got 'ab'"),
        ({"pk__in": 5}, "pk__in takes a list of values, got 5"),
        ({"author__in": Author(id=1, name="Ann")}, "author__in takes a list of values"),
    ],
    ids=["None", "number", "text", "pk", "model"],
)
def test_in_takes_a_list_of_values(kwargs, message):
    with pytest.raises(QueryDefinitionError, match=message):
        Book.objects.filter(**kwargs)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition",
    [
        lambda author: ormar.or_(author=author),
        lambda author: Book.author == author,
        lambda author: F("id").in_([author]) | ormar.and_(author=author),
        lambda author: ormar.or_(author__in=[author]),
    ],
    ids=["or_", "field", "F", "list"],
)
async def test_filter_groups_take_a_weakly_held_model(library, condition):
    author = weakref.proxy(library["ann"])
    found = await titles(queryset=Book.objects.filter(condition(author)))
    assert "a" in found
    assert found == await titles(
        queryset=Book.objects.filter(condition(library["ann"]))
    )


@pytest.mark.asyncio
async def test_expressions_take_a_weakly_held_model(library):
    author = weakref.proxy(library["ann"])
    found = await Author.objects.filter(F("id") == author).all()
    assert [author.name for author in found] == ["Ann"]


@pytest.mark.asyncio
async def test_a_group_with_a_dictionary_view_filters_a_prefetch(library):
    queryset = Book.objects.filter(ormar.or_(title__in={"a": 1}.keys()))
    author = await Author.objects.prefetch_related(
        ormar.Prefetch("books", queryset=queryset)
    ).get(name="Ann")
    assert [book.title for book in author.books] == ["a"]


@pytest.mark.asyncio
@pytest.mark.parametrize("held", [lambda model: model, weakref.proxy], ids=["", "weak"])
async def test_an_enum_field_takes_a_model_by_its_key(library, held):
    small = Shelf(size=FvcSize.SMALL)
    shelf = held(small)
    for condition in (
        ormar.and_(size=shelf),
        ormar.and_(size__in=[shelf]),
        Book.size == shelf,
        F("size") == shelf,
    ):
        assert await titles(queryset=Book.objects.filter(condition)) == ["a"]
    assert await Book.objects.exclude(size=shelf).delete() == 1
    assert await titles(queryset=Book.objects.filter(size=FvcSize.SMALL)) == ["a"]


@pytest.mark.asyncio
@pytest.mark.parametrize("value", [FvcLevel.LOW, {"a": 1}], ids=["member", "dict"])
async def test_a_value_of_another_kind_is_refused(library, value):
    for kwargs in ({"size": value}, {"size__in": [value]}):
        with pytest.raises((LookupError, TypeError, DBAPIError)):
            async with base_ormar_config.database.transaction():
                await Book.objects.exclude(**kwargs).delete()
    assert await Book.objects.count() == 3


@pytest.mark.asyncio
async def test_a_group_keeps_the_list_it_was_given(library):
    names = ["a"]
    groups = [ormar.or_(title__in=names), F("title").in_(names)]
    names.append("b")
    for group in groups:
        assert await titles(queryset=Book.objects.filter(group)) == ["a"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition", [{"score": {1}}, {"score__exact": {1}}], ids=["plain", "exact"]
)
async def test_a_set_is_no_single_value(library, condition):
    for refused in (ormar.and_(**condition), F("score") == {1}):
        with pytest.raises((TypeError, DBAPIError, LookupError)):
            async with base_ormar_config.database.transaction():
                await Book.objects.exclude(refused).delete()
    with pytest.raises((TypeError, DBAPIError, LookupError)):
        async with base_ormar_config.database.transaction():
            await Book.objects.exclude(**condition).delete()


@pytest.mark.asyncio
async def test_a_not_in_group_with_a_generator_can_be_used_again(library):
    for group in (
        ormar.and_(title__not_in=(name for name in ["a", "b"])),
        F("title").not_in(name for name in ["a", "b"]),
    ):
        assert await titles(queryset=Book.objects.filter(group)) == ["c"]
        assert await titles(queryset=Book.objects.filter(group)) == ["c"]
        assert await Book.objects.exclude(group).count() == 2
