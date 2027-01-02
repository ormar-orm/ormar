import enum
import gc
import uuid
import weakref
from typing import ForwardRef, Optional

import pytest
import pytest_asyncio
import sqlalchemy

import ormar
from ormar import Case, Coalesce, Count, Exists, F, OuterRef, When
from ormar.databases.connection import DatabaseConnection
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.templates import template_cache_for
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Publisher(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_publishers")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    publisher: Optional[Publisher] = ormar.ForeignKey(Publisher)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    author: Optional[Author] = ormar.ForeignKey(Author)
    score: int = ormar.Integer(default=0, nullable=False)


class Order(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_orders")

    tenant_id: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True)


class Line(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_lines")

    id: int = ormar.Integer(primary_key=True)
    order: Optional[Order] = ormar.ForeignKey(Order)


class SqLevel(enum.IntEnum):
    LOW = 1
    HIGH = 2


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_countries")

    id: int = ormar.Integer(primary_key=True)
    iso: str = ormar.String(max_length=2, unique=True)


class Rank(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_ranks")

    level: SqLevel = ormar.Enum(enum_class=SqLevel, primary_key=True)
    label: str = ormar.String(max_length=10)


class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_members")

    id: int = ormar.Integer(primary_key=True, name="member_id")
    name: str = ormar.String(max_length=10, name="member_name")
    country: Optional[Country] = ormar.ForeignKey(
        Country, to_field="iso", name="country_iso"
    )
    rank: Optional[Rank] = ormar.ForeignKey(Rank)
    boss: Optional[ForwardRef("Member")] = ormar.ForeignKey(  # type: ignore # noqa: F821
        ForwardRef("Member"), related_name="minions"
    )


Member.update_forward_refs()


class Badge(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_badges")

    member: Member = ormar.OneToOne(Member, primary_key=True, related_name="badge")
    color: str = ormar.String(max_length=10)


class Sample(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sq_samples")

    id: int = ormar.Integer(primary_key=True)
    first: str = ormar.String(max_length=10)
    last: str = ormar.String(max_length=10)
    full: str = ormar.String(max_length=20)
    level: SqLevel = ormar.Enum(enum_class=SqLevel)
    token: uuid.UUID = ormar.UUID()


other_config = ormar.OrmarConfig(
    metadata=sqlalchemy.MetaData(),
    database=DatabaseConnection("sqlite+aiosqlite:///other_subqueries.db"),
)


class Elsewhere(ormar.Model):
    ormar_config = other_config.copy(tablename="sq_elsewhere")

    id: int = ormar.Integer(primary_key=True)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def library():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            north = await Publisher.objects.create(name="North")
            south = await Publisher.objects.create(name="South")
            ann = await Author.objects.create(name="Ann", publisher=north)
            bob = await Author.objects.create(name="Bob", publisher=south)
            await Author.objects.create(name="Cid")
            for title, author, score in [
                ("a1", ann, 5),
                ("a2", ann, 1),
                ("b1", bob, 2),
                ("Bob", None, 0),
            ]:
                await Book.objects.create(title=title, author=author, score=score)
            yield


@pytest_asyncio.fixture()
async def members():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Country.objects.create(id=7, iso="DE")
            poland = await Country.objects.create(id=8, iso="PL")
            low = await Rank.objects.create(level=SqLevel.LOW, label="low")
            high = await Rank.objects.create(level=SqLevel.HIGH, label="high")
            ann = await Member.objects.create(name="Ann", country=poland, rank=high)
            bob = await Member.objects.create(name="Bob", boss=ann, rank=low)
            await Member.objects.create(name="Cid", boss=bob, rank=low)
            await Badge.objects.create(member=ann, color="red")
            await Badge.objects.create(member=bob, color="blue")
            yield


def books_by(**kwargs):
    return Book.objects.filter(author=OuterRef("id"), **kwargs)


async def names(queryset):
    return sorted(
        getattr(row, "title", None) or row.name for row in await queryset.all()
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset, expected",
    [
        (
            Book.objects.filter(author__in=Author.objects.filter(name="Ann")),
            ["a1", "a2"],
        ),
        (
            Book.objects.exclude(author__in=Author.objects.filter(name="Ann")),
            ["b1"],
        ),
        (
            Book.objects.filter(
                author__in=Author.objects.filter(publisher__name="South")
            ),
            ["b1"],
        ),
        (
            Book.objects.filter(Book.author.in_(Author.objects.filter(name="Bob"))),  # type: ignore[union-attr]
            ["b1"],
        ),
        (
            Book.objects.filter(title__in=Author.objects.fields("name")),
            ["Bob"],
        ),
        (
            Book.objects.filter(
                F("title").in_(Author.objects.filter(name="Bob").fields("name"))
            ),
            ["Bob"],
        ),
        (
            Book.objects.filter(
                author__in=Book.objects.filter(score=1).fields("author")
            ),
            ["a1", "a2"],
        ),
        (
            Book.objects.filter(
                author__in=Author.objects.filter(name="Bob").fields("id")
            ),
            ["b1"],
        ),
        (
            Book.objects.filter(title__in=Author.objects.exclude_fields(["publisher"])),
            ["Bob"],
        ),
        (
            Book.objects.filter(author__id__in=Author.objects.exclude(name="Ann")),
            ["b1"],
        ),
        (
            Book.objects.filter(id__in=Book.objects.filter(score__gte=2)),
            ["a1", "b1"],
        ),
        (
            Author.objects.filter(
                id__in=Author.objects.filter(
                    publisher__in=Publisher.objects.filter(name="North")
                )
            ),
            ["Ann"],
        ),
        (
            Book.objects.filter(
                author__in=Author.objects.filter(ormar.or_(name="Ann", name__ne="Ann"))
            ),
            ["a1", "a2", "b1"],
        ),
    ],
)
async def test_in_takes_a_queryset(library, queryset, expected):
    assert await names(queryset=queryset) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset, expected",
    [
        (Author.objects.filter(Exists(books_by())), ["Ann", "Bob"]),
        (
            Author.objects.filter(
                Exists(Book.objects.filter(author=OuterRef("pk"), score__gt=4))
            ),
            ["Ann"],
        ),
        (
            Book.objects.filter(
                Exists(
                    Author.objects.filter(
                        id=OuterRef("author__pk"), publisher__name="South"
                    )
                )
            ),
            ["b1"],
        ),
        (Author.objects.filter(Exists(books_by(score__gt=4))), ["Ann"]),
        (Author.objects.exclude(Exists(books_by())), ["Cid"]),
        (Author.objects.filter(~Exists(books_by())), ["Cid"]),
        (
            Author.objects.filter(ormar.or_(Exists(books_by(title="b1")), name="Cid")),
            ["Bob", "Cid"],
        ),
        (
            Author.objects.filter(Exists(Book.objects.filter(score__gt=4))),
            ["Ann", "Bob", "Cid"],
        ),
        (
            Author.objects.filter(Exists(Book.objects.filter(score__gt=40))),
            [],
        ),
        (
            Book.objects.filter(
                Exists(
                    Book.objects.filter(
                        author=OuterRef("author"), score__gt=OuterRef("score")
                    )
                )
            ),
            ["a2"],
        ),
        (
            Book.objects.filter(
                Exists(
                    Author.objects.filter(
                        name=OuterRef("author__name"), publisher__name="South"
                    )
                )
            ),
            ["b1"],
        ),
        (
            Author.objects.filter(
                Exists(
                    Book.objects.filter(
                        Exists(Book.objects.filter(score__gt=OuterRef("score"))),
                        author=OuterRef("id"),
                    )
                )
            ),
            ["Ann", "Bob"],
        ),
        (
            Author.objects.filter(
                Exists(books_by(title=OuterRef("name")))
                | Exists(Book.objects.filter(title=OuterRef("name")))
            ),
            ["Bob"],
        ),
        (
            Author.objects.filter(
                Exists(
                    Book.objects.filter(
                        score__lt=Case(When(author=OuterRef("id"), then=3), default=0)
                    )
                )
            ),
            ["Ann", "Bob"],
        ),
        (
            Publisher.objects.filter(
                Exists(
                    Author.objects.filter(
                        publisher=OuterRef("id"),
                        id__in=Book.objects.filter(score__gt=4).fields("author"),
                    )
                )
            ),
            ["North"],
        ),
    ],
)
async def test_exists_filters_by_a_correlated_queryset(library, queryset, expected):
    assert await names(queryset=queryset) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset, expected",
    [
        (
            Member.objects.filter(country__in=Country.objects.filter(id=8)),
            ["Ann"],
        ),
        (
            Member.objects.filter(rank__in=Rank.objects.filter(level=2)),
            ["Ann"],
        ),
        (
            Member.objects.filter(rank__pk__in=Rank.objects.filter(level="LOW")),
            ["Bob", "Cid"],
        ),
        (
            Member.objects.filter(pk__in=Member.objects.filter(boss__name="Ann")),
            ["Bob"],
        ),
        (
            Member.objects.filter(
                pk__in=Badge.objects.filter(pk__in=Badge.objects.filter(color="red"))
            ),
            ["Ann"],
        ),
        (
            Member.objects.filter(
                pk__in=Badge.objects.filter(pk__in=Member.objects.filter(name="Bob"))
            ),
            ["Bob"],
        ),
    ],
    ids=[
        "to_field",
        "enum key",
        "enum pk",
        "renamed key",
        "foreign key as the key",
        "foreign key as the key, of the related model",
    ],
)
async def test_subquery_selects_the_key_the_field_stores(members, queryset, expected):
    assert await names(queryset=queryset) == expected


@pytest.mark.asyncio
async def test_outer_ref_reads_a_relation_joined_in_both_queries(members):
    same_name_as_boss = Member.objects.filter(
        name=OuterRef("boss__name"), boss__name=OuterRef("boss__boss__name")
    )
    assert await names(queryset=Member.objects.filter(Exists(same_name_as_boss))) == [
        "Cid"
    ]


@pytest.mark.asyncio
async def test_subqueries_in_an_aggregate_filter_of_a_subquery(library):
    books_of_ann = Count("books").filter(
        Exists(Author.objects.filter(id=OuterRef("author"), publisher__name="North"))
    )
    publishers = Publisher.objects.filter(
        Exists(Author.objects.filter(books_of_ann == 2, publisher=OuterRef("id")))
    )
    assert await names(queryset=publishers) == ["North"]


def publishers_counting(*groups, **kwargs):
    return Publisher.objects.filter(Count("authors").filter(*groups, **kwargs) > 0)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset, expected",
    [
        (
            Author.objects.filter(Exists(publishers_counting(name=OuterRef("name")))),
            ["Ann", "Bob"],
        ),
        (
            Author.objects.filter(
                Exists(
                    publishers_counting(name__ne=OuterRef("name")).filter(
                        id=OuterRef("publisher")
                    )
                )
            ),
            [],
        ),
        (
            Author.objects.filter(
                Exists(
                    publishers_counting(
                        Case(When(name=OuterRef("name"), then=1), default=0) == 1
                    )
                )
            ),
            ["Ann", "Bob"],
        ),
        (
            Book.objects.filter(
                Exists(publishers_counting(name=OuterRef("author__name")))
            ),
            ["a1", "a2", "b1"],
        ),
        (
            Book.objects.filter(
                Exists(
                    Author.objects.filter(
                        Exists(
                            publishers_counting(name=OuterRef("name")).filter(
                                name="North"
                            )
                        ),
                        id=OuterRef("author"),
                    )
                )
            ),
            ["a1", "a2"],
        ),
    ],
    ids=["field", "correlated subquery", "when", "relation", "nested subquery"],
)
async def test_outer_ref_in_an_aggregate_filter(library, queryset, expected):
    assert await names(queryset=queryset) == expected


@pytest.mark.asyncio
async def test_delete_reads_the_written_table_in_a_nested_subquery(library):
    low_scored = Book.objects.filter(author=OuterRef("id"), score=1)
    deleted = await Book.objects.filter(
        Exists(Author.objects.filter(Exists(low_scored), id=OuterRef("author")))
    ).delete()
    assert deleted == 2
    assert await names(queryset=Book.objects) == ["Bob", "b1"]


@pytest.mark.asyncio
async def test_composite_key_is_compared_by_its_parts(library):
    await Order.objects.create(tenant_id=1, number=2)
    await Order.objects.create(tenant_id=3, number=4)
    orders = Order.objects.filter(tenant_id__in=Order.objects.fields("tenant_id"))
    assert await orders.count() == 2
    by_number = Order.objects.filter(number=4).fields("number")
    assert (await orders.get(number__in=by_number)).tenant_id == 3


@pytest.mark.asyncio
async def test_conditions_with_subqueries_are_reused(library):
    scored = ormar.and_(Exists(books_by(score__gt=4)))
    ranked = Case(When(scored, then=1), default=0)
    by_ann = ormar.or_(author__in=Author.objects.filter(name="Ann"))
    for _ in range(2):
        assert await names(queryset=Author.objects.filter(scored)) == ["Ann"]
        assert await names(queryset=Author.objects.exclude(scored)) == ["Bob", "Cid"]
        assert await names(queryset=Author.objects.filter(scored, ranked == 1)) == [
            "Ann"
        ]
        assert await names(queryset=Book.objects.filter(by_ann)) == ["a1", "a2"]
        assert await names(queryset=Book.objects.filter(~by_ann)) == ["b1"]


@pytest.mark.asyncio
async def test_lists_of_a_subquery_take_any_length(library):
    counts = []
    for listed in ([], ["Ann"], ["Ann", "Bob"]):
        authors = Author.objects.filter(name__in=listed)
        counts.append(await Book.objects.filter(author__in=authors).count())
    assert counts == [0, 2, 3]


@pytest.mark.asyncio
async def test_exists_in_counts_deletes_and_updates(library):
    with_books = Author.objects.filter(Exists(books_by()))
    assert await with_books.count() == 2
    assert await with_books.exists()
    assert await Author.objects.filter(Exists(books_by(score=99))).exists() is False
    assert await Author.objects.filter(Exists(books_by(score=1))).update(name="x") == 1
    assert (
        await Book.objects.filter(id__in=Book.objects.filter(score__lt=2)).delete() == 2
    )
    assert await names(queryset=Book.objects) == ["a1", "b1"]


@pytest.mark.asyncio
async def test_exists_in_when_conditions_and_aggregate_filters(library):
    ranked = Case(When(Exists(books_by(score__gt=4)), then=1), default=0)
    assert await names(queryset=Author.objects.filter(ranked == 1)) == ["Ann"]
    assert await names(queryset=Author.objects.filter(id__gt=ranked * 1000000)) == [
        "Bob",
        "Cid",
    ]
    counted = Count("books").filter(
        Exists(Book.objects.filter(author=OuterRef("author"), score__gt=4))
    )
    assert await names(queryset=Author.objects.filter(counted == 2)) == ["Ann"]


@pytest.mark.asyncio
async def test_subqueries_of_one_shape_share_a_statement(library):
    template_cache_for(model_cls=Author).clear()

    def template(score):
        return Author.objects.filter(
            Exists(books_by(score__gt=score))
        ).build_select_template()

    high, low = template(score=4), template(score=1)
    assert high.statement is low.statement
    assert list(high.params.values()) == [4]
    other = Author.objects.filter(
        Exists(Book.objects.filter(title=OuterRef("name"), score__gt=4))
    ).build_select_template()
    assert other.statement is not high.statement
    assert await names(
        queryset=Author.objects.filter(Exists(books_by(score__gt=4)))
    ) == ["Ann"]
    assert await names(
        queryset=Author.objects.filter(Exists(books_by(score__gt=1)))
    ) == [
        "Ann",
        "Bob",
    ]


@pytest.mark.parametrize(
    "build, message",
    [
        (lambda: Exists(Author), "takes a queryset"),
        (
            lambda: Book.objects.filter(author=Author.objects.filter(name="Ann")),
            "compared by __in",
        ),
        (
            lambda: Book.objects.filter(author__in=Book.objects),
            "queryset of Author",
        ),
        (
            lambda: Author.objects.filter(books__in=Book.objects),
            "reverse or many to many",
        ),
        (
            lambda: Order.objects.filter(pk__in=Order.objects),
            "composite primary key",
        ),
        (lambda: Line.objects.filter(order__in=Order.objects), "several columns"),
        (
            lambda: Exists(Line.objects.filter(order=OuterRef("pk"))),
            r"OuterRef\('pk'\)",
        ),
    ],
)
def test_subquery_definition_errors(build, message):
    with pytest.raises(QueryDefinitionError, match=message):
        build()


@pytest.mark.parametrize(
    "build, message",
    [
        (
            lambda: Author.objects.filter(Exists(books_by().limit(1))),
            "no limit",
        ),
        (
            lambda: Author.objects.filter(Exists(books_by().offset(1))),
            "no limit",
        ),
        (
            lambda: Book.objects.filter(
                title__in=Author.objects.fields(["name", "id"]).fields("publisher")
            ),
            "selects one column",
        ),
        (
            lambda: Publisher.objects.filter(
                id__in=Publisher.objects.fields("authors")
            ),
            "'authors' of Publisher is not stored in one",
        ),
        (
            lambda: Author.objects.filter(Exists(books_by().offset(0))),
            "no limit",
        ),
        (
            lambda: Author.objects.filter(Exists(books_by().select_for_update())),
            "select_for_update",
        ),
        (
            lambda: Author.objects.filter(id__in=Elsewhere.objects),
            "another database",
        ),
        (
            lambda: Author.objects.filter(Exists(Elsewhere.objects)),
            "another database",
        ),
        (
            lambda: Book.objects.filter(author__in=Author.objects.fields("name")),
            "'author' takes a queryset of Author giving its 'id'.* got 'name'",
        ),
        (
            lambda: Book.objects.filter(author__in=Author.objects.fields("publisher")),
            "got 'publisher' of Author",
        ),
        (
            lambda: Book.objects.filter(author__in=Author.objects.fields("nope")),
            "Author has no field 'nope'",
        ),
        (
            lambda: Book.objects.filter(id__in=Book.objects.fields(["id", "score"])),
            r"got \['id', 'score'\] of Book",
        ),
        (
            lambda: Book.objects.filter(title__in=Author.objects.fields("nope")),
            "Author has no field 'nope'",
        ),
        (
            lambda: Book.objects.filter(title__in=Book.objects.fields("author__name")),
            "column of its own model Book",
        ),
        (
            lambda: Book.objects.filter(title__in=Book.objects.exclude_fields("title")),
            r"got \['author', 'score'\]",
        ),
        (
            lambda: Book.objects.filter(title__in=Order.objects),
            r"selects one column, got \['tenant_id', 'number'\] of Order",
        ),
        (
            lambda: Publisher.objects.filter(
                Exists(Author.objects.filter(books__title="a1"))
            ),
            "reverse or many to many",
        ),
        (
            lambda: Author.objects.filter(Exists(books_by(title=OuterRef("books")))),
            "OuterRef",
        ),
        (
            lambda: Author.objects.filter(Exists(books_by(title=OuterRef("nope")))),
            "OuterRef",
        ),
        (
            lambda: Line.objects.filter(
                Exists(Order.objects.filter(tenant_id=OuterRef("order__pk")))
            ),
            "composite primary key",
        ),
        (
            lambda: Author.objects.filter(Exists(books_by(title=OuterRef("name__pk")))),
            "OuterRef",
        ),
    ],
)
def test_subquery_resolution_errors(build, message):
    with pytest.raises(QueryDefinitionError, match=message):
        build()


@pytest.mark.asyncio
async def test_subqueries_are_not_allowed_in_update_values(library):
    value = Case(When(Exists(books_by()), then=1), default=0)
    with pytest.raises(QueryDefinitionError, match="no subqueries"):
        await Author.objects.update(each=True, publisher=None, name=value)
    nested = Case(When(F("id") < value, then="x"), default="y")
    with pytest.raises(QueryDefinitionError, match="no subqueries"):
        await Author.objects.update(each=True, name=nested)
    with pytest.raises(QueryDefinitionError, match="upsert"):
        await Book.objects.create(
            id=1,
            title="x",
            on_conflict="update",
            update_values={"score": Case(When(Exists(books_by()), then=1), default=0)},
        )


@pytest.mark.asyncio
async def test_outer_ref_outside_a_subquery_raises(library):
    with pytest.raises(QueryDefinitionError, match="enclosing"):
        await Book.objects.filter(author=OuterRef("id")).all()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "model, name",
    [(Book, "author__in"), (Book, "pk__in"), (Order, "pk__in"), (Line, "order__in")],
)
async def test_coroutine_of_values_list_is_no_filter_value(library, model, name):
    with pytest.raises(QueryDefinitionError, match="narrowed by fields"):
        model.objects.filter(**{name: Author.objects.values_list("id", flatten=True)})


def test_querysets_are_not_iterable():
    with pytest.raises(TypeError):
        iter(Book.objects)
    ann = Author(id=1, name="Ann")
    with pytest.raises(TypeError):
        iter(ann.books.filter(score=1))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build",
    [
        lambda: Book.objects.filter(id__in=[1, Book.objects]),
        lambda: Book.objects.filter(pk__in=[1, Book.objects]),
        lambda: Book.objects.filter(author__in=[Author.objects.filter(name="Ann")]),
        lambda: Author.objects.filter(Exists(books_by(id__in=[OuterRef("id")]))),
        lambda: Book.objects.filter(id__in=[F("score")]),
        lambda: Member.objects.filter(rank__in=[Rank.objects]),
        lambda: Order.objects.filter(pk__in=[Order.objects]),
        lambda: Line.objects.filter(order__in=[Order.objects]),
        lambda: Book.objects.filter(id=F("id") + Book.objects),
        lambda: Book.objects.filter(id=Coalesce(F("id"), Book.objects)),
        lambda: Book.objects.filter(
            id=Case(When(id=1, then=Book.objects), default=Exists(Book.objects))
        ),
        lambda: Book.objects.filter(id=Book.objects.values_list("id")),
        lambda: Book.objects.filter(pk=Book.objects.values_list("id")),
        lambda: Book.objects.filter(id__in=[Book.objects.values_list("id")]),
        lambda: Book.objects.filter(score=F("id") == 1),
    ],
)
async def test_queries_are_no_values_to_bind(library, build):
    with pytest.raises(QueryDefinitionError):
        await build().all()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition, expected",
    [
        (lambda: {"full": OuterRef("first") + OuterRef("last")}, [1]),
        (lambda: {"full": OuterRef("first") + "x"}, [2]),
        (lambda: {"level": Coalesce(OuterRef("level"), SqLevel.LOW)}, [1, 2]),
        (lambda: {"token": Coalesce(OuterRef("token"), uuid.UUID(int=9))}, [1, 2]),
    ],
    ids=["strings", "string and literal", "enum", "uuid"],
)
async def test_outer_ref_has_the_type_of_its_column(library, condition, expected):
    for number, (last, full, level) in enumerate(
        [("b", "ab", SqLevel.LOW), ("c", "ax", SqLevel.HIGH)], start=1
    ):
        await Sample.objects.create(
            id=number,
            first="a",
            last=last,
            full=full,
            level=level,
            token=uuid.UUID(int=number),
        )
    same_row = Sample.objects.filter(id=OuterRef("id"), **condition())
    samples = await Sample.objects.filter(Exists(same_row)).all()
    assert [sample.id for sample in samples] == expected


@pytest.mark.asyncio
async def test_outer_ref_is_compared_on_the_left(library):
    scored = Book.objects.filter(OuterRef("id") == F("author__id"), score__gt=4)
    assert await names(queryset=Author.objects.filter(Exists(scored))) == ["Ann"]
    named = Book.objects.filter(OuterRef("name").in_(["Bob", "Cid"]))
    assert await names(queryset=Author.objects.filter(Exists(named))) == ["Bob", "Cid"]


class TrackedText(str):
    """String whose lifetime can be followed by a weak reference."""


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build",
    [
        lambda name: Book.objects.filter(author__in=Author.objects.filter(name=name)),
        lambda name: Book.objects.filter(Exists(Author.objects.filter(name=name))),
        lambda name: Author.objects.filter(Count("books").filter(title=name) > 0),
        lambda name: Author.objects.filter(name__in=[name]),
        lambda name: Author.objects.filter(
            Exists(Book.objects.filter(title__in=[name]))
        ),
    ],
    ids=["in", "exists", "aggregate", "list", "list in a subquery"],
)
async def test_cached_statements_do_not_keep_values(library, build):
    text = TrackedText("first")
    alive = weakref.ref(text)
    await build(text).all()
    del text
    gc.collect()
    assert alive() is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first, second",
    [
        (
            lambda: Book.objects.filter(title__in=Author.objects.fields("name")),
            lambda: Book.objects.filter(title__in=Author.objects.fields("publisher")),
        ),
        (
            lambda: Book.objects.filter(author__in=Author.objects),
            lambda: Book.objects.filter(author__in=Author.objects.exclude(name="Ann")),
        ),
        (
            lambda: Author.objects.filter(
                Exists(Book.objects.filter(score=OuterRef("id")))
            ),
            lambda: Author.objects.filter(
                Exists(Book.objects.filter(score=OuterRef("publisher")))
            ),
        ),
        (
            lambda: Book.objects.filter(id__in=Author.objects),
            lambda: Book.objects.filter(id__in=Publisher.objects),
        ),
    ],
    ids=["selected column", "exclude", "outer field", "model"],
)
async def test_subqueries_of_other_shapes_build_their_own_statement(
    library, first, second
):
    statement = first().build_select_template().statement
    other = second().build_select_template().statement
    assert statement is not other
    # SQLAlchemy keeps the compiled SQL by this key
    assert statement._generate_cache_key() != other._generate_cache_key()


@pytest.mark.asyncio
async def test_relations_of_an_instance_are_subqueries(library):
    ann = await Author.objects.get(name="Ann")
    assert await names(
        queryset=Book.objects.filter(id__in=ann.books.filter(score__gt=2))
    ) == ["a1"]
    assert await names(
        queryset=Author.objects.filter(Exists(ann.books.filter(score__gt=2)))
    ) == ["Ann", "Bob", "Cid"]
    assert (
        await names(
            queryset=Author.objects.filter(Exists(ann.books.filter(score__gt=20)))
        )
        == []
    )
