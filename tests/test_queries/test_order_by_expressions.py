from typing import Any, Optional

import pytest
import pytest_asyncio
import sqlalchemy

import ormar
from ormar import Count, F, Func, Random
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.order_action import OrderAction
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="oex_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)
    rank: Optional[int] = ormar.Integer(nullable=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="oex_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=20)
    year: int = ormar.Integer()
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def library():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            ann = await Author.objects.create(name="ann", rank=2)
            bob = await Author.objects.create(name="Bobby", rank=None)
            cid = await Author.objects.create(name="Cy", rank=1)
            for title, year, author in (
                ("a1", 2000, ann),
                ("a2", 2010, ann),
                ("b1", 2005, bob),
                ("c1", 1991, cid),
                ("c2", 1999, cid),
                ("c3", 1995, cid),
            ):
                await Book.objects.create(title=title, year=year, author=author)
            yield


def names(queryset: Any) -> Any:
    return queryset.values_list("name", flatten=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order, expected",
    [
        pytest.param(Func("lower", F("name")), ["ann", "Bobby", "Cy"], id="function"),
        pytest.param(
            Func("lower", F("name")).desc(), ["Cy", "Bobby", "ann"], id="desc"
        ),
        pytest.param(Count("books").desc(), ["Cy", "ann", "Bobby"], id="aggregate"),
        pytest.param(
            [Count("books"), "-name"], ["Bobby", "ann", "Cy"], id="with_field_order"
        ),
        pytest.param(
            F("rank").asc(nulls_ordering=ormar.NullsOrdering.FIRST),
            ["Bobby", "Cy", "ann"],
            id="nulls_first",
        ),
        pytest.param(
            (F("rank") * -1).desc(nulls_ordering=ormar.NullsOrdering.LAST),
            ["Cy", "ann", "Bobby"],
            id="arithmetic_nulls_last",
        ),
        pytest.param(
            sqlalchemy.text("length(name) DESC"), ["Bobby", "ann", "Cy"], id="raw_sql"
        ),
    ],
)
async def test_order_by_expression(library, order: Any, expected: list) -> None:
    assert await names(Author.objects.order_by(order)) == expected


@pytest.mark.asyncio
async def test_order_by_expression_of_related_model(library) -> None:
    titles = await Book.objects.order_by(
        [Func("lower", F("author__name")).desc(), "year"]
    ).values_list("title", flatten=True)
    assert titles == ["c1", "c3", "c2", "b1", "a1", "a2"]


@pytest.mark.asyncio
async def test_order_by_random_expression_order(library) -> None:
    assert sorted(await names(Author.objects.order_by(Random().desc()))) == [
        "Bobby",
        "Cy",
        "ann",
    ]


@pytest.mark.asyncio
async def test_order_by_expression_is_not_returned(library) -> None:
    ordered = Author.objects.order_by(Count("books").desc())
    author = await ordered.first()
    assert author.name == "Cy"
    assert dict(ormar.annotations_of(author)) == {}
    assert await ordered.values(["name"]) == [
        {"name": "Cy"},
        {"name": "ann"},
        {"name": "Bobby"},
    ]
    assert list((await ordered.limit(1).values())[0]) == ["id", "name", "rank"]
    assert await ordered.count() == 3


@pytest.mark.asyncio
async def test_order_by_expression_limits_select_related(library) -> None:
    authors = (
        await Author.objects.select_related("books")
        .order_by(Count("books").desc())
        .limit(1)
        .all()
    )
    assert [(author.name, len(author.books)) for author in authors] == [("Cy", 3)]


@pytest.mark.asyncio
async def test_order_by_expression_keeps_statements_apart(library) -> None:
    by_name = await names(Author.objects.order_by(Func("lower", F("name"))))
    by_count = await names(Author.objects.order_by(Count("books")))
    assert by_name == ["ann", "Bobby", "Cy"]
    assert by_count == ["Bobby", "ann", "Cy"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset",
    [
        pytest.param(
            Book.objects.select_related("author")
            .order_by(sqlalchemy.text("title"))
            .limit(1),
            id="select_related",
        ),
        pytest.param(
            Book.objects.filter(author__name="ann")
            .order_by(sqlalchemy.text("title"))
            .offset(1),
            id="related_filter",
        ),
    ],
)
async def test_order_by_raw_sql_with_limited_joined_relation_raises(
    library, queryset: Any
) -> None:
    with pytest.raises(QueryDefinitionError, match="joins a relation"):
        await queryset.all()


@pytest.mark.asyncio
async def test_first_of_relation_by_raw_sql_raises(library) -> None:
    author = await Author.objects.get(name="ann")
    with pytest.raises(QueryDefinitionError, match="joins a relation"):
        await author.books.order_by(sqlalchemy.text("title")).first()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "columns",
    [
        pytest.param(slice(-2, None), id="negative_slice"),
        pytest.param(-1, id="negative_index"),
    ],
)
async def test_negative_slice_of_raw_sql_order_raises(library, columns: Any) -> None:
    with pytest.raises(QueryDefinitionError, match="cannot reverse"):
        Author.objects.order_by(sqlalchemy.text("name"))[columns]


@pytest.mark.asyncio
async def test_last_of_raw_sql_order_raises(library) -> None:
    with pytest.raises(QueryDefinitionError, match="cannot reverse"):
        await Author.objects.order_by(sqlalchemy.text("name")).last()


@pytest.mark.asyncio
async def test_last_by_expression(library) -> None:
    last = await Author.objects.order_by(Func("lower", F("name"))).last()
    assert last.name == "Cy"


@pytest.mark.asyncio
async def test_raw_sql_order_does_not_share_the_statement_of_a_field(library) -> None:
    by_field = Author.objects.order_by("name").sql()
    by_text = Author.objects.order_by(sqlalchemy.text("name")).sql()
    assert by_field.endswith("ORDER BY oex_authors.name")
    assert by_text.endswith("ORDER BY name")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset, expected",
    [
        pytest.param(
            Author.objects.order_by(Count("books")).limit(2), 2, id="expression"
        ),
        pytest.param(
            Author.objects.annotate(written=Count("books"))
            .order_by(sqlalchemy.text("written"))
            .limit(2),
            2,
            id="raw_sql",
        ),
        pytest.param(
            Author.objects.annotate(written=Count("books")).order_by(
                sqlalchemy.text("written")
            ),
            3,
            id="raw_sql_without_limit",
        ),
    ],
)
async def test_aggregates_read_the_rows_the_order_chooses(
    library, queryset: Any, expected: int
) -> None:
    assert await queryset.sum("rank") == expected
    assert await queryset.exists()


@pytest.mark.parametrize(
    "again, computed",
    [
        pytest.param(Count("books"), 2, id="same"),
        pytest.param(Count("books").desc(), 2, id="other_direction"),
        pytest.param(F("rank") * 2, 2, id="same_constant"),
        pytest.param(F("rank") * 3, 3, id="other_constant"),
    ],
)
def test_expression_ordered_twice_is_computed_once(again: Any, computed: int) -> None:
    queryset = Author.objects.order_by([Count("books"), F("rank") * 2])
    assert len(queryset.order_by(again)._annotations) == computed


@pytest.mark.asyncio
async def test_first_order_by_the_same_expression_counts(library) -> None:
    rank = F("rank") * 2
    ordered = Author.objects.order_by(
        [
            rank.asc(nulls_ordering=ormar.NullsOrdering.LAST),
            rank.asc(nulls_ordering=ormar.NullsOrdering.FIRST),
        ]
    )
    assert await names(ordered) == ["Cy", "ann", "Bobby"]


def test_order_by_expression_does_not_show_the_hidden_name() -> None:
    queryset = Author.objects.order_by([Count("books").desc(), F("rank") * 2])
    assert [order.query_str for order in queryset.order_bys] == [
        "-expression 1",
        "expression 2",
    ]


@pytest.mark.parametrize(
    "order, expected",
    [
        pytest.param(F("rank").asc(), "rank", id="no_nulls"),
        pytest.param(
            F("rank").desc(nulls_ordering=ormar.NullsOrdering.FIRST),
            "CASE WHEN (rank IS NULL) THEN 1 ELSE 0 END DESC, rank DESC",
            id="nulls_first",
        ),
        pytest.param(
            F("rank").asc(nulls_ordering=ormar.NullsOrdering.LAST),
            "CASE WHEN (rank IS NULL) THEN 1 ELSE 0 END, rank",
            id="nulls_last",
        ),
    ],
)
def test_ordered_clause_orders_a_window(order: Any, expected: str) -> None:
    action: Any = Author.objects.order_by(order).order_bys[0]
    clause = action.ordered_clause(clause=sqlalchemy.column("rank"))
    window = sqlalchemy.func.row_number().over(order_by=[clause])
    assert str(window) == f"row_number() OVER (ORDER BY {expected})"


def test_order_by_condition_raises() -> None:
    with pytest.raises(QueryDefinitionError, match="not FilterGroup"):
        Author.objects.order_by(F("rank") > 1)  # type: ignore[arg-type]


def test_order_by_raw_sql_with_parameters_raises() -> None:
    with pytest.raises(QueryDefinitionError, match="without bound parameters"):
        Author.objects.order_by(sqlalchemy.text("name = :name").bindparams(name="a"))


def test_order_by_expression_rejects_invalid_nulls_ordering() -> None:
    with pytest.raises(ValueError, match="Invalid option"):
        F("rank").desc(nulls_ordering="last")  # type: ignore[arg-type]


def test_order_by_expression_annotation_is_hidden() -> None:
    annotations = (
        Author.objects.annotate(written=Count("books"))
        .order_by(Count("books"))
        ._annotations
    )
    assert list(annotations) == ["written", "ormar_order_2"]
    assert list(annotations.visible()) == ["written"]


@pytest.mark.asyncio
async def test_order_by_expressions_differing_in_constants(library) -> None:
    titles = await Book.objects.order_by(
        [Func("abs", F("year") - 2000), Func("abs", F("year") - 1990)]
    ).values_list("title", flatten=True)
    assert titles == ["a1", "c2", "c3", "b1", "c1", "a2"]


@pytest.mark.parametrize(
    "build, message",
    [
        pytest.param(
            lambda: Author.objects.annotate(ormar_order_1=Count("books")),
            "names the expressions of order_by",
            id="reserved_prefix",
        ),
        pytest.param(
            lambda: Author.objects.order_by(Count("books")).order_by("ormar_order_1"),
            "no field, column or annotation 'ormar_order_1'",
            id="hidden_name_in_order_by",
        ),
        pytest.param(
            lambda: Book.objects.order_by(F("author__books__year")),
            "order_by\\(\\) expressions read related models",
            id="message_names_order_by",
        ),
    ],
)
def test_order_by_expression_names_stay_hidden(build: Any, message: str) -> None:
    with pytest.raises(QueryDefinitionError, match=message):
        build()


def test_order_by_expression_hidden_name_is_not_a_values_field() -> None:
    annotations = Author.objects.order_by(Count("books"))._annotations
    assert annotations.split_fields(fields=["name", "ormar_order_1"]) == (
        ["name", "ormar_order_1"],
        [],
    )


@pytest.mark.asyncio
async def test_prefetch_queryset_with_expression_order_raises(library) -> None:
    with pytest.raises(QueryDefinitionError, match="order_by\\(\\) on expressions"):
        await Author.objects.prefetch_related(
            ormar.Prefetch("books", queryset=Book.objects.order_by(F("year") * -1))
        ).all()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order, expected",
    [
        pytest.param(
            OrderAction(order_str="rank", model_cls=Author, nulls_ordering="last"),
            ["Cy", "ann"],
            id="field",
        ),
        pytest.param(
            F("rank").asc(nulls_ordering=ormar.NullsOrdering.LAST),
            ["Cy", "ann"],
            id="expression",
        ),
        pytest.param(
            F("rank").desc(nulls_ordering=ormar.NullsOrdering.FIRST),
            ["Bobby", "ann"],
            id="expression_nulls_first",
        ),
    ],
)
async def test_nulls_ordering_limits_select_related(
    library, order: Any, expected: list
) -> None:
    authors = (
        await Author.objects.select_related("books")
        .order_by([order, "-name"])
        .limit(2)
        .all()
    )
    assert [author.name for author in authors] == expected
