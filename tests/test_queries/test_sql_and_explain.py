import datetime
import decimal
import enum
import uuid
from typing import Any, Optional

import pytest
import pytest_asyncio
import sqlalchemy

import ormar
from ormar.exceptions import QueryDefinitionError
from tests.lifespan import init_tests
from tests.settings import DATABASE_URL, create_config

base_ormar_config = create_config()


class Mood(enum.Enum):
    calm = "calm"
    loud = "loud"


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sqx_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=40)
    extra: Optional[dict] = ormar.JSON(nullable=True)
    photo: Optional[bytes] = ormar.LargeBinary(max_length=40, nullable=True)
    fee: Optional[decimal.Decimal] = ormar.Decimal(
        max_digits=10, decimal_places=2, nullable=True
    )
    born: Optional[datetime.date] = ormar.Date(nullable=True)
    seen: Optional[datetime.datetime] = ormar.DateTime(nullable=True)
    signed: Optional[datetime.datetime] = ormar.DateTime(timezone=True, nullable=True)
    score: Optional[float] = ormar.Float(nullable=True)
    token: Optional[uuid.UUID] = ormar.UUID(nullable=True)
    mood: Optional[Mood] = ormar.Enum(enum_class=Mood, nullable=True)
    active: bool = ormar.Boolean(default=True)
    secret: Optional[str] = ormar.String(
        max_length=200,
        nullable=True,
        encrypt_secret="key",
        encrypt_backend=ormar.EncryptBackends.HASH,
    )


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="sqx_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=20)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")


create_test_database = init_tests(base_ormar_config)

VALUES: dict[str, Any] = {
    "name": 'O\'Re\\il%ly 50%% :x ? "q"',
    "fee": decimal.Decimal("-12.30"),
    "born": datetime.date(2001, 2, 3),
    "seen": datetime.datetime(2001, 2, 3, 4, 5, 6),
    "signed": datetime.datetime(
        2001, 2, 3, 4, tzinfo=datetime.timezone(datetime.timedelta(hours=2))
    ),
    "token": uuid.UUID("0123456789abcdef0123456789abcdef"),
    "mood": Mood.loud,
    "active": False,
    "secret": "hidden",
}


@pytest_asyncio.fixture()
async def library():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            ann = await Author.objects.create(name="Ann")
            await Author.objects.create(photo=b"\xff", extra={"a": 1}, **VALUES)
            await Book.objects.create(title="a1", author=ann)
            yield ann


async def run(sql: str) -> list[Any]:
    """Run SQL text as it is, with the colons and the % of its values kept"""
    async with base_ormar_config.database.connection() as connection:
        result = await connection.execute(sqlalchemy.text(sql.replace(":", "\\:")))
        return [row[0] for row in result.all()]


@pytest.mark.asyncio
@pytest.mark.parametrize("lookup", ["exact", "in"])
@pytest.mark.parametrize("field_name", VALUES)
async def test_sql_selects_the_rows_of_the_queryset(
    library, field_name: str, lookup: str
) -> None:
    value = VALUES[field_name]
    compared = {"exact": value, "in": [value, value]}[lookup]
    condition: dict[str, Any] = {f"{field_name}__{lookup}": compared}
    queryset = Author.objects.filter(**condition)
    expected = [author.pk for author in await queryset.all()]
    assert len(expected) == 1
    assert await run(queryset.sql()) == expected


@pytest.mark.asyncio
async def test_sql_shows_encrypted_values_encrypted(library) -> None:
    assert "hidden" not in Author.objects.filter(secret="hidden").sql()


@pytest.mark.asyncio
async def test_sql_writes_values_in(library) -> None:
    sql = Author.objects.filter(name="Ann", id__in=[1, 2]).order_by("-id").sql()
    assert sql.endswith(
        "WHERE sqx_authors.name = 'Ann' AND sqx_authors.id IN (1, 2) "
        "ORDER BY sqx_authors.id desc"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset",
    [
        pytest.param(
            Author.objects.annotate(written=ormar.Count("books")).limit(1), id="limit"
        ),
        pytest.param(Author.objects.offset(1), id="offset_without_limit"),
        pytest.param(
            Author.objects.select_related("books").filter(name="Ann").limit(1),
            id="limited_select_related",
        ),
        pytest.param(Author.objects.filter(born=None), id="null"),
        pytest.param(Author.objects.filter(id__in=[]), id="empty_list"),
    ],
)
async def test_sql_of_queryset_runs(library, queryset: Any) -> None:
    assert await run(queryset.sql()) == [author.pk for author in await queryset.all()]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition",
    [
        pytest.param({"extra": {"a": 1}}, id="json"),
        pytest.param({"photo": b"abc"}, id="bytes"),
        pytest.param({"photo__in": [b"abc", b"d"]}, id="bytes_list"),
        pytest.param({"score__lt": float("inf")}, id="infinity"),
    ],
)
async def test_sql_keeps_placeholders_of_values_it_cannot_write(
    library, condition: dict
) -> None:
    sql = Author.objects.filter(name="Ann", **condition).sql()
    assert "Ann" not in sql
    assert "abc" not in sql
    assert "POSTCOMPILE" not in sql


@pytest.mark.asyncio
async def test_sql_and_explain_of_row_lock_outside_transaction_raise() -> None:
    queryset = Author.objects.select_for_update()
    async with base_ormar_config.database:
        with pytest.raises(QueryDefinitionError, match="inside a transaction"):
            queryset.sql()
        with pytest.raises(QueryDefinitionError, match="inside a transaction"):
            await queryset.explain()


@pytest.mark.asyncio
async def test_explain_returns_plan_rows(library) -> None:
    rows = await (
        Book.objects.select_related("author")
        .filter(author__name__in=["Ann", "Bob"])
        .limit(2)
        .explain()
    )
    columns = {
        "sqlite": "detail",
        "postgresql": "QUERY PLAN",
        "mysql": "select_type",
    }
    assert columns[DATABASE_URL.split(":")[0]] in rows[0]


@pytest.mark.asyncio
@pytest.mark.filterwarnings("error::sqlalchemy.exc.SAWarning")
async def test_explain_does_not_warn_of_cartesian_products(library) -> None:
    assert await Author.objects.select_related("books").limit(1).explain()


@pytest.mark.asyncio
async def test_relation_proxy_sql_and_explain(library) -> None:
    assert await run(library.books.sql()) == [
        book.pk for book in await library.books.all()
    ]
    assert await library.books.explain()
