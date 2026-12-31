import functools
import json
import pickle
from collections.abc import AsyncIterator
from typing import Any, Optional

import pydantic
import pytest
import pytest_asyncio
import sqlalchemy

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    rank: int = ormar.Integer(default=0, nullable=False, sql_nullable=True)


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_labels")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    rank: int = ormar.Integer(default=0, nullable=False, sql_nullable=True)
    options: dict = ormar.JSON(default=dict, nullable=False, sql_nullable=True)

    @pydantic.field_serializer("name")
    def shout(self, value: str) -> str:
        return value.upper()

    @pydantic.field_validator("name", "rank")
    @classmethod
    def refuse_missing(cls, value: Any) -> Any:
        assert value is not None
        return value


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_notes")

    id: int = ormar.Integer(primary_key=True)
    data: Any = ormar.JSON(nullable=True)
    text: Optional[str] = ormar.String(max_length=20, nullable=True)
    stock: int = ormar.Integer(default=1, nullable=False, sql_nullable=True)
    shown: int = pydantic.Field(default=5)
    hidden: int = pydantic.Field(default=6, exclude=True)

    @functools.cached_property
    def title(self) -> str:
        return (self.text or "").upper()

    @pydantic.model_validator(mode="after")
    def read_title(self) -> "Note":
        assert self.title is not None
        return self


class PlainNote(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_plain_notes")

    id: int = ormar.Integer(primary_key=True)
    data: Any = ormar.JSON(nullable=True)


class Grid:
    """Refuses to be compared or tested for truth, as numpy arrays do."""

    def __init__(self, cells: str) -> None:
        self.cells = cells

    def __eq__(self, other: object) -> Any:
        return self

    def __bool__(self) -> bool:
        raise ValueError("The truth value of a grid is ambiguous")


class GridType(sqlalchemy.types.TypeDecorator):
    impl = sqlalchemy.String(50)
    cache_ok = True

    def process_bind_param(self, value: Any, dialect: Any) -> Any:
        return None if value is None else value.cells

    def process_result_value(self, value: Any, dialect: Any) -> Any:
        return None if value is None else Grid(cells=value)


def grid_field() -> Any:
    field: Any = ormar.Text(
        nullable=True, overwrite_pydantic_type=pydantic.SkipValidation
    )
    field.column_type = GridType()
    return field


class Plan(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_plans")

    id: int = ormar.Integer(primary_key=True)
    grid: Any = grid_field()
    note: Optional[str] = ormar.String(max_length=5, nullable=True)
    stock: int = ormar.Integer(default=1, nullable=False, sql_nullable=True)

    @pydantic.field_validator("note")
    @classmethod
    def keep(cls, value: Any) -> Any:
        return value


class BookLabel(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_books_labels")

    id: int = ormar.Integer(primary_key=True)
    rank: int = ormar.Integer(default=0, nullable=False, sql_nullable=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_books")

    id: int = ormar.Integer(primary_key=True)
    code: int = ormar.Integer(unique=True)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")
    label: Optional[Label] = ormar.ForeignKey(Label, related_name="books")
    labels = ormar.ManyToMany(Label, through=BookLabel, related_name="marked")


class Copy(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_copies")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, to_field="code")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture
async def rows_with_nulls() -> AsyncIterator[None]:
    """One row per table, with NULL in the ``rank`` and ``options`` columns."""
    async with base_ormar_config.database as database:
        async with database.transaction(force_rollback=True):
            author = await Author.objects.create(id=1, name="Ann")
            label = await Label.objects.create(id=1, name="sf")
            book = await Book.objects.create(id=1, code=5, author=author, label=label)
            await book.labels.add(label)
            await Copy.objects.create(id=1, book=book)
            for model in (Author, Label, BookLabel):
                columns = {"rank", "options"}.intersection(
                    model.ormar_config.table.c.keys()
                )
                await set_null(model=model, columns=columns)
            yield


async def set_null(model: type[ormar.Model], columns: set[str]) -> None:
    async with base_ormar_config.database.connection() as connection:
        await connection.execute(
            model.ormar_config.table.update().values(
                {name: sqlalchemy.null() for name in columns}
            )
        )


async def stored(model: type[ormar.Model]) -> dict[str, Any]:
    return (await model.objects.values())[0]


async def get(model: Any) -> Any:
    return await model.objects.get()


async def load(model: Any) -> Any:
    return await model(id=1, name="old", rank=3).load()


async def load_all(model: Any) -> Any:
    loaded = await model(id=1, name="old", rank=3).load()
    return await loaded.load_all()


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [Author, Label], ids=["plain", "validators"])
@pytest.mark.parametrize("read", [get, load, load_all])
async def test_null_of_a_not_null_field_is_read_as_none(rows_with_nulls, read, model):
    loaded = await read(model)
    assert (loaded.name != "old", loaded.rank) == (True, None)
    assert "rank" in loaded.model_fields_set
    assert loaded.saved
    assert loaded._unloaded_fields() == frozenset()
    loaded.name = "new"
    await loaded.update()
    row = await stored(model=model)
    assert (row["name"], row["rank"]) == ("new", None)


async def select_related() -> Any:
    return await Book.objects.select_related(["author", "label", "labels"]).get()


async def prefetch_related() -> Any:
    return await Book.objects.prefetch_related(["author", "label", "labels"]).get()


async def load_all_of_book() -> Any:
    return await (await Book.objects.get()).load_all()


@pytest.mark.asyncio
@pytest.mark.parametrize("read", [select_related, prefetch_related, load_all_of_book])
async def test_null_in_a_related_model_is_read_and_pickled_as_none(
    rows_with_nulls, read
):
    loaded = await read()
    for book in (loaded, pickle.loads(pickle.dumps(loaded))):
        assert (book.author.name, book.label.name.lower()) == ("Ann", "sf")
        for model in (book.author, book.label, book.labels[0]):
            assert (model.rank, model.persisted) == (None, True)
            assert model._unloaded_fields() == frozenset()
            await model.update()
    assert book.label.options is None
    assert (await stored(model=Author))["rank"] is None
    assert (await stored(model=Label))["rank"] is None


@pytest.mark.asyncio
async def test_null_in_a_through_model_is_read_as_none(rows_with_nulls):
    book = await Book.objects.select_related("labels").get()
    link = book.labels[0].booklabel
    assert (link.id is not None, link.rank) == (True, None)


@pytest.mark.asyncio
async def test_key_only_model_loads_a_null(rows_with_nulls):
    book = await Book.objects.get()
    await book.author.load()
    await book.label.load()
    assert (book.author.name, book.author.rank) == ("Ann", None)
    assert (book.label.name, book.label.rank) == ("sf", None)


@pytest.mark.asyncio
async def test_key_only_model_of_a_unique_field_loads(rows_with_nulls):
    copy = await Copy.objects.get()
    await copy.book.load()
    assert (copy.book.id, copy.book.author.pk, copy.book.saved) == (1, 1, True)
    await copy.book.update()
    assert (await stored(model=Book))["author"] == 1


@pytest.mark.asyncio
async def test_load_of_a_changed_key_updates_the_children(rows_with_nulls):
    book = await Book.objects.select_related("author").get()
    author = book.author
    author.id = 9
    assert book.author.pk == 9
    await author.load()
    assert (author.id, book.author.pk, author.persisted_key) == (1, 1, 1)


@pytest.mark.asyncio
async def test_load_all_does_not_take_serialized_values(rows_with_nulls):
    label = await Label.objects.get()
    await label.load_all()
    assert (label.name, label.model_dump()["name"]) == ("sf", "SF")


@pytest.mark.asyncio
@pytest.mark.parametrize("text", ["a", None])
async def test_validators_of_a_row_with_a_null_see_the_other_values(
    rows_with_nulls, text
):
    note = await Note.objects.create(id=1, text=text)
    await set_null(model=Note, columns={"stock"})
    for loaded in (await Note.objects.get(), await note.load(), await note.load_all()):
        assert (loaded.text, loaded.stock, loaded.data) == (text, None, None)
        assert {"text", "stock", "data"} <= loaded.model_fields_set


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [Note, PlainNote])
@pytest.mark.parametrize("data", ["5", None])
async def test_reload_gives_the_json_value_a_query_gives(rows_with_nulls, model, data):
    await model.objects.create(id=1, data=json.dumps(data))
    queried = await model.objects.get()
    reloaded = await (await model.objects.get()).load()
    reloaded_all = await (await model.objects.get()).load_all()
    assert [queried.data, reloaded.data, reloaded_all.data] == [data] * 3


@pytest.mark.asyncio
async def test_reload_keeps_a_pydantic_field_left_out_of_dumps(rows_with_nulls):
    note = await Note.objects.create(id=1)
    note.hidden = 60
    await note.load()
    assert note.hidden == 60
    await note.load_all()
    assert (note.hidden, note.shown) == (60, 5)


@pytest.mark.asyncio
async def test_row_values_are_not_compared(rows_with_nulls):
    async with base_ormar_config.database.connection() as connection:
        await connection.execute(
            Plan.ormar_config.table.insert().values(id=1, grid=Grid("x"))
        )
    await set_null(model=Plan, columns={"stock"})
    plan = await Plan.objects.get()
    assert (plan.grid.cells, plan.stock) == ("x", None)
    with pytest.raises(ValueError, match="ambiguous"):
        assert None in [plan.grid]


def test_values_given_by_a_user_are_still_validated():
    with pytest.raises(pydantic.ValidationError):
        Author(name="a", rank=None)
