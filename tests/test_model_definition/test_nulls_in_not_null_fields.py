import functools
import json
import pickle
from collections.abc import AsyncIterator, Awaitable, Callable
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
    # the column is nullable, as in a table not migrated to 0.33 yet
    rank: int = ormar.Integer(default=0, sql_nullable=True)


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_labels")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    rank: int = ormar.Integer(default=0, sql_nullable=True)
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
    stock: int = ormar.Integer(default=1, sql_nullable=True)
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


class Zone(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_zones")

    id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=5)

    def __eq__(self, other: object) -> bool:
        return self.code == other.code  # type: ignore[attr-defined]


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
    stock: int = ormar.Integer(default=1, sql_nullable=True)
    zone: Optional[Zone] = ormar.ForeignKey(Zone, related_name="plans")

    @pydantic.field_validator("note")
    @classmethod
    def keep(cls, value: Any) -> Any:
        return value


class Sticker(ormar.Model):
    """Its serializers make a pickled related sticker be built from its dump."""

    ormar_config = base_ormar_config.copy(
        tablename="nnf_stickers", partial_updates=True
    )

    id: int = ormar.Integer(primary_key=True)
    label: str = ormar.String(max_length=5)
    data: Any = ormar.JSON(nullable=True)
    text: Any = ormar.JSON(nullable=True)
    options: Any = ormar.JSON(default=dict, nullable=False, sql_nullable=True)

    @pydantic.field_serializer("label")
    def keep(self, value: str) -> str:
        return value

    @pydantic.field_serializer("text")
    def as_text(self, value: Any) -> str:
        return json.dumps(value)


class Sheet(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_sheets")

    id: int = ormar.Integer(primary_key=True)
    sticker: Optional[Sticker] = ormar.ForeignKey(Sticker)


class BookLabel(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="nnf_books_labels")

    id: int = ormar.Integer(primary_key=True)
    rank: int = ormar.Integer(default=0, sql_nullable=True)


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


async def load(model: Any) -> Any:
    return await model(id=1, name="old", rank=3).load()


async def load_all(model: Any) -> Any:
    loaded = await model(id=1, name="old", rank=3).load()
    return await loaded.load_all()


async def first(model: Any) -> Any:
    return (await model.objects.all())[0]


async def iterate(model: Any) -> Any:
    return [row async for row in model.objects.iterate()][0]


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [Author, Label], ids=["plain", "validators"])
@pytest.mark.parametrize(
    "read", [lambda model: model.objects.get(), first, iterate, load, load_all]
)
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


RELATED: dict[str, Callable[[], Awaitable[Any]]] = {
    "select_related": lambda: Book.objects.select_related(
        ["author", "label", "labels"]
    ).get(),
    "prefetch_related": lambda: Book.objects.prefetch_related(
        ["author", "label", "labels"]
    ).get(),
    "load_all": lambda: load_all_of_book(),
}


async def load_all_of_book() -> Any:
    return await (await Book.objects.get()).load_all()


@pytest.mark.asyncio
@pytest.mark.parametrize("read", RELATED.values(), ids=RELATED)
async def test_null_in_a_related_model_is_read_as_none(rows_with_nulls, read):
    book = await read()
    assert (book.author.name, book.author.rank) == ("Ann", None)
    assert (book.label.name, book.label.rank, book.label.options) == ("sf", None, None)
    assert (book.labels[0].name, book.labels[0].rank) == ("sf", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("read", RELATED.values(), ids=RELATED)
async def test_null_in_a_related_model_survives_pickle(rows_with_nulls, read):
    book = pickle.loads(pickle.dumps(await read()))
    # the dump of an author is taken as it is, a label is built from its dump
    for model in (book.author, book.label, book.labels[0]):
        assert (model.rank, model.persisted) == (None, True)
        assert model._unloaded_fields() == frozenset()
        await model.update()
    assert (await stored(model=Author))["rank"] is None
    assert (await stored(model=Label))["rank"] is None


@pytest.mark.asyncio
async def test_null_in_a_through_model_is_read_as_none(rows_with_nulls):
    book = await Book.objects.select_related("labels").get()
    assert (book.labels[0].booklabel.id is not None, book.labels[0].booklabel.rank) == (
        True,
        None,
    )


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
@pytest.mark.parametrize("stock", [3, None])
async def test_only_nulls_of_not_null_fields_skip_the_validation(
    rows_with_nulls, text, stock
):
    note = await Note.objects.create(id=1, text=text, stock=3)
    if stock is None:
        await set_null(model=Note, columns={"stock"})
    for loaded in (await Note.objects.get(), await note.load(), await note.load_all()):
        assert (loaded.text, loaded.stock, loaded.data) == (text, stock, None)
        assert {"text", "stock", "data"} <= loaded.model_fields_set


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [Note, PlainNote])
@pytest.mark.parametrize("data", ["5", "q", 5, None, {"a": [1]}, ["5"]])
async def test_reload_gives_the_json_value_a_query_gives(rows_with_nulls, model, data):
    async with base_ormar_config.database.connection() as connection:
        await connection.execute(
            model.ormar_config.table.insert().values(id=1, data=data)
        )
    queried = await model.objects.get()
    reloaded = await (await model.objects.get()).load()
    reloaded_all = await (await model.objects.get()).load_all()
    for loaded in (queried, reloaded, reloaded_all):
        assert (loaded.data, type(loaded.data)) == (data, type(data))


@pytest.mark.asyncio
async def test_reload_keeps_a_pydantic_field_left_out_of_dumps(rows_with_nulls):
    note = await Note.objects.create(id=1)
    note.hidden = 60
    await note.load()
    assert note.hidden == 60
    await note.load_all()
    assert (note.hidden, note.shown) == (60, 5)


@pytest.mark.asyncio
@pytest.mark.parametrize("columns", [set(), {"stock"}])
async def test_row_values_are_not_compared(rows_with_nulls, columns):
    async with base_ormar_config.database.connection() as connection:
        await connection.execute(
            Zone.ormar_config.table.insert().values(id=1, code="a")
        )
        await connection.execute(
            Plan.ormar_config.table.insert().values(id=1, grid=Grid("x"), zone=1)
        )
    if columns:
        await set_null(model=Plan, columns=columns)
    plan = await Plan.objects.select_related("zone").get()
    assert (plan.grid.cells, plan.zone.code) == ("x", "a")
    assert plan.stock == (None if columns else 1)
    with pytest.raises(ValueError, match="ambiguous"):
        assert None in [plan.grid]
    with pytest.raises(AttributeError):
        assert None in [plan.zone]


@pytest.mark.asyncio
@pytest.mark.parametrize("data", ["5", "q", 5, {"a": [1]}, None])
@pytest.mark.parametrize("options", [{"b": 1}, "7", None])
async def test_json_of_a_model_built_from_its_dump_is_kept(
    rows_with_nulls, data, options
):
    async with base_ormar_config.database.connection() as connection:
        await connection.execute(
            Sticker.ormar_config.table.insert().values(
                id=1,
                label="a",
                data=data,
                text=data,
                options=sqlalchemy.null() if options is None else options,
            )
        )
        await connection.execute(
            Sheet.ormar_config.table.insert().values(id=1, sticker=1)
        )
    row = await stored(model=Sticker)
    sheet = await Sheet.objects.select_related("sticker").get()
    sticker = pickle.loads(pickle.dumps(sheet)).sticker
    assert {name: getattr(sticker, name) for name in row} == row
    assert sticker._changed_fields() == set()
    sticker.label = "b"
    await sticker.update(_partial=False)
    assert await stored(model=Sticker) == {**row, "label": "b"}


def test_values_given_by_a_user_are_still_validated():
    with pytest.raises(pydantic.ValidationError):
        Author(name="a", rank=None)
