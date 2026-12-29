"""
Related models of a pickled model are restored as they were pickled: without
validating them again, with the columns the query did not read still unloaded,
and with the required foreign keys ``model_dump()`` left out to break cycles.
"""

import dataclasses
import enum
import pickle
import uuid
from typing import Annotated, Any, Awaitable, Callable, Literal, Optional

import pytest
from pydantic import (
    BaseModel,
    Json,
    PlainSerializer,
    PrivateAttr,
    ValidationError,
    computed_field,
    field_serializer,
    field_validator,
    model_validator,
)

import ormar
from ormar.exceptions import ModelError, ModelPersistenceError
from ormar.models.newbasemodel import NO_FIELDS
from ormar.relations.relation import UNREAD_KEY, ParentKey
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class PickledColor(enum.Enum):
    red = "r"
    blue = "b"


class Settings(BaseModel):
    dark: bool = False


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    rank: int = ormar.Integer(default=3, nullable=False)
    token: uuid.UUID = ormar.UUID(default=uuid.uuid4, nullable=False)
    color: PickledColor = ormar.Enum(
        enum_class=PickledColor, default=PickledColor.red, nullable=False
    )


VALIDATED: list[str] = []
"""Names the validator of ``Checked`` was called with."""


class Checked(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_checked")

    id: int = ormar.Integer(primary_key=True)
    name: Optional[str] = ormar.String(max_length=50, nullable=True)
    rank: int = ormar.Integer(default=0, nullable=False)

    @field_validator("name", mode="before")
    @classmethod
    def strip_name(cls, value: str) -> str:
        VALIDATED.append(value)
        return value.strip()

    @field_validator("rank")
    @classmethod
    def refuse_default(cls, value: int) -> int:
        assert value > 0
        return value


class Publisher(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_publishers")

    id: int = ormar.Integer(primary_key=True)
    rank: int = ormar.Integer(default=3, nullable=False)


class BookTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_book_tags")

    id: int = ormar.Integer(primary_key=True)
    position: int = ormar.Integer(default=0, nullable=False)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_tags")

    id: int = ormar.Integer(primary_key=True)
    rank: int = ormar.Integer(default=3, nullable=False)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_books")

    id: int = ormar.Integer(primary_key=True)
    pages: int = ormar.Integer(default=0, nullable=False)
    data: Any = ormar.JSON(nullable=True)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")
    checked: Optional[Checked] = ormar.ForeignKey(Checked, related_name="books")
    publisher: Optional[Publisher] = ormar.ForeignKey(Publisher, related_name="books")
    tags = ormar.ManyToMany(Tag, through=BookTag, related_name="books")


class Review(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_reviews")

    author: Author = ormar.ForeignKey(Author, related_name="reviews", primary_key=True)
    book: Book = ormar.ForeignKey(Book, related_name="reviews", primary_key=True)
    stars: int = ormar.Integer(default=5, nullable=False)


class Vote(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_votes")

    author: Author = ormar.ForeignKey(Author, related_name="votes", primary_key=True)
    number: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="votes")


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_notes")

    id: int = ormar.Integer(primary_key=True)
    author: Author = ormar.ForeignKey(Author, related_name="notes", nullable=False)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="notes")


class Memo(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_memos")

    id: int = ormar.Integer(primary_key=True)
    text: str = ormar.String(max_length=50)
    author: Author = ormar.ForeignKey(Author, related_name="memos", nullable=False)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="memos")


class CustomInit(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_custom_inits")

    id: int = ormar.Integer(primary_key=True)
    text: Optional[str] = ormar.String(max_length=50, nullable=True)
    rank: int = ormar.Integer(default=3, nullable=False)
    author: Author = ormar.ForeignKey(Author, related_name="inits", nullable=False)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="inits")

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)


class InitPart(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_init_parts")

    id: int = ormar.Integer(primary_key=True)
    text: str = ormar.String(max_length=50)
    owner: CustomInit = ormar.ForeignKey(
        CustomInit, related_name="parts", nullable=False
    )


class PostInit(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_post_inits")

    id: int = ormar.Integer(primary_key=True)
    text: Optional[str] = ormar.String(max_length=50, nullable=True)
    rank: int = ormar.Integer(default=3, nullable=False)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="post_inits")
    _next_rank: int = PrivateAttr(default=0)

    def model_post_init(self, context: Any, /) -> None:
        super().model_post_init(context)
        self._next_rank = self.rank + 1


class SetByValidator(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_set_by_validator")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="set_by_validator")
    _label: str = PrivateAttr(default="")

    @model_validator(mode="after")
    def set_label(self) -> "SetByValidator":
        self._label = f"number {self.id}"
        return self


class Shown(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_shown")

    id: int = ormar.Integer(primary_key=True)
    cover: Any = ormar.LargeBinary(max_length=100, represent_as_base64_str=True)
    status: str = ormar.String(
        max_length=10,
        overwrite_pydantic_type=Literal["draft", "done"],
    )
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="shown")


class WithLiteral(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_literals")

    id: int = ormar.Integer(primary_key=True)
    status: str = ormar.String(
        max_length=10, overwrite_pydantic_type=Literal["draft", "done"]
    )
    rank: int = ormar.Integer(default=3, nullable=False)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="literals")


class Address(BaseModel):
    city: str = "Lodz"


@dataclasses.dataclass
class Point:
    x: int = 1


class Shape(ormar.Model):
    ormar_config = base_ormar_config.copy(abstract=True)

    id: int = ormar.Integer(primary_key=True)
    address: Address = Address(city="Gdansk")


class PydanticModelField(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_model_fields")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="model_fields_list")
    value: Address = Address()


class PydanticListField(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_list_fields")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="list_fields")
    value: list[Address] = [Address()]


class DataclassField(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_dataclass_fields")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="dataclass_fields")
    value: Point = Point()


class InheritedField(Shape):
    ormar_config = base_ormar_config.copy(tablename="relpickle_inherited_fields")

    book: Optional[Book] = ormar.ForeignKey(Book, related_name="inherited_fields")


class SerializedField(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_serialized_fields")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="serialized_fields")
    value: Annotated[int, PlainSerializer(str)] = 5


class ModelInJson(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_models_in_json")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="models_in_json")
    value: Any = ormar.JSON(overwrite_pydantic_type=Json[Address])


class Computed(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_computed")

    id: int = ormar.Integer(primary_key=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="computed")

    @computed_field
    def double(self) -> int:
        return self.id * 2


class Meta(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_metas")

    id: int = ormar.Integer(primary_key=True)
    data: Any = ormar.JSON(nullable=True)


class Pair(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_pairs")

    id: int = ormar.Integer(primary_key=True)
    left: Optional[Meta] = ormar.ForeignKey(Meta, related_name="left_of")
    right: Optional[Meta] = ormar.ForeignKey(Meta, related_name="right_of")
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="pairs")


class ValidatedPair(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_validated_pairs")

    id: int = ormar.Integer(primary_key=True)
    left: Optional[Meta] = ormar.ForeignKey(Meta, related_name="validated_left_of")
    right: Optional[Meta] = ormar.ForeignKey(Meta, related_name="validated_right_of")
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="validated_pairs")

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_countries")

    id: int = ormar.Integer(primary_key=True)
    iso: Optional[str] = ormar.String(max_length=2, unique=True, nullable=True)


class Shop(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_shops")

    id: int = ormar.Integer(primary_key=True)
    country: Optional[Country] = ormar.ForeignKey(Country, related_name="shops")


class Sale(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_sales")

    id: int = ormar.Integer(primary_key=True)
    amount: int = ormar.Integer(default=1, nullable=False)
    shop: Optional[Shop] = ormar.ForeignKey(Shop, related_name="sales")
    country: Country = ormar.ForeignKey(
        Country, to_field="iso", related_name="sales", nullable=False
    )


create_test_database = init_tests(base_ormar_config)


def pickled(model: ormar.Model) -> Any:
    """
    :param model: model to pickle
    :type model: Model
    :return: the model unpickled again
    :rtype: Any
    """
    return pickle.loads(pickle.dumps(model))


async def seed() -> None:
    """
    Stores a book of author 1 with one related row of each class, written by
    author 2 where the class has an author.
    """
    if await Author.objects.exists():
        return
    ann = await Author.objects.create(id=1, name="Ann", rank=7, color=PickledColor.blue)
    bob = await Author.objects.create(id=2, name="Bob", rank=8)
    checked = await Checked.objects.create(id=1, name="c", rank=4)
    publisher = await Publisher.objects.create(id=1, rank=9)
    book = await Book.objects.create(
        id=1, pages=11, author=ann, checked=checked, publisher=publisher
    )
    await book.tags.add(await Tag.objects.create(id=1, rank=5), position=6)
    await Review.objects.create(author=bob, book=book, stars=2)
    await Vote.objects.create(author=bob, number=1, book=book)
    await Note.objects.create(id=1, author=bob, book=book)
    await Memo.objects.create(id=1, text="m", author=bob, book=book)
    init = await CustomInit.objects.create(
        id=1, text="i", rank=6, author=bob, book=book
    )
    await InitPart.objects.create(id=1, text="p", owner=init)
    await PostInit.objects.create(id=1, text="p", rank=6, book=book)
    await Shown.objects.create(id=1, cover=b"\xff\x01", status="done", book=book)
    country = await Country.objects.create(id=1, iso="PL")
    shop = await Shop.objects.create(id=1, country=country)
    await Sale.objects.create(id=1, amount=4, shop=shop, country=country)


def book_with(relation: str, *excluded: str) -> Callable[[], Awaitable[Any]]:
    """
    :param relation: relation of the book to load
    :type relation: str
    :param excluded: fields to leave out
    :type excluded: str
    :return: loader of the book
    :rtype: Callable[[], Awaitable[Any]]
    """
    return lambda: (
        Book.objects.select_related(relation).exclude_fields(list(excluded)).get(id=1)
    )


def author_with(relation: str, *excluded: str) -> Callable[[], Awaitable[Any]]:
    """
    :param relation: relation of author 1 to load
    :type relation: str
    :param excluded: fields to leave out
    :type excluded: str
    :return: loader of the author
    :rtype: Callable[[], Awaitable[Any]]
    """
    return lambda: (
        Author.objects.select_related(relation).exclude_fields(list(excluded)).get(id=1)
    )


Case = tuple[Callable[[], Awaitable[Any]], Callable[[Any], Any]]
UNLOADED: dict[str, Case] = {
    "foreign_key": (book_with("author", "author__rank"), lambda book: book.author),
    "default_function": (
        book_with("author", "author__token"),
        lambda book: book.author,
    ),
    "enum": (book_with("author", "author__color"), lambda book: book.author),
    "only_the_key_left": (
        book_with("publisher", "publisher__rank"),
        lambda book: book.publisher,
    ),
    "validator_refusing_the_default": (
        book_with("checked", "checked__rank"),
        lambda book: book.checked,
    ),
    "validator_refusing_none": (
        book_with("checked", "checked__name"),
        lambda book: book.checked,
    ),
    "reverse": (author_with("books", "books__pages"), lambda author: author.books[0]),
    "prefetch": (
        lambda: (
            Author.objects.prefetch_related("books")
            .exclude_fields("books__pages")
            .get(id=1)
        ),
        lambda author: author.books[0],
    ),
    "many_to_many": (book_with("tags", "tags__rank"), lambda book: book.tags[0]),
    "through": (
        book_with("tags", "booktag__position"),
        lambda book: book.tags[0].booktag,
    ),
    "two_levels": (
        author_with("books__publisher", "books__pages", "books__publisher__rank"),
        lambda author: author.books[0].publisher,
    ),
    "custom_init": (book_with("inits", "inits__rank"), lambda book: book.inits[0]),
    "custom_init_nullable": (
        book_with("inits", "inits__text"),
        lambda book: book.inits[0],
    ),
    "post_init": (
        book_with("post_inits", "post_inits__rank"),
        lambda book: book.post_inits[0],
    ),
    "post_init_nullable": (
        book_with("post_inits", "post_inits__text"),
        lambda book: book.post_inits[0],
    ),
}
LEFT_OUT: dict[str, Case] = {
    "in_the_key": (
        author_with("books__reviews"),
        lambda author: author.books[0].reviews[0],
    ),
    "in_the_key_and_unloaded": (
        author_with("books__reviews", "books__reviews__stars"),
        lambda author: author.books[0].reviews[0],
    ),
    "no_field_besides_the_key": (
        author_with("books__votes"),
        lambda author: author.books[0].votes[0],
    ),
    "only_an_id_and_relations": (
        author_with("books__notes"),
        lambda author: author.books[0].notes[0],
    ),
    "outside_the_key": (
        author_with("books__memos"),
        lambda author: author.books[0].memos[0],
    ),
    "custom_init": (
        author_with("books__inits", "books__inits__rank"),
        lambda author: author.books[0].inits[0],
    ),
}


def column_values(model: ormar.Model) -> dict[str, Any]:
    """
    :param model: model to read
    :type model: Model
    :return: values of the fields that are not relations
    :rtype: dict[str, Any]
    """
    related_names = type(model).extract_related_names()
    return {
        name: value
        for name, value in model.__dict__.items()
        if name in type(model).model_fields and name not in related_names
    }


async def stored_rows(model: ormar.Model) -> list[dict[str, Any]]:
    """
    :param model: model of the table to read
    :type model: Model
    :return: rows of the table
    :rtype: list[dict[str, Any]]
    """
    return await type(model).objects.values()


@pytest.mark.asyncio
@pytest.mark.parametrize("case", UNLOADED)
async def test_unloaded_column_of_a_related_model_stays_unloaded(case: str) -> None:
    load, related_of = UNLOADED[case]
    async with base_ormar_config.database:
        await seed()
        original = await load()
        restored = related_of(pickled(original))
        assert restored._unloaded_fields() == related_of(original)._unloaded_fields()
        assert restored._unloaded_fields()
        assert column_values(restored) == column_values(related_of(original))
        assert not restored.__pk_only__
        assert restored.persisted == related_of(original).persisted
        rows = await stored_rows(restored)
        await restored.update()
        assert await stored_rows(restored) == rows


@pytest.mark.asyncio
@pytest.mark.parametrize("case", LEFT_OUT)
async def test_left_out_required_foreign_key_is_kept(case: str) -> None:
    load, related_of = LEFT_OUT[case]
    async with base_ormar_config.database:
        await seed()
        original = await load()
        restored = related_of(author := pickled(pickled(original)))
        assert restored.pk == related_of(original).pk
        assert restored.author.pk == 2
        assert restored.author.__pk_only__ and not restored.__pk_only__
        assert restored.book is author.books[0] or restored.book == author.books[0]
        rows = await stored_rows(restored)
        await restored.update()
        assert await stored_rows(restored) == rows


@pytest.mark.asyncio
async def test_unpickled_model_without_other_fields_is_saved() -> None:
    async with base_ormar_config.database:
        await seed()
        await Note.objects.create(id=2, author=2, book=1)
        author = pickled(
            await Author.objects.select_related("books__notes")
            .filter(books__notes__id=2)
            .get(id=1)
        )
        author.books[0].notes[0].author = author
        await author.save_related(follow=True, save_all=True)
        note = await Note.objects.get(id=2)
        await note.delete()
        assert note.author.pk == 1


@pytest.mark.asyncio
async def test_unpickled_key_only_children_stay_key_only() -> None:
    async with base_ormar_config.database:
        await seed()
        author = await Author.objects.select_related("books").get(id=1)
        book = author.books[0]
        await book.notes.add(1)
        await book.votes.add((2, 1))
        await book.memos.add(1)
        restored = pickled(author).books[0]
        assert [
            (child.pk, child.__pk_only__, child.persisted)
            for child in (*restored.notes, *restored.votes, *restored.memos)
        ] == [(1, True, True), ((2, 1), True, True), (1, True, True)]


@pytest.mark.asyncio
async def test_validators_of_related_models_do_not_run() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await book_with("checked")()
        VALIDATED.clear()
        assert pickled(book).checked.name == "c"
        assert VALIDATED == []


@pytest.mark.asyncio
async def test_custom_init_model_with_children_requiring_it() -> None:
    async with base_ormar_config.database:
        await seed()
        book = pickled(await book_with("inits__parts")())
        part = book.inits[0].parts[0]
        assert (part.text, part.owner.text, part.persisted) == ("p", "i", True)


@pytest.mark.asyncio
async def test_private_attributes_are_set() -> None:
    async with base_ormar_config.database:
        await seed()
        restored = pickled(await book_with("post_inits")())
        assert restored.post_inits[0]._next_rank == 7


def test_value_given_to_model_construct_is_not_converted() -> None:
    author = Author(id=1, name="Ann")
    author.books = [Book.model_construct(id=1, pages="7")]
    assert pickled(author).books[0].pages == "7"


def test_private_attribute_set_by_a_validator_is_kept() -> None:
    book = Book(id=1, set_by_validator=[SetByValidator(id=4)])
    restored = pickled(book)
    assert restored.set_by_validator[0]._label == "number 4"


@pytest.mark.asyncio
async def test_bytes_shown_as_base64_are_kept() -> None:
    async with base_ormar_config.database:
        await seed()
        original = await book_with("shown")()
        restored = pickled(original).shown[0]
        assert restored.__dict__["cover"] == original.shown[0].__dict__["cover"]
        assert restored.status == "done"


@pytest.mark.parametrize("persisted", [False, True])
@pytest.mark.parametrize(
    "model, name, value",
    [
        (PydanticModelField, "value", Address(city="Radom")),
        (PydanticListField, "value", [Address(city="Radom"), Address()]),
        (DataclassField, "value", Point(x=3)),
        (InheritedField, "address", Address(city="Radom")),
        (SerializedField, "value", 7),
        (ModelInJson, "value", Address(city="Radom")),
        (Computed, "double", 2),
    ],
)
def test_values_dumped_in_another_form_are_restored(
    model: type[ormar.Model], name: str, value: Any, persisted: bool
) -> None:
    given = {} if model is Computed else {name: value}
    if model is ModelInJson:
        given = {name: value.model_dump()}
    child = model(id=1, book=Book(id=1), **given)
    child.set_persisted(persisted)
    related_name = model.ormar_config.model_fields["book"].related_name
    (restored,) = getattr(pickled(child.book), related_name)
    assert getattr(restored, name) == getattr(child, name) == value
    assert type(getattr(restored, name)) is type(value)
    assert restored.persisted is persisted


@pytest.mark.asyncio
@pytest.mark.parametrize("value", ["text", ["a", {"b": None}], None])
async def test_json_of_a_related_model_is_kept(value: Any) -> None:
    async with base_ormar_config.database:
        await seed()
        author = await author_with("books")()
        author.books[0].__dict__["data"] = value
        assert pickled(author).books[0].data == value


@pytest.mark.parametrize("value", ["text", "[1]", {"a": [1]}, ["b"], 5, None])
@pytest.mark.parametrize("persisted", [False, True])
@pytest.mark.parametrize("model", [Pair, ValidatedPair])
def test_json_of_a_model_held_by_two_foreign_keys_is_kept(
    model: type[ormar.Model], persisted: bool, value: Any
) -> None:
    meta = Meta(id=1)
    meta.__dict__["data"] = value
    meta.set_persisted(persisted)
    pair = model(id=1, left=meta, right=meta, book=Book(id=1))
    book: Any = pair.book
    related_name = model.ormar_config.model_fields["book"].related_name
    (nested,) = getattr(restored_book := pickled(pickled(book)), related_name)
    for restored in (nested, pickled(pair)):
        assert (restored.left.data, restored.right.data) == (value, value)
    assert meta.data == value
    assert restored_book.pk == 1


def test_value_the_class_would_refuse_is_kept() -> None:
    # as read from a row older than the class
    book = Book(id=1, literals=[WithLiteral(id=1, status="done")])
    book.set_persisted(True)
    literal = book.literals[0]
    literal.set_persisted(True)
    literal.__dict__.update(status="archived", rank=None)
    restored = pickled(book).literals[0]
    assert (restored.status, restored.rank) == ("archived", None)


@pytest.mark.asyncio
@pytest.mark.parametrize("excluded", [[], ["iso", "shops__sales__country__iso"]])
async def test_left_out_required_to_field_key(excluded: list[str]) -> None:
    async with base_ormar_config.database:
        await seed()
        country = (
            await Country.objects.select_related("shops__sales__country")
            .exclude_fields(excluded)
            .get(id=1)
        )
        sale = pickled(country).shops[0].sales[0]
        if excluded:
            assert (sale.country, sale._unloaded_fields()) == (None, {"country"})
            # as the loaded model: a required foreign key without its value
            with pytest.raises(ModelPersistenceError, match="sale model without cou"):
                await sale.update()
        else:
            assert sale.country.iso == "PL"
            await sale.update()
        assert (await Sale.objects.get(id=1)).country.iso == "PL"


@pytest.mark.parametrize("author_id", [1, None])
def test_cycle_built_in_code(author_id: Optional[int]) -> None:
    author = Author(id=author_id, name="Ann")
    book = Book(id=1, author=author)
    author.books[0].memos = [Memo(id=1, text="m", author=author, book=book)]
    memo = pickled(author).books[0].memos[0]
    # an author not saved yet has no key to keep
    assert (memo.author.pk if memo.author else None) == author_id


def test_unsaved_related_models_are_not_validated_again() -> None:
    saved = Checked(id=1, name="a", rank=1)
    saved.set_persisted(True)
    books = [
        Book(id=1, checked=saved),
        Book(id=2, checked=Checked(id=2, name="b", rank=1)),
    ]
    VALIDATED.clear()
    author = pickled(Author(id=1, name="Ann", books=books))
    assert [book.checked.name for book in author.books] == ["a", "b"]
    assert [book.checked.persisted for book in author.books] == [True, False]
    assert VALIDATED == []


@pytest.mark.asyncio
async def test_unsaved_model_without_other_fields_is_saved_after_unpickling() -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.get(id=1)
        book.notes = [Note(id=5, author=1)]
        restored = pickled(book)
        assert not restored.notes[0].__pk_only__
        await restored.save_related()
        note = await Note.objects.get(id=5)
        await note.delete()
        assert note.author.pk == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("persisted", [False, True])
async def test_key_only_model_with_a_field_set_stays_key_only(persisted: bool) -> None:
    async with base_ormar_config.database:
        await seed()
        book = await Book.objects.get(id=1)
        assert book.author is not None
        book.author.set_persisted(persisted)
        book.author.name = "Zoe"
        restored = pickled(pickled(book))
        author = restored.author
        assert author.__pk_only__ and author.persisted is persisted
        assert (author.pk, author.name, author.rank) == (1, "Zoe", None)
        assert author.__setattr_fields__ == {"name"}
        await restored.save_related(save_all=True)
        stored = await Author.objects.get(id=1)
        assert (stored.name, stored.rank, stored.color) == (
            "Ann",
            7,
            PickledColor.blue,
        )


def test_key_only_model_with_a_pydantic_field_set_stays_key_only() -> None:
    book = Book(id=1, model_fields_list=[1], computed=[4])
    book.model_fields_list[0].value = Address(city="Radom")
    restored = pickled(book)
    field_model, computed = restored.model_fields_list[0], restored.computed[0]
    assert field_model.__pk_only__ and computed.__pk_only__
    assert field_model.value == Address(city="Radom")
    assert (computed.pk, computed.double) == (4, 8)


def test_key_only_model_with_json_and_a_relation_set_stays_key_only() -> None:
    author = Author(id=1, name="Ann", books=[2])
    author.books[0].data = {"a": [1]}
    checked = Checked(id=3, name="c", rank=1)
    checked.set_persisted(True)
    author.books[0].checked = checked
    restored = pickled(pickled(author))
    book = restored.books[0]
    assert (book.pk, book.__pk_only__, book.data) == (2, True, {"a": [1]})
    assert (book.checked.name, book.checked.persisted) == ("c", True)
    assert book.author.name == "Ann"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change, error",
    [
        (lambda dump: dump.pop("rank"), None),
        (lambda dump: dump.pop("name"), ValidationError),
        (lambda dump: dump.update(removed=1), ModelError),
    ],
    ids=["new_field_with_default", "new_required_field", "removed_field"],
)
async def test_pickle_older_than_the_class(
    change: Callable[[dict], Any], error: Optional[type[Exception]]
) -> None:
    async with base_ormar_config.database:
        await seed()
        state = (await book_with("author")()).__getstate__()
    change(state["__dict__"]["author"])
    book = Book.__new__(Book)
    if error is None:
        book.__setstate__(state)
        author: Any = book.author
        assert (author.rank, author.name) == (3, "Ann")
    else:
        with pytest.raises(error):
            book.__setstate__(state)


@pytest.mark.parametrize("ambiguous", [False, True])
def test_state_pickled_by_ormar_0_32_loads(ambiguous: bool) -> None:
    # the relations of Author(id=1) loaded with "books__reviews" / "books__notes"
    child = "notes" if ambiguous else "reviews"
    dump = {"id": 1} if ambiguous else {"stars": None}
    states = True if ambiguous else (frozenset({"stars"}), None)
    books = {"id": 1, "pages": 11, "data": None, child: [dump]}
    author = Author(id=1, name="Ann")
    state = author.__getstate__()
    state["__dict__"]["books"] = [books]
    state["__ormar_nested__"] = {
        "books": (frozenset(), {child: states, (child, "author"): 2})
    }
    restored = Author.__new__(Author)
    restored.__setstate__(state)
    related = getattr(restored.books[0], child)[0]
    assert (related.author.pk, related.persisted) == (2, True)
    # 0.32 did not tell a full model without other fields from a key-only one
    assert related.__pk_only__ is ambiguous
    assert related._unloaded_fields() == (NO_FIELDS if ambiguous else {"stars"})


def test_unread_key_of_a_key_only_model_is_not_a_key() -> None:
    field = Book.ormar_config.model_fields["votes"]
    author = Vote.ormar_config.model_fields["author"]
    unread = ParentKey(field=author, value=UNREAD_KEY)  # type: ignore[arg-type]
    dump = {"number": 1}
    assert field.with_left_out_key(dump=dump, left_out={"author": unread}) == dump


class WithSerializer(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_serializers")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)

    @field_serializer("name")
    def upper_name(self, value: str) -> str:
        return value.upper()


class WithExtra(ormar.Model):
    model_config = {"extra": "allow"}
    ormar_config = base_ormar_config.copy(tablename="relpickle_extras")

    id: int = ormar.Integer(primary_key=True)


class WithType(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_types")

    id: int = ormar.Integer(primary_key=True)
    settings: Settings = ormar.JSON(overwrite_pydantic_type=Settings)


class WithDump(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="relpickle_dumps")

    id: int = ormar.Integer(primary_key=True)

    def model_dump(self, **kwargs: Any) -> dict[str, Any]:  # type: ignore[override]
        return super().model_dump(**kwargs)


@pytest.mark.parametrize(
    "model, expected",
    [
        (Author, True),
        (Checked, True),
        (PostInit, True),
        (WithLiteral, True),
        (CustomInit, False),
        (Shown, False),
        (WithSerializer, False),
        (WithExtra, False),
        (WithType, False),
        (WithDump, False),
        (Computed, False),
        (SetByValidator, False),
        (PydanticModelField, False),
        (InheritedField, False),
    ],
)
def test_dumps_raw_values(model: type[ormar.Model], expected: bool) -> None:
    assert model.dumps_raw_values() is expected


def test_classes_with_own_dumps_still_dump() -> None:
    assert WithSerializer(id=1, name="a").model_dump() == {"id": 1, "name": "A"}
    assert WithDump(id=1).model_dump() == {"id": 1}
