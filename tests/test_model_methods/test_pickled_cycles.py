import pickle
from typing import Any, ForwardRef, Optional

import pytest

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50)
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")


class Review(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_reviews")

    id: int = ormar.Integer(primary_key=True)
    text: Optional[str] = ormar.String(max_length=50, nullable=True)
    book: Optional[Book] = ormar.ForeignKey(Book, related_name="reviews")
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="reviews")


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="cycle_categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    note: Optional[str] = ormar.String(max_length=50, nullable=True)
    parent = ormar.ForeignKey(ForwardRef("Category"), related_name="children")


Category.update_forward_refs()

create_test_database = init_tests(base_ormar_config)


def pickled(model: Any) -> Any:
    return pickle.loads(pickle.dumps(model))


async def seed() -> None:
    for model in (Review, Book, Author):
        await model.objects.delete(each=True)
    # children first, a self foreign key is checked per row on mysql
    for category in await Category.objects.order_by("-id").all():
        await category.delete()
    author = await Author(id=1, name="Ann").save()
    for book_id in (1, 2):
        await Book(id=book_id, title=f"B{book_id}", author=author).save()
        await Review(id=book_id, text="r", book=book_id, author=author).save()
    top = await Category(id=1, name="top", note="n").save()
    mid = await Category(id=2, name="mid", note="n", parent=top).save()
    await Category(id=3, name="leaf", note="n", parent=mid).save()


async def review_author_after_books_reviews() -> Any:
    author = pickled(await Author.objects.select_related("books__reviews").get())
    return author, author.books[0].reviews[0], "author", 1


async def middle_parent_after_parent_parent() -> Any:
    leaf = pickled(await Category.objects.select_related("parent__parent").get(id=3))
    return leaf, leaf.parent, "parent", 1


CYCLE_KEYS = {
    "foreign_key_to_model_above": review_author_after_books_reviews,
    "self_relation_upwards": middle_parent_after_parent_parent,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("case", CYCLE_KEYS)
async def test_pickled_foreign_key_to_model_above_is_kept_by_update(case: str) -> None:
    async with base_ormar_config.database:
        await seed()
        root, nested, relation, key = await CYCLE_KEYS[case]()
        assert getattr(nested, relation).pk == key
        await nested.update()
        stored = await type(nested).objects.get(id=nested.id)
        assert getattr(stored, relation).pk == key


@pytest.mark.asyncio
async def test_pickled_related_model_of_class_above_keeps_its_columns() -> None:
    async with base_ormar_config.database:
        await seed()
        author = await Author.objects.select_related("books__reviews__author").get()
        restored = pickled(author)
        assert [book.reviews[0].author.name for book in restored.books] == [
            "Ann",
            "Ann",
        ]
        # the relation back to the review is left to the rebuild, so a model
        # shared by many reviews is not dumped again with all of them
        dump, _ = author._pickle_dump(back=None, path=set())
        assert dump["books"][0]["reviews"][0]["author"] == {
            "id": 1,
            "name": "Ann",
            "books": [],
        }


@pytest.mark.asyncio
async def test_pickled_self_relation_keeps_all_loaded_levels() -> None:
    async with base_ormar_config.database:
        await seed()
        top = await (
            Category.objects.select_related("children__children")
            .exclude_fields("children__children__note")
            .get(id=1)
        )
        restored = pickled(top)
        leaf = restored.children[0].children[0]
        assert (leaf.name, leaf.parent.name, leaf.parent.parent.name) == (
            "leaf",
            "mid",
            "top",
        )
        assert (leaf._unloaded_fields(), leaf.persisted) == ({"note"}, True)


@pytest.mark.asyncio
async def test_pickled_model_reached_again_is_kept_as_its_key() -> None:
    author = Author(id=1, name="Ann")
    book = Book(id=1, title="B", author=author)
    review = Review(id=1, text="r", book=book, author=author)
    restored = pickled(author)
    assert review.author is author
    review_author = restored.books[0].reviews[0].author
    assert (review_author.pk, review_author.__pk_only__) == (1, True)


@pytest.mark.asyncio
async def test_pickled_self_loop_is_kept_as_its_key() -> None:
    category = Category(id=1, name="self")
    category.parent = category
    restored = pickled(category)
    assert (restored.parent.pk, restored.parent.__pk_only__) == (1, True)
