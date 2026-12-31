import pytest
import pytest_asyncio

from benchmarks.conftest import Author, Book, Publisher

pytestmark = pytest.mark.asyncio


@pytest_asyncio.fixture()
async def books(author: Author, publisher: Publisher, num_models: int):
    books = [
        Book(author=author, publisher=publisher, title=f"b{number}", year=number)
        for number in range(num_models)
    ]
    await Book.objects.bulk_create(books)
    return books


@pytest.mark.parametrize("num_models", [250, 1000, 3000])
async def test_load_all_with_many_children(
    aio_benchmark, num_models: int, author: Author, books: list[Book]
):
    @aio_benchmark
    async def load_all(author: Author):
        return await author.load_all()

    loaded = load_all(author)
    assert len(loaded.books) == num_models
