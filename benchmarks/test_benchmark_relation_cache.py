import itertools

import pytest

from benchmarks.conftest import (
    Author,
    Book,
    Catalog,
    CatalogItem,
    CatalogReview,
    Publisher,
    Transfer,
)

pytestmark = pytest.mark.asyncio


def book_with_incoming_transfers(num_unrelated: int) -> Book:
    """
    Builds a book listing ``num_unrelated`` incoming transfers, a relation
    unrelated to the outgoing transfers whose keys the benchmarks change.

    :param num_unrelated: number of incoming transfers
    :type num_unrelated: int
    :return: the book
    :rtype: Book
    """
    hub = Book(
        id=1,
        title="hub",
        author=Author(id=1, name="a", score=1),
        publisher=Publisher(id=1, name="p", prestige=1),
    )
    other = Book(id=2, title="other")
    for index in range(num_unrelated):
        Transfer(id=index + 1, from_book=other, to_book=hub)
    return hub


@pytest.mark.parametrize("num_unrelated", [250, 1000])
async def test_key_change_of_listed_child_next_to_large_relation(
    aio_benchmark, num_unrelated: int
):
    hub = book_with_incoming_transfers(num_unrelated=num_unrelated)
    transfers = [
        Transfer(id=100_000 + index, from_book=hub, to_book=Book(id=3, title="x"))
        for index in range(100)
    ]

    @aio_benchmark
    async def change_keys(transfers: list[Transfer]):
        for transfer in transfers:
            transfer.id += 1_000

    change_keys(transfers=transfers)
    assert transfers[0] in hub.outgoing_transfers


@pytest.mark.parametrize("num_items", [250, 1000])
async def test_editing_unsaved_children_next_to_large_relation(
    aio_benchmark, num_items: int
):
    catalog = Catalog(id=1)
    items = [
        CatalogItem(id=index + 1, name="i", catalog=catalog)
        for index in range(num_items)
    ]
    texts = itertools.count()

    @aio_benchmark
    async def edit_reviews(catalog: Catalog):
        reviews = [CatalogReview(text="r", catalog=catalog) for _ in range(100)]
        for review in reviews:
            review.text = f"review {next(texts)}"
            review.stars = 5
        return reviews

    reviews = edit_reviews(catalog=catalog)
    assert reviews[0] in catalog.reviews
    assert len(catalog.items) == len(items)
