"""
Ormar objects built per query shape, counted exactly: a fixed part plus a part
per related row, so the cost grows linearly with the rows, and nothing stays
alive once the result is dropped and collected.
"""

import gc
from collections import Counter
from typing import Any, Awaitable, Callable, Iterator

import pytest
import pytest_asyncio

from tests import allocation_counters, cross_check
from tests.allocation_counters import AllocationCounter, frozen_heap
from tests.lifespan import init_tests
from tests.model_zoo import Album, Post, Tag, Track, zoo_config

create_test_database = init_tests(zoo_config)

SIZES = (5, 10, 20)
"""Album ``N`` has ``N`` tracks, post ``N`` has ``N`` tags."""

SHAPES: dict[str, Callable[[int], Awaitable[list]]] = {
    "no_relation_loaded": lambda size: Album.objects.filter(id=size).all(),
    "plain": lambda size: Track.objects.filter(album__id=size).all(),
    "select_related_fk": lambda size: (
        Track.objects.select_related("album").filter(album__id=size).all()
    ),
    "select_related_reverse": lambda size: (
        Album.objects.select_related("tracks").filter(id=size).all()
    ),
    "select_related_m2m": lambda size: (
        Post.objects.select_related("tags").filter(id=size).all()
    ),
    "prefetch_related_reverse": lambda size: (
        Album.objects.prefetch_related("tracks").filter(id=size).all()
    ),
}
"""Queries by shape, given the number of related rows."""

ALLOCATIONS: dict[str, dict[str, tuple[int, int]]] = {
    "no_relation_loaded": {"Album": (1, 0)},
    "plain": {
        "Track": (0, 1),
        "Album": (1, 0),
        "Relation": (1, 1),
        "RelationProxy": (1, 0),
    },
    "select_related_fk": {
        "Track": (0, 1),
        "Album": (1, 0),
        "Relation": (1, 1),
        "RelationProxy": (1, 0),
    },
    "select_related_reverse": {
        "Album": (2, 0),
        "Track": (0, 1),
        "Relation": (2, 1),
        "RelationProxy": (2, 0),
    },
    "select_related_m2m": {
        "Post": (1, 0),
        "Tag": (0, 1),
        "PostTag": (0, 1),
        "Relation": (1, 2),
        "RelationProxy": (1, 1),
    },
    "prefetch_related_reverse": {
        "Album": (1, 1),
        "Track": (0, 1),
        "Relation": (1, 2),
        "RelationProxy": (1, 1),
    },
}
"""Objects built per shape, as ``(fixed, per related row)``."""


@pytest_asyncio.fixture(autouse=True, scope="module")
async def rows(create_test_database: Any) -> None:
    """
    Save album and post ``N`` with ``N`` tracks and tags for each size.

    :param create_test_database: fixture creating the tables
    :type create_test_database: Any
    """
    async with zoo_config.database:
        await Tag.objects.bulk_create([Tag(id=pk) for pk in range(1, max(SIZES) + 1)])
        for size in SIZES:
            album = await Album.objects.create(id=size)
            await Track.objects.bulk_create(
                [Track(id=size * 100 + pk, album=album) for pk in range(size)]
            )
            post = await Post.objects.create(id=size)
            await Post.ormar_config.model_fields["tags"].through.objects.bulk_create(
                [
                    Post.ormar_config.model_fields["tags"].through(post=post, tag=pk)
                    for pk in range(1, size + 1)
                ]
            )


@pytest.fixture()
def counter(monkeypatch: pytest.MonkeyPatch) -> AllocationCounter:
    """
    :param monkeypatch: pytest monkeypatch fixture
    :type monkeypatch: pytest.MonkeyPatch
    :return: an installed counter, with the cross check (which builds every
        instance twice) switched off
    :rtype: AllocationCounter
    """
    monkeypatch.setattr(cross_check, "ENABLED", False)
    allocation_counter = AllocationCounter()
    allocation_counter.install(monkeypatch=monkeypatch)
    return allocation_counter


@pytest.mark.asyncio
@pytest.mark.parametrize("size", SIZES)
@pytest.mark.parametrize("shape", SHAPES)
async def test_objects_built_per_query_shape(
    shape: str, size: int, counter: AllocationCounter
) -> None:
    async with zoo_config.database:
        counter.reset()
        await SHAPES[shape](size)
    assert counter.created == Counter(
        {
            label: fixed + per_row * size
            for label, (fixed, per_row) in ALLOCATIONS[shape].items()
        }
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
async def test_nothing_lives_after_dropping_the_result(
    shape: str, counter: AllocationCounter
) -> None:
    async with zoo_config.database:
        result = await SHAPES[shape](max(SIZES))
    assert counter.live().total() > 0
    del result
    assert counter.live() == Counter()


@pytest.fixture
def outside_frozen_blocks(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """
    Run the test as if no ``frozen_heap`` block was open, although the whole
    session is in one, and freeze the heap again for the tests after it.
    """
    monkeypatch.setattr(allocation_counters, "FROZEN_BLOCKS", [0])
    gc.unfreeze()
    yield
    gc.collect()
    gc.freeze()


@pytest.mark.usefixtures("outside_frozen_blocks")
@pytest.mark.parametrize(
    "frozen_before", [False, True], ids=["heap_unfrozen", "heap_frozen_before"]
)
def test_nested_frozen_heap_keeps_the_outer_freeze(frozen_before: bool) -> None:
    if frozen_before:
        gc.freeze()
    with frozen_heap():
        frozen = gc.get_freeze_count()
        made_inside: list[list] = [[] for _ in range(1000)]
        with frozen_heap():
            pass
        inner_left = gc.get_freeze_count()
    # frozen objects can be freed meanwhile, e.g. by the pytest-xdist threads
    assert (frozen > 0, 0 < inner_left <= frozen, gc.get_freeze_count()) == (
        True,
        True,
        0,
    ), len(made_inside)
