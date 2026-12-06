"""
Ormar objects built per query shape, counted exactly: a fixed part plus a part
per related row, so the cost grows linearly with the rows, and nothing stays
alive once the result is dropped: after a full collection, and for the shapes
of ``FREED_WITHOUT_GC`` with an empty reason by reference counting alone. A
fix enables a shape there by blanking its reason.
"""

from collections import Counter
from typing import Any, Awaitable, Callable

import pytest
import pytest_asyncio

from tests import cross_check
from tests.allocation_counters import AllocationCounter, gc_disabled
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

CYCLES = "#2068: the relations of a model and its manager form a reference cycle"

FREED_WITHOUT_GC = {
    "no_relation_loaded": "",
    "plain": CYCLES,
    "select_related_fk": CYCLES,
    "select_related_reverse": CYCLES,
    "select_related_m2m": CYCLES,
    "prefetch_related_reverse": CYCLES,
}
"""Shapes whose dropped result reference counting frees, or why not yet."""


@pytest_asyncio.fixture(autouse=True, scope="module")
async def rows(create_test_database: Any) -> None:
    """Save album and post ``N`` with ``N`` tracks and tags for each size."""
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


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shape", [shape for shape, disabled in FREED_WITHOUT_GC.items() if not disabled]
)
async def test_dropping_the_result_frees_it_without_gc(
    shape: str, counter: AllocationCounter
) -> None:
    async with zoo_config.database:
        with gc_disabled():
            result = await SHAPES[shape](max(SIZES))
            assert counter.live(collect=False).total() > 0
            del result
            assert counter.live(collect=False) == Counter()
