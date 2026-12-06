"""
Rebuilding a model many times leaves nothing behind: once the rebuilt models
are dropped, as many models live as before, after a full collection, and for
the rows of ``FREED_WITHOUT_GC`` with an empty reason by reference counting
alone. A fix enables a row by blanking its reason.
"""

import gc
import weakref
from typing import Callable

import pytest

import ormar
from tests.allocation_counters import gc_disabled
from tests.model_zoo import Album, Track
from tests.rebuild_paths import REBUILDS
from tests.relation_invariants import reachable_models

REPEATS = 200


def album_with_tracks() -> ormar.Model:
    """
    :return: an album holding two tracks, linked in memory
    :rtype: ormar.Model
    """
    album = Album(id=1)
    album.tracks = [Track(id=1), Track(id=2)]
    return album


GRAPHS: dict[str, Callable[[], ormar.Model]] = {
    "unlinked": lambda: Track(id=9),
    "child_with_parent": lambda: Track(id=1, album=Album(id=1)),
    "parent_with_children": album_with_tracks,
}
"""Graphs to rebuild, by name, built in memory."""

CYCLES = "#2068: the relations of a model and its manager form a reference cycle"
DEEP_COPY_LINKS = (
    "deep copies keep strong links both ways between the copied models, a cycle"
    " kept on purpose until #2068 is analysed"
)

FREED_WITHOUT_GC: dict[tuple[str, str], str] = {
    **{(graph_name, path_name): "" for graph_name in GRAPHS for path_name in REBUILDS},
    ("child_with_parent", "pickle"): CYCLES,
    ("child_with_parent", "dump_init"): CYCLES,
    ("child_with_parent", "model_validate"): CYCLES,
    ("child_with_parent", "model_validate_json"): CYCLES,
    ("child_with_parent", "deepcopy"): DEEP_COPY_LINKS,
    ("child_with_parent", "model_copy_deep"): DEEP_COPY_LINKS,
    ("parent_with_children", "pickle"): CYCLES,
    ("parent_with_children", "dump_init"): CYCLES,
    ("parent_with_children", "model_validate"): CYCLES,
    ("parent_with_children", "model_validate_json"): CYCLES,
    ("parent_with_children", "deepcopy"): DEEP_COPY_LINKS,
    ("parent_with_children", "model_copy_deep"): DEEP_COPY_LINKS,
}
"""
``(graph name, path name)`` rows whose rebuilt models reference counting
frees, or why not yet; the shallow copies share the related models of the
original, so only the copied root is new.
"""


def live_models() -> int:
    """
    :return: number of model instances the garbage collector tracks
    :rtype: int
    """
    return sum(issubclass(type(item), ormar.Model) for item in gc.get_objects())


@pytest.mark.parametrize("path_name", REBUILDS)
@pytest.mark.parametrize("graph_name", GRAPHS)
def test_rebuilt_models_do_not_accumulate(graph_name: str, path_name: str) -> None:
    original = GRAPHS[graph_name]()
    gc.collect()
    before = live_models()
    for _ in range(REPEATS):
        REBUILDS[path_name](original)
    gc.collect()
    assert live_models() == before


@pytest.mark.parametrize(
    "graph_name, path_name",
    [row for row, disabled in FREED_WITHOUT_GC.items() if not disabled],
)
def test_rebuilt_models_are_freed_without_gc(graph_name: str, path_name: str) -> None:
    original = GRAPHS[graph_name]()
    with gc_disabled():
        rebuilt = REBUILDS[path_name](original)
        kept = {id(model) for model in reachable_models(roots=[original])}
        references = [
            weakref.ref(model)
            for model in reachable_models(roots=[rebuilt])
            if id(model) not in kept
        ]
        del rebuilt
        assert [reference() for reference in references] == [None] * len(references)
