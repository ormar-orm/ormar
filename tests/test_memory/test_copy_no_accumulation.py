"""
Rebuilding a model many times leaves nothing behind: once the rebuilt models
are dropped and collected, as many models live as before.
"""

import gc
from typing import Callable

import pytest

import ormar
from tests.model_zoo import Album, Track
from tests.rebuild_paths import REBUILDS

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
