"""
Self-tests of ``tests/relation_invariants.py``: every finding of
``check_relations`` is reported on a graph broken on purpose, a clean graph
reports nothing, and the database comparison sees a changed row.
"""

import gc
import weakref
from typing import Callable, cast

import pytest

from tests.lifespan import init_tests
from tests.model_zoo import (
    Album,
    Course,
    Label,
    Node,
    Sticker,
    Student,
    Track,
    zoo_config,
)
from tests.relation_invariants import (
    Edge,
    RelationReport,
    RowKey,
    Slot,
    check_relations,
    reachable_models,
    row_key,
    stored_key_mismatches,
    strong_links_both_ways,
)

create_test_database = init_tests(zoo_config)

ALBUM = RowKey(model_name="Album", pk=1)
FIRST_TRACK = RowKey(model_name="Track", pk=1)


def linked_album() -> tuple[Album, list[Track]]:
    """
    :return: an album and its two tracks, linked at init
    :rtype: tuple[Album, list[Track]]
    """
    album = Album(id=1)
    return album, [Track(id=pk, album=album) for pk in (1, 2)]


def test_linked_graph_is_clean() -> None:
    album, tracks = linked_album()
    assert check_relations(models=[album]) == RelationReport()


def test_one_sided_link_is_reported() -> None:
    album, tracks = linked_album()
    album.tracks.pop(0)
    assert check_relations(models=[album, *tracks]) == RelationReport(
        one_sided_edges={
            Edge(
                source=FIRST_TRACK, field_name="album", back_name="tracks", target=ALBUM
            )
        }
    )


def test_exempt_link_is_not_reported() -> None:
    album, tracks = linked_album()
    album.tracks.pop(0)
    exempt = Edge(
        source=FIRST_TRACK, field_name="album", back_name="tracks", target=ALBUM
    )
    assert (
        check_relations(models=[album, *tracks], exempt_edges=frozenset({exempt}))
        == RelationReport()
    )


def test_vanished_exempt_link_is_reported() -> None:
    album, tracks = linked_album()
    exempt = Edge(
        source=RowKey(model_name="Track", pk=3),
        field_name="album",
        back_name="tracks",
        target=ALBUM,
    )
    assert check_relations(
        models=[album], exempt_edges=frozenset({exempt})
    ) == RelationReport(vanished_exemptions={exempt})


def test_lost_foreign_key_is_reported() -> None:
    # a key of the wrong type cannot build a key-only parent
    parent = Node.model_construct(id="1", children=[Node(id=2)])
    child = parent.children[0]
    del parent
    gc.collect()
    assert check_relations(models=[child]) == RelationReport(
        lost_keys={Slot(owner=RowKey(model_name="Node", pk=2), field_name="parent")}
    )


def test_foreign_key_restored_after_the_parent_is_dropped_is_kept() -> None:
    parent = Node(id=1)
    child = Node(id=2)
    parent.children = [child]
    del parent
    gc.collect()
    assert check_relations(models=[child]) == RelationReport()
    assert cast(Node, child.parent).pk == 1


def test_instances_without_pk_are_distinct_rows() -> None:
    stickers = [Sticker(id=pk, label="L1") for pk in (1, 2)]
    stubs = [cast(Label, sticker.label) for sticker in stickers]
    assert row_key(model=stubs[0]) != row_key(model=stubs[1])


def test_link_is_symmetric_per_row() -> None:
    album, tracks = linked_album()
    twin = Track(id=1)
    album.tracks.pop(0)
    album.tracks.append(twin)
    assert check_relations(models=[album, *tracks, twin]) == RelationReport()


def test_stale_cache_is_reported() -> None:
    album, tracks = linked_album()
    cache = album.tracks._relation_cache
    cache[hash(tracks[0])] = 1
    assert check_relations(models=[album]) == RelationReport(
        stale_caches={
            Slot(owner=ALBUM, field_name="tracks"): (
                dict(cache),
                {hash(tracks[0]): 0, hash(tracks[1]): 1},
            )
        }
    )


def test_dead_entry_is_reported() -> None:
    # appended past the relation, so neither reading the list nor the views of
    # the album drop it
    album, tracks = linked_album()
    gone = Track(id=3)
    list.append(album.tracks, weakref.proxy(gone))
    del gone
    gc.collect()
    assert check_relations(models=[album]) == RelationReport(
        dead_entries={Slot(owner=ALBUM, field_name="tracks")},
        dead_in_views={Slot(owner=ALBUM, field_name="tracks")},
    )


def test_unsynced_foreign_key_slot_is_reported() -> None:
    album, tracks = linked_album()
    tracks[0].__dict__["album"] = None
    assert check_relations(models=[album]) == RelationReport(
        unsynced_slots={Slot(owner=FIRST_TRACK, field_name="album")}
    )


def test_unsynced_list_slot_is_reported() -> None:
    album, tracks = linked_album()
    album.__dict__["tracks"] = [Track(id=9)]
    assert check_relations(models=[album]) == RelationReport(
        unsynced_slots={Slot(owner=ALBUM, field_name="tracks")}
    )


def test_stale_parent_key_is_reported() -> None:
    album = Album(id=1, tracks=[Track(id=1)])
    foreign_key = Track.ormar_config.model_fields["album"]
    album._orm.key_cell(field=foreign_key).value = 9
    assert check_relations(models=[album]) == RelationReport(
        stale_parent_keys={Slot(owner=ALBUM, field_name="album"): (9, 1)}
    )


def test_stale_hash_is_reported() -> None:
    album = Album(id=1)
    object.__setattr__(album, "__cached_hash__", hash((2, Album)))
    assert check_relations(models=[album]) == RelationReport(stale_hashes={ALBUM})


def track_held_both_ways() -> tuple[Album, Track]:
    """
    :return: an album and a track holding each other strongly: the list holds
        the track itself in place of the weak proxy it was given
    :rtype: tuple[Album, Track]
    """
    album = Album(id=1)
    track = Track(id=1, album=album)
    list.__setitem__(album.tracks, 0, track)
    return album, track


def test_strong_link_both_ways_is_reported() -> None:
    album, track = track_held_both_ways()
    link = Edge(
        source=FIRST_TRACK, field_name="album", back_name="tracks", target=ALBUM
    )
    assert strong_links_both_ways(models=[album, track]) == {link, link.reversed()}


def linked_graph() -> list:
    album, tracks = linked_album()
    return [album, *tracks]


def own_parent() -> list:
    node = Node(id=1)
    node.parent = node
    return [node]


def one_side_of_strong_link() -> list:
    album, track = track_held_both_ways()
    return [track]


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(linked_graph, id="linked-graph"),
        pytest.param(own_parent, id="own-parent"),
        pytest.param(one_side_of_strong_link, id="one-side-only"),
    ],
)
def test_strong_link_both_ways_is_not_reported(build: Callable[[], list]) -> None:
    assert strong_links_both_ways(models=build()) == set()


@pytest.mark.asyncio
async def test_reachable_models_include_through_models() -> None:
    async with zoo_config.database:
        course = await Course.objects.create(id=1)
        await course.students.add(await Student.objects.create(id=1), grade="A")
        loaded = await Course.objects.select_related("students").get(id=1)
        assert [
            (type(model).__name__, model.pk)
            for model in reachable_models(roots=[loaded])
        ] == [
            ("Course", 1),
            ("Student", 1),
            ("Enrollment", (1, 1)),
            ("Course", 1),
            ("Student", 1),
        ]


@pytest.mark.asyncio
@pytest.mark.parametrize("changed", [False, True], ids=["in_sync", "changed_in_db"])
async def test_stored_key_mismatches(changed: bool) -> None:
    async with zoo_config.database:
        await Sticker.objects.delete(each=True)
        await Label.objects.delete(each=True)
        label = await Label.objects.create(id=1, code="L1")
        sticker = await Sticker.objects.create(id=1, label=label)
        await Sticker.objects.filter(id=1).update(label=None if changed else label)
        expected: dict = {
            RowKey(model_name="Sticker", pk=1): ({"label": "L1"}, {}),
        }
        assert await stored_key_mismatches(models=[sticker]) == (
            expected if changed else {}
        )
