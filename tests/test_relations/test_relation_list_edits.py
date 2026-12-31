"""
Plain list edits of a reverse or many to many relation list (``del``,
``insert``, ``sort``, item assignment, ``extend``, ``+=``, ``pop`` ...) change
only the list in memory, and keep its index cache in step with it, so later
relation changes find the right entries.
"""

import gc
from typing import Any, Callable, Optional

import pytest
import pytest_asyncio

import ormar
from ormar.exceptions import RelationshipInstanceError
from ormar.relations.relation_proxy import RelationProxy
from ormar.relations.utils import referent
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="edit_albums")

    id: int = ormar.Integer(primary_key=True)


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="edit_tracks")

    id: int = ormar.Integer(primary_key=True)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")
    bonus_album: Optional[Album] = ormar.ForeignKey(Album, related_name="bonus_tracks")


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="edit_tags")

    id: int = ormar.Integer(primary_key=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="edit_posts")

    id: int = ormar.Integer(primary_key=True)
    tags = ormar.ManyToMany(Tag, related_name="posts")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def database():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


def entries(owner: ormar.Model, name: str = "tracks") -> RelationProxy:
    """
    Returns the relation list of ``owner`` without reading the relation.

    :param owner: model owning the relation
    :type owner: ormar.Model
    :param name: name of the relation field
    :type name: str
    :return: the list of the relation, entries waiting to leave included
    :rtype: RelationProxy
    """
    relation = owner._orm._get(name)
    assert relation is not None
    return relation._ensure_proxy()


def listed(owner: ormar.Model, name: str = "tracks") -> list:
    """
    Returns the pks listed by ``owner``, without reading the relation.

    :param owner: model owning the relation
    :type owner: ormar.Model
    :param name: name of the relation field
    :type name: str
    :return: pk of every entry, ``"dead"`` for a collected one
    :rtype: list
    """
    models = [
        referent(value=entry)
        for entry in list.__iter__(entries(owner=owner, name=name))
    ]
    return ["dead" if model is None else model.pk for model in models]


def cache_is_right(owner: ormar.Model, name: str = "tracks") -> bool:
    """
    Checks the index cache: every live entry has the key of its row, pointing
    at the first entry of that row, and no key points at another row.

    :param owner: model owning the relation
    :type owner: ormar.Model
    :param name: name of the relation field
    :type name: str
    :return: whether the cache is right
    :rtype: bool
    """
    proxy = entries(owner=owner, name=name)
    cache = proxy._relation_cache
    expected: dict[int, int] = {}
    for position, entry in enumerate(list.__iter__(proxy)):
        model = referent(value=entry)
        if model is not None:
            expected.setdefault(hash(model), position)
    live_keys = {key: cache.get(key) for key in expected}
    pointing_right = all(
        position < list.__len__(proxy)
        and (
            referent(value=list.__getitem__(proxy, position)) is None
            or hash(referent(value=list.__getitem__(proxy, position))) == key
        )
        for key, position in cache.items()
    )
    return live_keys == expected and pointing_right


class World:
    """Album 1 listing tracks 1, 2, 3; album 2; track 9 not linked."""

    def __init__(self) -> None:
        self.album = Album(id=1)
        self.other_album = Album(id=2)
        self.tracks = [Track(id=track_id, album=self.album) for track_id in (1, 2, 3)]
        self.unlinked = Track(id=9)
        self.kept: list = []

    @property
    def edited(self) -> RelationProxy:
        """
        :return: the list of album 1, without reading the relation
        :rtype: RelationProxy
        """
        return entries(owner=self.album)


def append_unlinked_twice(world: World) -> None:
    """
    Puts the unlinked track 9 first, then appends it again: a hand edit lists
    a row it does not link twice.
    """
    world.edited.insert(0, world.unlinked)
    world.edited.append(world.unlinked)


def insert_unlinked_twice(world: World) -> None:
    """
    Appends the unlinked track 9, then inserts it first again.
    """
    world.edited.append(world.unlinked)
    world.edited.insert(0, world.unlinked)


EDITS: dict[str, Callable[[World], Any]] = {
    "del_index": lambda world: world.edited.__delitem__(0),
    "del_slice": lambda world: world.edited.__delitem__(slice(0, 2)),
    "insert_unlinked": lambda world: world.edited.insert(0, world.unlinked),
    "insert_listed": lambda world: world.edited.insert(0, world.tracks[2]),
    "reverse": lambda world: world.edited.reverse(),
    "sort": lambda world: world.edited.sort(key=lambda track: -track.id),
    "set_unlinked": lambda world: world.edited.__setitem__(0, world.unlinked),
    "set_listed": lambda world: world.edited.__setitem__(0, world.tracks[2]),
    "set_slice": lambda world: world.edited.__setitem__(slice(0, 1), [world.unlinked]),
    "extend": lambda world: world.edited.extend([world.unlinked]),
    "iadd": lambda world: world.edited.__iadd__([world.unlinked]),
    "iadd_attribute": lambda world: setattr(
        world.album, "tracks", world.album.tracks.__iadd__([world.unlinked])
    ),
    "imul": lambda world: world.edited.__imul__(2),
    "imul_zero": lambda world: world.edited.__imul__(0),
    "imul_negative": lambda world: world.edited.__imul__(-1),
    "sort_reverse": lambda world: world.edited.sort(
        key=lambda track: track.id, reverse=True
    ),
    "del_extended_slice": lambda world: world.edited.__delitem__(slice(None, None, 2)),
    "set_extended_slice": lambda world: world.edited.__setitem__(
        slice(None, None, 2), [world.unlinked, world.tracks[1]]
    ),
    "append_listed": lambda world: world.edited.append(world.tracks[0]),
    "append_unlinked_twice": append_unlinked_twice,
    "insert_unlinked_twice": insert_unlinked_twice,
    "pop_first": lambda world: world.edited.pop(0),
    "pop_negative": lambda world: world.edited.pop(-1),
}

AFTER_EDIT = {
    "del_index": [2, 3],
    "del_slice": [3],
    "insert_unlinked": [9, 1, 2, 3],
    "insert_listed": [1, 2, 3],
    "reverse": [3, 2, 1],
    "sort": [3, 2, 1],
    "set_unlinked": [9, 2, 3],
    "set_listed": [3, 2, 3],
    "set_slice": [9, 2, 3],
    "extend": [1, 2, 3, 9],
    "iadd": [1, 2, 3, 9],
    "iadd_attribute": [1, 2, 3, 9],
    "imul": [1, 2, 3, 1, 2, 3],
    "imul_zero": [],
    "imul_negative": [],
    "sort_reverse": [3, 2, 1],
    "del_extended_slice": [2],
    "set_extended_slice": [9, 2, 2],
    "append_listed": [1, 2, 3],
    "append_unlinked_twice": [9, 1, 2, 3, 9],
    "insert_unlinked_twice": [9, 1, 2, 3, 9],
    "pop_first": [2, 3],
    "pop_negative": [1, 2],
}


@pytest.mark.parametrize("edit", EDITS)
def test_editing_the_list_keeps_the_cache_right(edit):
    world = World()

    EDITS[edit](world)

    assert listed(owner=world.album) == AFTER_EDIT[edit]
    assert cache_is_right(owner=world.album)


@pytest.mark.parametrize("edit", EDITS)
def test_listed_rows_are_found_after_editing_the_list(edit):
    world = World()

    EDITS[edit](world)

    shown = AFTER_EDIT[edit]
    assert [
        model in world.album.tracks for model in (*world.tracks, world.unlinked)
    ] == [model.pk in shown for model in (*world.tracks, world.unlinked)]


def link_listed(world: World) -> None:
    """
    Links track 3, listed already, to album 1 again.

    :param world: the albums and tracks of the test
    :type world: World
    """
    world.tracks[2].album = world.album


def link_unlinked(world: World) -> None:
    """
    Links track 9 to album 1.

    :param world: the albums and tracks of the test
    :type world: World
    """
    world.unlinked.album = world.album


def link_twin(world: World) -> None:
    """
    Links a new instance of the row of track 3 to album 1.

    :param world: the albums and tracks of the test
    :type world: World
    """
    world.kept.append(Track(id=3, album=world.album))


def link_new(world: World) -> None:
    """
    Links a new track 50 to album 1.

    :param world: the albums and tracks of the test
    :type world: World
    """
    world.kept.append(Track(id=50, album=world.album))


LINKED_AFTER_EDIT = [
    pytest.param("del_index", link_listed, [2, 3], id="del_then_link_listed"),
    pytest.param("del_index", link_twin, [2, 3], id="del_then_link_twin"),
    pytest.param("del_slice", link_listed, [3], id="del_slice_then_link_listed"),
    pytest.param("del_index", link_new, [2, 3, 50], id="del_then_link_new"),
    pytest.param(
        "insert_unlinked", link_unlinked, [9, 1, 2, 3], id="insert_then_link_it"
    ),
    pytest.param("set_unlinked", link_unlinked, [9, 2, 3], id="set_then_link_it"),
    pytest.param("extend", link_unlinked, [1, 2, 3, 9], id="extend_then_link_it"),
    pytest.param("iadd", link_unlinked, [1, 2, 3, 9], id="iadd_then_link_it"),
    pytest.param(
        "iadd_attribute",
        link_unlinked,
        [1, 2, 3, 9],
        id="iadd_attribute_then_link_it",
    ),
    pytest.param("reverse", link_twin, [3, 2, 1], id="reverse_then_link_twin"),
    pytest.param("pop_negative", link_twin, [1, 2, 3], id="pop_then_link_twin"),
]


@pytest.mark.parametrize("edit, link, expected", LINKED_AFTER_EDIT)
def test_linking_after_editing_the_list_lists_each_row_once(edit, link, expected):
    world = World()
    EDITS[edit](world)

    link(world)

    assert listed(owner=world.album) == expected
    assert cache_is_right(owner=world.album)


def test_linking_a_child_replaced_by_hand_lists_it_again():
    world = World()
    world.edited[0] = world.tracks[2]

    world.tracks[0].album = world.album

    assert listed(owner=world.album) == [3, 2, 3, 1]


def test_list_edits_do_not_link_or_unlink_children():
    world = World()
    world.album.tracks += [world.unlinked]
    del world.edited[0]

    assert world.unlinked.album is None
    assert world.tracks[0].album is world.album


def test_key_change_after_editing_the_list_keeps_the_cache_right():
    world = World()
    world.edited.reverse()

    world.tracks[2].id = 33

    assert listed(owner=world.album) == [33, 2, 1]
    assert cache_is_right(owner=world.album)


def test_key_change_of_a_copy_listed_by_hand_keeps_both_rows_found():
    world = World()
    copied = world.tracks[0].model_copy()
    world.edited.append(copied)

    copied.id = 7

    assert listed(owner=world.album) == [1, 2, 3, 7]
    assert cache_is_right(owner=world.album)


def test_key_change_to_a_listed_row_keeps_its_first_entry_found():
    world = World()

    world.tracks[2].id = 1

    assert listed(owner=world.album) == [1, 2, 1]
    assert cache_is_right(owner=world.album)


@pytest.mark.parametrize(
    "edit, expected",
    [
        pytest.param("imul", [2, 3, 1, 2, 3], id="imul"),
        pytest.param("append_unlinked_twice", [1, 2, 3, 9], id="append_unlinked"),
        pytest.param("insert_unlinked_twice", [1, 2, 3, 9], id="insert_unlinked"),
        pytest.param("set_listed", [2, 3], id="set_listed"),
    ],
)
def test_popping_first_of_two_entries_of_a_row_keeps_the_other_found(edit, expected):
    world = World()
    EDITS[edit](world)

    world.edited.pop(0)

    assert listed(owner=world.album) == expected
    assert cache_is_right(owner=world.album)


@pytest.mark.parametrize(
    "position, expected",
    [
        pytest.param(-1, [1, 2], id="last_negative"),
        pytest.param(-3, [2, 3], id="first_negative"),
        pytest.param(1, [1, 3], id="middle"),
    ],
)
def test_popping_by_position_keeps_the_cache_right(position, expected):
    world = World()

    world.edited.pop(position)

    assert listed(owner=world.album) == expected
    assert cache_is_right(owner=world.album)


@pytest.mark.parametrize(
    "build, position",
    [
        pytest.param(lambda: [], 0, id="empty"),
        pytest.param(lambda: [Track(id=1)], 1, id="past_end"),
        pytest.param(lambda: [Track(id=1)], -2, id="before_start"),
    ],
)
def test_popping_outside_the_list_raises_like_a_list(build, position):
    album = Album(id=1)
    album.tracks = build()
    expected = list(entries(owner=album))

    with pytest.raises(IndexError) as raised:
        entries(owner=album).pop(position)
    with pytest.raises(IndexError) as from_list:
        expected.pop(position)

    assert str(raised.value) == str(from_list.value)


def world_with_collected_track() -> World:
    """
    :return: album 1 listing track 1, a collected track 2 and track 3
    :rtype: World
    """
    world = World()
    del world.tracks[1]
    gc.collect()
    return world


@pytest.mark.parametrize(
    "edit, expected",
    [
        pytest.param(lambda proxy: proxy.__delitem__(0), [2, 3], id="del"),
        pytest.param(lambda proxy: proxy.reverse(), [3, 2, 1], id="reverse"),
        pytest.param(lambda proxy: proxy.pop(0), [2, 3], id="pop_before"),
        pytest.param(lambda proxy: proxy.pop(-1), [1, 2], id="pop_after"),
    ],
)
def test_collected_entry_keeps_its_slot_for_its_row_after_list_edits(edit, expected):
    world = world_with_collected_track()
    edit(world.edited)

    world.kept.append(Track(id=2, album=world.album))

    assert listed(owner=world.album) == expected
    assert cache_is_right(owner=world.album)


def test_popping_a_collected_entry_keeps_the_cache_right():
    world = world_with_collected_track()

    world.edited.pop(1)

    assert listed(owner=world.album) == [1, 3]
    assert cache_is_right(owner=world.album)


def test_inserting_into_a_list_with_a_collected_entry_keeps_the_cache_right():
    world = world_with_collected_track()

    world.edited.insert(0, Track(id=7))

    assert listed(owner=world.album) == [7, 1, "dead", 3]
    assert cache_is_right(owner=world.album)


def test_editing_a_list_held_after_its_owner_is_gone():
    album = Album(id=1)
    tracks = [Track(id=track_id) for track_id in (1, 2)]
    album.tracks = tracks
    held = album.tracks
    del album
    gc.collect()

    held.reverse()

    assert [track.pk for track in held] == [2, 1]
    assert held.index(tracks[0]) == 1


def test_editing_a_list_while_a_moved_track_waits_to_leave_keeps_it_out():
    world = World()
    held = world.album.tracks
    world.tracks[0].album = world.other_album

    held.reverse()

    assert world.tracks[0] not in held
    assert listed(owner=world.album) == [3, 2, 1]
    assert [track.pk for track in world.album.tracks] == [3, 2]


def test_moving_a_track_back_after_editing_the_list_lists_it_once():
    world = World()
    held = world.album.tracks
    world.tracks[0].album = None
    held.reverse()

    world.tracks[0].album = world.album

    assert [track.pk for track in world.album.tracks] == [3, 2, 1]


def test_assigning_the_relation_list_to_itself_changes_nothing():
    world = World()

    world.album.tracks = world.album.tracks

    assert listed(owner=world.album) == [1, 2, 3]


def test_assigning_the_relation_list_of_another_owner_raises():
    world = World()

    with pytest.raises(RelationshipInstanceError):
        world.album.tracks = world.other_album.tracks


def world_with_twin_listed_by_hand() -> tuple[World, Track]:
    """
    :return: album 1 listing tracks 1, 2, 3, and a new instance of the row of
        track 1 appended by hand; that instance
    :rtype: tuple[World, Track]
    """
    world = World()
    twin = Track(id=1)
    world.edited.append(twin)
    return world, twin


def test_moving_out_the_first_entry_of_a_row_keeps_its_twin_listed():
    world, twin = world_with_twin_listed_by_hand()

    world.tracks[0].album = None

    assert twin in world.edited
    assert world.edited.index(twin) == 3
    assert [track.pk for track in world.album.tracks] == [2, 3, 1]
    assert world.album.tracks[2] is twin


def test_linking_a_twin_listed_by_hand_after_the_first_entry_moved_out():
    world, twin = world_with_twin_listed_by_hand()
    world.tracks[0].album = None

    twin.album = world.album

    assert [track.pk for track in world.album.tracks] == [2, 3, 1]
    assert cache_is_right(owner=world.album)


def test_key_change_of_the_first_entry_of_a_row_keeps_its_twin_listed():
    world, twin = world_with_twin_listed_by_hand()

    world.tracks[0].id = 11
    twin.album = world.album

    assert twin in world.album.tracks
    assert listed(owner=world.album) == [11, 2, 3, 1]
    assert cache_is_right(owner=world.album)


def test_moving_out_a_child_listed_twice_leaves_no_entry_of_it():
    world = World()
    world.edited.append(world.tracks[0])

    world.tracks[0].album = None

    assert world.tracks[0] not in world.edited
    assert [track.pk for track in world.album.tracks] == [2, 3]


def test_moving_out_both_entries_of_a_row_lists_neither():
    world, twin = world_with_twin_listed_by_hand()
    twin.album = world.album
    twin.album = None

    world.tracks[0].album = None

    assert world.tracks[0] not in world.edited
    assert [track.pk for track in world.album.tracks] == [2, 3]


def test_moving_out_the_first_entry_of_a_row_past_a_collected_entry():
    world = world_with_collected_track()
    twin = Track(id=1)
    world.edited.append(twin)

    world.tracks[0].album = None

    assert world.edited.index(twin) == 3
    assert [track.pk for track in world.album.tracks] == [3, 1]


def test_a_row_listed_twice_stays_listed_after_the_list_is_read_again():
    world = World()
    twin = Track(id=2)
    world.edited.append(twin)
    world.tracks[0].album = None
    assert [track.pk for track in world.album.tracks] == [2, 3, 2]

    world.tracks[1].album = None

    assert twin in world.album.tracks
    assert [track.pk for track in world.album.tracks] == [3, 2]


def test_a_child_listed_again_by_hand_while_waiting_to_leave_keeps_its_first_entry():
    world = World()
    world.tracks[0].album = None
    world.edited.insert(0, world.tracks[0])

    world.tracks[0].album = world.album
    world.edited.pop(1)

    assert world.tracks[0] in world.edited
    assert world.edited.index(world.tracks[0]) == 0
    world.tracks[0].album = None
    world.tracks[0].album = world.album
    assert [track.pk for track in world.album.tracks] == [1, 2, 3]


def test_a_child_coming_back_after_a_twin_was_keyed_keeps_the_twin_first():
    world = World()
    world.tracks[0].album = None
    twin = Track(id=1)
    world.edited.insert(0, twin)

    world.tracks[0].album = world.album

    assert world.edited.index(twin) == 0
    assert listed(owner=world.album) == [1, 1, 2, 3]
    assert cache_is_right(owner=world.album)


def test_moving_a_collected_entry_by_hand_keeps_the_cache_right():
    world = world_with_collected_track()

    world.edited.insert(0, world.edited.pop(1))

    assert listed(owner=world.album) == ["dead", 1, 3]
    assert cache_is_right(owner=world.album)


def test_key_change_to_a_row_listed_later_keeps_both_rows_found():
    world = World()

    world.tracks[0].id = 3
    world.tracks[2].id = 33

    assert listed(owner=world.album) == [3, 2, 33]
    assert cache_is_right(owner=world.album)


class Unhashable:
    """A value with no hash, which a relation list cannot index."""

    __hash__ = None  # type: ignore[assignment]


@pytest.mark.parametrize(
    "edit",
    [
        pytest.param(lambda proxy: proxy.__setitem__(0, {"id": 5}), id="set"),
        pytest.param(
            lambda proxy: proxy.__setitem__(slice(0, 1), [Unhashable()]),
            id="set_slice",
        ),
        pytest.param(lambda proxy: proxy.insert(0, Unhashable()), id="insert"),
        pytest.param(lambda proxy: proxy.extend([Unhashable()]), id="extend"),
        pytest.param(lambda proxy: proxy.__iadd__([Unhashable()]), id="iadd"),
        pytest.param(lambda proxy: proxy.append(Unhashable()), id="append"),
    ],
)
def test_listing_a_value_without_a_hash_raises_and_keeps_the_list(edit):
    world = World()

    with pytest.raises(TypeError, match="Relation lists only hold models, got"):
        edit(world.edited)

    assert listed(owner=world.album) == [1, 2, 3]
    assert cache_is_right(owner=world.album)


def failing_after(count: int) -> Any:
    """
    :param count: how many values to give before failing
    :type count: int
    :return: a generator of new tracks that raises ``RuntimeError`` after
        ``count`` of them
    :rtype: Any
    """
    for track_id in range(20, 20 + count):
        yield Track(id=track_id)
    raise RuntimeError("generator failed")


def test_extending_with_a_failing_generator_keeps_the_list():
    world = World()

    with pytest.raises(RuntimeError):
        world.edited.extend(failing_after(count=2))

    assert listed(owner=world.album) == [1, 2, 3]
    assert cache_is_right(owner=world.album)


class FailingKey:
    """Sort key whose comparisons raise after ``limit`` of them."""

    def __init__(self, value: int, calls: list, limit: int) -> None:
        """
        :param value: the value compared
        :type value: int
        :param calls: shared count of comparisons made
        :type calls: list
        :param limit: comparisons allowed before raising
        :type limit: int
        """
        self.value = value
        self.calls = calls
        self.limit = limit

    def __lt__(self, other: "FailingKey") -> bool:
        """
        :param other: key compared with
        :type other: FailingKey
        :raises RuntimeError: once the comparisons exceed the limit
        :return: whether this key sorts first
        :rtype: bool
        """
        self.calls.append(1)
        if len(self.calls) > self.limit:
            raise RuntimeError("comparison failed")
        return self.value < other.value


def test_sorting_with_a_failing_key_keeps_the_cache_right():
    album = Album(id=1)
    tracks = [Track(id=track_id, album=album) for track_id in (5, 3, 9, 1, 7, 2)]
    calls: list = []

    with pytest.raises(RuntimeError):
        entries(owner=album).sort(
            key=lambda track: FailingKey(value=track.id, calls=calls, limit=6)
        )

    assert sorted(listed(owner=album)) == [1, 2, 3, 5, 7, 9]
    assert cache_is_right(owner=album)
    tracks[0].album = None
    assert sorted(track.pk for track in album.tracks) == [1, 2, 3, 7, 9]


@pytest.mark.parametrize("listed_before", [True, False])
def test_linking_a_row_whose_key_went_stale_past_the_end_lists_it(listed_before):
    album = Album(id=1)
    linked = (
        [Track(id=track_id, album=album) for track_id in (1, 2, 3)]
        if listed_before
        else []
    )
    unlinked = Track(id=9)
    entries(owner=album).append(unlinked)
    unlinked.id = 99
    entries(owner=album).pop(-1)

    relinked = Track(id=9, album=album)

    assert [track.pk for track in album.tracks] == [*(t.pk for t in linked), 9]
    assert relinked in album.tracks
    assert cache_is_right(owner=album)


def test_linking_a_row_whose_key_stays_stale_after_reindexing_raises(monkeypatch):
    album = Album(id=1)
    unlinked = Track(id=9)
    entries(owner=album).append(unlinked)
    unlinked.id = 99
    entries(owner=album).pop(-1)
    monkeypatch.setattr(RelationProxy, "_reindex", lambda self, before: None)

    with pytest.raises(IndexError):
        Track(id=9, album=album)


def test_assigning_the_list_of_a_relation_to_another_relation_raises():
    world = World()

    with pytest.raises(RelationshipInstanceError):
        world.album.bonus_tracks = world.album.tracks

    assert listed(owner=world.album) == [1, 2, 3]
    assert listed(owner=world.album, name="bonus_tracks") == []
    assert all(track.bonus_album is None for track in world.tracks)


def test_adding_to_a_many_to_many_list_through_the_attribute_lists_it_by_hand():
    post = Post(id=1)
    tags = [Tag(id=tag_id) for tag_id in (1, 2)]
    post.tags = [tags[0]]

    post.tags += [tags[1]]

    assert listed(owner=post, name="tags") == [1, 2]
    assert cache_is_right(owner=post, name="tags")
    assert post not in tags[1].posts


async def loaded_album() -> tuple[Album, Track]:
    """
    :return: album 1 loaded with tracks 1, 2, 3, and track 9 not linked
    :rtype: tuple[Album, Track]
    """
    album = await Album(id=1).save()
    for track_id in (1, 2, 3):
        await Track(id=track_id, album=album).save()
    await Track(id=9).save()
    return (
        await Album.objects.select_related("tracks").get(id=1),
        await Track.objects.get(id=9),
    )


async def loaded_post() -> tuple[Post, Tag]:
    """
    :return: post 1 loaded with tags 1, 2, 3, and tag 9 not linked
    :rtype: tuple[Post, Tag]
    """
    post = await Post(id=1).save()
    for tag_id in (1, 2, 3):
        await post.tags.add(item=await Tag(id=tag_id).save())
    await Tag(id=9).save()
    return (
        await Post.objects.select_related("tags").get(id=1),
        await Tag.objects.get(id=9),
    )


LOADERS = [
    pytest.param(loaded_album, "tracks", id="reverse_fk"),
    pytest.param(loaded_post, "tags", id="many_to_many"),
]


async def add_third(relation, unlinked):
    """
    Adds the last listed model again.

    :param relation: the edited relation list
    :type relation: RelationProxy
    :param unlinked: a saved model not linked to the owner
    :type unlinked: ormar.Model
    """
    await relation.add(item=list.__getitem__(relation, len(relation) - 1))


async def add_unlinked(relation, unlinked):
    """
    Adds the model not linked yet.

    :param relation: the edited relation list
    :type relation: RelationProxy
    :param unlinked: a saved model not linked to the owner
    :type unlinked: ormar.Model
    """
    await relation.add(item=unlinked)


async def remove_third(relation, unlinked):
    """
    Removes the model with pk 3.

    :param relation: the edited relation list
    :type relation: RelationProxy
    :param unlinked: a saved model not linked to the owner
    :type unlinked: ormar.Model
    """
    third = [model for model in relation if model.pk == 3][0]
    await relation.remove(item=third)


async def load_all(relation, unlinked):
    """
    Loads the relation from the database.

    :param relation: the edited relation list
    :type relation: RelationProxy
    :param unlinked: a saved model not linked to the owner
    :type unlinked: ormar.Model
    """
    await relation.all()


DATABASE_CASES = [
    pytest.param(
        lambda proxy, unlinked: proxy.__delitem__(0), add_third, [2, 3], id="del_add"
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.__delitem__(0),
        remove_third,
        [2],
        id="del_remove",
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.__delitem__(0),
        load_all,
        [1, 2, 3],
        id="del_all",
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.reverse(),
        remove_third,
        [2, 1],
        id="reverse_remove",
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.reverse(), load_all, [1, 2, 3], id="reverse_all"
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.insert(0, unlinked),
        remove_third,
        [9, 1, 2],
        id="insert_remove",
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.insert(0, unlinked),
        add_unlinked,
        [9, 1, 2, 3],
        id="insert_add_it",
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.insert(0, unlinked),
        load_all,
        [1, 2, 3],
        id="insert_all",
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.insert(0, proxy[2]),
        remove_third,
        [1, 2],
        id="insert_listed_remove",
    ),
    pytest.param(
        lambda proxy, unlinked: proxy.append(proxy[0]),
        load_all,
        [1, 2, 3],
        id="append_listed_all",
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("load, name", LOADERS)
@pytest.mark.parametrize("edit, change, expected", DATABASE_CASES)
async def test_relation_changes_after_editing_the_list(
    database, load, name, edit, change, expected
):
    owner, unlinked = await load()
    relation = getattr(owner, name)
    edit(relation, unlinked)

    await change(relation, unlinked)

    assert listed(owner=owner, name=name) == expected
    assert cache_is_right(owner=owner, name=name)


@pytest.mark.asyncio
@pytest.mark.parametrize("load, name", LOADERS)
async def test_removing_a_child_popped_by_hand_unlinks_it(database, load, name):
    owner, _ = await load()
    relation = getattr(owner, name)
    popped = relation.pop(-1)

    await relation.remove(item=popped)

    assert sorted(child.pk for child in await relation.all()) == [1, 2]
    back_name = owner.ormar_config.model_fields[name].get_related_name()
    assert not getattr(popped, back_name)


HAND_REMOVALS = [
    pytest.param(lambda proxy, other: proxy.pop(), id="pop"),
    pytest.param(lambda proxy, other: proxy.pop(0), id="pop_first"),
    pytest.param(lambda proxy, other: proxy.__delitem__(0), id="del"),
    pytest.param(lambda proxy, other: proxy.__setitem__(0, other), id="setitem"),
]


@pytest.mark.parametrize("edit", HAND_REMOVALS)
@pytest.mark.parametrize("name, back_name", [("tags", "posts"), ("posts", "tags")])
def test_key_change_after_a_hand_removal_rekeys_the_list_of_the_removed_model(
    name: str, back_name: str, edit: Callable[[RelationProxy, Any], Any]
):
    post, tag = Post(id=1), Tag(id=2)
    owner, removed, other = (
        (post, tag, Tag(id=3)) if name == "tags" else (tag, post, Post(id=4))
    )
    setattr(owner, name, [removed])
    edit(getattr(owner, name), other)

    owner.id = 10

    # the removed model lists the owner until save_related() unlinks it
    assert cache_is_right(owner=removed, name=back_name)
    assert getattr(removed, back_name).index(owner) == 0


@pytest.mark.asyncio
async def test_key_change_after_a_hand_removal_and_a_load_rekeys_the_list(database):
    tag = await Tag.objects.create(id=2)
    post = await Post.objects.create(id=1)
    await post.tags.add(tag)
    post.tags.pop()
    await post.load()

    post.id = 10

    assert cache_is_right(owner=tag, name="posts")
    assert tag.posts.index(post) == 0
