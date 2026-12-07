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
from ormar.exceptions import NoMatch, RelationshipInstanceError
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
    """Returns the relation list of ``owner`` without reading the relation."""
    relation = owner._orm._get(name)
    assert relation is not None
    return relation._ensure_proxy()


def listed(owner: ormar.Model, name: str = "tracks") -> list:
    """Returns the pks listed by ``owner``, ``"dead"`` for a collected entry."""
    models = [referent(value=entry) for entry in list.__iter__(entries(owner, name))]
    return ["dead" if model is None else model.pk for model in models]


def cache_is_right(owner: ormar.Model, name: str = "tracks") -> bool:
    """
    Checks the index cache: every live entry has the key of its row, pointing
    at the first entry of that row, and no key points at another row.
    """
    proxy = entries(owner, name)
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
        return entries(self.album)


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
    "append_listed": lambda world: world.edited.append(world.tracks[0]),
    "pop_first": lambda world: world.edited.pop(0),
    "pop_negative": lambda world: world.edited.pop(-1),
}

AFTER_EDIT = {
    "del_index": [2, 3],
    "del_slice": [3],
    "insert_unlinked": [9, 1, 2, 3],
    "insert_listed": [3, 1, 2, 3],
    "reverse": [3, 2, 1],
    "sort": [3, 2, 1],
    "set_unlinked": [9, 2, 3],
    "set_listed": [3, 2, 3],
    "set_slice": [9, 2, 3],
    "extend": [1, 2, 3, 9],
    "iadd": [1, 2, 3, 9],
    "iadd_attribute": [1, 2, 3, 9],
    "imul": [1, 2, 3, 1, 2, 3],
    "append_listed": [1, 2, 3, 1],
    "pop_first": [2, 3],
    "pop_negative": [1, 2],
}


@pytest.mark.parametrize("edit", EDITS)
def test_editing_the_list_keeps_the_cache_right(edit):
    world = World()

    EDITS[edit](world)

    assert listed(world.album) == AFTER_EDIT[edit]
    assert cache_is_right(world.album)


@pytest.mark.parametrize("edit", EDITS)
def test_listed_rows_are_found_after_editing_the_list(edit):
    world = World()

    EDITS[edit](world)

    shown = AFTER_EDIT[edit]
    assert [
        model in world.album.tracks for model in (*world.tracks, world.unlinked)
    ] == [model.pk in shown for model in (*world.tracks, world.unlinked)]


def link_listed(world: World) -> None:
    world.tracks[2].album = world.album


def link_unlinked(world: World) -> None:
    world.unlinked.album = world.album


def link_twin(world: World) -> None:
    world.kept.append(Track(id=3, album=world.album))


def link_new(world: World) -> None:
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

    assert listed(world.album) == expected
    assert cache_is_right(world.album)


def test_linking_a_child_replaced_by_hand_lists_it_again():
    world = World()
    world.edited[0] = world.tracks[2]

    world.tracks[0].album = world.album

    assert listed(world.album) == [3, 2, 3, 1]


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

    assert listed(world.album) == [33, 2, 1]
    assert cache_is_right(world.album)


def test_key_change_of_a_copy_listed_by_hand_keeps_both_rows_found():
    world = World()
    copied = world.tracks[0].model_copy()
    world.edited.append(copied)

    copied.id = 7

    assert listed(world.album) == [1, 2, 3, 7]
    assert cache_is_right(world.album)


def test_key_change_to_a_listed_row_keeps_its_first_entry_found():
    world = World()

    world.tracks[2].id = 1

    assert listed(world.album) == [1, 2, 1]
    assert cache_is_right(world.album)


@pytest.mark.parametrize(
    "edit, expected",
    [
        pytest.param("imul", [2, 3, 1, 2, 3], id="imul"),
        pytest.param("append_listed", [2, 3, 1], id="append_listed"),
        pytest.param("insert_listed", [1, 2, 3], id="insert_listed"),
        pytest.param("set_listed", [2, 3], id="set_listed"),
    ],
)
def test_popping_first_of_two_entries_of_a_row_keeps_the_other_found(edit, expected):
    world = World()
    EDITS[edit](world)

    world.edited.pop(0)

    assert listed(world.album) == expected
    assert cache_is_right(world.album)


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

    assert listed(world.album) == expected
    assert cache_is_right(world.album)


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
    expected = list(entries(album))

    with pytest.raises(IndexError) as raised:
        entries(album).pop(position)
    with pytest.raises(IndexError) as from_list:
        expected.pop(position)

    assert str(raised.value) == str(from_list.value)


def world_with_collected_track() -> World:
    """Album 1 listing track 1, a collected track 2 and track 3."""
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

    assert listed(world.album) == expected
    assert cache_is_right(world.album)


@pytest.mark.parametrize(
    "edit, expected",
    [
        pytest.param(lambda proxy: proxy.pop(1), [1, 3], id="collected"),
        pytest.param(lambda proxy: proxy.insert(0, Track(id=7)), None, id="insert"),
    ],
)
def test_editing_a_list_with_a_collected_entry_keeps_the_cache_right(edit, expected):
    world = world_with_collected_track()

    edit(world.edited)

    if expected is not None:
        assert listed(world.album) == expected
    assert cache_is_right(world.album)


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
    assert listed(world.album) == [3, 2, 1]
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

    assert listed(world.album) == [1, 2, 3]


def test_assigning_the_relation_list_of_another_owner_raises():
    world = World()

    with pytest.raises(RelationshipInstanceError):
        world.album.tracks = world.other_album.tracks


async def loaded_album() -> tuple[Album, Track]:
    """Album 1 loaded with tracks 1, 2, 3, and track 9 not linked."""
    album = await Album(id=1).save()
    for track_id in (1, 2, 3):
        await Track(id=track_id, album=album).save()
    await Track(id=9).save()
    return (
        await Album.objects.select_related("tracks").get(id=1),
        await Track.objects.get(id=9),
    )


async def loaded_post() -> tuple[Post, Tag]:
    """Post 1 loaded with tags 1, 2, 3, and tag 9 not linked."""
    post = await Post(id=1).save()
    for tag_id in (1, 2, 3):
        await post.tags.add(await Tag(id=tag_id).save())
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
    await relation.add(list.__getitem__(relation, len(relation) - 1))


async def add_unlinked(relation, unlinked):
    await relation.add(unlinked)


async def remove_third(relation, unlinked):
    third = [model for model in relation if model.pk == 3][0]
    await relation.remove(third)


async def load_all(relation, unlinked):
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

    assert listed(owner, name) == expected
    assert cache_is_right(owner, name)


@pytest.mark.asyncio
@pytest.mark.parametrize("load, name", LOADERS)
async def test_removing_a_child_popped_by_hand_raises(database, load, name):
    owner, _ = await load()
    relation = getattr(owner, name)
    popped = relation.pop(-1)

    with pytest.raises(NoMatch):
        await relation.remove(popped)
