import copy
import gc
import json
import weakref
from typing import ForwardRef, Optional

import pydantic
import pytest
import pytest_asyncio

import ormar
from ormar.exceptions import ModelPersistenceError
from ormar.relations.utils import is_dead_proxy
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_albums")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, default="album")


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_tracks")

    id: int = ormar.Integer(primary_key=True)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


class Song(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_songs")

    id: int = ormar.Integer(primary_key=True)
    album: Album = ormar.ForeignKey(Album, related_name="songs", nullable=False)


class User(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_users")

    id: int = ormar.Integer(primary_key=True)


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_profiles")

    id: int = ormar.Integer(primary_key=True)
    user: Optional[User] = ormar.OneToOne(User, nullable=True, related_name="profile")


class Node(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_nodes")

    id: int = ormar.Integer(primary_key=True)
    parent = ormar.ForeignKey(
        ForwardRef("Node"), related_name="children", nullable=True
    )


Node.update_forward_refs()


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_countries")

    id: int = ormar.Integer(primary_key=True)
    iso: str = ormar.String(max_length=2, unique=True)


class Address(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_addresses")

    id: int = ormar.Integer(primary_key=True)
    country: Optional[Country] = ormar.ForeignKey(
        Country, to_field="iso", name="country_iso", related_name="addresses"
    )


class Order(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_orders")

    tenant_id: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True, name="order_no")


class Line(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="reassign_lines")

    id: int = ormar.Integer(primary_key=True)
    order: Optional[Order] = ormar.ForeignKey(
        Order,
        columns={"tenant_id": "ord_tenant", "order_no": "ord_no"},
        related_name="lines",
    )


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True)
async def rollback():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


def pks(models):
    return [model.pk for model in models]


def related_pk(model, name):
    related = getattr(model, name)
    return None if related is None else related.pk


async def album_with_track():
    album = await Album(id=1).save()
    track = await Track(id=1, album=album).save()
    return album, track


async def linked_by_constructor():
    return await album_with_track()


async def linked_by_assigning():
    album = await Album(id=1).save()
    track = await Track(id=1).save()
    track.album = album
    return album, track


async def linked_by_reverse_assignment():
    album = await Album(id=1).save()
    track = await Track(id=1).save()
    album.tracks = [track]
    return album, track


async def linked_by_reverse_add():
    album = await Album(id=1).save()
    track = await Track(id=1).save()
    await album.tracks.add(track)
    return album, track


async def loaded_with_album_tracks():
    await album_with_track()
    album = await Album.objects.select_related("tracks").get(id=1)
    return album, album.tracks[0]


async def loaded_with_track_album():
    await album_with_track()
    track = await Track.objects.select_related("album").get(id=1)
    return track.album, track


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "link",
    [
        pytest.param(linked_by_constructor, id="constructor"),
        pytest.param(linked_by_assigning, id="assigning"),
        pytest.param(linked_by_reverse_assignment, id="reverse_assignment"),
        pytest.param(linked_by_reverse_add, id="reverse_add"),
        pytest.param(loaded_with_album_tracks, id="select_related_from_album"),
        pytest.param(loaded_with_track_album, id="select_related_from_track"),
    ],
)
async def test_adding_listed_track_again_keeps_it(link):
    album, track = await link()

    await album.tracks.add(track)

    assert pks(album.tracks) == [1]
    assert related_pk(track, "album") == 1
    assert related_pk(await Track.objects.get(id=1), "album") == 1


async def assign_proxy_of_same_album(album, track):
    track.album = weakref.proxy(album)
    return dict(album=pks(album.tracks), track=related_pk(track, "album"))


async def assign_proxy_of_other_album(album, track):
    other_album = await Album(id=2).save()
    track.album = weakref.proxy(other_album)
    return dict(
        album=pks(album.tracks),
        other_album=pks(other_album.tracks),
        track=related_pk(track, "album"),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "assign, expected",
    [
        pytest.param(
            assign_proxy_of_same_album, dict(album=[1], track=1), id="same_album"
        ),
        pytest.param(
            assign_proxy_of_other_album,
            dict(album=[], other_album=[1], track=2),
            id="other_album",
        ),
    ],
)
async def test_assigning_proxy_of_album(assign, expected):
    album, track = await album_with_track()

    assert await assign(album=album, track=track) == expected


async def clear_by_assigning(song):
    song.album = None
    await song.update()


async def clear_by_update_from_dict(song):
    song.update_from_dict({"album": None})
    await song.update()


async def clear_by_update_kwargs(song):
    await song.update(album=None)


async def clear_and_save(song):
    song.album = None
    await song.save()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "clear",
    [
        pytest.param(clear_by_assigning, id="assigning"),
        pytest.param(clear_by_update_from_dict, id="update_from_dict"),
        pytest.param(clear_by_update_kwargs, id="update_kwargs"),
        pytest.param(clear_and_save, id="save"),
    ],
)
async def test_required_fk_set_to_none_clears_relation_and_cannot_be_saved(clear):
    album = await Album(id=1).save()
    song = await Song(id=1, album=album).save()

    with pytest.raises(ModelPersistenceError):
        await clear(song=song)

    assert song.album is None
    assert pks(album.songs) == []
    assert related_pk(await Song.objects.get(id=1), "album") == 1


async def one_to_one_forward_steal():
    first_user = await User(id=1).save()
    second_user = await User(id=2).save()
    first_profile = await Profile(id=1, user=first_user).save()
    second_profile = await Profile(id=2, user=second_user).save()
    first_profile.user = second_user
    return dict(
        first_user=related_pk(first_user, "profile"),
        second_user=related_pk(second_user, "profile"),
        second_profile=related_pk(second_profile, "user"),
    )


async def one_to_one_reverse_reassign():
    user = await User(id=1).save()
    first_profile = await Profile(id=1, user=user).save()
    second_profile = await Profile(id=2).save()
    user.profile = second_profile
    return dict(
        user=related_pk(user, "profile"),
        first_profile=related_pk(first_profile, "user"),
        second_profile=related_pk(second_profile, "user"),
    )


async def one_to_one_set_to_same_pk():
    user = await User(id=1).save()
    profile = await Profile(id=1, user=user).save()
    profile.user = user.pk
    return dict(user=related_pk(user, "profile"), profile=related_pk(profile, "user"))


async def one_to_one_set_to_other_pk():
    user = await User(id=1).save()
    await User(id=2).save()
    profile = await Profile(id=1, user=user).save()
    profile.user = 2
    return dict(user=related_pk(user, "profile"), profile=related_pk(profile, "user"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario, expected",
    [
        pytest.param(
            one_to_one_forward_steal,
            dict(first_user=None, second_user=1, second_profile=None),
            id="forward_steal",
        ),
        pytest.param(
            one_to_one_reverse_reassign,
            dict(user=2, first_profile=None, second_profile=1),
            id="reverse_reassign",
        ),
        pytest.param(one_to_one_set_to_same_pk, dict(user=1, profile=1), id="same_pk"),
        pytest.param(
            one_to_one_set_to_other_pk, dict(user=None, profile=2), id="other_pk"
        ),
    ],
)
async def test_one_to_one_reassignment_unlinks_previous_model(scenario, expected):
    assert await scenario() == expected


async def self_reference_reassign():
    first = await Node(id=1).save()
    second = await Node(id=2).save()
    child = await Node(id=3, parent=first).save()
    child.parent = second
    return dict(first=pks(first.children), second=pks(second.children))


async def self_reference_none():
    first = await Node(id=1).save()
    child = await Node(id=3, parent=first).save()
    child.parent = None
    return dict(first=pks(first.children), child=related_pk(child, "parent"))


async def self_reference_to_self():
    first = await Node(id=1).save()
    child = await Node(id=2, parent=first).save()
    child.parent = child
    return dict(first=pks(first.children), child=pks(child.children))


async def self_reference_swap():
    first = await Node(id=1).save()
    second = await Node(id=2, parent=first).save()
    first.parent = second
    second.parent = None
    return dict(
        first=pks(first.children),
        second=pks(second.children),
        first_parent=related_pk(first, "parent"),
        second_parent=related_pk(second, "parent"),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario, expected",
    [
        pytest.param(
            self_reference_reassign, dict(first=[], second=[3]), id="reassign"
        ),
        pytest.param(self_reference_none, dict(first=[], child=None), id="none"),
        pytest.param(self_reference_to_self, dict(first=[], child=[2]), id="to_self"),
        pytest.param(
            self_reference_swap,
            dict(first=[], second=[1], first_parent=2, second_parent=None),
            id="swap",
        ),
    ],
)
async def test_self_reference_reassignment_unlinks_previous_parent(scenario, expected):
    assert await scenario() == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "new_country, expected_iso",
    [
        pytest.param("model", "de", id="model"),
        pytest.param("de", "de", id="value"),
        pytest.param(None, None, id="none"),
    ],
)
async def test_to_field_reassignment_unlinks_previous_country(
    new_country, expected_iso
):
    country = await Country(id=1, iso="pl").save()
    other_country = await Country(id=2, iso="de").save()
    address = await Address(id=1, country=country).save()

    address.country = other_country if new_country == "model" else new_country
    await address.update()

    assert pks(country.addresses) == []
    reloaded = await Address.objects.select_related("country").get(id=1)
    assert (reloaded.country and reloaded.country.iso) == expected_iso


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "new_order, expected_pk",
    [
        pytest.param("model", (1, 2), id="model"),
        pytest.param({"tenant_id": 1, "number": 2}, (1, 2), id="dict"),
        pytest.param(None, None, id="none"),
    ],
)
async def test_composite_reassignment_unlinks_previous_order(new_order, expected_pk):
    order = await Order(tenant_id=1, number=1).save()
    other_order = await Order(tenant_id=1, number=2).save()
    line = await Line(id=1, order=order).save()

    line.order = other_order if new_order == "model" else new_order
    await line.update()

    assert pks(order.lines) == []
    reloaded = await Line.objects.select_related("order").get(id=1)
    assert related_pk(reloaded, "order") == expected_pk


async def select_related_from_album_then_other():
    await album_with_track()
    other_album = await Album(id=2).save()
    album = await Album.objects.select_related("tracks").get(id=1)
    track = album.tracks[0]
    track.album = other_album
    return dict(album=pks(album.tracks), other_album=pks(other_album.tracks))


async def select_related_from_album_then_none():
    await album_with_track()
    album = await Album.objects.select_related("tracks").get(id=1)
    track = album.tracks[0]
    track.album = None
    return dict(album=pks(album.tracks), track=related_pk(track, "album"))


async def select_related_from_tracks_then_other():
    album, _ = await album_with_track()
    await Track(id=2, album=album).save()
    other_album = await Album(id=2).save()
    first, second = await Track.objects.select_related("album").order_by("id").all()
    loaded_album = first.album
    first.album = other_album
    return dict(
        album=pks(loaded_album.tracks),
        other_album=pks(other_album.tracks),
        second=related_pk(second, "album"),
    )


async def select_related_from_tracks_then_none():
    album, _ = await album_with_track()
    await Track(id=2, album=album).save()
    first, second = await Track.objects.select_related("album").order_by("id").all()
    loaded_album = first.album
    first.album = None
    return dict(album=pks(loaded_album.tracks), second=related_pk(second, "album"))


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "scenario, expected",
    [
        pytest.param(
            select_related_from_album_then_other,
            dict(album=[], other_album=[1]),
            id="from_album_then_other",
        ),
        pytest.param(
            select_related_from_album_then_none,
            dict(album=[], track=None),
            id="from_album_then_none",
        ),
        pytest.param(
            select_related_from_tracks_then_other,
            dict(album=[2], other_album=[1], second=1),
            id="from_tracks_then_other",
        ),
        pytest.param(
            select_related_from_tracks_then_none,
            dict(album=[2], second=1),
            id="from_tracks_then_none",
        ),
    ],
)
async def test_select_related_parent_unlinks_reassigned_track(scenario, expected):
    assert await scenario() == expected


async def track_holding_dead_album():
    album = await Album(id=1).save()
    track = await Track(id=1).save()
    await album.tracks.add(track)
    del album
    gc.collect()
    return track


async def assign_other_album(track):
    other_album = await Album(id=2).save()
    track.album = other_album
    return other_album


async def assign_by_reverse_assignment(track):
    other_album = await Album(id=2).save()
    other_album.tracks = [track]
    return other_album


async def assign_none(track):
    track.album = None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "assign, expected",
    [
        pytest.param(assign_other_album, 2, id="other_album"),
        pytest.param(assign_by_reverse_assignment, 2, id="reverse_assignment"),
        pytest.param(assign_none, None, id="none"),
    ],
)
async def test_replacing_album_that_no_longer_exists(assign, expected):
    track = await track_holding_dead_album()

    new_album = await assign(track=track)

    assert related_pk(track, "album") == expected
    assert new_album is None or pks(new_album.tracks) == [1]


def album_with_tracks(count):
    album = Album(id=1)
    tracks = [Track(id=track_id, album=album) for track_id in range(1, count + 1)]
    return album, tracks


def move_by_reverse_assignment(tracks, target):
    target.tracks = tracks


def move_while_iterating_listed_tracks(tracks, target):
    for track in tracks[0].album.tracks:
        track.album = target


def clear_while_iterating_listed_tracks(tracks, target):
    for track in tracks[0].album.tracks:
        track.album = None


@pytest.mark.parametrize(
    "move, expected_target",
    [
        pytest.param(move_by_reverse_assignment, [1, 2, 3, 4], id="reverse_assignment"),
        pytest.param(
            move_while_iterating_listed_tracks, [1, 2, 3, 4], id="iterating_listed"
        ),
        pytest.param(clear_while_iterating_listed_tracks, [], id="clearing_listed"),
    ],
)
def test_moving_every_track_out_of_one_album(move, expected_target):
    album, tracks = album_with_tracks(count=4)
    target = Album(id=2)

    move(tracks=tracks, target=target)

    assert pks(album.tracks) == []
    assert pks(target.tracks) == expected_target


@pytest.mark.parametrize(
    "index, expected_popped, expected_left",
    [
        pytest.param(0, 1, [3], id="before_moved"),
        pytest.param(1, 2, [1, 3], id="moved"),
        pytest.param(2, 3, [1], id="after_moved"),
        pytest.param(-1, 3, [1], id="negative"),
    ],
)
def test_popping_from_held_list_after_a_track_moved(
    index, expected_popped, expected_left
):
    album, tracks = album_with_tracks(count=3)
    listed = album.tracks
    tracks[1].album = Album(id=2)

    popped = listed.pop(index)

    assert popped.pk == expected_popped
    assert pks(album.tracks) == expected_left


@pytest.mark.parametrize(
    "copier",
    [
        pytest.param(lambda model: model.model_copy(), id="model_copy"),
        pytest.param(copy.deepcopy, id="deepcopy"),
    ],
)
def test_copying_album_after_a_track_moved(copier):
    album, tracks = album_with_tracks(count=2)
    tracks[0].album = Album(id=2)

    copied = copier(album)

    assert pks(copied.tracks) == [2]


@pytest.mark.asyncio
async def test_unlinking_track_of_album_reloaded_without_it():
    album = await Album(id=1).save()
    track = Track(id=1, album=album)
    await album.load_all()

    track.album = None

    assert pks(album.tracks) == []


@pytest.mark.asyncio
async def test_unlinking_profile_of_user_reloaded_without_it():
    user = await User(id=1).save()
    profile = Profile(id=1, user=user)
    await user.load_all()

    profile.user = None

    assert user.profile is None


@pytest.mark.asyncio
async def test_to_field_set_by_value_of_same_country_keeps_address_listed():
    country = await Country(id=1, iso="pl").save()
    address = await Address(id=1, country=country).save()

    address.country = "pl"

    assert pks(country.addresses) == [1]
    assert address.country.iso == "pl"


COPIERS = [
    pytest.param(lambda model: model.model_copy(), id="model_copy"),
    pytest.param(copy.copy, id="copy"),
    pytest.param(copy.deepcopy, id="deepcopy"),
]


@pytest.mark.parametrize("copier", COPIERS)
@pytest.mark.parametrize(
    "new_album", [pytest.param(2, id="other_album"), pytest.param(None, id="none")]
)
def test_reassigning_copy_of_track_keeps_original_listed(copier, new_album):
    album, tracks = album_with_tracks(count=2)
    copied = copier(tracks[0])

    copied.album = None if new_album is None else Album(id=new_album)

    assert pks(album.tracks) == [1, 2]
    assert tracks[0].album is album


@pytest.mark.parametrize("copier", COPIERS)
@pytest.mark.parametrize(
    "new_user", [pytest.param(2, id="other_user"), pytest.param(None, id="none")]
)
def test_reassigning_copy_of_profile_keeps_original_linked(copier, new_user):
    user = User(id=1)
    profile = Profile(id=1, user=user)
    copied = copier(profile)

    copied.user = None if new_user is None else User(id=new_user)

    assert related_pk(user, "profile") == 1
    assert profile.user is user


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "new_album", [pytest.param(2, id="other_album"), pytest.param(None, id="none")]
)
async def test_reassigning_separately_loaded_track_keeps_listed_one(new_album):
    album, track = await album_with_track()
    twin = await Track.objects.get(id=1)
    twin.album = album

    twin.album = None if new_album is None else await Album(id=new_album).save()

    assert pks(album.tracks) == [1]
    assert track.album is album


@pytest.mark.parametrize(
    "edit, expected",
    [
        pytest.param(
            lambda listed: listed.insert(0, Track(id=9)), [9, 2, 3, 4], id="insert"
        ),
        pytest.param(
            lambda listed: listed.sort(key=lambda track: -track.id),
            [4, 3, 2],
            id="sort",
        ),
        pytest.param(lambda listed: listed.reverse(), [4, 3, 2], id="reverse"),
        pytest.param(lambda listed: listed.__delitem__(1), [3, 4], id="del_index"),
        pytest.param(
            lambda listed: listed.__delitem__(slice(1, 3)), [4], id="del_slice"
        ),
        pytest.param(
            lambda listed: listed.__setitem__(1, Track(id=8)), [8, 3, 4], id="set_index"
        ),
        pytest.param(
            lambda listed: listed.extend([Track(id=7)]), [2, 3, 4, 7], id="extend"
        ),
        pytest.param(
            lambda listed: listed.__iadd__([Track(id=7)]), [2, 3, 4, 7], id="iadd"
        ),
    ],
)
def test_editing_held_list_after_a_track_moved_keeps_it_unlisted(edit, expected):
    album, tracks = album_with_tracks(count=4)
    listed = album.tracks
    tracks[0].album = Album(id=2)

    edit(listed)

    assert pks(album.tracks) == expected


def test_held_list_shows_moved_track_until_the_relation_is_read_again():
    album, tracks = album_with_tracks(count=3)
    listed = album.tracks
    tracks[1].album = None

    assert pks(listed) == [1, 2, 3]
    assert pks(album.tracks) == [1, 3]


@pytest.mark.parametrize(
    "reread",
    [
        pytest.param(lambda album: album.tracks, id="attribute"),
        pytest.param(lambda album: len(album.tracks), id="len"),
        pytest.param(lambda album: list(album.tracks), id="iterate"),
    ],
)
def test_moving_every_track_while_rereading_the_relation_visits_all(reread):
    album, tracks = album_with_tracks(count=40)
    target = Album(id=2)
    visited = []

    for track in album.tracks:
        visited.append(track.pk)
        track.album = target
        reread(album)

    assert visited == list(range(1, 41))
    assert pks(album.tracks) == []
    assert pks(target.tracks) == list(range(1, 41))


@pytest.mark.parametrize(
    "away", [pytest.param(None, id="none"), pytest.param(2, id="other_album")]
)
def test_moving_tracks_out_and_back_while_iterating_changes_nothing(away):
    album, tracks = album_with_tracks(count=5)
    elsewhere = None if away is None else Album(id=away)
    visited = []

    for track in album.tracks:
        visited.append(track.pk)
        track.album = elsewhere
        track.album = album

    assert visited == [1, 2, 3, 4, 5]
    assert pks(album.tracks) == [1, 2, 3, 4, 5]
    assert list.__len__(album._orm._get("tracks").related_models) == 5


@pytest.mark.parametrize(
    "edit",
    [
        pytest.param(lambda listed: listed.__delitem__(0), id="del_first"),
        pytest.param(lambda listed: listed.reverse(), id="reverse"),
    ],
)
def test_moving_a_track_after_plain_list_edit_unlists_it(edit):
    album, tracks = album_with_tracks(count=4)
    edit(album.tracks)

    tracks[3].album = Album(id=2)

    assert 4 not in pks(album.tracks)


def test_moving_a_deleted_track_keeps_the_others_listed():
    album, tracks = album_with_tracks(count=4)
    del album.tracks[3]

    tracks[3].album = Album(id=2)

    assert pks(album.tracks) == [1, 2, 3]


def test_popping_from_held_list_after_a_track_moved_and_another_collected():
    album, tracks = album_with_tracks(count=3)
    listed = album.tracks
    del tracks[1]
    gc.collect()
    tracks[0].album = Album(id=2)

    popped = listed.pop(1)

    assert is_dead_proxy(popped)
    assert pks(album.tracks) == [3]


def test_popping_before_a_collected_track_keeps_the_cache_of_the_others():
    album, tracks = album_with_tracks(count=4)
    del tracks[1]
    gc.collect()

    album.tracks.pop(0)

    assert album.tracks.index(tracks[2]) == 2


def test_moving_a_track_out_and_back_does_not_grow_the_list():
    album, other_album = Album(id=1), Album(id=2)
    track = Track(id=1, album=album)

    for _ in range(1000):
        track.album = other_album
        track.album = album

    assert list.__len__(album._orm._get("tracks").related_models) < 50
    assert pks(album.tracks) == [1]


@pytest.mark.asyncio
async def test_removing_a_track_after_another_moved_removes_it():
    async with base_ormar_config.database:
        album = await Album(id=1).save()
        tracks = [
            await Track(id=track_id, album=album).save() for track_id in (1, 2, 3)
        ]
        tracks[0].album = None

        await album.tracks.remove(tracks[2])

        assert pks(album.tracks) == [2]


def test_moving_a_track_keeps_a_stale_cache_entry_of_another_instance():
    album = Album(id=1)
    track = Track(id=1, album=album)
    twin = track.model_copy()
    listed = album.tracks
    listed.pop(0)
    listed.append(twin)
    listed.insert(0, Track(id=5))

    track.album = None

    assert twin in listed


def test_moving_a_track_back_after_its_key_changed_keeps_one_entry():
    album, tracks = album_with_tracks(count=2)
    tracks[0].album = Album(id=2)
    tracks[0].id = 9

    tracks[0].album = album

    assert list.__len__(album._orm._get("tracks").related_models) == 2
    assert pks(album.tracks) == [9, 2]


def test_moved_entry_listed_twice_by_hand_leaves_with_both_copies():
    album, tracks = album_with_tracks(count=3)
    listed = album.tracks
    tracks[0].album = Album(id=2)
    listed.append(list.__getitem__(listed, 0))

    listed.pop(1)

    assert pks(album.tracks) == [3]


def test_moving_new_tracks_out_without_reading_does_not_grow_the_list():
    album, other_album = Album(id=1), Album(id=2)
    moved = []

    for track_id in range(1, 101):
        track = Track(id=track_id, album=album)
        track.album = other_album
        moved.append(track)

    assert list.__len__(album._orm._get("tracks").related_models) < 50
    assert pks(album.tracks) == []


def test_moving_a_track_back_after_its_entry_was_replaced_lists_it_again():
    album, tracks = album_with_tracks(count=2)
    listed = album.tracks
    tracks[0].album = None
    list.__setitem__(listed, 0, Track(id=7))

    tracks[0].album = album

    assert 1 in pks(album.tracks)


def test_held_list_is_detached_once_the_relation_is_read_again():
    album, tracks = album_with_tracks(count=2)
    listed = album.tracks
    tracks[0].album = None
    assert pks(album.tracks) == [2]

    listed.append(Track(id=9))

    assert pks(album.tracks) == [2]


@pytest.mark.asyncio
async def test_adding_moved_track_back_through_held_list_keeps_the_cache():
    async with base_ormar_config.database:
        album = await Album(id=1).save()
        tracks = [await Track(id=track_id, album=album).save() for track_id in (1, 2)]
        listed = album.tracks
        tracks[0].album = None

        await listed.add(tracks[0])
        await album.tracks.remove(tracks[0])

        assert pks(album.tracks) == [2]


def test_moving_a_track_back_after_the_first_track_was_collected():
    album, tracks = album_with_tracks(count=2)
    tracks[1].album = None
    del tracks[0]
    gc.collect()

    tracks[0].album = album

    assert pks(album.tracks) == [2]


def test_second_entry_of_a_moved_track_leaves_with_it():
    album, tracks = album_with_tracks(count=3)
    listed = album.tracks
    tracks[0].album = None
    listed.append(weakref.proxy(tracks[0], lambda _: None))
    tracks[0].album = album

    tracks[0].album = None

    assert pks(album.tracks) == [2, 3]


def reverse_assigned_tracks(count):
    album = Album(id=1)
    tracks = [Track(id=track_id) for track_id in range(1, count + 1)]
    album.tracks = tracks
    return album, tracks


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(album_with_tracks, id="weak_entries"),
        pytest.param(reverse_assigned_tracks, id="strong_entries"),
    ],
)
def test_moving_a_track_back_over_a_collected_copy_keeps_it_listed(build):
    album, tracks = build(count=2)
    tracks[0].album = None
    copied = Track(id=1)
    copied.album = album
    del copied
    gc.collect()

    tracks[0].album = album

    assert pks(album.tracks) == [1, 2]


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(album_with_tracks, id="weak_entries"),
        pytest.param(reverse_assigned_tracks, id="strong_entries"),
    ],
)
def test_moved_track_put_back_into_held_list_by_hand_leaves_with_it(build):
    album, tracks = build(count=3)
    listed = album.tracks
    tracks[2].album = None

    listed.insert(0, tracks[2])

    assert pks(album.tracks) == [1, 2]


COPIERS_OF_ALBUM = [
    pytest.param(copy.copy, id="copy"),
    pytest.param(copy.deepcopy, id="deepcopy"),
    pytest.param(lambda model: model.model_copy(), id="model_copy"),
    pytest.param(lambda model: model.model_copy(deep=True), id="model_copy_deep"),
]


@pytest.mark.parametrize("copier", COPIERS_OF_ALBUM)
def test_copying_album_after_a_track_moved_keeps_held_list_attached(copier):
    album, tracks = album_with_tracks(count=2)
    listed = album.tracks
    tracks[0].album = None

    copier(album)
    listed.append(Track(id=9))

    assert pks(album.tracks) == [2, 9]


@pytest.mark.parametrize("copier", COPIERS_OF_ALBUM)
def test_copying_album_after_a_track_moved_leaves_it_out_of_the_copy(copier):
    album, tracks = album_with_tracks(count=2)
    tracks[0].album = None

    copied = copier(album)

    assert pks(copied.tracks) == [2]


def test_setting_new_tracks_to_none_and_collecting_them_does_not_grow_the_list():
    album = Album(id=1)

    for track_id in range(1, 201):
        track = Track(id=track_id, album=album)
        track.album = None
    del track
    gc.collect()

    assert list.__len__(album._orm._get("tracks").related_models) < 50


def test_setting_new_tracks_to_none_and_collecting_them_leaves_none_listed():
    album = Album(id=1)

    for track_id in range(1, 201):
        track = Track(id=track_id, album=album)
        track.album = None
    del track
    gc.collect()

    assert pks(album.tracks) == []


@pytest.mark.parametrize(
    "dump",
    [
        pytest.param(lambda album: album.model_dump()["tracks"], id="model_dump"),
        pytest.param(
            lambda album: pydantic.TypeAdapter(Album).dump_python(album)["tracks"],
            id="type_adapter",
        ),
        pytest.param(
            lambda album: json.loads(album.model_dump_json())["tracks"],
            id="model_dump_json",
        ),
    ],
)
def test_serializing_album_after_a_track_moved_leaves_it_out(dump):
    album, tracks = reverse_assigned_tracks(count=3)
    tracks[0].album = None

    assert [track["id"] for track in dump(album)] == [2, 3]


def test_collected_track_is_not_in_the_list():
    album, tracks = album_with_tracks(count=2)
    listed_entry = list.__getitem__(album.tracks, 0)
    del tracks[0]
    gc.collect()

    assert listed_entry not in album.tracks


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(album_with_tracks, id="weak_entries"),
        pytest.param(reverse_assigned_tracks, id="strong_entries"),
    ],
)
def test_moving_a_track_back_after_putting_it_into_held_list_lists_it_once(build):
    album, tracks = build(count=3)
    listed = album.tracks
    tracks[0].album = None
    listed.append(tracks[0])

    tracks[0].album = album

    assert pks(album.tracks) == [2, 3, 1]


def cache_matches_list(album):
    proxy = album._orm._get("tracks").related_models
    cache = proxy._relation_cache
    live_keyed = all(
        cache.get(entry.__hash__()) == index
        for index, entry in enumerate(list.__iter__(proxy))
        if not is_dead_proxy(entry)
    )
    one_key_per_slot = len(set(cache.values())) == len(cache)
    return live_keyed and one_key_per_slot


def collected_track_listed_last_then_moved_back_by_hand():
    album, tracks = album_with_tracks(count=3)
    Track(id=9, album=album)
    gc.collect()
    listed = album.tracks
    tracks[0].album = None
    listed.append(tracks[0])
    tracks[0].album = album
    readded = Track(id=9)
    readded.album = album
    return album, [tracks, readded]


def collected_tracks_listed_after_one_moved_back_by_hand():
    album = Album(id=1)
    track = Track(id=1, album=album)
    Track(id=2, album=album)
    Track(id=3, album=album)
    gc.collect()
    listed = album.tracks
    track.album = None
    listed.append(track)
    track.album = album
    readded = [Track(id=2), Track(id=3)]
    for model in readded:
        model.album = album
    return album, [track, readded]


def popping_before_a_collected_track_then_adding_its_row():
    album = Album(id=1)
    first = Track(id=1, album=album)
    Track(id=2, album=album)
    last = Track(id=3, album=album)
    gc.collect()
    album.tracks.pop(0)
    readded = Track(id=2)
    readded.album = album
    return album, [first, last, readded]


COLLECTED_EDGE_CASES = [
    pytest.param(
        collected_track_listed_last_then_moved_back_by_hand,
        [2, 3, 9, 1],
        id="dead_only_mid",
    ),
    pytest.param(
        collected_tracks_listed_after_one_moved_back_by_hand,
        [2, 3, 1],
        id="dead_prev_then_add",
    ),
    pytest.param(
        popping_before_a_collected_track_then_adding_its_row,
        [2, 3],
        id="dead_plain_pop",
    ),
]


@pytest.mark.parametrize("scenario, expected", COLLECTED_EDGE_CASES)
def test_collected_tracks_around_a_moved_back_track_leave_the_list(scenario, expected):
    album, _ = scenario()

    assert pks(album.tracks) == expected


@pytest.mark.parametrize("scenario, expected", COLLECTED_EDGE_CASES)
def test_collected_tracks_around_a_moved_back_track_keep_the_cache(scenario, expected):
    album, _ = scenario()

    assert cache_matches_list(album=album)


@pytest.mark.parametrize(
    "reorder",
    [
        pytest.param(lambda listed: listed.reverse(), id="reverse"),
        pytest.param(lambda listed: listed.sort(key=lambda t: -t.id), id="sort"),
    ],
)
def test_popping_after_reordering_held_list_unlists_only_popped_track(reorder):
    album, tracks = album_with_tracks(count=4)
    listed = album.tracks
    reorder(listed)

    listed.pop(0)

    assert [track in album.tracks for track in tracks] == [True, True, True, False]


def test_popping_every_track_from_the_end_keeps_the_cache_empty():
    album, tracks = album_with_tracks(count=50)
    listed = album.tracks

    while listed:
        listed.pop(list.__len__(listed) - 1)

    assert album._orm._get("tracks").related_models._relation_cache == {}
