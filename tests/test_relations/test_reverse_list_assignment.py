"""
Assigning children to a reverse relation of their parent (``album.tracks =
[track]``) sets their foreign key, so a child whose foreign key changes is
marked as not saved, as after ``track.album = album``, and ``save_related()``
writes it.
"""

from typing import Any, Callable, Optional

import pytest
import pytest_asyncio
import sqlalchemy

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="assign_albums")

    id: int = ormar.Integer(primary_key=True)


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="assign_tracks")

    id: int = ormar.Integer(primary_key=True)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


class Person(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="assign_people")

    id: int = ormar.Integer(primary_key=True)


class Passport(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="assign_passports")

    id: int = ormar.Integer(primary_key=True)
    holder: Optional[Person] = ormar.OneToOne(Person, related_name="passport")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def database():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


async def loaded_album() -> Album:
    """
    :return: album 1 loaded with track 1; track 8 is in album 2 and track 9
        in no album
    :rtype: Album
    """
    album = await Album(id=1).save()
    other = await Album(id=2).save()
    await Track(id=1, album=album).save()
    await Track(id=8, album=other).save()
    await Track(id=9).save()
    return await Album.objects.select_related("tracks").get(id=1)


async def stored_tracks() -> dict[int, Optional[int]]:
    """
    :return: the album id stored for every track, by track id
    :rtype: dict[int, Optional[int]]
    """
    return {
        track.id: track.album.id if track.album else None
        for track in await Track.objects.all()
    }


async def unlinked(album: Album) -> Any:
    return [await Track.objects.get(id=9)]


async def of_other_album(album: Album) -> Any:
    return [await Track.objects.get(id=8)]


async def single_unlinked(album: Album) -> Any:
    return await Track.objects.get(id=9)


async def listed(album: Album) -> Any:
    return [album.tracks[0]]


async def holding_other_instance(album: Album) -> Any:
    return [await Track.objects.select_related("album").get(id=1)]


ASSIGNMENTS: dict[str, tuple[Callable, bool, dict]] = {
    "unlinked": (unlinked, False, {1: 1, 8: 2, 9: 1}),
    "of_other_album": (of_other_album, False, {1: 1, 8: 1, 9: None}),
    "single_unlinked": (single_unlinked, False, {1: 1, 8: 2, 9: 1}),
    "listed": (listed, True, {1: 1, 8: 2, 9: None}),
    "holding_other_instance": (holding_other_instance, True, {1: 1, 8: 2, 9: None}),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ASSIGNMENTS)
async def test_assigned_child_is_saved_with_its_new_album(database, name):
    children_of, saved, expected = ASSIGNMENTS[name]
    album = await loaded_album()
    children = await children_of(album)

    album.tracks = children

    given = children if isinstance(children, list) else [children]
    assert [child.saved for child in given] == [saved]
    await album.save_related()
    assert await stored_tracks() == expected


@pytest.mark.asyncio
async def test_saved_child_given_to_unsaved_album_is_saved_with_it(database):
    await loaded_album()
    track = await Track.objects.get(id=9)
    album = Album(id=5)

    album.tracks = [track]

    assert not track.saved
    await album.save()
    await album.save_related()
    assert (await stored_tracks())[9] == 5


@pytest.mark.asyncio
async def test_child_given_by_key_is_not_changed(database):
    album = await loaded_album()

    album.tracks = [{"id": 9}]

    assert album.tracks[-1].__pk_only__


@pytest.mark.asyncio
async def test_saved_passport_given_to_a_person_is_saved_with_it(database):
    person = await Person(id=1).save()
    passport = await Passport(id=1).save()

    person.passport = passport

    assert not passport.saved
    await person.save_related()
    stored = await Passport.objects.select_related("holder").get(id=1)
    assert stored.holder.id == 1


@pytest.mark.asyncio
async def test_children_loaded_through_the_relation_stay_saved(database):
    await loaded_album()
    album = await Album.objects.get(id=1)

    tracks = await album.tracks.all()

    assert [track.saved for track in tracks] == [True]


@pytest.mark.asyncio
async def test_passport_moved_to_a_holder_of_another_one_must_unlink_it_first(
    database,
):
    first = await Person(id=1).save()
    second = await Person(id=2).save()
    await Passport(id=1, holder=first).save()
    await Passport(id=2, holder=second).save()
    second = await Person.objects.select_related("passport").get(id=2)
    old = second.passport
    moved = await Passport.objects.get(id=1)

    second.passport = moved

    with pytest.raises(sqlalchemy.exc.IntegrityError):
        # a savepoint, so the failed statement leaves the test transaction usable
        async with base_ormar_config.database.transaction():
            await second.save_related()
    old.holder = None
    await old.update()
    await second.save_related()
    stored = await Passport.objects.select_related("holder").all()
    assert sorted(
        (passport.id, passport.holder and passport.holder.id) for passport in stored
    ) == [(1, 2), (2, None)]


@pytest.mark.asyncio
async def test_save_related_after_prefetch_writes_nothing(database):
    await loaded_album()
    person = await Person(id=1).save()
    await Passport(id=1, holder=person).save()
    album = await Album.objects.prefetch_related("tracks").get(id=1)
    passport = await Passport.objects.prefetch_related("holder").get(id=1)
    holder = await Person.objects.prefetch_related("passport").get(id=1)

    assert [track.saved for track in album.tracks] == [True]
    assert (passport.holder.saved, holder.passport.saved) == (True, True)
    assert await album.save_related() == 0
    assert await passport.save_related() == 0
    assert await holder.save_related() == 0
