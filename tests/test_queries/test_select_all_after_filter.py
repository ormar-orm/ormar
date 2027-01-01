from typing import Optional

import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Artist(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="saf_artists")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="saf_albums")

    id: int = ormar.Integer(primary_key=True)
    artist: Optional[Artist] = ormar.ForeignKey(Artist, related_name="albums")


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="saf_tracks")

    id: int = ormar.Integer(primary_key=True)
    plays: int = ormar.Integer(default=0)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def tracks():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            for number, name in enumerate(["Queen", "Abba"], start=1):
                artist = await Artist.objects.create(id=number, name=name)
                album = await Album.objects.create(id=number, artist=artist)
                for position in range(2):
                    await Track.objects.create(id=number * 10 + position, album=album)
            yield


def select_all(queryset):
    return queryset.select_all()


def select_all_one_level(queryset):
    return queryset.select_all(follow=True, max_depth=1)


@pytest.fixture(params=[select_all, select_all_one_level])
def queen_tracks(request):
    queryset = Track.objects.filter(album__artist__name="Queen")
    return request.param(queryset=queryset)


@pytest.mark.asyncio
async def test_reads_keep_the_rows_of_the_filter(tracks, queen_tracks):
    found = await queen_tracks.order_by("id").all()
    assert [track.id for track in found] == [10, 11]
    assert found[0].album.artist.name == "Queen"
    assert await queen_tracks.count() == 2
    assert await queen_tracks.filter(id=20).exists() is False


@pytest.mark.asyncio
async def test_update_writes_only_the_rows_of_the_filter(tracks, queen_tracks):
    assert await queen_tracks.update(plays=5) == 2
    written = await Track.objects.filter(plays=5).values_list("id", flatten=True)
    assert sorted(written) == [10, 11]


@pytest.mark.asyncio
async def test_delete_removes_only_the_rows_of_the_filter(tracks, queen_tracks):
    assert await queen_tracks.delete() == 2
    left = await Track.objects.order_by("id").values_list("id", flatten=True)
    assert left == [20, 21]


@pytest.mark.asyncio
async def test_exclude_and_reverse_relations_keep_their_joins(tracks):
    others = Track.objects.exclude(album__artist__name="Queen").select_all()
    assert await others.delete() == 2
    artists = Artist.objects.filter(albums__tracks__id=10).select_all()
    assert [artist.name for artist in await artists.all()] == ["Queen"]


@pytest.mark.asyncio
async def test_relations_selected_before_stay_loaded(tracks):
    track = await Track.objects.select_related("album__artist").select_all().get(id=10)
    assert track.album.artist.name == "Queen"
