from typing import Optional

import pytest
import pytest_asyncio

import ormar
from ormar import F
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="fgr_albums")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="fgr_tracks")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def music():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            for number, name in enumerate(["a", "b", "c"], start=1):
                album = await Album.objects.create(id=number, name=name)
                await Track.objects.create(id=number, name=name, album=album)
            yield


GROUPS = {
    "or_": lambda: ormar.or_(id=1, name="a"),
    "and_": lambda: ormar.and_(id=1, name="a"),
    "nested": lambda: ormar.or_(ormar.and_(id=1, name="a"), id=1),
    "expression": lambda: F("id") == 1,
}


@pytest.fixture(params=list(GROUPS.values()), ids=list(GROUPS))
def group(request):
    return request.param()


@pytest.mark.asyncio
async def test_a_group_used_by_another_model_leaves_the_first_query_alone(music, group):
    tracks = Track.objects.filter(group)
    assert [album.name for album in await Album.objects.filter(group).all()] == ["a"]
    assert await tracks.count() == 1
    assert await tracks.update(name="z") == 1
    assert await Track.objects.filter(name="z").count() == 1
    await Track.objects.filter(id=1).update(name="a")
    assert await tracks.delete() == 1
    assert await Track.objects.count() == 2


@pytest.mark.asyncio
async def test_an_excluded_group_keeps_its_model(music, group):
    others = Track.objects.exclude(group)
    assert await Album.objects.exclude(group).count() == 2
    assert [track.name for track in await others.order_by("id").all()] == ["b", "c"]
    assert await others.delete() == 2


@pytest.mark.asyncio
async def test_a_group_keeps_the_path_of_each_model(music):
    named = ormar.or_(name="a")
    nested = ormar.or_(album__name="b")
    tracks = Track.objects.filter(ormar.or_(named, nested)).order_by("id")
    assert await Album.objects.filter(named).count() == 1
    assert [track.name for track in await tracks.all()] == ["a", "b"]
