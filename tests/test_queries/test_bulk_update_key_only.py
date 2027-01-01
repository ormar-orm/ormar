from typing import Callable, Optional, cast

import pytest

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Band(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="buk_bands")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    name: str = ormar.String(max_length=50, default="band")
    genre: str = ormar.String(max_length=50, default="rock")


class Song(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="buk_songs")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    title: str = ormar.String(max_length=50, default="song")
    band: Optional[Band] = ormar.ForeignKey(Band, related_name="songs")


class Gauge(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="buk_gauges")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    level: int = ormar.Integer(default=0)
    revision: int = ormar.Integer(default=0, on_update=7)


class Reading(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="buk_readings")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    gauge: Optional[Gauge] = ormar.ForeignKey(Gauge, related_name="readings")


create_test_database = init_tests(base_ormar_config)


def key_only_band(band_id: int) -> Band:
    return cast(Band, Song(id=100 + band_id, band=band_id).band)


def renamed_key_only_band(band_id: int) -> Band:
    band = key_only_band(band_id=band_id)
    band.name = "renamed"
    return band


async def load_bands() -> list[tuple]:
    return [
        (band.id, band.name, band.genre)
        for band in await Band.objects.order_by("id").all()
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "build, columns, expected",
    [
        pytest.param(
            lambda: [key_only_band(band_id=1)],
            None,
            [(1, "a", "jazz"), (2, "b", "pop")],
            id="key_only_writes_nothing",
        ),
        pytest.param(
            lambda: [key_only_band(band_id=1)],
            ["name"],
            [(1, "a", "jazz"), (2, "b", "pop")],
            id="key_only_lacks_the_column",
        ),
        pytest.param(
            lambda: [renamed_key_only_band(band_id=1)],
            None,
            [(1, "renamed", "jazz"), (2, "b", "pop")],
            id="key_only_writes_the_field_it_holds",
        ),
        pytest.param(
            lambda: [
                Band(id=1, name="full", genre="metal"),
                renamed_key_only_band(band_id=2),
            ],
            None,
            [(1, "full", "metal"), (2, "renamed", "pop")],
            id="full_and_key_only",
        ),
        pytest.param(
            lambda: [Band(id=1, name="x", genre="y")],
            ["id"],
            [(1, "a", "jazz"), (2, "b", "pop")],
            id="only_key_columns",
        ),
    ],
)
async def test_bulk_update_writes_the_columns_each_model_holds(
    build: Callable[[], list[Band]],
    columns: Optional[list[str]],
    expected: list[tuple],
):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Band.objects.bulk_create(
                [Band(id=1, name="a", genre="jazz"), Band(id=2, name="b", genre="pop")]
            )

            await Band.objects.bulk_update(build(), columns=columns)

            assert await load_bands() == expected


@pytest.mark.asyncio
async def test_bulk_update_of_a_reverse_key_only_child_writes_its_parent():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Band.objects.create(id=1)
            await Song.objects.create(id=5, title="kept")

            songs = Band(id=1, songs=[{"id": 5}]).songs
            await Song.objects.bulk_update(songs)

            song = await Song.objects.get(id=5)
            assert (song.title, song.band.id) == ("kept", 1)


@pytest.mark.asyncio
async def test_bulk_update_of_a_key_only_model_writes_its_on_update_field():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Gauge.objects.create(id=1, level=3)
            key_only = Reading(id=1, gauge=1).gauge

            await Gauge.objects.bulk_update([key_only])

            loaded = await Gauge.objects.get(id=1)
            assert (loaded.level, loaded.revision) == (3, 7)


@pytest.mark.asyncio
async def test_bulk_update_keeps_the_passed_columns_list():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Gauge.objects.create(id=1, level=3)
            columns = ["level"]

            await Gauge.objects.bulk_update([Gauge(id=1, level=4)], columns=columns)

            assert columns == ["level"]
