"""``select_for_update(of=...)``: locks of related rows reached through
required foreign keys.

The config has no ``force_rollback``: the cross-connection test needs each
transaction on its own pooled connection.
"""

import asyncio
from typing import Any, Optional

import pytest
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql

import ormar
from ormar.exceptions import QueryDefinitionError
from tests.lifespan import init_tests
from tests.settings import DATABASE_URL, create_config

lock_config = create_config()


class LockArtist(ormar.Model):
    ormar_config = lock_config.copy(tablename="lof_artists")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class LockAlbum(ormar.Model):
    ormar_config = lock_config.copy(tablename="lof_albums")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    artist: LockArtist = ormar.ForeignKey(
        LockArtist, nullable=False, related_name="albums"
    )


class LockTrack(ormar.Model):
    ormar_config = lock_config.copy(tablename="lof_tracks")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    album: LockAlbum = ormar.ForeignKey(
        LockAlbum, nullable=False, related_name="tracks"
    )
    cover: Optional[LockAlbum] = ormar.ForeignKey(
        LockAlbum, nullable=True, related_name="covers"
    )
    label: LockAlbum = ormar.ForeignKey(
        LockAlbum, nullable=False, sql_nullable=True, related_name="labelled"
    )
    source: LockAlbum = ormar.ForeignKey(
        LockAlbum, nullable=False, db_constraint=False, related_name="sourced"
    )


create_test_database = init_tests(lock_config)


def mysql8_dialect() -> sqlalchemy.Dialect:
    dialect = mysql.dialect()
    dialect.supports_for_update_of = True
    return dialect


def compiled(queryset: Any, dialect: sqlalchemy.Dialect) -> str:
    return str(queryset.build_select_expression().compile(dialect=dialect))


@pytest.mark.asyncio
async def test_lock_of_related_sql_shapes() -> None:
    async with lock_config.database:
        album = LockTrack.objects.select_for_update(of="album")
        sql = compiled(album, postgresql.dialect())
        assert " JOIN lof_albums AS " in sql
        assert "LEFT OUTER JOIN" not in sql
        assert sql.endswith("_lof_albums")
        assert sql.split("FOR UPDATE OF ")[1].startswith("lof_tracks, ")
        assert "FOR UPDATE OF lof_tracks, " in compiled(album, mysql8_dialect())

        nested = LockTrack.objects.select_related("cover").select_for_update(
            nowait=True, of=["album__artist"]
        )
        sql = compiled(nested, postgresql.dialect())
        assert sql.count("LEFT OUTER JOIN") == 1
        assert sql.count(" JOIN ") == 3
        assert "_lof_artists NOWAIT" in sql
        assert "_lof_albums," not in sql.split("FOR UPDATE OF ")[1]


@pytest.mark.parametrize(
    "of",
    [
        pytest.param("cover", id="optional_foreign_key"),
        pytest.param("label", id="nullable_column"),
        pytest.param("source", id="no_constraint"),
        pytest.param("self", id="self"),
        pytest.param("tracks", id="reverse"),
        pytest.param("name", id="not_a_relation"),
        pytest.param("nope", id="unknown"),
        pytest.param("album__tracks", id="reverse_after_foreign_key"),
    ],
)
def test_lock_of_rejects(of: str) -> None:
    with pytest.raises(QueryDefinitionError, match="foreign keys required"):
        LockTrack.objects.select_for_update(of=of)


def test_lock_of_changes_the_statement_cache_key() -> None:
    keys = {
        queryset.select_cache_key(variant=(), limit=None, offset=None, order_bys=None)
        for queryset in (
            LockTrack.objects.select_related("album").select_for_update(),
            LockTrack.objects.select_for_update(of=["album"]),
            LockTrack.objects.select_for_update(of=["album__artist"]),
        )
    }
    assert len(keys) == 3


@pytest.mark.asyncio
async def test_lock_of_related_rows() -> None:
    async with lock_config.database:
        try:
            artist = await LockArtist.objects.create(name="a")
            album = await LockAlbum.objects.create(name="b", artist=artist)
            await LockTrack.objects.create(
                name="t1", album=album, label=album, source=album
            )
            await LockTrack.objects.create(
                name="t2", album=album, cover=album, label=album, source=album
            )
            locked, release = asyncio.Event(), asyncio.Event()

            async def holder() -> list[LockTrack]:
                async with lock_config.database.transaction():
                    tracks = await (
                        LockTrack.objects.select_for_update(of="album__artist")
                        .order_by("id")
                        .all()
                    )
                    locked.set()
                    await release.wait()
                return tracks

            async def read_artist() -> LockArtist:
                async with lock_config.database.transaction():
                    return await LockArtist.objects.select_for_update(nowait=True).get(
                        id=artist.id
                    )

            async def probe() -> bool:
                await locked.wait()
                try:
                    (outcome,) = await asyncio.gather(
                        read_artist(), return_exceptions=True
                    )
                finally:
                    release.set()
                return isinstance(outcome, sqlalchemy.exc.DBAPIError)

            tracks, blocked = await asyncio.gather(holder(), probe())
            assert [track.name for track in tracks] == ["t1", "t2"]
            assert tracks[0].album.artist.name == "a"
            assert blocked == (not DATABASE_URL.startswith("sqlite"))
        finally:
            await LockTrack.objects.delete(each=True)
            await LockAlbum.objects.delete(each=True)
            await LockArtist.objects.delete(each=True)
