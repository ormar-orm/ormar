"""``select_for_update(of=...)``: locks of related rows reached through
required foreign keys.

The config has no ``force_rollback``: the cross-connection test needs each
transaction on its own pooled connection.
"""

import asyncio
import contextvars
from typing import Any, Coroutine, Optional

import pytest
import pytest_asyncio
import sqlalchemy
from sqlalchemy.dialects import mysql, postgresql

import ormar
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.row_lock import RowLock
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


class LockTeam(ormar.Model):
    ormar_config = lock_config.copy(tablename="lof_teams")

    tenant: int = ormar.Integer(primary_key=True, autoincrement=False)
    code: str = ormar.String(max_length=5, primary_key=True)
    slug: str = ormar.String(max_length=20, unique=True)


class LockPlayer(ormar.Model):
    ormar_config = lock_config.copy(tablename="lof_players")

    id: int = ormar.Integer(primary_key=True)
    team: LockTeam = ormar.ForeignKey(LockTeam, nullable=False, related_name="players")
    rival: LockTeam = ormar.ForeignKey(
        LockTeam, nullable=False, to_field="slug", related_name="rivals"
    )


class LockBand(ormar.Model):
    ormar_config = lock_config.copy(tablename="lof_bands")

    id: int = ormar.Integer(primary_key=True)
    fans: list[LockArtist] = ormar.ManyToMany(
        LockArtist, nullable=False, related_name="bands"
    )


class LockAlbumView(ormar.Model):
    ormar_config = lock_config.copy(tablename="lof_albums_view", view=True)

    id: int = ormar.Integer(primary_key=True)
    artist: LockArtist = ormar.ForeignKey(LockArtist, nullable=False, skip_reverse=True)


create_test_database = init_tests(lock_config)


@pytest_asyncio.fixture()
async def tracks():
    """Tracks 1, 2, 3 of albums 1, 2, 1, albums 1, 2 of artists 1, 2."""
    async with lock_config.database:
        for number in (1, 2):
            artist = await LockArtist.objects.create(id=number, name=f"a{number}")
            await LockAlbum.objects.create(id=number, name=f"b{number}", artist=artist)
        for number, album in ((1, 1), (2, 2), (3, 1)):
            await LockTrack.objects.create(
                id=number, name=f"t{number}", album=album, label=album, source=album
            )
        yield
        for model in (LockTrack, LockAlbum, LockArtist):
            await model.objects.delete(each=True)


async def on_another_connection(call: Coroutine) -> Any:
    """Run in an empty context, where the open transaction is not visible."""
    return await asyncio.create_task(call, context=contextvars.Context())


async def free_rows(model: type[ormar.Model]) -> list[int]:
    """Keys of the rows nobody else has locked."""
    async with lock_config.database.transaction():
        free = model.objects.select_for_update(skip_locked=True)
        return sorted(await free.values_list("id", flatten=True))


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
        pytest.param("", id="empty_name"),
        pytest.param(LockTrack.cover, id="accessor_of_optional_foreign_key"),
        pytest.param(LockTrack.album.name, id="accessor_of_a_column"),
    ],
)
def test_lock_of_rejects(of: Any) -> None:
    with pytest.raises(QueryDefinitionError, match="has no required foreign key"):
        LockTrack.objects.select_for_update(of=of)


@pytest.mark.parametrize(
    ("of", "wrong_step"),
    [
        pytest.param("cover__artist", "LockTrack .* 'cover'", id="first"),
        pytest.param("album__tracks", "LockAlbum .* 'tracks'", id="second"),
    ],
)
def test_lock_of_names_the_wrong_step(of: str, wrong_step: str) -> None:
    with pytest.raises(QueryDefinitionError, match=f"'{of}': {wrong_step}"):
        LockTrack.objects.select_for_update(of=["album", of])


@pytest.mark.parametrize(
    "of",
    [
        pytest.param(5, id="number"),
        pytest.param(LockAlbum, id="model"),
        pytest.param([None], id="none_in_a_list"),
        pytest.param({"album": "artist"}, id="dict"),
    ],
)
def test_lock_of_rejects_other_types(of: Any) -> None:
    with pytest.raises(QueryDefinitionError, match="names or field accessors"):
        LockTrack.objects.select_for_update(of=of)


def test_lock_of_rejects_many_to_many() -> None:
    with pytest.raises(QueryDefinitionError, match="'fans'"):
        LockBand.objects.select_for_update(of="fans")


def test_lock_of_rejects_foreign_keys_of_views() -> None:
    with pytest.raises(QueryDefinitionError, match="'artist'"):
        LockAlbumView.objects.select_for_update(of="artist")


@pytest.mark.parametrize(
    "of",
    [
        pytest.param(["album", "album__artist"], id="names"),
        pytest.param(["album__artist", "album", "album"], id="order_and_duplicates"),
        pytest.param(("album", "album__artist"), id="tuple"),
        pytest.param({"album", "album__artist"}, id="set"),
        pytest.param([LockTrack.album, LockTrack.album.artist], id="accessors"),
    ],
)
def test_lock_of_gives_one_statement_for_the_same_relations(of: Any) -> None:
    queryset = LockTrack.objects.select_for_update(of=of)
    assert queryset.row_lock == RowLock(of=("album", "album__artist"))
    assert queryset._select_related == ["album", "album__artist"]


@pytest.mark.parametrize("of", [None, [], ()])
def test_lock_of_nothing_is_a_plain_lock(of: Any) -> None:
    queryset = LockTrack.objects.select_for_update(of=of)
    assert queryset.row_lock == RowLock()
    assert queryset._select_related == []


def test_second_lock_replaces_the_first() -> None:
    queryset = LockTrack.objects.select_for_update(of="album", nowait=True)
    assert queryset.select_for_update().row_lock == RowLock()


@pytest.mark.asyncio
async def test_lock_of_composite_and_to_field_keys() -> None:
    async with lock_config.database:
        team = await LockTeam.objects.create(tenant=1, code="a", slug="s")
        player = await LockPlayer.objects.create(team=team, rival=team)
        async with lock_config.database.transaction():
            locked = await LockPlayer.objects.select_for_update(
                of=["team", "rival"]
            ).get()
        assert (locked.team.slug, locked.rival.code) == ("s", "a")
        await player.delete()
        await team.delete()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("queryset", "ids"),
    [
        pytest.param(
            LockTrack.objects.select_for_update(of="album__artist").select_all(),
            [1, 2, 3],
            id="select_all_after",
        ),
        pytest.param(
            LockTrack.objects.select_all().select_for_update(of="album__artist"),
            [1, 2, 3],
            id="select_all_before",
        ),
        pytest.param(
            LockTrack.objects.select_for_update(of="album").limit(1).offset(1),
            [2],
            id="limit",
        ),
        pytest.param(
            LockTrack.objects.select_for_update(of="album").filter(
                album__artist__name="a1"
            ),
            [1, 3],
            id="filter_through_the_relation",
        ),
        pytest.param(
            LockTrack.objects.select_for_update(of="album").filter(cover__isnull=True),
            [1, 2, 3],
            id="filter_through_an_optional_relation",
        ),
    ],
)
async def test_lock_of_returns_the_rows_of_the_query(
    tracks: None, queryset: Any, ids: list[int]
) -> None:
    async with lock_config.database.transaction():
        found = await queryset.order_by("id").all()
    assert [track.id for track in found] == ids
    assert all(track.album.name for track in found)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("of", "free_albums", "free_artists"),
    [
        pytest.param("album", [2], [1, 2], id="album"),
        pytest.param("album__artist", [1, 2], [2], id="artist"),
        pytest.param(["album", "album__artist"], [2], [2], id="both"),
    ],
)
async def test_lock_of_locks_only_the_named_rows(
    tracks: None, of: Any, free_albums: list[int], free_artists: list[int]
) -> None:
    has_locks = not DATABASE_URL.startswith("sqlite")
    async with lock_config.database.transaction():
        await LockTrack.objects.select_for_update(of=of).get(id=1)
        albums = await on_another_connection(free_rows(model=LockAlbum))
        artists = await on_another_connection(free_rows(model=LockArtist))
    assert albums == (free_albums if has_locks else [1, 2])
    assert artists == (free_artists if has_locks else [1, 2])


@pytest.mark.asyncio
async def test_skip_locked_skips_rows_with_a_locked_related_row(tracks: None) -> None:
    async def free_tracks() -> list[int]:
        async with lock_config.database.transaction():
            free = LockTrack.objects.select_for_update(of="album", skip_locked=True)
            return sorted(track.id for track in await free.all())

    has_locks = not DATABASE_URL.startswith("sqlite")
    async with lock_config.database.transaction():
        await LockAlbum.objects.select_for_update().get(id=1)
        found = await on_another_connection(free_tracks())
    assert found == ([2] if has_locks else [1, 2, 3])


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
