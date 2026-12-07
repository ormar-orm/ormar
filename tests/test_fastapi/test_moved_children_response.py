from typing import Optional

import pytest
from asgi_lifespan import LifespanManager
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

import ormar
from tests.lifespan import init_tests, lifespan
from tests.settings import create_config

base_ormar_config = create_config()
app = FastAPI(lifespan=lifespan(base_ormar_config))


class Playlist(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="moved_response_playlists")

    id: int = ormar.Integer(primary_key=True)


class Entry(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="moved_response_entries")

    id: int = ormar.Integer(primary_key=True)
    playlist: Optional[Playlist] = ormar.ForeignKey(Playlist, related_name="entries")


create_test_database = init_tests(base_ormar_config)


@app.get("/playlist/", response_model=Playlist)
async def get_playlist_after_an_entry_moved():
    entries = [Entry(id=entry_id) for entry_id in (1, 2, 3)]
    playlist = Playlist(id=1, entries=entries)
    entries[0].playlist = Playlist(id=2)
    return playlist


@pytest.mark.asyncio
async def test_response_model_leaves_out_child_that_moved():
    transport = ASGITransport(app=app)
    client = AsyncClient(transport=transport, base_url="http://testserver")
    async with client, LifespanManager(app):
        response = await client.get("/playlist/")

        assert response.status_code == 200
        assert [entry["id"] for entry in response.json()["entries"]] == [2, 3]
