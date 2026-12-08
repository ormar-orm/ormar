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


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_response_shelves")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, default="shelf")


class Jar(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="dropped_response_jars")

    id: int = ormar.Integer(primary_key=True)
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="jars")


create_test_database = init_tests(base_ormar_config)


@app.get("/jar/dropped-shelf/", response_model=Jar)
async def get_jar_of_a_dropped_shelf():
    shelf = await Shelf.objects.select_related("jars").get(id=1)
    return shelf.jars[0]


@app.get("/jar/loaded/", response_model=Jar)
async def get_loaded_jar():
    return await Jar.objects.get(id=1)


@pytest.mark.asyncio
async def test_response_of_a_child_with_a_dropped_parent_keeps_the_parent_key():
    transport = ASGITransport(app=app)
    client = AsyncClient(transport=transport, base_url="http://testserver")
    async with client, LifespanManager(app):
        await Shelf.objects.create(id=1)
        await Jar.objects.create(id=1, shelf=1)

        response = await client.get("/jar/dropped-shelf/")
        loaded = await client.get("/jar/loaded/")

        assert response.json()["shelf"]["id"] == 1
        assert response.json() == loaded.json()
