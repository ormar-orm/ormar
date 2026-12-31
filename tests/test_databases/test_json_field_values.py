"""
Values that only the JSON backend can serialize (dates, UUIDs, enums, dataclasses)
inside JSON fields, on every write path, and the proof that ormar never calls
orjson, also when it is installed.
"""

import dataclasses
import datetime
import enum
import json
import math
import subprocess
import sys
import textwrap
import uuid
from pathlib import Path
from typing import Any

import pytest

import ormar
from ormar.fields.parsers import encode_json
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Level(enum.Enum):
    HIGH = "high"


@dataclasses.dataclass
class Point:
    x: int
    y: int


class Text(str):
    """A string subclass."""


class ClaimsToBeString:
    """An object whose ``__class__`` is ``str``, as lazy string proxies have."""

    @property  # type: ignore[misc]
    def __class__(self) -> type:
        return str


VALUES = {
    "datetime": datetime.datetime(2026, 12, 24, 10, 30, 0, 5),
    "date": datetime.date(2026, 12, 24),
    "time": datetime.time(10, 30),
    "uuid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
    "enum": Level.HIGH,
    "dataclass": Point(x=1, y=2),
    "nested": [{"day": datetime.date(2026, 12, 25)}],
}
STORED = {
    "datetime": "2026-12-24T10:30:00.000005",
    "date": "2026-12-24",
    "time": "10:30:00",
    "uuid": "12345678-1234-5678-1234-567812345678",
    "enum": "high",
    "dataclass": {"x": 1, "y": 2},
    "nested": [{"day": "2026-12-25"}],
}


class Event(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="json_value_events")

    id: int = ormar.Integer(primary_key=True)
    data: Any = ormar.JSON(nullable=True)
    secret: Any = ormar.JSON(
        nullable=True,
        encrypt_secret="secret",
        encrypt_backend=ormar.EncryptBackends.FERNET,
    )


create_test_database = init_tests(base_ormar_config)


@pytest.mark.asyncio
async def test_create():
    async with base_ormar_config.database:
        event = await Event.objects.create(data=VALUES, secret=VALUES)
        assert event.data == STORED
        loaded = await Event.objects.get(id=event.id)
        assert (loaded.data, loaded.secret) == (STORED, STORED)


@pytest.mark.asyncio
async def test_instance_update():
    async with base_ormar_config.database:
        event = await Event.objects.create(data={})
        await event.update(data=VALUES, secret=VALUES)
        loaded = await Event.objects.get(id=event.id)
        assert (loaded.data, loaded.secret) == (STORED, STORED)


@pytest.mark.asyncio
async def test_queryset_update():
    async with base_ormar_config.database:
        event = await Event.objects.create(data={})
        await Event.objects.filter(id=event.id).update(data=VALUES, secret=VALUES)
        loaded = await Event.objects.get(id=event.id)
        assert (loaded.data, loaded.secret) == (STORED, STORED)


@pytest.mark.asyncio
@pytest.mark.parametrize("as_dict", [False, True], ids=["models", "dicts"])
async def test_bulk_create(as_dict):
    row = {"data": VALUES, "secret": VALUES}
    async with base_ormar_config.database:
        await Event.objects.delete(each=True)
        await Event.objects.bulk_create([row if as_dict else Event(**row)])
        loaded = await Event.objects.get()
        assert (loaded.data, loaded.secret) == (STORED, STORED)


@pytest.mark.asyncio
async def test_bulk_update():
    async with base_ormar_config.database:
        event = await Event.objects.create(data={})
        event.data = VALUES
        event.secret = VALUES
        await Event.objects.bulk_update([event])
        loaded = await Event.objects.get(id=event.id)
        assert (loaded.data, loaded.secret) == (STORED, STORED)


@pytest.mark.parametrize(
    "value, expected",
    [
        pytest.param(None, "null", id="none"),
        pytest.param(True, "true", id="bool"),
        pytest.param(math.nan, "null", id="nan"),
        pytest.param([math.inf, -math.inf], "[null,null]", id="inf"),
        pytest.param(2**64 - 1, "18446744073709551615", id="unsigned 64 bits"),
        pytest.param({"a": "zażółć"}, '{"a":"zażółć"}', id="non ascii"),
        pytest.param((1, Text("a")), '[1,"a"]', id="nested str subclass"),
        pytest.param('{"b": 1,  "a": 2}', '{"a":2,"b":1}', id="json text"),
        pytest.param("not json", "not json", id="other text"),
        pytest.param(Text("[1, 2]"), "[1,2]", id="str subclass"),
        pytest.param(VALUES["datetime"], STORED["datetime"], id="datetime"),
        pytest.param(VALUES["date"], STORED["date"], id="date"),
        pytest.param(VALUES["time"], STORED["time"], id="time"),
    ],
)
def test_encode_json(value, expected):
    assert encode_json(value) == expected


@pytest.mark.parametrize(
    "value, error",
    [
        pytest.param({"a": 2**64}, TypeError, id="big integer"),
        pytest.param({1: "a"}, TypeError, id="non string key"),
        pytest.param({"a": object()}, TypeError, id="unknown type"),
        pytest.param(ClaimsToBeString(), TypeError, id="claims to be a string"),
        pytest.param({"a": "\ud800"}, TypeError, id="nested surrogate"),
        pytest.param("\ud800", UnicodeEncodeError, id="surrogate"),
    ],
)
def test_encode_json_rejects(value, error):
    with pytest.raises(error):
        encode_json(value)


NO_ORJSON = "sys.modules['orjson'] = None"
FAILING_ORJSON = """
def fail(*args, **kwargs):
    raise SystemExit("ormar called orjson")

stub = types.ModuleType("orjson")
stub.dumps = stub.loads = fail
sys.modules["orjson"] = stub
"""
WRITE_AND_READ = """
import asyncio, datetime, json
import sqlalchemy
from sqlalchemy.ext.asyncio import create_async_engine
import ormar

config = ormar.OrmarConfig(
    metadata=sqlalchemy.MetaData(),
    database=ormar.DatabaseConnection(url=sys.argv[1]),
    engine=create_async_engine(sys.argv[1]),
)

class Event(ormar.Model):
    ormar_config = config.copy(tablename="events")

    id: int = ormar.Integer(primary_key=True)
    data: dict = ormar.JSON()

async def main():
    async with config.engine.begin() as connection:
        await connection.run_sync(config.metadata.create_all)
    value = {"day": datetime.date(2026, 12, 24)}
    async with config.database:
        event = await Event.objects.create(data=value)
        await event.update(data=value)
        await Event.objects.filter(id=event.id).update(data=value)
        await Event.objects.bulk_create([{"data": value}])
        await Event.objects.bulk_create([Event(data=value)])
        event.data = value
        await Event.objects.bulk_update([event])
        rows = await Event.objects.values_list("data", flatten=True)
        models = [row.data for row in await Event.objects.all()]
    await config.engine.dispose()
    print(json.dumps([rows, models]))

asyncio.run(main())
"""


@pytest.mark.parametrize(
    "orjson_setup",
    [
        pytest.param(NO_ORJSON, id="not installed"),
        pytest.param(FAILING_ORJSON, id="fails when called"),
    ],
)
def test_orjson_is_never_used(orjson_setup: str, tmp_path: Path):
    script = "\n".join(["import sys, types", orjson_setup, WRITE_AND_READ])
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent(script),
            f"sqlite+aiosqlite:///{tmp_path / 'events.db'}",
        ],
        capture_output=True,
        text=True,
        cwd=Path(__file__).parents[2],
    )
    assert result.returncode == 0, result.stderr
    stored = [{"day": "2026-12-24"}] * 3
    assert json.loads(result.stdout) == [stored, stored]
