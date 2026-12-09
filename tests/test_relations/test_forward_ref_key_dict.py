import json
import pickle
import re
from collections.abc import Callable
from typing import Any, ForwardRef, Optional

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class FrkNode(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_nodes")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    parent = ormar.ForeignKey(
        ForwardRef("FrkNode"), nullable=False, related_name="children"
    )


FrkNode.update_forward_refs()


class FrkTwig(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_twigs")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    parent = ormar.ForeignKey(
        ForwardRef("FrkTwig"), nullable=True, related_name="twigs"
    )


FrkTwig.update_forward_refs()


class FrkHolder(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_holders")

    id: int = ormar.Integer(primary_key=True)
    target = ormar.ForeignKey(
        ForwardRef("FrkTarget"), nullable=False, related_name="holders"
    )
    spare = ormar.ForeignKey(
        ForwardRef("FrkTarget"), nullable=True, related_name="spare_holders"
    )


class FrkTarget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_targets")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


FrkHolder.update_forward_refs()


class ConcreteHolder(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_concrete_holders")

    id: int = ormar.Integer(primary_key=True)
    target: FrkTarget = ormar.ForeignKey(
        FrkTarget, nullable=False, related_name="concrete_holders"
    )
    spare: Optional[FrkTarget] = ormar.ForeignKey(
        FrkTarget, nullable=True, related_name="concrete_spare_holders"
    )


class FrkAddress(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_addresses")

    id: int = ormar.Integer(primary_key=True)
    country = ormar.ForeignKey(
        ForwardRef("FrkCountry"), to_field="iso", related_name="addresses"
    )


class FrkCountry(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_countries")

    id: int = ormar.Integer(primary_key=True)
    iso: str = ormar.String(max_length=2, unique=True)
    name: str = ormar.String(max_length=50)


FrkAddress.update_forward_refs()


class FrkLine(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_lines")

    id: int = ormar.Integer(primary_key=True)
    order = ormar.ForeignKey(ForwardRef("FrkOrder"), related_name="lines")


class FrkOrder(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="frk_orders")

    tenant_id: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True)
    note: str = ormar.String(max_length=50)


FrkLine.update_forward_refs()


create_test_database = init_tests(base_ormar_config)

app = FastAPI()


@app.post("/holders", response_model=FrkHolder)
async def echo_holder(holder: FrkHolder) -> FrkHolder:
    return holder


@app.post("/concrete-holders", response_model=ConcreteHolder)
async def echo_concrete_holder(holder: ConcreteHolder) -> ConcreteHolder:
    return holder


RELATIONS = [
    pytest.param(FrkNode, "parent", {"name": "leaf"}, 1, {"id": 1}, id="self-required"),
    pytest.param(FrkTwig, "parent", {"name": "leaf"}, 1, {"id": 1}, id="self-nullable"),
    pytest.param(FrkHolder, "target", {}, 1, {"id": 1}, id="other-required"),
    pytest.param(FrkHolder, "spare", {"target": 2}, 1, {"id": 1}, id="other-nullable"),
    pytest.param(FrkAddress, "country", {}, "PL", {"iso": "PL"}, id="to-field"),
    pytest.param(
        FrkLine,
        "order",
        {},
        (1, 7),
        {"tenant_id": 1, "number": 7},
        id="composite-key",
    ),
]


def build_with_key(
    model: type[ormar.Model], field: str, extra: dict, key: Any
) -> ormar.Model:
    return model(id=5, **extra, **{field: key})


def build_with_key_dict(
    model: type[ormar.Model], field: str, extra: dict, key_dict: dict
) -> ormar.Model:
    return model(id=5, **extra, **{field: key_dict})


BUILDS = [
    pytest.param(
        lambda model, field, extra, key, key_dict: build_with_key(
            model, field, extra, key
        ),
        id="init-key",
    ),
    pytest.param(
        lambda model, field, extra, key, key_dict: build_with_key_dict(
            model, field, extra, key_dict
        ),
        id="init-key-dict",
    ),
    pytest.param(
        lambda model, field, extra, key, key_dict: model.model_validate(
            {"id": 5, **extra, field: key_dict}
        ),
        id="model-validate-key-dict",
    ),
    pytest.param(
        lambda model, field, extra, key, key_dict: model.model_validate_json(
            json.dumps({"id": 5, **extra, field: key_dict})
        ),
        id="model-validate-json-key-dict",
    ),
    pytest.param(
        lambda model, field, extra, key, key_dict: model(
            **build_with_key(model, field, extra, key).model_dump()
        ),
        id="dump-init",
    ),
    pytest.param(
        lambda model, field, extra, key, key_dict: pickle.loads(
            pickle.dumps(build_with_key_dict(model, field, extra, key_dict))
        ),
        id="pickle",
    ),
]


@pytest.mark.parametrize("build", BUILDS)
@pytest.mark.parametrize("model, field, extra, key, key_dict", RELATIONS)
def test_forward_ref_foreign_key_takes_key_and_key_dict(
    build: Callable[..., ormar.Model],
    model: type[ormar.Model],
    field: str,
    extra: dict,
    key: Any,
    key_dict: dict,
):
    related = getattr(build(model, field, extra, key, key_dict), field)

    assert (related.model_dump(), related.__pk_only__) == (key_dict, True)


def normalised(schema: Any) -> Any:
    return json.loads(re.sub(r"PkOnly\w+", "PkOnly", json.dumps(schema)))


@pytest.mark.parametrize("field", ["target", "spare"])
def test_forward_ref_foreign_key_has_concrete_json_schema(field: str):
    forward_ref = FrkHolder.model_json_schema()["properties"][field]
    concrete = ConcreteHolder.model_json_schema()["properties"][field]

    assert normalised(forward_ref) == normalised(concrete)


def test_forward_ref_foreign_key_has_concrete_annotation():
    field = FrkHolder.ormar_config.model_fields["target"]

    assert FrkHolder.model_fields["target"].annotation == field.__type__


@pytest.mark.asyncio
@pytest.mark.parametrize("direction", ["Input", "Output"])
@pytest.mark.parametrize("field", ["target", "spare"])
async def test_forward_ref_foreign_key_has_concrete_openapi_schema(
    direction: str, field: str
):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        schemas = (await client.get("/openapi.json")).json()["components"]["schemas"]

    forward_ref = schemas[f"FrkHolder-{direction}"]["properties"][field]
    concrete = schemas[f"ConcreteHolder-{direction}"]["properties"][field]
    assert normalised(forward_ref) == normalised(concrete)


@pytest.mark.asyncio
@pytest.mark.parametrize("url", ["/holders", "/concrete-holders"])
async def test_foreign_key_key_dict_in_fastapi_request(url: str):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.post(
            url, json={"id": 5, "target": {"id": 1}, "spare": None}
        )

    assert (response.status_code, response.json()["target"]["id"]) == (200, 1)
