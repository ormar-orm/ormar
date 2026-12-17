import copy
import json
import pickle
from collections.abc import Callable
from typing import Any, Optional, Union

import pydantic
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rk_tags")

    id: int = ormar.Integer(primary_key=True)
    name: Optional[str] = ormar.String(max_length=20, nullable=True)

    @pydantic.model_validator(mode="after")
    def require_name(self) -> "Tag":
        if self.name is None:
            raise ValueError("a tag needs a name")
        return self


class PostTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rk_posts_tags")


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rk_posts")

    id: int = ormar.Integer(primary_key=True)
    tags = ormar.ManyToMany(Tag, through=PostTag, related_name="posts")


class Box(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rk_boxes")

    id: int = ormar.Integer(primary_key=True)


class Item(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rk_items")

    id: int = ormar.Integer(primary_key=True)
    name: Optional[str] = ormar.String(max_length=20, nullable=True)
    box: Optional[Box] = ormar.ForeignKey(Box, related_name="items")

    @pydantic.model_validator(mode="after")
    def require_name(self) -> "Item":
        if self.name is None:
            raise ValueError("an item needs a name")
        return self


class Membership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rk_memberships")

    id: int = ormar.Integer(primary_key=True)
    tag: Optional[Tag] = ormar.ForeignKey(Tag, related_name="memberships_of_tag")


class Group(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rk_groups")

    id: int = ormar.Integer(primary_key=True)
    tags = ormar.ManyToMany(Tag, through=Membership, related_name="groups")


create_test_database = init_tests(base_ormar_config)

app = FastAPI()


@app.post("/posts", response_model=Post)
async def echo_post(post: Post) -> Post:
    return post


@app.post("/boxes", response_model=Box)
async def echo_box(box: Box) -> Box:
    return box


def related_keys(value: Any) -> Any:
    if isinstance(value, list):
        return [(related.pk, related.__pk_only__) for related in value]
    return (value.pk, value.__pk_only__)


RELATIONS = [
    pytest.param(Post, "tags", [1, 2], [(1, True), (2, True)], id="m2m-keys"),
    pytest.param(Post, "tags", 1, [(1, True)], id="m2m-single-key"),
    pytest.param(Post, "tags", [{"id": 1}], [(1, True)], id="m2m-key-dicts"),
    pytest.param(Box, "items", [1, 2], [(1, True), (2, True)], id="reverse-keys"),
    pytest.param(Box, "items", [{"id": 1}], [(1, True)], id="reverse-key-dicts"),
    pytest.param(PostTag, "tag", 1, (1, True), id="through-key"),
    pytest.param(PostTag, "tag", {"id": 1}, (1, True), id="through-key-dict"),
    pytest.param(Membership, "tag", 1, (1, True), id="declared-through-key"),
]


def build(model: type[ormar.Model], field: str, value: Any) -> ormar.Model:
    return model(id=5, **{field: value})


BUILDS = [
    pytest.param(build, id="init"),
    pytest.param(
        lambda model, field, value: model.model_validate({"id": 5, field: value}),
        id="model-validate",
    ),
    pytest.param(
        lambda model, field, value: model.model_validate_json(
            json.dumps({"id": 5, field: value})
        ),
        id="model-validate-json",
    ),
    pytest.param(
        lambda model, field, value: model(**build(model, field, value).model_dump()),
        id="dump-init",
    ),
    pytest.param(
        lambda model, field, value: pickle.loads(
            pickle.dumps(build(model, field, value))
        ),
        id="pickle",
    ),
    pytest.param(
        lambda model, field, value: copy.deepcopy(build(model, field, value)),
        id="deepcopy",
    ),
]


@pytest.mark.parametrize("builder", BUILDS)
@pytest.mark.parametrize("model, field, value, expected", RELATIONS)
def test_keys_do_not_run_validators_of_related_models(
    builder: Callable[..., ormar.Model],
    model: type[ormar.Model],
    field: str,
    value: Any,
    expected: Any,
):
    related = getattr(builder(model, field, value), field)

    assert related_keys(related) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "url, body, field",
    [
        pytest.param("/posts", {"id": 5, "tags": [1, 2]}, "tags", id="m2m-keys"),
        pytest.param("/boxes", {"id": 5, "items": [1, 2]}, "items", id="reverse-keys"),
    ],
)
async def test_keys_in_fastapi_request(url: str, body: dict, field: str):
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.post(url, json=body)

    assert response.status_code == 200
    assert [related["id"] for related in response.json()[field]] == [1, 2]


@pytest.mark.parametrize(
    "build_value",
    [
        pytest.param(lambda: Tag(id=1), id="tag"),
        pytest.param(lambda: Item(id=1), id="item"),
    ],
)
def test_full_related_models_still_run_their_validators(build_value: Callable):
    with pytest.raises(pydantic.ValidationError, match="needs a name"):
        build_value()


@pytest.mark.parametrize(
    "build_value, field",
    [
        pytest.param(lambda: Post(tags=[Tag(id=1, name="x")]), "tags", id="tag"),
        pytest.param(lambda: Box(items=[Item(id=1, name="x")]), "items", id="item"),
    ],
)
def test_named_related_models_pass_their_validators(build_value: Callable, field: str):
    assert [related.name for related in getattr(build_value(), field)] == ["x"]


def test_declared_through_foreign_key_is_kept():
    field = Membership.ormar_config.model_fields["tag"]

    assert (field.related_name, Membership.model_fields["tag"].annotation) == (
        "memberships_of_tag",
        Optional[field.__type__],
    )


def test_many_to_many_annotation_is_a_list_of_foreign_key_values():
    field = Post.ormar_config.model_fields["tags"]
    related = Union[Tag, int, field.to_key_only]

    assert (
        Post.model_fields["tags"].annotation == Optional[Union[related, list[related]]]
    )


def schema_arms(schema: dict) -> list:
    arms: list = []
    for arm in schema["anyOf"]:
        ref = arm.get("$ref", "").rsplit("/", 1)[-1]
        if arm.get("type") == "array":
            arms.append(schema_arms(arm["items"]))
        elif ref.startswith("PkOnly"):
            arms.append("key-only")
        else:
            arms.append(ref or arm["type"])
    return arms


@pytest.mark.parametrize(
    "model, field, expected",
    [
        (Item, "box", ["Box", "integer", "key-only", "null"]),
        (
            Post,
            "tags",
            [
                "Tag",
                "integer",
                "key-only",
                ["Tag", "integer", "key-only"],
                "null",
            ],
        ),
    ],
    ids=["foreign_key", "many_to_many"],
)
def test_relation_schema_lists_the_related_model_first(
    model: type[ormar.Model], field: str, expected: list
):
    schema = model.model_json_schema()["properties"][field]

    assert schema_arms(schema) == expected


async def add_saved_tag(post: Post) -> None:
    await post.tags.add(await Tag(name="saved").save())


async def create_tag(post: Post) -> None:
    await post.tags.create(name="saved")


@pytest.mark.asyncio
@pytest.mark.parametrize("link", [add_saved_tag, create_tag], ids=["add", "create"])
async def test_linking_a_many_to_many_target_skips_its_validators(link: Callable):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            post = await Post(id=1).save()

            await link(post)

            assert [tag.name for tag in await post.tags.all()] == ["saved"]
