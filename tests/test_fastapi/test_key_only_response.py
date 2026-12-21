"""
Related models holding only their key are serialized by pydantic-core
(``TypeAdapter``, a FastAPI ``response_model``) as ``model_dump`` gives them:
by their key, without their back references.
"""

from typing import Callable, Literal, Optional, cast

import pydantic
import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import TypeAdapter
from pydantic_core import PydanticSerializationError

import ormar
from tests.model_zoo import (
    Album,
    Course,
    Label,
    Node,
    OrderLine,
    Post,
    Sticker,
    Tag,
    Track,
)
from tests.settings import create_config

base_ormar_config = create_config()


class Maker(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kor_makers")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, default="maker")

    @pydantic.field_serializer("name")
    def refuse_name(self, name: str) -> str:
        raise ValueError("name is secret")


class Gadget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kor_gadgets")

    id: int = ormar.Integer(primary_key=True)
    maker: Optional[Maker] = ormar.ForeignKey(Maker, related_name="gadgets")


class Topic(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kor_topics")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, default="topic")


class Article(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kor_articles")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50, default="article")
    topics = ormar.ManyToMany(Topic, related_name="articles")


class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kor_members")

    tenant_id: int = ormar.Integer(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)
    name: str = ormar.String(max_length=20, default="member")


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kor_profiles")

    member: Member = ormar.ForeignKey(Member, primary_key=True, related_name="profiles")
    bio: str = ormar.String(max_length=20, default="bio")


class Avatar(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kor_avatars")

    id: int = ormar.Integer(primary_key=True)
    profile: Optional[Profile] = ormar.ForeignKey(Profile, related_name="avatars")


app = FastAPI()


@app.get("/articles/unsaved", response_model=Article)
async def get_unsaved_article() -> Article:
    return Article(topics=[{"id": 1}, 2])


def track_with_renamed_key_only_album() -> Track:
    track = Track(id=1, album=2)
    cast(Album, track.album).name = "renamed"
    return track


BUILDS = [
    pytest.param(lambda: Avatar(id=1, profile=(1, "a")), "profile", id="fk_to_fk_pk"),
    pytest.param(
        lambda: Avatar(id=1, profile={"member": {"tenant_id": 1, "login": "a"}}),
        "profile",
        id="fk_to_fk_pk_dict",
    ),
    pytest.param(
        track_with_renamed_key_only_album, "album", id="key_only_with_a_field_set"
    ),
    pytest.param(lambda: Track(id=1, album=2), "album", id="fk_key"),
    pytest.param(lambda: Track(id=1, album={"id": 2}), "album", id="fk_key_dict"),
    pytest.param(
        lambda: Album(id=1, tracks=[{"id": 2}, 3]), "tracks", id="reverse_keys"
    ),
    pytest.param(
        lambda: Article(topics=[{"id": 2}, 3]), "topics", id="m2m_unsaved_owner"
    ),
    pytest.param(lambda: Post(id=1, tags=[{"id": 2}]), "tags", id="m2m_saved_owner"),
    pytest.param(lambda: Tag(id=1, posts=[{"id": 2}]), "posts", id="m2m_reverse_side"),
    pytest.param(
        lambda: Post(id=1, tags=[Tag(id=2, name="x"), 3]), "tags", id="m2m_mixed"
    ),
    pytest.param(
        lambda: Course(id=1, students=[{"id": 2}]), "students", id="m2m_through_model"
    ),
    pytest.param(lambda: Sticker(id=1, label={"code": "a"}), "label", id="to_field"),
    pytest.param(
        lambda: Label(id=1, code="a", stickers=[2]), "stickers", id="to_field_reverse"
    ),
    pytest.param(
        lambda: OrderLine(id=1, order={"tenant_id": 1, "number": 7}),
        "order",
        id="composite_key",
    ),
    pytest.param(lambda: Node(id=1, parent=2), "parent", id="self_reference_parent"),
    pytest.param(
        lambda: Node(id=1, children=[3]), "children", id="self_reference_children"
    ),
]


@pytest.mark.parametrize("mode", ["python", "json"])
@pytest.mark.parametrize("build, field_name", BUILDS)
def test_key_only_related_models_serialize_as_dumped(
    build: Callable[[], ormar.Model],
    field_name: str,
    mode: Literal["python", "json"],
):
    model = build()

    dumped = TypeAdapter(type(model)).dump_python(model, mode=mode)

    assert dumped[field_name] == model.model_dump(mode=mode)[field_name]


@pytest.mark.asyncio
async def test_response_of_an_unsaved_owner_of_key_only_m2m_children():
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://testserver") as client:
        response = await client.get("/articles/unsaved")

    assert response.status_code == 200
    assert response.json() == {
        "id": None,
        "title": "article",
        "topics": [{"id": 1}, {"id": 2}],
    }


@pytest.mark.parametrize(
    "build, related_key",
    [
        pytest.param(
            lambda: Sticker(id=1, label=Label.model_construct(id=1)),
            "label",
            id="parent",
        ),
        pytest.param(
            lambda: Label.model_construct(id=1, stickers=[Sticker(id=1), 2]),
            "stickers",
            id="children",
        ),
    ],
)
def test_related_model_lacking_a_required_field_serializes_its_references(
    build: Callable[[], ormar.Model], related_key: str
):
    # a model built without a required field is serialized by inference,
    # reaching itself again through its back reference
    model = build()

    dumped = TypeAdapter(type(model)).dump_python(model, mode="json")

    assert dumped["id"] == 1
    assert related_key in dumped


def test_error_of_a_related_model_serializer_is_raised():
    gadget = Gadget(id=1, maker=Maker(id=2))

    with pytest.raises(PydanticSerializationError, match="name is secret"):
        TypeAdapter(Gadget).dump_python(gadget)
