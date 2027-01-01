import pickle
from collections.abc import Callable
from typing import Optional

import pydantic
import pytest

import ormar
from ormar.exceptions import RelationshipInstanceError
from ormar.fields.key_only import key_only_instance, key_only_model_type
from tests.settings import create_config

base_ormar_config = create_config()

# a default factory of a private attribute can take the data since pydantic 2.13
PRIVATE_FACTORY_TAKES_DATA = hasattr(
    pydantic.fields.ModelPrivateAttr, "default_factory_takes_validated_data"
)


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ko_albums")

    id: int = ormar.Integer(primary_key=True, name="album_pk")
    name: str = ormar.String(max_length=50)


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ko_tracks")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50)
    album: Optional[Album] = ormar.ForeignKey(Album, name="album_ref")
    named_album: Optional[Album] = ormar.ForeignKey(
        Album,
        name="named_ref",
        related_name="named_tracks",
        foreign_key_name="fk_custom_named",
        ondelete="CASCADE",
    )


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ko_categories")

    id: int = ormar.Integer(primary_key=True, name="category_pk")


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ko_posts")

    id: int = ormar.Integer(primary_key=True)
    categories = ormar.ManyToMany(Category)


class Vault(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ko_vaults")

    id: int = ormar.Integer(primary_key=True)
    _secret: int = pydantic.PrivateAttr(default=5)
    _note: str = pydantic.PrivateAttr()
    _cache: dict = pydantic.PrivateAttr(default_factory=dict)
    _label: str = pydantic.PrivateAttr(
        default_factory=(lambda data: f"vault-{data['id']}-{data['_secret']}")
        if PRIVATE_FACTORY_TAKES_DATA
        else (lambda: "vault-3-5")
    )


class Key(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ko_keys")

    id: int = ormar.Integer(primary_key=True)
    vault: Optional[Vault] = ormar.ForeignKey(Vault)


def foreign_keys(table) -> set:
    return {
        (column.name, fk.target_fullname, fk.name, fk.ondelete, fk.onupdate)
        for column in table.c
        for fk in column.foreign_keys
    }


def test_key_only_type_and_instance():
    model_type = key_only_model_type(target=Album, fields=("id",))
    assert set(model_type.model_fields) == {"id"}
    album = key_only_instance(target=Album, values={"id": 3})
    assert album.pk == 3
    assert album.__pk_only__ is True


def test_fk_ddl_unchanged():
    assert foreign_keys(Track.ormar_config.table) == {
        (
            "album_ref",
            "ko_albums.album_pk",
            "fk_ko_tracks_ko_albums_album_pk_album",
            None,
            None,
        ),
        ("named_ref", "ko_albums.album_pk", "fk_custom_named", "CASCADE", None),
    }


def test_m2m_through_fk_ddl_unchanged():
    through = Post.ormar_config.model_fields["categories"].through
    assert foreign_keys(through.ormar_config.table) == {
        (
            "post",
            "ko_posts.id",
            "fk_posts_categorys_ko_posts_post_id",
            "CASCADE",
            "CASCADE",
        ),
        (
            "category",
            "ko_categories.category_pk",
            "fk_posts_categorys_ko_categories_category_category_pk",
            "CASCADE",
            "CASCADE",
        ),
    }


def test_values_for_accepts_model_dict_and_raw():
    link = Track.ormar_config.model_fields["album"].link
    assert link.values_for(related=Album(id=2, name="a")) == {"album": 2}
    assert link.values_for(related={"id": 2}) == {"album": 2}
    assert link.values_for(related=2) == {"album": 2}
    assert link.values_for(related=None) == {"album": None}
    assert link.values_for(related=Album(name="no pk")) == {"album": None}


def test_construct_key_only_model_keeps_type_checks():
    field = Track.ormar_config.model_fields["album"]
    assert field.construct_key_only_model(value=5).pk == 5
    with pytest.raises(RelationshipInstanceError):
        field.construct_key_only_model(value="not an int")


def test_values_for_accepts_key_only_pydantic_model():
    link = Track.ormar_config.model_fields["album"].link
    key_only = Track.ormar_config.model_fields["album"].to_key_only(id=8)
    assert link.values_for(related=key_only) == {"album": 8}


def test_construct_key_only_model_keeps_zero_key():
    field = Track.ormar_config.model_fields["album"]
    assert field.construct_key_only_model(value=0).pk == 0


def parent_by_key() -> ormar.Model:
    """:return: the key-only album a track is given by its key"""
    album = Track(id=1, title="t", album=8).album
    assert album is not None
    return album


def child_by_dict() -> ormar.Model:
    """:return: the key-only track an album is given as a dict of its key"""
    album = Album(id=8, name="a", tracks=[{"id": 2}])
    return album.tracks[0]


def child_by_key() -> ormar.Model:
    """:return: the key-only track an album is given by its key"""
    album = Album(id=8, name="a", tracks=[2])
    return album.tracks[0]


def standalone_key_only() -> ormar.Model:
    """:return: a key-only track built on its own"""
    return key_only_instance(target=Track, values={"id": 3})


@pytest.mark.parametrize(
    argnames="build",
    argvalues=[
        pytest.param(parent_by_key, id="parent-by-key"),
        pytest.param(child_by_dict, id="child-by-dict"),
        pytest.param(child_by_key, id="child-by-key"),
        pytest.param(standalone_key_only, id="standalone"),
    ],
)
def test_key_only_model_pickles_as_key_only(build: Callable[[], ormar.Model]):
    key_only = build()
    restored = pickle.loads(pickle.dumps(key_only))

    assert (restored.__pk_only__, restored.model_dump()) == (
        True,
        key_only.model_dump(),
    )


def vault_by_key() -> Vault:
    """:return: the key-only vault a key is given by its key"""
    vault = Key(id=1, vault=3).vault
    assert vault is not None
    return vault


def pickled_vault_by_key() -> Vault:
    """:return: the key-only vault of ``vault_by_key``, pickled and loaded"""
    return pickle.loads(pickle.dumps(vault_by_key()))


@pytest.mark.parametrize(
    argnames="build",
    argvalues=[
        pytest.param(vault_by_key, id="key-only"),
        pytest.param(pickled_vault_by_key, id="pickled"),
    ],
)
def test_key_only_model_has_private_attributes(build: Callable[[], Vault]):
    vault = build()
    default = vault._secret
    vault._secret = 9

    assert (vault.__pk_only__, default, vault._secret) == (True, 5, 9)
    assert (vault._cache, vault._label) == ({}, "vault-3-5")
    with pytest.raises(AttributeError):
        vault._note
