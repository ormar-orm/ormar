from typing import Any, Optional

import pydantic
import pytest
from pydantic.warnings import PydanticDeprecatedSince20

import ormar
from ormar.exceptions import UnsupportedMethodError
from tests.settings import create_config

base_ormar_config = create_config()


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="deprecated_labels")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="deprecated_albums")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    favorite: Optional[bool] = ormar.Boolean(default=False, nullable=True)
    details: Optional[pydantic.Json] = ormar.JSON(nullable=True)
    labels = ormar.ManyToMany(Label, related_name="albums")


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="deprecated_tracks")

    id: int = ormar.Integer(primary_key=True)
    title: Optional[str] = ormar.String(max_length=50, nullable=True)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


class Shelf(pydantic.BaseModel):
    """Plain pydantic model holding ormar models."""

    album: Album
    others: list[Album] = []
    position: int = 0


ALBUM_VALUES: dict[str, Any] = {
    "id": 1,
    "name": "Animals",
    "details": {"sides": [1, 2], "gold": True},
    "labels": [{"id": 5, "name": "Harvest"}, {"id": 6, "name": "Columbia"}],
    "tracks": [{"id": 2, "title": "Dogs"}, {"id": 3}],
}

MODELS = [
    pytest.param(Label, {"id": 5, "name": "Harvest"}, id="no_relations"),
    pytest.param(Album, {"id": 1, "name": "Animals"}, id="empty_relations"),
    pytest.param(Album, ALBUM_VALUES, id="json_reverse_and_many_to_many"),
    pytest.param(
        Track, {"id": 2, "title": "Dogs", "album": ALBUM_VALUES}, id="foreign_key"
    ),
    pytest.param(Track, {"id": 2, "album": 1}, id="foreign_key_by_key"),
]

DUMP_PARAMETERS = [
    pytest.param({}, id="defaults"),
    pytest.param({"include": {"id", "details", "album"}}, id="include"),
    pytest.param(
        {"exclude": {"name": ..., "tracks": {"title"}, "album": {"labels"}}},
        id="exclude_nested",
    ),
    pytest.param({"by_alias": True}, id="by_alias"),
    pytest.param({"exclude_unset": True}, id="exclude_unset"),
    pytest.param({"exclude_defaults": True}, id="exclude_defaults"),
    pytest.param({"exclude_none": True}, id="exclude_none"),
]


@pytest.fixture
def shelf() -> Shelf:
    return Shelf(album=Album(**ALBUM_VALUES), others=[Album(id=7, name="Meddle")])


@pytest.mark.parametrize("parameters", DUMP_PARAMETERS)
@pytest.mark.parametrize("model_class, values", MODELS)
def test_dict_gives_the_result_of_model_dump(model_class, values, parameters):
    model = model_class(**values)

    with pytest.warns(PydanticDeprecatedSince20, match="`dict` method"):
        dumped = model.dict(**parameters)

    assert dumped == model.model_dump(**parameters)


@pytest.mark.parametrize("parameters", DUMP_PARAMETERS)
@pytest.mark.parametrize("model_class, values", MODELS)
def test_json_gives_the_result_of_model_dump_json(model_class, values, parameters):
    model = model_class(**values)

    with pytest.warns(PydanticDeprecatedSince20, match="`json` method"):
        dumped = model.json(**parameters)

    assert dumped == model.model_dump_json(**parameters)


@pytest.mark.parametrize("fields_set", [None, {"id"}], ids=["no_set", "fields_set"])
@pytest.mark.parametrize("model_class, values", MODELS)
def test_construct_gives_the_result_of_model_construct(model_class, values, fields_set):
    with pytest.warns(PydanticDeprecatedSince20, match="`construct` method"):
        constructed = model_class.construct(_fields_set=fields_set, **values)

    expected = model_class.model_construct(_fields_set=fields_set, **values)
    assert type(constructed) is model_class
    assert constructed.model_dump() == expected.model_dump()
    assert constructed.model_fields_set == expected.model_fields_set


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
@pytest.mark.parametrize(
    "method, parameters",
    [
        pytest.param("dict", {"exclude_primary_keys": True}, id="dict_primary_keys"),
        pytest.param("dict", {"exclude_through_models": True}, id="dict_through"),
        pytest.param("dict", {"exclude_list": True}, id="dict_list"),
        pytest.param("dict", {"relation_map": {}}, id="dict_relation_map"),
        pytest.param("json", {"exclude_primary_keys": True}, id="json_primary_keys"),
        pytest.param("json", {"exclude_through_models": True}, id="json_through"),
        pytest.param("json", {"flatten_all": True}, id="json_flatten"),
        pytest.param("json", {"indent": 2}, id="json_indent"),
    ],
)
def test_parameters_pydantic_does_not_take_raise(method, parameters):
    album = Album(**ALBUM_VALUES)

    with pytest.raises(TypeError):
        getattr(album, method)(**parameters)


@pytest.mark.parametrize(
    "parameters",
    [
        pytest.param({}, id="shallow"),
        pytest.param({"deep": True}, id="deep"),
        pytest.param({"update": {"name": "Meddle"}}, id="update"),
        pytest.param({"include": {"id"}}, id="include"),
        pytest.param({"exclude": {"name"}}, id="exclude"),
    ],
)
def test_copy_raises_and_names_the_replacement(parameters):
    album = Album(**ALBUM_VALUES)

    with pytest.raises(UnsupportedMethodError, match=r"Album.*model_copy\(\)"):
        album.copy(**parameters)


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
@pytest.mark.parametrize(
    "parameters",
    [
        pytest.param({"exclude": {"position"}}, id="exclude_other_field"),
        pytest.param({"include": {"album"}}, id="include"),
        pytest.param({"exclude": {"album": {"name"}}}, id="exclude_nested"),
        pytest.param({"include": {"others": {0: {"id"}}}}, id="include_in_list"),
    ],
)
def test_partial_copy_of_a_model_holding_ormar_models_raises(shelf, parameters):
    with pytest.raises(UnsupportedMethodError, match=r"include=.*model_dump\("):
        shelf.copy(**parameters)


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
@pytest.mark.parametrize(
    "parameters, same_album",
    [
        pytest.param({}, True, id="shallow"),
        pytest.param({"deep": True}, False, id="deep"),
        pytest.param({"update": {"position": 4}}, True, id="update"),
    ],
)
def test_full_copy_of_a_model_holding_ormar_models_works(shelf, parameters, same_album):
    copied = shelf.copy(**parameters)

    assert copied.model_dump() == {**shelf.model_dump(), **parameters.get("update", {})}
    assert (copied.album is shelf.album) is same_album
