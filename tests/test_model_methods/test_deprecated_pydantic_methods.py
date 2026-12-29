import pickle
from typing import Any, Optional, assert_type

import pydantic
import pytest
from pydantic.warnings import PydanticDeprecatedSince20

import ormar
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


def copy_state(model: ormar.Model) -> dict[str, Any]:
    """What a copy has to share with the one made by ``model_copy()``."""
    return {
        "dump": model.model_dump(),
        "pickled": pickle.loads(pickle.dumps(model)).model_dump(),
        "fields_set": model.model_fields_set,
        "saved": model.saved,
        "pk": model.pk,
    }


@pytest.mark.parametrize(
    "parameters",
    [
        pytest.param({}, id="shallow"),
        pytest.param({"deep": True}, id="deep"),
        pytest.param({"update": {"id": 9}}, id="update_key"),
        pytest.param({"update": {"id": 9}, "deep": True}, id="update_deep"),
        pytest.param({"include": None, "exclude": None}, id="nothing_left_out"),
        pytest.param({"exclude": set()}, id="empty_exclude"),
    ],
)
@pytest.mark.parametrize("model_class, values", MODELS)
def test_copy_gives_the_result_of_model_copy(model_class, values, parameters):
    model = model_class(**values)

    with pytest.warns(PydanticDeprecatedSince20, match="`copy` method") as caught:
        copied = model.copy(**parameters)

    supported = {
        name: value for name, value in parameters.items() if name in ("update", "deep")
    }
    assert [warning.filename for warning in caught] == [__file__]
    assert copy_state(copied) == copy_state(model.model_copy(**supported))


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
def test_copy_is_typed_as_the_model_and_marked_deprecated() -> None:
    label = Label(id=5, name="Harvest")

    # checked by mypy, returns the value at runtime
    assert assert_type(label.copy(), Label) == label
    assert "model_copy" in getattr(label.copy, "__deprecated__")


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
def test_copy_can_be_changed_without_the_original():
    track = Track(id=2, title="Dogs", album=Album(id=1, name="Animals"))
    copied = track.copy(update={"album": Album(id=4, name="Meddle")})
    copied.title = "Echoes"

    assert (copied.title, copied.album.pk) == ("Echoes", 4)
    assert (track.title, track.album.pk) == ("Dogs", 1)


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
@pytest.mark.parametrize(
    "update",
    [
        pytest.param({"unknown": 1}, id="unknown_field"),
        pytest.param({"name": 5}, id="wrong_type"),
    ],
)
def test_copy_validates_the_update(update):
    with pytest.raises(pydantic.ValidationError):
        Label(id=5, name="Harvest").copy(update=update)


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
@pytest.mark.parametrize(
    "parameters",
    [
        pytest.param({"include": {"id"}}, id="include"),
        pytest.param({"include": set()}, id="include_nothing"),
        pytest.param({"exclude": {"name"}}, id="exclude"),
    ],
)
@pytest.mark.parametrize("model_class, values", MODELS)
def test_copy_of_a_part_of_the_fields_raises(model_class, values, parameters):
    with pytest.raises(TypeError, match=rf"{model_class.__name__}.*model_dump\("):
        model_class(**values).copy(**parameters)


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
@pytest.mark.parametrize(
    "parameters",
    [
        pytest.param({"exclude": {"album": {"name"}}}, id="exclude"),
        pytest.param({"include": {"album": {"name"}}}, id="include"),
        pytest.param({"include": {"others": {0: {"id"}}}}, id="include_in_list"),
    ],
)
def test_outer_copy_of_a_part_of_an_ormar_model_raises(shelf, parameters):
    with pytest.raises(TypeError, match=r"Album.*model_dump\("):
        shelf.copy(**parameters)


@pytest.mark.filterwarnings("ignore::pydantic.warnings.PydanticDeprecatedSince20")
@pytest.mark.parametrize(
    "parameters, copies_album",
    [
        pytest.param({}, False, id="shallow"),
        pytest.param({"deep": True}, True, id="deep"),
        pytest.param({"update": {"position": 4}}, False, id="update"),
        pytest.param({"exclude": {"position"}}, True, id="exclude"),
        pytest.param({"include": {"album"}}, True, id="include"),
        pytest.param({"exclude": {"others": {0}}}, True, id="exclude_from_list"),
        pytest.param({"exclude": {"position"}, "deep": True}, True, id="exclude_deep"),
    ],
)
def test_outer_copy_holds_working_ormar_models(shelf, parameters, copies_album):
    copied = shelf.copy(**parameters)

    assert (copied.album is not shelf.album) is copies_album
    assert copied.album.model_dump() == shelf.album.model_dump()
    copied.album.name = "Meddle"
    assert (shelf.album.name == "Animals") is copies_album


@pytest.mark.filterwarnings("ignore:Field name:UserWarning")
@pytest.mark.parametrize("name", ["copy", "dict", "json", "construct"])
def test_field_named_as_a_deprecated_method_is_as_in_pydantic(name):
    namespace = {"__module__": __name__, "__annotations__": {name: str}}
    plain = type(pydantic.BaseModel)("Plain", (pydantic.BaseModel,), {**namespace})
    model_class = type(ormar.Model)(
        f"Named{name.title()}",
        (ormar.Model,),
        {
            **namespace,
            "__annotations__": {"id": int, name: str},
            "ormar_config": base_ormar_config.copy(tablename=f"named_{name}"),
            "id": ormar.Integer(primary_key=True),
        },
    )

    field, plain_field = model_class.model_fields[name], plain.model_fields[name]
    assert field.is_required() == plain_field.is_required()
    assert getattr(model_class(id=1, **{name: "v"}), name) == "v"
