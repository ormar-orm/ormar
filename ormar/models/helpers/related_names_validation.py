import re
from typing import (
    TYPE_CHECKING,
    Any,
    ForwardRef,
    Iterator,
    Optional,
    cast,
    get_args,
    get_origin,
)

import ormar  # noqa: I100
from ormar.exceptions import ModelDefinitionError
from ormar.models.descriptors import RelationDescriptor

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model
    from ormar.fields import BaseField, ForeignKeyField

PYDANTIC_V1_METHODS = frozenset(
    {
        "construct",
        "copy",
        "dict",
        "from_orm",
        "json",
        "parse_file",
        "parse_obj",
        "parse_raw",
        "schema",
        "schema_json",
        "validate",
    }
)
"""Deprecated methods of pydantic that ormar does not use, a relation may hide them."""

ANY_MODELS_ANNOTATIONS = frozenset(
    {
        "Any",
        "List",
        "None",
        "NoneType",
        "Optional",
        "QuerysetProxy",
        "RelationProxy",
        "Sequence",
        "Union",
        "UnionType",
        "list",
    }
)
"""Names that alone annotate a list of any models, e.g. Optional[list]."""

OTHER_ANNOTATIONS = frozenset(
    {"Callable", "Dict", "Literal", "Mapping", "MutableMapping", "Type", "dict", "type"}
)
"""Names of annotations that never describe the reverse side of a relation."""


def validate_related_names_in_relations(  # noqa CCR001
    model_fields: dict, new_model: type["Model"]
) -> None:
    """
    Performs a validation of relation_names in relation fields.
    If multiple fields are leading to the same related model
    only one can have empty related_name param
    (populated by default as model.name.lower()+'s').
    Also related_names have to be unique for given related model.

    :raises ModelDefinitionError: if validation of related_names fail
    :param model_fields: dictionary of declared ormar model fields
    :type model_fields: dict[str, ormar.Field]
    :param new_model:
    :type new_model: Model class
    """
    already_registered: dict[str, list[Optional[str]]] = dict()
    for field in model_fields.values():
        if field.is_relation:
            to_name = (
                field.to.get_name()
                if not field.to.__class__ == ForwardRef
                else str(field.to)
            )
            previous_related_names = already_registered.setdefault(to_name, [])
            if field.related_name in previous_related_names:
                raise ormar.ModelDefinitionError(
                    f"Multiple fields declared on {new_model.get_name(lower=False)} "
                    f"model leading to {field.to.get_name(lower=False)} model without "
                    f"related_name property set. \nThere can be only one relation with "
                    f"default/empty name: '{new_model.get_name() + 's'}'"
                    f"\nTip: provide different related_name for FK and/or M2M fields"
                )
            previous_related_names.append(field.related_name)


def resolved_relations(
    model_fields: dict[str, "BaseField"],
) -> Iterator["ForeignKeyField"]:
    """
    Give the relation fields whose related models are known, without the shortcuts
    to through models.

    Example::

        fields = Track.ormar_config.model_fields
        [field.name for field in resolved_relations(model_fields=fields)]
        # -> ["album"]

    :param model_fields: fields of a model by name
    :type model_fields: dict[str, BaseField]
    :return: relation fields, a field leading to a ForwardRef is left out
    :rtype: Iterator[ForeignKeyField]
    """
    for field in list(model_fields.values()):
        if (
            field.is_relation
            and not field.is_through
            and not field.has_unresolved_forward_refs()
        ):
            yield cast("ForeignKeyField", field)


def verify_related_names(model_fields: dict[str, "BaseField"]) -> None:
    """
    Check the related_name of every resolved relation of a model, before any of them
    is registered on the related models.

    Example::

        # Track.album = ForeignKey(Album, related_name="name"), a column of Album
        verify_related_names(model_fields=Track.ormar_config.model_fields)
        # raises ModelDefinitionError: related_name 'name' of relation Track.album
        # collides with the field 'name' on model Album, set another related_name.

    :raises ModelDefinitionError: if a name is taken on the related model, or two
        relations of the model claim the same one
    :param model_fields: fields of the model by name
    :type model_fields: dict[str, BaseField]
    :return: None
    :rtype: None
    """
    claimed = set()
    for field in resolved_relations(model_fields=model_fields):
        verify_related_name(model_field=field)
        related_name = field.get_related_name()
        # a proxy model shares the fields of its parent
        claim = (id(field.to.ormar_config.model_fields), related_name)
        if claim in claimed:
            owner = field.owner.get_name(lower=False)
            raise related_name_taken(
                model_field=field,
                taken_by=f"reverse relation '{related_name}' to model {owner}",
            )
        claimed.add(claim)


def verify_related_name(model_field: "ForeignKeyField") -> None:
    """
    Check that a relation may use its related_name on the related model.

    Example::

        # Song.album = ForeignKey(Album, related_name="name"), a column of Album
        verify_related_name(model_field=Song.ormar_config.model_fields["album"])
        # raises ModelDefinitionError

    :raises ModelDefinitionError: if the name is taken, see ``related_name_holder``
    :param model_field: relation field
    :type model_field: ForeignKeyField
    :return: None
    :rtype: None
    """
    taken_by = related_name_holder(model_field=model_field)
    if taken_by is not None:
        raise related_name_taken(model_field=model_field, taken_by=taken_by)


def verify_deferred_related_names(model_field: "ForeignKeyField") -> None:
    """
    Repeat the checks of the relations that took the name of this field as their
    related_name while it was still leading to an unresolved ForwardRef.

    Example::

        # Player.idol = ForeignKey(ForwardRef("Team"))
        # Coach.player = ForeignKey(Player, related_name="idol")
        Player.update_forward_refs(Team=Team)
        # raises ModelDefinitionError, as Player.idol does not lead to Coach

    :raises ModelDefinitionError: if the field does not lead to such a relation
    :param model_field: relation field that was just resolved
    :type model_field: ForeignKeyField
    :return: None
    :rtype: None
    """
    while model_field.deferred_related_name_checks:
        verify_related_name(model_field=model_field.deferred_related_name_checks.pop())


def related_name_taken(
    model_field: "ForeignKeyField", taken_by: str
) -> ModelDefinitionError:
    """
    Build the error of a relation whose related_name is taken.

    Example::

        str(related_name_taken(model_field=album, taken_by="field 'name'"))
        # -> "related_name 'name' of relation Song.album collides with the field
        # 'name' on model Album, set another related_name."

    :param model_field: relation field
    :type model_field: ForeignKeyField
    :param taken_by: description of what holds the name
    :type taken_by: str
    :return: error to raise
    :rtype: ModelDefinitionError
    """
    generated = "" if model_field.related_name else " (generated from the model name)"
    return ModelDefinitionError(
        f"related_name '{model_field.get_related_name()}'{generated} of relation "
        f"{model_field.owner.get_name(lower=False)}.{model_field.name} collides "
        f"with the {taken_by} on model {model_field.to.get_name(lower=False)}, "
        "set another related_name."
    )


def related_name_holder(model_field: "ForeignKeyField") -> Optional[str]:
    """
    Describe what takes the related_name of a relation on the related model. With
    ``skip_reverse`` nothing is set on the class of the related model, so only its
    fields and ``pk`` take a name.

    Example::

        # Song.album = ForeignKey(Album, related_name="name"), a column of Album
        related_name_holder(model_field=song_album)  # -> "field 'name'"
        # related_name="save"
        related_name_holder(model_field=song_album)  # -> "attribute 'save'"
        # related_name="songs"
        related_name_holder(model_field=song_album)  # -> None

    :param model_field: relation field
    :type model_field: ForeignKeyField
    :return: description of the holder, None when the relation may use the name
    :rtype: Optional[str]
    """
    target = model_field.to
    name = model_field.get_related_name()
    existing = target.ormar_config.model_fields.get(name)
    if existing is not None:
        return field_taking_name(existing=existing, model_field=model_field)
    pydantic_field = target.model_fields.get(name)
    if pydantic_field is not None:
        annotates = annotates_reverse_side(
            annotation=pydantic_field.annotation, model=model_field.owner
        )
        return None if annotates else f"field '{name}'"
    if model_field.skip_reverse and name != "pk":
        return None
    return attribute_taking_name(model=target, name=name)


def field_taking_name(
    existing: "BaseField", model_field: "ForeignKeyField"
) -> Optional[str]:
    """
    Describe the ormar field that takes the related_name of a relation.

    Example::

        # Track.album = ForeignKey(Album, related_name="tracks"), defined before
        fields = Album.ormar_config.model_fields
        album = Track.ormar_config.model_fields["album"]
        field_taking_name(existing=fields["tracks"], model_field=album)  # -> None
        field_taking_name(existing=fields["name"], model_field=album)
        # -> "field 'name'"

    :param existing: field of the related model named like the related_name
    :type existing: BaseField
    :param model_field: relation field with the related_name
    :type model_field: ForeignKeyField
    :return: description of the field, None when the relation may share the name
        with it
    :rtype: Optional[str]
    """
    if existing.is_through:
        return f"through model shortcut '{existing.name}'"
    if not existing.is_relation:
        return f"field '{existing.name}'"
    if may_be_other_side(
        existing=cast("ForeignKeyField", existing), model_field=model_field
    ):
        return None
    if existing.virtual:
        related = existing.to.get_name(lower=False)
        return f"reverse relation '{existing.name}' to model {related}"
    return f"relation '{existing.name}'"


def may_be_other_side(
    existing: "ForeignKeyField", model_field: "ForeignKeyField"
) -> bool:
    """
    Check if a relation of the related model serves as the other side of a relation:
    its registered reverse side, or a relation declared there that leads back. The
    latter is enough for a foreign key, which is loaded by its own column, but not
    for a many-to-many relation, which needs its reverse side on the link table. A
    relation leading to an unresolved ForwardRef is checked again once resolved.

    Example::

        # User.profile = OneToOne(ForwardRef("Profile"), related_name="user")
        # Profile.user = OneToOne(User, related_name="profile")
        may_be_other_side(existing=user_profile, model_field=profile_user)
        # -> True
        # the same two relations declared as ManyToMany
        may_be_other_side(existing=user_profile, model_field=profile_user)
        # -> False

    :param existing: relation of the related model named like the related_name
    :type existing: ForeignKeyField
    :param model_field: relation field with the related_name
    :type model_field: ForeignKeyField
    :return: result of the check
    :rtype: bool
    """
    if existing.has_unresolved_forward_refs():
        return not model_field.is_multi
    if not leads_to_owner(existing=existing, model_field=model_field):
        return False
    if existing.virtual or model_field.virtual:
        return existing.get_related_name() == model_field.name
    return not model_field.is_multi


def leads_to_owner(existing: "ForeignKeyField", model_field: "ForeignKeyField") -> bool:
    """
    Check if a relation leads to the model that owns another one. A copy of a model
    that pydantic makes shares the config of the model.

    Example::

        # Track.album = ForeignKey(Album, related_name="tracks")
        leads_to_owner(existing=album_tracks, model_field=track_album)  # -> True

    :param existing: relation of the related model
    :type existing: ForeignKeyField
    :param model_field: relation field
    :type model_field: ForeignKeyField
    :return: result of the check
    :rtype: bool
    """
    return (
        existing.to == model_field.owner
        or existing.to.ormar_config == model_field.owner.ormar_config
    )


def annotates_reverse_side(annotation: Any, model: type["Model"]) -> bool:
    """
    Check if a pydantic field of the related model only annotates the reverse side
    of a relation for editors and type checkers, so the relation may replace it. It
    names the model owning the relation, or is a list of anything.

    Example::

        annotates_reverse_side(annotation=list["Track"], model=Track)  # -> True
        annotates_reverse_side(annotation=Optional[Any], model=Track)  # -> True
        annotates_reverse_side(annotation=list[str], model=Track)  # -> False
        annotates_reverse_side(annotation=dict[str, Track], model=Track)  # -> False

    :param annotation: annotation of the pydantic field
    :type annotation: Any
    :param model: model owning the relation
    :type model: type[Model]
    :return: result of the check
    :rtype: bool
    """
    names = annotation_names(annotation=annotation)
    if names & OTHER_ANNOTATIONS:
        return False
    return model.__name__ in names or names <= ANY_MODELS_ANNOTATIONS


def annotation_names(annotation: Any) -> set[str]:
    """
    Collect the names of all types an annotation consists of, without the modules. A
    string is only split into names, as the types in it may not be defined yet.

    Example::

        annotation_names(annotation=Optional[list["Track"]])
        # -> {"Optional" or "Union", "NoneType", "list", "Track"}
        annotation_names(annotation="typing.List[models.Track]")
        # -> {"List", "Track"}

    :param annotation: annotation, a ForwardRef or a string
    :type annotation: Any
    :return: names of the types
    :rtype: set[str]
    """
    if isinstance(annotation, ForwardRef):
        annotation = annotation.__forward_arg__
    if isinstance(annotation, str):
        return set(re.findall(r"(?:\w+\.)*(\w+)", annotation))
    origin = get_origin(annotation) or annotation
    names = {getattr(origin, "__name__", str(origin))}
    return names.union(
        *(annotation_names(annotation=argument) for argument in get_args(annotation))
    )


def attribute_taking_name(model: type["Model"], name: str) -> Optional[str]:
    """
    Describe what takes a name on a model that has no field of that name.

    Example::

        attribute_taking_name(model=Album, name="save")  # -> "attribute 'save'"
        attribute_taking_name(model=Album, name="json")  # -> None, deprecated
        attribute_taking_name(model=Album, name="tracks")  # -> None, free

    :param model: related model
    :type model: type[Model]
    :param name: related_name of a relation
    :type name: str
    :return: description of the holder, None when the name is free
    :rtype: Optional[str]
    """
    if name in model.__private_attributes__:
        return f"private attribute '{name}'"
    if name in model.__pydantic_decorators__.computed_fields:
        return f"computed field '{name}'"
    # ``objects`` is a property of the metaclass, so no class holds it
    if name == "objects" or not is_free_attribute(model=model, name=name):
        return f"attribute '{name}'"
    return None


def is_free_attribute(model: type["Model"], name: str) -> bool:
    """
    Check if a relation may replace what the classes of a model hold under a name:
    nothing, a ``None`` placeholder, a relation inherited from a parent model or a
    deprecated pydantic method that the model does not define on its own.

    Example::

        is_free_attribute(model=Album, name="tracks")  # -> True
        is_free_attribute(model=Album, name="schema")  # -> True
        is_free_attribute(model=Album, name="save")  # -> False

    :param model: related model
    :type model: type[Model]
    :param name: related_name of a relation
    :type name: str
    :return: result of the check
    :rtype: bool
    """
    holder = next((base for base in model.__mro__ if name in vars(base)), None)
    if holder is None:
        return True
    value = vars(holder)[name]
    if any(name in vars(base) for base in ormar.Model.__mro__):
        # None is a cache of ormar there, not a placeholder
        return name in PYDANTIC_V1_METHODS and holder in ormar.Model.__mro__
    return value is None or isinstance(value, RelationDescriptor)
