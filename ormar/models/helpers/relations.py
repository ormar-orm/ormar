import inspect
import warnings
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Collection,
    ForwardRef,
    Optional,
    Union,
    cast,
)
from weakref import ProxyTypes

from pydantic import BaseModel, field_serializer
from pydantic._internal._decorators import DecoratorInfos
from pydantic.fields import FieldInfo
from pydantic_core.core_schema import SerializerFunctionWrapHandler

import ormar
from ormar import ForeignKey, ManyToMany
from ormar.exceptions import ModelDefinitionError
from ormar.fields import Through
from ormar.fields.key_only import is_placeholder
from ormar.fields.relation_kind import (
    REVERSE_FOREIGN_KEY,
    REVERSE_ONE_TO_ONE,
    RelationKind,
)
from ormar.models.descriptors import RelationDescriptor, relation_descriptor
from ormar.models.helpers.rebuild import mark_for_rebuild
from ormar.models.helpers.sqlalchemy import adjust_through_many_to_many_model
from ormar.models.relation_graph import RelationGraph
from ormar.relations.relation_proxy import RelationProxy
from ormar.relations.utils import referent

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model
    from ormar.fields import BaseField, ForeignKeyField, ManyToManyField


NOT_FOUND = object()
"""Marks an attribute missing on a class, as None is a value too."""


def expand_reverse_relationship(model_field: "ForeignKeyField") -> None:
    """
    If the reverse relation has not been set before it's set here.

    :param model_field:
    :type model_field:
    :return: None
    :rtype: None
    """
    if reverse_field_not_already_registered(model_field=model_field):
        register_reverse_model_fields(model_field=model_field)


def expand_reverse_relationships(model: type["Model"]) -> None:
    """
    Iterates through model_fields of given model and verifies if all reverse
    relation have been populated on related models.

    If the reverse relation has not been set before it's set here.

    :param model: model on which relation should be checked and registered
    :type model: Model class
    """
    model_fields = list(model.ormar_config.model_fields.values())
    for model_field in model_fields:
        if (
            model_field.is_relation
            and not model_field.has_unresolved_forward_refs()
            and not model_field.is_through
        ):
            model_field = cast("ForeignKeyField", model_field)
            expand_reverse_relationship(model_field=model_field)


def reverse_field_annotation(kind: RelationKind, annotation: Any) -> Any:
    """
    Pydantic annotation of a reverse relation field: a reverse foreign key
    accepts one model or a list of them, a reverse one-to-one a single model,
    and a many-to-many keeps the annotation of its field.

    :param kind: kind of the reverse relation field
    :type kind: RelationKind
    :param annotation: annotation of the reverse field
    :type annotation: Any
    :return: annotation to register on the related model
    :rtype: Any
    """
    if kind is REVERSE_FOREIGN_KEY:
        return Union[annotation, list[annotation], None]
    if kind is REVERSE_ONE_TO_ONE:
        return Optional[annotation]
    return annotation


def reset_relation_caches(model: type["Model"]) -> None:
    """
    Drop the lazily cached relation metadata of a model that gains a relation
    (a reverse one, or a foreign key of a through model), so models already used
    before that relation was defined see it (and check trusted row construction
    and the fields saved rows are prepared with again). The cached relation
    paths of every model connected to it are rebuilt on next use too.

    :param model: model receiving a relation
    :type model: type[Model]
    """
    model._related_names = None
    model._ordered_related_names = None
    model._related_fields = None
    model._related_field_map = None
    model._referenced_fields = None
    model._key_child_names = None
    model._through_names = None
    model._relation_field_names = None
    model._allowed_kwarg_names = None
    model._deferred_relation_names = None
    model._trusted_rows = None
    model._renames_columns = None
    model._save_layout = None
    RelationGraph.changed()


def resolve_through_fields(model_field: "ManyToManyField") -> None:
    """
    Adopt the foreign keys a user-defined through model already declares to the
    owner and the target of a many-to-many relation (e.g. a legacy link table
    keyed by them), so ormar uses those fields instead of adding its own.
    Explicit ``through_relation_name`` / ``through_reverse_relation_name`` must
    name foreign keys to the owner / target when the through model declares
    them; several foreign keys to one side, and any self-referencing link
    table, need those names.

    :raises ModelDefinitionError: if the through model has relations to other
        models or unresolved forward references, if an explicit name points at
        the wrong field, or if the foreign keys are ambiguous
    :param model_field: many-to-many relation field
    :type model_field: ManyToManyField
    """
    through = model_field.through
    through_name = through.get_name(lower=False)
    through_fields = through.ormar_config.model_fields
    relations = {
        name: field
        for name, field in through_fields.items()
        if field.is_relation and not field.virtual
    }
    if not relations:
        return
    unresolved = [
        name for name, field in relations.items() if field.to.__class__ == ForwardRef
    ]
    if unresolved:
        raise ModelDefinitionError(
            f"Through model {through_name} has unresolved forward references "
            f"{unresolved}, call {through_name}.update_forward_refs() before the "
            "relation using it is completed."
        )
    allowed = (model_field.owner, model_field.to)
    foreign = [name for name, field in relations.items() if field.to not in allowed]
    if foreign:
        raise ModelDefinitionError(
            f"Through model {through_name} can only have relations to "
            f"{model_field.owner.get_name(lower=False)} and "
            f"{model_field.to.get_name(lower=False)}, got {foreign}."
        )
    if model_field.owner is model_field.to and not (
        model_field.through_relation_name and model_field.through_reverse_relation_name
    ):
        raise ModelDefinitionError(
            f"Self-referencing relation through {through_name} needs "
            "through_relation_name and through_reverse_relation_name naming its "
            "foreign keys."
        )
    for attribute, side in (
        ("through_relation_name", model_field.owner),
        ("through_reverse_relation_name", model_field.to),
    ):
        resolve_through_side(
            model_field=model_field, relations=relations, attribute=attribute, side=side
        )


def resolve_through_side(
    model_field: "ManyToManyField",
    relations: dict[str, "BaseField"],
    attribute: str,
    side: type["Model"],
) -> None:
    """
    Validate or pick the through model foreign key leading to one side of a
    many-to-many relation and store its name on the relation field.

    :raises ModelDefinitionError: if an explicit name is not a foreign key to
        the side, or several foreign keys lead to it without an explicit name
    :param model_field: many-to-many relation field
    :type model_field: ManyToManyField
    :param relations: non-virtual relation fields of the through model by name
    :type relations: dict[str, BaseField]
    :param attribute: ``through_relation_name`` or
        ``through_reverse_relation_name``
    :type attribute: str
    :param side: model the foreign key must lead to
    :type side: type[Model]
    """
    through_name = model_field.through.get_name(lower=False)
    name = getattr(model_field, attribute)
    if name is not None:
        existing = model_field.through.ormar_config.model_fields.get(name)
        if existing is not None and (
            name not in relations or relations[name].to is not side
        ):
            raise ModelDefinitionError(
                f"{attribute} '{name}' must be a foreign key of {through_name} to "
                f"{side.get_name(lower=False)}."
            )
        return
    candidates = [field_name for field_name, f in relations.items() if f.to is side]
    if len(candidates) > 1:
        raise ModelDefinitionError(
            f"Through model {through_name} has several foreign keys to "
            f"{side.get_name(lower=False)} ({candidates}), pass {attribute} to "
            "choose one."
        )
    if candidates:
        setattr(model_field, attribute, candidates[0])


def register_reverse_model_fields(model_field: "ForeignKeyField") -> None:
    """
    Registers reverse ForeignKey field on related model.
    By default it's name.lower()+'s' of the model on which relation is defined.

    But if the related_model name is provided it's registered with that name.
    Autogenerated reverse fields also set related_name to the original field name.

    :param model_field: original relation ForeignKey field
    :type model_field: relation Field
    """
    related_name = model_field.get_related_name()
    reset_relation_caches(model=model_field.to)
    related_model_fields = model_field.to.ormar_config.model_fields
    if model_field.is_multi:
        resolve_through_fields(model_field=cast("ManyToManyField", model_field))
        related_model_fields[related_name] = ManyToMany(  # type: ignore
            model_field.owner,
            through=model_field.through,
            name=related_name,
            virtual=True,
            related_name=model_field.name,
            owner=model_field.to,
            self_reference=model_field.self_reference,
            self_reference_primary=model_field.self_reference_primary,
            orders_by=model_field.related_orders_by,
            skip_field=model_field.skip_reverse,
            through_relation_name=model_field.through_reverse_relation_name,
            through_reverse_relation_name=model_field.through_relation_name,
            through_relation_nullable=model_field.through_reverse_relation_nullable,
            through_reverse_relation_nullable=model_field.through_relation_nullable,
        )
        # register foreign keys on through model
        model_field = cast("ManyToManyField", model_field)
        register_through_shortcut_fields(model_field=model_field)
        adjust_through_many_to_many_model(model_field=model_field)
        # the through model may have been used before it got its foreign keys
        reset_relation_caches(model=model_field.through)
        model_field.through.reset_column_caches()
    else:
        related_model_fields[related_name] = ForeignKey(  # type: ignore
            model_field.owner,
            real_name=related_name,
            virtual=True,
            related_name=model_field.name,
            owner=model_field.to,
            self_reference=model_field.self_reference,
            orders_by=model_field.related_orders_by,
            skip_field=model_field.skip_reverse,
            one_to_one=model_field.one_to_one,
            required_back_reference=None if model_field.nullable else model_field.name,
        )
    if not model_field.skip_reverse:
        reverse_field = related_model_fields[related_name]
        field_type = reverse_field_annotation(
            kind=reverse_field.kind,
            annotation=reverse_field.__type__,
        )
        model_field.to.model_fields[related_name] = FieldInfo.from_annotated_attribute(
            annotation=field_type, default=None
        )
        add_field_serializer_for_reverse_relations(
            to_model=model_field.to, related_name=related_name
        )
        mark_for_rebuild(model=model_field.to)
        setattr(
            model_field.to,
            related_name,
            relation_descriptor(name=related_name, field=reverse_field),
        )


def serialized_relation_value(model: "Model", field_name: str, value: Any) -> Any:
    """
    Resolves the value of a relation field to serialize. Pydantic passes the
    value from the owner's ``__dict__``, which may be a dead weak proxy or a
    list still showing entries waiting to leave it (children that moved to
    another parent, dead weak entries); those are read through the relation,
    which gives what reading the field would give (see ``Relation.get``).

    :param model: owner of the relation
    :type model: Model
    :param field_name: name of the relation field
    :type field_name: str
    :param value: value pydantic passes to the serializer
    :type value: Any
    :return: the value to serialize
    :rtype: Any
    """
    value_type = type(value)
    # ``is_dead_proxy`` inlined for this hot path
    if (value_type in ProxyTypes and referent(value=value) is None) or (
        value_type is RelationProxy and value.relation.has_pending()
    ):
        return model._orm.get(field_name)
    return value


def relation_serializer(field_name: str) -> Callable:
    """
    Build the wrap serializer of a relation field. Pydantic-core
    (``TypeAdapter``, a FastAPI ``response_model``) reads the value of the
    field from the model's ``__dict__``, so this serializer resolves it the
    way reading the field would and dumps related models holding only their
    key by that key, as ``model_dump`` does. It is registered for every
    relation field, the forward ones by the metaclass and the reverse ones by
    ``add_field_serializer_for_reverse_relations``.

    Example::

        serialize = relation_serializer(field_name="album")
        # the metaclass sets it on Track as a wrap field serializer:
        # field_serializer("album", mode="wrap", check_fields=False)(serialize)
        TypeAdapter(Track).dump_python(Track(id=1, title="a", album=1))
        # {"id": 1, "title": "a", "album": {"id": 1}}

    :param field_name: name of the relation field
    :type field_name: str
    :return: wrap serializer of the field
    :rtype: Callable
    """

    def serialize(
        self: "Model",
        value: Any,
        handler: SerializerFunctionWrapHandler,
    ) -> Any:
        """
        Serialize the value of the relation field of one model. The value is
        resolved by ``serialized_relation_value`` first: a weak reference to a
        dropped parent gives the key-only parent the relation restores (see
        ``Relation.get``). The placeholder of a required relation of a
        key-only model is serialized as ``None``, as ``model_dump`` leaves it
        out. Key-only related models are serialized as ``model_dump`` gives
        them (see ``key_only_serialized``). When pydantic reports a circular
        reference, the related models are serialized by their keys.

        Example::

            track = Track(id=1, title="a", album=Album(id=2, name="Pop"))
            serialize(track, track.album, handler)
            # what pydantic's handler gives for the album
            key_only_track = Track(id=1, title="a", album=1)
            serialize(key_only_track, key_only_track.album, handler)
            # handler gets PkOnlyAlbum(id=1), dumped as {"id": 1}
            # the handler raises "Circular reference ..." for track.album:
            serialize(track, track.album, handler)  # {"id": 2}
            # same for album.tracks:
            serialize(album, album.tracks, handler)  # [{"id": 1}]

        :param self: model owning the relation
        :type self: Model
        :param value: value of the field pydantic passes from ``__dict__``
        :type value: Any
        :param handler: pydantic handler serializing the value
        :type handler: SerializerFunctionWrapHandler
        :return: serialized value of the relation
        :rtype: Any
        """
        value = serialized_relation_value(
            model=self, field_name=field_name, value=value
        )
        if self.__pk_only__ and is_placeholder(model=value):
            return None
        value = key_only_serialized(model=self, field_name=field_name, value=value)
        try:
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore", message="Pydantic serializer warnings"
                )
                return handler(value)
        except ValueError as exc:
            if not str(exc).startswith("Circular reference"):
                raise exc
            if isinstance(value, list):
                return [reference_of(related=related) for related in value]
            return reference_of(related=value)

    return serialize


def reference_of(related: Any) -> Any:
    """
    Give the related model as the values it is referenced by, used when
    pydantic hits a circular reference and cannot serialize it in full.
    A value that is not an ormar model (already a key-only pydantic model,
    see ``key_only_serialized``) is returned as it is.

    Example::

        reference_of(related=Album(id=1, name="Rock"))  # {"id": 1}
        reference_of(related=PkOnlyAlbum(id=1))  # PkOnlyAlbum(id=1)

    :param related: a related model, or the key-only pydantic model a related
        model holding only its key is passed as (see ``key_only_serialized``)
    :type related: Any
    :return: the values the model is referenced by (see ``reference_dict``),
        other values as they are
    :rtype: Any
    """
    if isinstance(related, ormar.Model):
        return related.reference_dict()
    return related


def key_only_serialized(model: "Model", field_name: str, value: Any) -> Any:
    """
    Pass the related models in the value of a relation that are marked as
    key-only (``__pk_only__``, e.g. built from a bare key or loaded without
    ``select_related``) through ``as_key_only``, so pydantic-core serializes
    them by their key, as ``model_dump`` does. Such a model lacks the other
    fields of its model, so pydantic would serialize it by inference, with
    its back references. A key-only model that holds other own fields too
    is returned unchanged by ``as_key_only``; other models are not touched.

    Example::

        track = Track(id=1, album=1)  # or loaded without select_related()
        key_only_serialized(model=track, field_name="album", value=track.album)
        # PkOnlyAlbum(id=1), dumped as {"id": 1}

    :param model: model owning the relation
    :type model: Model
    :param field_name: name of the relation
    :type field_name: str
    :param value: related model, list of them or None
    :type value: Any
    :return: the value with key-only models replaced
    :rtype: Any
    """
    if isinstance(value, list):
        for related in value:
            if getattr(related, "__pk_only__", False):
                key_only = model.ormar_config.model_fields[field_name].to_key_only
                return [
                    as_key_only(related=related, key_only=key_only) for related in value
                ]
        return value
    if not getattr(value, "__pk_only__", False):
        return value
    key_only = model.ormar_config.model_fields[field_name].to_key_only
    return as_key_only(related=value, key_only=key_only)


def as_key_only(related: Any, key_only: type[BaseModel]) -> Any:
    """
    Turn a related model that holds only its key into the key-only pydantic
    model of the relation, so it is serialized by its key alone. A related
    model holding any other own field (loaded in full or in part) is
    returned unchanged. A key field that is itself a key-only related model
    (a primary key made of a foreign key) is converted the same way.

    Example::

        track = Track(id=1, album=1)  # track.album holds only its key
        as_key_only(related=track.album, key_only=PkOnlyAlbum)
        # PkOnlyAlbum(id=1)

        album = Album(id=1, name="Rock")
        as_key_only(related=album, key_only=PkOnlyAlbum)  # album, unchanged

    :param related: related model, or a weak proxy to one
    :type related: Any
    :param key_only: key-only pydantic model of the relation
    :type key_only: type[BaseModel]
    :return: ``key_only`` with the key of a key-only model holding no own
        field but its key, else the related model
    :rtype: Any
    """
    if not related.__pk_only__:
        return related
    key_fields = key_only.model_fields.keys()
    held = related.__dict__.keys() & related.extract_db_own_fields()
    if not held - related.extract_through_names() <= key_fields:
        return related
    values = {}
    for name in key_fields:
        value = getattr(related, name)
        if getattr(value, "__pk_only__", False):
            # a key field that is itself a key-only related model (a primary
            # key made of a foreign key) is given as its own key-only model
            value = as_key_only(
                related=value,
                key_only=related.ormar_config.model_fields[name].to_key_only,
            )
        values[name] = value
    return key_only.model_construct(**values)


def add_field_serializer_for_reverse_relations(
    to_model: type["Model"], related_name: str
) -> None:
    """
    Register the wrap serializer of a reverse relation field on the related
    model (see ``relation_serializer``). The reverse field is added after the
    related model was built, so the serializer is set as a
    ``serialize_<related_name>`` attribute and merged into the model's
    ``__pydantic_decorators__``, keeping the decorators already there. The
    model schema is rebuilt later (see ``mark_for_rebuild``).

    Example::

        # Track has album = ormar.ForeignKey(Album), reverse name "tracks"
        add_field_serializer_for_reverse_relations(
            to_model=Album, related_name="tracks"
        )
        Album.__pydantic_decorators__.field_serializers.keys()
        # dict_keys(["serialize_tracks"])

    :param to_model: related model getting the reverse relation field
    :type to_model: type[Model]
    :param related_name: name of the reverse relation field
    :type related_name: str
    :return: None
    :rtype: None
    """
    decorator = field_serializer(related_name, mode="wrap", check_fields=False)(
        relation_serializer(field_name=related_name)
    )
    setattr(to_model, f"serialize_{related_name}", decorator)
    # DecoratorInfos.build will overwrite __pydantic_decorators__ on to_model,
    # deleting the previous decorators. We need to save them and then merge them.
    prev_decorators = getattr(to_model, "__pydantic_decorators__", DecoratorInfos())
    new_decorators = DecoratorInfos.build(to_model)
    prev_decorators.validators.update(new_decorators.validators)
    prev_decorators.field_validators.update(new_decorators.field_validators)
    prev_decorators.root_validators.update(new_decorators.root_validators)
    prev_decorators.field_serializers.update(new_decorators.field_serializers)
    prev_decorators.model_serializers.update(new_decorators.model_serializers)
    prev_decorators.model_validators.update(new_decorators.model_validators)
    prev_decorators.computed_fields.update(new_decorators.computed_fields)
    setattr(to_model, "__pydantic_decorators__", prev_decorators)


def register_through_shortcut_fields(model_field: "ManyToManyField") -> None:
    """
    Registers m2m relation through shortcut on both ends of the relation.

    :param model_field: relation field defined in parent model
    :type model_field: ManyToManyField
    """
    through_model = model_field.through
    through_name = through_model.get_name(lower=True)
    related_name = model_field.get_related_name()
    for model in (model_field.owner, model_field.to):
        existing = model.ormar_config.model_fields.get(through_name)
        if existing is not None and not existing.is_through:
            raise ModelDefinitionError(
                f"Field {through_name} of {model.get_name(lower=False)} collides "
                f"with the shortcut to the through model {through_model.__name__}, "
                "rename the relation."
            )

    model_field.owner.ormar_config.model_fields[through_name] = Through(
        through_model,
        real_name=through_name,
        virtual=True,
        related_name=model_field.name,
        owner=model_field.owner,
        nullable=True,
    )

    model_field.to.ormar_config.model_fields[through_name] = Through(
        through_model,
        real_name=through_name,
        virtual=True,
        related_name=related_name,
        owner=model_field.to,
        nullable=True,
    )
    setattr(model_field.owner, through_name, RelationDescriptor(name=through_name))
    setattr(model_field.to, through_name, RelationDescriptor(name=through_name))


def reverse_field_not_already_registered(model_field: "ForeignKeyField") -> bool:
    """
    Checks if the reverse side of the relation is not yet registered on the
    related model, i.e. no field named as the relation's related_name (user
    defined or generated from the model name) exists there.

    The name has to be free on the related model or hold the other side of
    this relation: the reverse field when the relation is a forward one, the
    forward field when it is a reverse one. It is taken by a column, a
    pydantic field, a private attribute, a computed field, a relation of the
    same side, a through model shortcut, any other attribute (e.g. a method
    like ``save``) or the other side of a relation with another model. A
    relation descriptor inherited from a parent model that has no field on the
    related model counts as free.

    Example::

        class Track(ormar.Model):
            ...
            album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


        # while Track is created: True, so Album gets the reverse field "tracks"
        # afterwards the other side is there:
        album_field = Track.ormar_config.model_fields["album"]
        reverse_field_not_already_registered(model_field=album_field)  # False

        # a Song.album with related_name="name" (a column of Album) raises:
        # ModelDefinitionError: related_name 'name' of relation Song.album
        # collides with the field 'name' on model Album, set another related_name.
        # related_name="tracks": collides with the reverse relation 'tracks'
        # to model Track on model Album

    :raises ModelDefinitionError: if the name is taken on the related model
    :param model_field: original relation ForeignKey field
    :type model_field: relation Field
    :return: result of the check
    :rtype: bool
    """
    related_name = model_field.get_related_name()
    target = model_field.to
    existing = target.ormar_config.model_fields.get(related_name)
    if existing is None:
        taken_by = attribute_taking_name(model=target, name=related_name)
    else:
        taken_by = field_taking_name(existing=existing, model_field=model_field)
    if taken_by is None:
        return existing is None
    generated = "" if model_field.related_name else " (generated from the model name)"
    raise ModelDefinitionError(
        f"related_name '{related_name}'{generated} of relation "
        f"{model_field.owner.get_name(lower=False)}.{model_field.name} collides "
        f"with the {taken_by} on model {target.get_name(lower=False)}, "
        "set another related_name."
    )


def attribute_taking_name(model: type["Model"], name: str) -> Optional[str]:
    """
    Describe what takes a name on a model that has no ormar field of that name.

    Example::

        attribute_taking_name(model=Album, name="save")  # -> "attribute 'save'"
        attribute_taking_name(model=Album, name="tracks")  # -> None, free

    :param model: related model
    :type model: type[Model]
    :param name: related_name of a relation
    :type name: str
    :return: description of the holder, None when the name is free; a relation
        descriptor inherited from a parent model is free
    :rtype: Optional[str]
    """
    holders: dict[str, Collection[str]] = {
        "field": model.model_fields,
        "private attribute": model.__private_attributes__,
        "computed field": model.__pydantic_decorators__.computed_fields,
    }
    for kind, names in holders.items():
        if name in names:
            return f"{kind} '{name}'"
    attribute = inspect.getattr_static(model, name, NOT_FOUND)
    if attribute is NOT_FOUND or isinstance(attribute, RelationDescriptor):
        return None
    return f"attribute '{name}'"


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
    :return: description of the field, None when it is the other side of the
        relation
    :rtype: Optional[str]
    """
    if existing.is_through:
        return f"through model shortcut '{existing.name}'"
    if not existing.is_relation:
        return f"field '{existing.name}'"
    if bool(existing.virtual) == bool(model_field.virtual):
        return f"relation '{existing.name}'"
    if (
        existing.to == model_field.owner
        or existing.to.ormar_config == model_field.owner.ormar_config
    ):
        return None
    side = "reverse relation" if existing.virtual else "relation"
    return f"{side} '{existing.name}' to model {existing.to.get_name(lower=False)}"
