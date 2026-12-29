import copy
import sys
import warnings
from types import MappingProxyType, UnionType
from typing import (
    TYPE_CHECKING,
    Annotated,
    Any,
    Callable,
    ForwardRef,
    Literal,
    Optional,
    TypeVar,
    Union,
    cast,
    get_args,
    get_origin,
)

import pydantic
from pydantic import ConfigDict
from pydantic.fields import FieldInfo

from ormar.exceptions import ModelDefinitionError  # noqa: I100, I202
from ormar.fields import BaseField
from ormar.models.helpers.rebuild import mark_for_rebuild
from ormar.warnings import OrmarAnnotationNullabilityWarning

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model


def populate_pydantic_default_values(attrs: dict) -> tuple[dict, dict]:
    """
    Extracts ormar fields from annotations (deprecated) and from namespace
    dictionary of the class. Fields declared on model are all subclasses of the
    BaseField class.

    Trigger conversion of ormar field into pydantic FieldInfo, which has all needed
    parameters saved.

    Overwrites the annotations of ormar fields to corresponding types declared on
    ormar fields (constructed dynamically for relations).
    Those annotations are later used by pydantic to construct it's own fields.

    :param attrs: current class namespace
    :type attrs: dict
    :return: namespace of the class updated, dict of extracted model_fields
    :rtype: tuple[dict, dict]
    """
    model_fields = {}
    potential_fields = {}

    potential_fields.update(get_potential_fields(attrs))
    annotations = attrs["__annotations__"]
    for field_name, field in potential_fields.items():
        field.name = field_name
        if field_name in annotations:
            field.declared_annotation = resolve_annotation(
                annotation=annotations[field_name], namespace=attrs
            )
            apply_literal_annotation(field=field)
        model_fields[field_name] = field
        annotations[field_name] = get_field_annotation(field=field)
    return attrs, model_fields


def resolve_annotation(annotation: Any, namespace: dict) -> Any:
    """
    Evaluates an annotation written as a string or ``ForwardRef`` (e.g. with
    ``from __future__ import annotations``) in the module of the class and the
    class namespace. Other annotations are returned as they are. Used to read
    the annotation of a field before pydantic resolves it.

    Example::

        namespace = {"__module__": "app.models"}  # module imports Optional
        resolve_annotation(annotation="Optional[int]", namespace=namespace)
        # Optional[int]
        resolve_annotation(annotation=ForwardRef("int"), namespace=namespace)
        # int
        resolve_annotation(annotation=int, namespace=namespace)  # int
        resolve_annotation(annotation="NotDefinedYet", namespace=namespace)
        # None

    :param annotation: annotation from the class body
    :type annotation: Any
    :param namespace: namespace of the class being constructed
    :type namespace: dict
    :return: the evaluated annotation, None when it cannot be evaluated yet
    :rtype: Any
    """
    if isinstance(annotation, ForwardRef):
        annotation = annotation.__forward_arg__
    if not isinstance(annotation, str):
        return annotation
    module = sys.modules.get(namespace.get("__module__", ""))
    module_namespace = vars(module) if module is not None else {}
    try:
        return eval(annotation, module_namespace, namespace)  # noqa: S307
    except Exception:  # noqa: BLE001
        return None


def takes_literal(field: BaseField, annotation: Any) -> bool:
    """
    Tells if the annotation is a ``Literal`` the field keeps: that of a string
    or integer field without an explicit ``overwrite_pydantic_type``.

    Example::

        status = Album.ormar_config.model_fields["status"]  # ormar.String()
        takes_literal(field=status, annotation=Literal["draft"])
        # -> True

        price = Album.ormar_config.model_fields["price"]  # ormar.Float()
        takes_literal(field=price, annotation=Literal[1])
        # -> False

    :param field: ormar field
    :type field: BaseField
    :param annotation: its annotation without None, see ``split_annotation``
    :type annotation: Any
    :return: whether the annotation becomes the type of the field
    :rtype: bool
    """
    return (
        get_origin(annotation) is Literal
        and field.__type__ in (str, int)
        and not field.is_relation
        and not field.pydantic_type_explicit
    )


def fits_field(field: BaseField, value: Any) -> bool:
    """
    Tells if a value of a ``Literal`` annotation can be stored by the field.

    Example::

        status = Album.ormar_config.model_fields["status"]  # max_length=10
        fits_field(field=status, value="draft")
        # -> True

        fits_field(field=status, value="much-too-long-value")
        # -> False

        fits_field(field=status, value=1)
        # -> False

    :param field: string or integer field
    :type field: BaseField
    :param value: value of its ``Literal`` annotation
    :type value: Any
    :return: whether the value has the type and the length of the field
    :rtype: bool
    """
    if isinstance(value, bool) or not isinstance(value, field.__type__):
        return False
    max_length = getattr(field, "max_length", None)
    return max_length is None or len(cast(str, value)) <= max_length


def default_outside(field: BaseField, values: tuple) -> bool:
    """
    Tells if the default written in the field is none of the given values.
    Functions and SQL expressions are not known in advance, so they pass.

    Example::

        # status: Literal["draft", "done"] = ormar.String(max_length=9, default="new")
        default_outside(field=field, values=("draft", "done"))
        # -> True

        # default="draft", or no default
        default_outside(field=field, values=("draft", "done"))
        # -> False

    :param field: string or integer field
    :type field: BaseField
    :param values: values the field takes
    :type values: tuple
    :return: whether the default, or the ``server_default``, is another value
    :rtype: bool
    """
    default = field.ormar_default
    if default is not None and not callable(default):
        return default not in values
    server_default = field.server_default
    return isinstance(server_default, str) and server_default not in map(str, values)


def apply_literal_annotation(field: BaseField) -> None:
    """
    Keeps a ``Literal`` annotation of a string (``String``, ``Text``) or integer
    field as its pydantic type, and stores its values for the column CHECK
    constraint. An explicit ``overwrite_pydantic_type`` wins and gets no CHECK.
    On other field types the annotation is ignored, as any other annotation.
    Enum members among the values count as the strings or integers they are.

    Example::

        class Album(ormar.Model):
            ormar_config = base_ormar_config.copy()

            id: int = ormar.Integer(primary_key=True)
            status: Literal["draft", "published"] = ormar.String(max_length=10)
            stars: Optional[Literal[1, 2, 3]] = ormar.Integer(nullable=True)


        fields = Album.ormar_config.model_fields
        fields["status"].checked_values  # ("draft", "published")
        fields["stars"].checked_values  # (1, 2, 3)
        Album(status="archived")  # ValidationError
        # Literal["draft", "much-too-long-value"] on String(max_length=10)
        # raises ModelDefinitionError, as does default="new"

    :param field: ormar field with its declared annotation resolved
    :type field: BaseField
    :raises ModelDefinitionError: if a value does not fit the field type or is
        longer than its ``max_length``, or the default is none of the values
    :return: None
    :rtype: None
    """
    literal, _ = split_annotation(annotation=field.declared_annotation)
    if not takes_literal(field=field, annotation=literal):
        return
    given = get_args(literal)
    if not all(fits_field(field=field, value=value) for value in given):
        raise ModelDefinitionError(
            f"Literal annotation of field {field.name} has values {given!r} that "
            f"do not fit the field: a string field takes str values up to its "
            f"max_length, an integer field takes int values."
        )
    # enum members become the strings or integers they are stored as
    values = tuple(
        str.__str__(value) if isinstance(value, str) else int(value) for value in given
    )
    if default_outside(field=field, values=values):
        raise ModelDefinitionError(
            f"The default of field {field.name} is not one of the values of its "
            f"Literal annotation: {values!r}."
        )
    field.checked_values = values
    field.__pydantic_type__ = Literal[values]  # type: ignore[assignment]


def split_literal(annotation: Any) -> tuple[Any, bool]:
    """
    Splits a ``Literal`` into its other values and whether ``None`` is one of
    them, see ``split_annotation``.

    Example::

        split_literal(annotation=Literal["a", None])
        # -> (Literal["a"], True)

    :param annotation: ``Literal`` annotation
    :type annotation: Any
    :return: the ``Literal`` without None and whether None is allowed
    :rtype: tuple[Any, bool]
    """
    values = get_args(annotation)
    given = tuple(value for value in values if value is not None)
    return Literal[given] if given else annotation, len(given) < len(values)


def split_union(annotation: Any) -> tuple[Any, bool]:
    """
    Splits a union into its only member besides ``None``, or itself when it has
    more, and whether one of its members allows None, see ``split_annotation``.

    Example::

        split_union(annotation=Optional[int])
        # -> (int, True)

        split_union(annotation=Union[int, str])
        # -> (Union[int, str], False)

    :param annotation: ``Optional`` or another union
    :type annotation: Any
    :return: core type and whether None is allowed
    :rtype: tuple[Any, bool]
    """
    members = get_args(annotation)
    given = [member for member in members if member is not type(None)]
    splits = [split_annotation(annotation=member) for member in given]
    allows_none = len(given) < len(members) or any(allows for _, allows in splits)
    return splits[0][0] if len(splits) == 1 else annotation, allows_none


ANNOTATION_SPLITTERS: dict[Any, Callable[[Any], tuple[Any, Optional[bool]]]] = {
    Annotated: lambda annotation: split_annotation(annotation=get_args(annotation)[0]),
    Literal: split_literal,
    Union: split_union,
    UnionType: split_union,
}
"""Splits an annotation by its origin, see ``split_annotation``."""


def split_annotation(annotation: Any) -> tuple[Any, Optional[bool]]:
    """
    Splits an annotation into its core type and whether it accepts None. When
    the annotation says nothing (missing, ``Any``, a type variable or a name
    that is not defined yet) the second value is None.

    Example::

        split_annotation(annotation=Optional[int])
        # -> (int, True)

        split_annotation(annotation=Annotated[Literal["a", None], "x"])
        # -> (Literal["a"], True)

        split_annotation(annotation=int)
        # -> (int, False)

        split_annotation(annotation=Any)
        # -> (Any, None)

    :param annotation: resolved annotation of a field
    :type annotation: Any
    :return: core type and whether None is allowed (None when unknown)
    :rtype: tuple[Any, Optional[bool]]
    """
    if annotation in (None, Any, object) or isinstance(
        annotation, (TypeVar, ForwardRef, str)
    ):
        return annotation, None
    splitter = ANNOTATION_SPLITTERS.get(get_origin(annotation))
    return splitter(annotation) if splitter else (annotation, False)


def annotation_allows_none(field: BaseField) -> Optional[bool]:
    """
    Tells if the annotation of a field allows None. Primary keys, many to many
    and reverse relations are not compared with their annotation.

    Example::

        # year: Optional[int] = ormar.Integer(nullable=False)
        annotation_allows_none(field=Album.ormar_config.model_fields["year"])
        # -> True

        # id: int = ormar.Integer(primary_key=True)
        annotation_allows_none(field=Album.ormar_config.model_fields["id"])
        # -> None

    :param field: ormar field of a concrete model
    :type field: BaseField
    :return: whether None is allowed, None when there is nothing to compare
    :rtype: Optional[bool]
    """
    if field.primary_key or field.virtual or field.is_multi:
        return None
    return split_annotation(annotation=field.declared_annotation)[1]


def only_server_default(field: BaseField) -> bool:
    """
    Tells if a field is nullable only because the database fills it: it has a
    ``server_default``, no other default and no explicit ``nullable``.

    Example::

        # created: datetime = ormar.DateTime(server_default=func.now())
        only_server_default(field=Album.ormar_config.model_fields["created"])
        # -> True

    :param field: ormar field
    :type field: BaseField
    :return: whether the server default alone makes the field nullable
    :rtype: bool
    """
    return (
        field.server_default is not None
        and field.ormar_default is None
        and not field.nullable_explicit
    )


def is_optional_but_not_null(field: BaseField) -> bool:
    """
    Tells if a field is annotated ``Optional`` but is NOT NULL.

    Example::

        # year: Optional[int] = ormar.Integer(nullable=False)
        is_optional_but_not_null(field=Album.ormar_config.model_fields["year"])
        # -> True

    :param field: ormar field of a concrete model
    :type field: BaseField
    :return: whether the annotation has to lose its None, or the field get it
    :rtype: bool
    """
    return not field.nullable and annotation_allows_none(field=field) is True


def is_bare_but_nullable(field: BaseField) -> bool:
    """
    Tells if a field is annotated without None but is nullable. A field that is
    nullable only because of a ``server_default`` is fine: the database fills
    it, so it is not None once saved.

    Example::

        # name: str = ormar.String(max_length=100, nullable=True)
        is_bare_but_nullable(field=Album.ormar_config.model_fields["name"])
        # -> True

        # created: datetime = ormar.DateTime(server_default=func.now())
        is_bare_but_nullable(field=Album.ormar_config.model_fields["created"])
        # -> False

    :param field: ormar field of a concrete model
    :type field: BaseField
    :return: whether the annotation has to get None, or the field lose it
    :rtype: bool
    """
    return (
        field.nullable
        and annotation_allows_none(field=field) is False
        and not only_server_default(field=field)
    )


def warn_annotation_nullability(
    attrs: dict, model_fields: dict, model_name: str
) -> None:
    """
    Emits one ``OrmarAnnotationNullabilityWarning`` for a concrete model whose
    fields have annotations that disagree with their nullability, listing them.
    Nothing changes: the nullability comes from the field parameters.
    Called by the metaclass for every model class.

    Example::

        class Album(ormar.Model):
            ormar_config = base_ormar_config.copy()

            id: int = ormar.Integer(primary_key=True)
            name: str = ormar.String(max_length=100, nullable=True)
            year: Optional[int] = ormar.Integer(nullable=False)


        # OrmarAnnotationNullabilityWarning: Model Album: the annotation of
        # fields name says not None but the field is nullable, and the
        # annotation of fields year says Optional but the field is NOT NULL.
        # Make them agree: ...

    :param attrs: namespace of the class being constructed
    :type attrs: dict
    :param model_fields: ormar fields of the model, including inherited ones
    :type model_fields: dict[str, BaseField]
    :param model_name: name of the model class
    :type model_name: str
    :return: None
    :rtype: None
    """
    ormar_config = attrs["ormar_config"]
    if ormar_config.abstract or ormar_config.proxy:
        return
    bare_names = [
        name
        for name, field in model_fields.items()
        if is_bare_but_nullable(field=field)
    ]
    optional_names = [
        name
        for name, field in model_fields.items()
        if is_optional_but_not_null(field=field)
    ]
    if not bare_names and not optional_names:
        return
    warnings.warn(
        OrmarAnnotationNullabilityWarning(
            get_annotation_nullability_message(
                model_name=model_name,
                bare_names=bare_names,
                optional_names=optional_names,
            )
        ),
        stacklevel=3,
    )


def get_annotation_nullability_message(
    model_name: str, bare_names: list[str], optional_names: list[str]
) -> str:
    """
    Builds the message of ``OrmarAnnotationNullabilityWarning``, with a
    clause for each kind of disagreement that has fields.

    Example::

        get_annotation_nullability_message(
            model_name="Album", bare_names=["name"], optional_names=[]
        )
        # "Model Album: the annotation of fields name says not None but the
        # field is nullable. Make them agree: change the annotation, or pass
        # nullable= to the field (sql_nullable= sets the column only)."

    :param model_name: name of the model class
    :type model_name: str
    :param bare_names: nullable fields annotated without None
    :type bare_names: list[str]
    :param optional_names: NOT NULL fields annotated as Optional
    :type optional_names: list[str]
    :return: warning message
    :rtype: str
    """
    clauses = []
    if bare_names:
        clauses.append(
            f"the annotation of fields {', '.join(bare_names)} says not None "
            f"but the field is nullable"
        )
    if optional_names:
        clauses.append(
            f"the annotation of fields {', '.join(optional_names)} says "
            f"Optional but the field is NOT NULL"
        )
    return (
        f"Model {model_name}: {', and '.join(clauses)}. Make them agree: change "
        f"the annotation, or pass nullable= to the field (sql_nullable= sets the "
        f"column only)."
    )


def set_relation_pydantic_field(model: type["Model"], field: BaseField) -> None:
    """
    Sets the pydantic field of a relation built after the model itself: a
    foreign key or many to many whose ForwardRef was just evaluated, or a
    foreign key added to a through model. The field gets what the model
    gets for a relation declared with a concrete model, so it validates a
    key, a dict of the key, a key-only model or the related model (a list of
    them for a many to many), with the same JSON schema.

    :param model: model that holds the relation
    :type model: Model class
    :param field: relation with its target evaluated
    :type field: BaseField
    """
    model.model_fields[field.name] = FieldInfo.from_annotated_attribute(
        annotation=get_field_annotation(field=field), default=field
    )
    mark_for_rebuild(model=model)


def get_field_annotation(field: BaseField) -> Any:
    """
    Returns the pydantic annotation of an ormar field: the overwritten pydantic
    type if one was given (a ``Literal`` annotation included), otherwise the
    field type, Optional when nullable.

    Example::

        fields = Album.ormar_config.model_fields
        # status: Literal["draft", "published"] = ormar.String(max_length=10)
        get_field_annotation(field=fields["status"])
        # Literal["draft", "published"]
        # stars: Optional[Literal[1, 2, 3]] = ormar.Integer(nullable=True)
        get_field_annotation(field=fields["stars"])  # Optional[Literal[1, 2, 3]]
        # name: str = ormar.String(max_length=10)
        get_field_annotation(field=fields["name"])  # str

    :param field: ormar field
    :type field: BaseField
    :return: annotation used by pydantic
    :rtype: Any
    """
    annotation = field.__pydantic_type__ or field.__type__
    return Optional[annotation] if field.nullable else annotation


def apply_not_null_defaults(attrs: dict, model_fields: dict) -> dict:
    """
    Makes fields with a simple literal default NOT NULL and non-Optional,
    unless nullable was set explicitly on the field or
    ``ormar_config.not_null_defaults`` is False. Abstract and proxy models are
    skipped, the rule runs for each concrete model with its own config.

    Changed fields are copies, so fields shared with parent classes stay
    untouched, and they are put in the class namespace so that pydantic builds
    them with the new annotation. Called by the metaclass while the
    model class is built.

    Example::

        # with not_null_defaults=False in the config nothing changes
        class Album(ormar.Model):
            ormar_config = base_ormar_config.copy()

            id: int = ormar.Integer(primary_key=True)
            # becomes nullable=False, a NOT NULL column, annotation int
            rank: int = ormar.Integer(default=0)
            # nullable given explicitly: stays NULL, annotation Optional[int]
            plays: Optional[int] = ormar.Integer(default=0, nullable=True)

    :param attrs: namespace of the class being constructed
    :type attrs: dict
    :param model_fields: ormar fields of the model, including inherited ones
    :type model_fields: dict[str, BaseField]
    :return: model fields with the changed fields replaced
    :rtype: dict[str, BaseField]
    """
    ormar_config = attrs["ormar_config"]
    if (
        ormar_config.abstract
        or ormar_config.proxy
        or ormar_config.not_null_defaults is False
    ):
        return model_fields
    literal_fields = {
        field_name: field
        for field_name, field in model_fields.items()
        if not field.nullable_explicit
        and field.get_literal_server_default() is not None
    }
    if not literal_fields:
        return model_fields
    updated_fields = dict(model_fields)
    for field_name, literal_field in literal_fields.items():
        field = copy.copy(literal_field)
        field.nullable = False
        if not field.sql_nullable_explicit:
            field.sql_nullable = False
        updated_fields[field_name] = field
        attrs[field_name] = field
        attrs["__annotations__"][field_name] = get_field_annotation(field=field)
    return updated_fields


def merge_or_generate_pydantic_config(attrs: dict, name: str) -> None:
    """
    Checks if the user provided pydantic Config,
    and if he did merges it with the default one.

    Updates the attrs in place with a new config.

    :rtype: None
    """
    default_config = get_pydantic_base_orm_config()
    if "model_config" in attrs:
        provided_config = attrs["model_config"]
        if not isinstance(provided_config, dict):
            raise ModelDefinitionError(
                f"Config provided for class {name} has to be a dictionary."
            )

        config = {**default_config, **provided_config}
        attrs["model_config"] = config
    else:
        attrs["model_config"] = default_config


def get_pydantic_base_orm_config() -> pydantic.ConfigDict:
    """
    Returns empty pydantic Config with orm_mode set to True.

    :return: empty default config with orm_mode set.
    :rtype: pydantic Config
    """

    return ConfigDict(validate_assignment=True, ser_json_bytes="base64")


def get_potential_fields(attrs: Union[dict, MappingProxyType]) -> dict:
    """
    Gets all the fields in current class namespace that are Fields.

    :param attrs: current class namespace
    :type attrs: dict
    :return: extracted fields that are ormar Fields
    :rtype: dict
    """
    return {
        k: v
        for k, v in attrs.items()
        if (
            (isinstance(v, type) and issubclass(v, BaseField))
            or isinstance(v, BaseField)
        )
    }


def extract_pk_value(value: Any, fields: tuple[str, ...]) -> Any:
    """
    Reduce a related model, its dict representation or a bare key to the
    value representing it in flattened output: the value of its single key
    field, or a dict of its key fields when there are several (a key tuple is
    turned into that dict).

    Used as a before-validator on fields generated by ``get_pydantic`` with
    ``flatten_fields`` / ``flatten_all``, so both request payloads (bare key)
    and dumped ormar models (nested dict or model instance) validate against
    the flattened type.

    :param value: related model instance, dict or key value
    :type value: Any
    :param fields: fields representing the related model (``flat_fields()``)
    :type fields: tuple[str, ...]
    :return: flattened value, or the original value if it cannot be reduced
    :rtype: Any
    """
    if len(fields) > 1:
        if isinstance(value, pydantic.BaseModel):
            return {field: getattr(value, field, None) for field in fields}
        if isinstance(value, dict):
            return {field: value[field] for field in fields if field in value}
        if not isinstance(value, (tuple, list)) or len(value) != len(fields):
            raise ValueError(
                f"Expected a key of {len(fields)} values {list(fields)}, got {value!r}."
            )
        return dict(zip(fields, value))
    (pkname,) = fields
    if isinstance(value, dict):
        return value.get(pkname, value)
    if isinstance(value, pydantic.BaseModel):
        return getattr(value, pkname, value)
    return value
