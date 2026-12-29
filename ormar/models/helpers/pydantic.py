import copy
import sys
import types
import typing
import warnings
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, ForwardRef, Optional, Union, cast

import pydantic
import sqlalchemy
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


LITERAL_VALUE_TYPES = {str: str, int: int}
"""Python types of the fields that take a ``Literal`` annotation, with the
type its values have to be of."""


def takes_literal(field: BaseField) -> bool:
    """
    Tells if a ``Literal`` annotation of the field is kept: the field is a
    string or integer one, stored in a string or integer column, and has no
    explicit ``overwrite_pydantic_type``.

    Example::

        fields = Album.ormar_config.model_fields
        takes_literal(field=fields["status"])  # ormar.String(max_length=10)
        # -> True

        takes_literal(field=fields["price"])  # ormar.Float()
        # -> False

    :param field: ormar field
    :type field: BaseField
    :return: whether the field takes a ``Literal`` annotation
    :rtype: bool
    """
    return (
        field.__type__ in LITERAL_VALUE_TYPES
        and not field.is_relation
        and not field.pydantic_type_explicit
        and isinstance(field.column_type, (sqlalchemy.String, sqlalchemy.Integer))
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
    value_type = LITERAL_VALUE_TYPES[field.__type__]
    if type(value) is bool or not isinstance(value, value_type):
        return False
    max_length = getattr(field, "max_length", None)
    return max_length is None or len(cast(str, value)) <= max_length


def plain_value(value: Any) -> Any:
    """
    Gives the string or integer a member of a ``str`` or ``int`` enum is stored
    as, so the model, its rows and the CHECK all hold the same plain values.

    Example::

        plain_value(value=Priority.HIGH)  # class Priority(enum.IntEnum): HIGH = 2
        # -> 2

        plain_value(value="draft")
        # -> "draft"

    :param value: string or integer value of a ``Literal`` annotation
    :type value: Any
    :return: the value as a plain ``str`` or ``int``
    :rtype: Any
    """
    return str.__str__(value) if isinstance(value, str) else int(value)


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
    if typing.get_origin(literal) is not typing.Literal or not takes_literal(
        field=field
    ):
        return
    given = typing.get_args(literal)
    if not all(fits_field(field=field, value=value) for value in given):
        raise ModelDefinitionError(
            f"Literal annotation of field {field.name} has values {given!r} that "
            f"do not fit the field: a string field takes str values up to its "
            f"max_length, an integer field takes int values."
        )
    values = tuple(dict.fromkeys(plain_value(value=value) for value in given))
    if default_outside(field=field, values=values):
        raise ModelDefinitionError(
            f"The default of field {field.name} is not one of the values of its "
            f"Literal annotation: {values!r}."
        )
    field.checked_values = values
    field.__pydantic_type__ = typing.Literal[values]  # type: ignore[assignment]


def split_annotation(annotation: Any) -> tuple[Any, Optional[bool]]:
    """
    Splits an annotation into its core type and whether it accepts None:
    ``Optional[T]``, ``T | None``, ``Union[T, None]`` and a ``Literal`` with
    ``None`` among its values give ``(T, True)``, ``Annotated`` is stripped,
    other types give ``(annotation, False)``. When the annotation says nothing
    (missing, ``Any``, a type variable or a name that is
    not defined yet) the second value is None.

    Example::

        split_annotation(annotation=Optional[int])  # (int, True)
        split_annotation(annotation=int | None)  # (int, True)
        split_annotation(annotation=Annotated[Optional[str], "x"])  # (str, True)
        split_annotation(annotation=Literal["a", None])  # (Literal["a"], True)
        split_annotation(annotation=int)  # (int, False)
        split_annotation(annotation=Union[int, str])  # (Union[int, str], False)
        split_annotation(annotation=Any)  # (Any, None)

    :param annotation: resolved annotation of a field
    :type annotation: Any
    :return: core type and whether None is allowed (None when unknown)
    :rtype: tuple[Any, Optional[bool]]
    """
    if annotation is None or annotation is Any or annotation is object:
        return annotation, None
    if isinstance(annotation, (typing.TypeVar, ForwardRef, str)):
        return annotation, None
    origin = typing.get_origin(annotation)
    if origin is typing.Annotated:
        return split_annotation(annotation=typing.get_args(annotation)[0])
    if origin is typing.Literal:
        values = typing.get_args(annotation)
        given = tuple(value for value in values if value is not None)
        core = typing.Literal[given] if given else annotation
        return core, len(given) < len(values)
    if origin in (Union, types.UnionType):
        members = [arg for arg in typing.get_args(annotation) if arg is not type(None)]
        splits = [split_annotation(annotation=member) for member in members]
        core = splits[0][0] if len(splits) == 1 else annotation
        has_none = len(members) < len(typing.get_args(annotation))
        return core, has_none or any(allows_none for _, allows_none in splits)
    return annotation, False


def only_server_default(field: BaseField) -> bool:
    """
    Tells if a field is nullable only because the database fills it: it has a
    ``server_default``, no other default and no explicit ``nullable``. Such a
    field may be annotated without ``None``.

    Example::

        # created: datetime = ormar.DateTime(server_default=func.now())
        only_server_default(field=Album.ormar_config.model_fields["created"])
        # -> True

        # name: str = ormar.String(max_length=100, nullable=True)
        only_server_default(field=Album.ormar_config.model_fields["name"])
        # -> False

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


def annotation_disagrees(field: BaseField) -> Optional[bool]:
    """
    Compares the annotation of a field with its nullability. Primary keys,
    many to many and reverse relations, fields without a readable annotation
    and fields whose only default is a server default are not compared (the
    database fills the latter, so they are not None once saved).

    Example::

        class Album(ormar.Model):
            ormar_config = base_ormar_config.copy()

            id: int = ormar.Integer(primary_key=True)
            name: str = ormar.String(max_length=100, nullable=True)
            year: Optional[int] = ormar.Integer(nullable=False)
            note: Optional[str] = ormar.String(max_length=10, nullable=True)


        fields = Album.ormar_config.model_fields
        annotation_disagrees(field=fields["name"])  # False
        annotation_disagrees(field=fields["year"])  # True
        annotation_disagrees(field=fields["note"])  # None, they agree
        annotation_disagrees(field=fields["id"])  # None, primary key

    :param field: ormar field of a concrete model
    :type field: BaseField
    :return: True when the annotation allows None but the field is NOT NULL,
        False when it does not but the field is nullable, None when they agree
    :rtype: Optional[bool]
    """
    if field.primary_key or field.virtual or field.is_multi:
        return None
    _, allows_none = split_annotation(annotation=field.declared_annotation)
    if allows_none is None or allows_none == field.nullable:
        return None
    if not allows_none and only_server_default(field=field):
        return None
    return allows_none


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
    disagreements = {
        field_name: annotation_disagrees(field=field)
        for field_name, field in model_fields.items()
    }
    bare_names = [name for name, value in disagreements.items() if value is False]
    optional_names = [name for name, value in disagreements.items() if value]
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
    annotation = (
        field.__pydantic_type__
        if field.__pydantic_type__ is not None
        and field.__type__ != field.__pydantic_type__
        else field.__type__
    )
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
    updated_fields = dict(model_fields)
    for field_name, field in model_fields.items():
        if field.nullable_explicit or field.get_literal_server_default() is None:
            continue
        not_null_field = copy.copy(field)
        not_null_field.nullable = False
        if not not_null_field.sql_nullable_explicit:
            not_null_field.sql_nullable = False
        updated_fields[field_name] = not_null_field
        attrs[field_name] = not_null_field
        attrs["__annotations__"][field_name] = get_field_annotation(
            field=not_null_field
        )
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
