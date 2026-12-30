"""
Key-only models: instances of a related model with only the fields a relation
references (its primary key) set, built when a row holds a foreign key value
but the related model itself was not selected.
"""

import string
from dataclasses import dataclass
from functools import cached_property, lru_cache
from random import choices
from typing import TYPE_CHECKING, Any, cast

from pydantic import BaseModel, TypeAdapter, create_model
from typing_extensions import TypedDict

from ormar.fields.link import key_value

if TYPE_CHECKING:  # pragma: no cover
    from ormar.fields import ForeignKeyField
    from ormar.models import Model

# truthy value of ``__pk_only__`` that marks the placeholder of a required
# relation of a key-only model; a string, so it survives pickling
PLACEHOLDER = "placeholder"


def key_only_model_type(
    *, target: type["Model"], fields: tuple[str, ...]
) -> type[BaseModel]:
    """
    Build the pydantic model used to validate a relation value given as a
    key-only model, with one field per referenced field of the target.

    :param target: model the relation leads to
    :type target: type[Model]
    :param fields: referenced fields of the target
    :type fields: tuple[str, ...]
    :return: pydantic model holding only the referenced fields
    :rtype: type[BaseModel]
    """
    suffix = "".join(choices(string.ascii_uppercase, k=6)).lower()
    model_fields = target.ormar_config.model_fields
    definitions: dict[str, Any] = {
        field: (model_fields[field].__type__, None) for field in fields
    }
    return create_model(  # type: ignore[call-overload, no-any-return]
        f"PkOnly{target.get_name(lower=False)}{suffix}",
        __module__=target.__module__,
        **definitions,
    )


def key_only_instance(*, target: type["Model"], values: dict[str, Any]) -> "Model":
    """
    Create an instance of the target with only the given key fields set,
    skipping validation of the other fields. Required relations of the target
    get placeholder instances keyed with ``-1`` (see ``placeholder_instance``),
    except relations back to a model whose placeholder is already being built
    (a required self-reference or a cycle of required relations), which are
    left unset so the placeholders do not recurse without end.

    :param target: model to instantiate
    :type target: type[Model]
    :param values: key field values by field name
    :type values: dict[str, Any]
    :return: key-only instance of the target
    :rtype: Model
    """
    return build_key_only(target=target, values=values, models_in_chain=frozenset())


def build_key_only(
    *,
    target: type["Model"],
    values: dict[str, Any],
    models_in_chain: frozenset[type["Model"]],
) -> "Model":
    """
    Build the key-only instance of ``key_only_instance``, with placeholders
    for its required relations to models not yet in the chain.

    :param target: model to instantiate
    :type target: type[Model]
    :param values: key field values by field name
    :type values: dict[str, Any]
    :param models_in_chain: models whose instances are built higher up in
        this chain of placeholders
    :type models_in_chain: frozenset[type[Model]]
    :return: key-only instance of the target
    :rtype: Model
    """
    chain = models_in_chain | {target}
    init_dict = {
        **{
            name: placeholder_instance(target=field.to, models_in_chain=chain)
            for name, field in target.ormar_config.model_fields.items()
            if field.is_relation
            and not field.nullable
            and not field.virtual
            and name not in values
            and field.to not in chain
        },
        **values,
    }
    return cast(
        "Model", target._internal_construct(_pk_only=True, _excluded=None, **init_dict)
    )


def placeholder_instance(
    *, target: type["Model"], models_in_chain: frozenset[type["Model"]]
) -> "Model":
    """
    Build the placeholder of a required relation of a key-only model: a
    key-only instance of the target keyed with ``-1`` in every key column and
    marked with ``PLACEHOLDER`` in ``__pk_only__``, so it is never dumped as
    a related model (see ``is_placeholder``).

    :param target: model a required relation leads to
    :type target: type[Model]
    :param models_in_chain: models whose instances are built higher up in
        this chain of placeholders
    :type models_in_chain: frozenset[type[Model]]
    :return: placeholder instance of the target
    :rtype: Model
    """
    key = target.ormar_config.pk
    placeholder = build_key_only(
        target=target,
        values=key.to_dict(value=key_value(parts=(-1,) * len(key.column_aliases()))),
        models_in_chain=models_in_chain,
    )
    object.__setattr__(placeholder, "__pk_only__", PLACEHOLDER)
    return placeholder


def is_placeholder(model: Any) -> bool:
    """
    :param model: value of a relation field
    :type model: Any
    :return: whether the value is a placeholder of a required relation of a
        key-only model (see ``placeholder_instance``)
    :rtype: bool
    """
    return getattr(model, "__pk_only__", False) == PLACEHOLDER


@lru_cache(maxsize=1024)
def key_dict_type(*, target: type["Model"], fields: tuple[str, ...]) -> Any:
    """
    Build the ``TypedDict`` of a key of several fields of the target, used as
    the type of flattened relations (``{"tenant_id": 1, "number": 7}``) so
    requests are validated per field and OpenAPI lists the fields.

    :param target: model the key belongs to
    :type target: type[Model]
    :param fields: fields of the key
    :type fields: tuple[str, ...]
    :return: the typed dict class
    :rtype: Any
    """
    model_fields = target.ormar_config.model_fields
    annotations = {
        field: (
            cast("ForeignKeyField", model_fields[field]).flat_value_type()
            if model_fields[field].is_relation
            else model_fields[field].__type__
        )
        for field in fields
    }
    return cast(Any, TypedDict)(f"{target.__name__}Key", annotations)


@dataclass(frozen=True)
class KeyTypes:
    """
    Python types of the columns of a key given for a relation, used to convert
    the values a user gives: ``"1"`` becomes ``1`` for an integer column, a
    string a ``UUID``, a date or an enum member.

    Example::

        # Order's key: tenant_id (integer), code (string)
        types = KeyTypes("OrderKey", ("tenant_id", "code"), (int, str))
        types.convert(key=("1", "a"))  # (1, "a")
        types.convert(key=("x", "a"))
        # pydantic ValidationError: tenant_id is not an integer

    :ivar name: name of the key in the errors
    :ivar columns: columns of the related model, in key order
    :ivar types: python type of each column
    """

    name: str
    columns: tuple[str, ...]
    types: tuple[Any, ...]

    @cached_property
    def adapter(self) -> TypeAdapter:
        """
        Validates the values by column, so an error names the column. Built on
        the first key that needs converting.

        :return: pydantic adapter of a dict with the value of each column
        :rtype: TypeAdapter
        """
        by_column = dict(zip(self.columns, self.types))
        return TypeAdapter(cast(Any, TypedDict)(self.name, by_column))

    def fit(self, key: tuple[Any, ...]) -> bool:
        """
        Tells if each value has exactly the type of its column, so there is
        nothing to convert.

        Example::

            types = KeyTypes("OrderKey", ("tenant_id", "code"), (int, str))
            types.fit(key=(1, "a"))  # True
            types.fit(key=("1", "a"))  # False
            types.fit(key=(1,))  # False

        :param key: key value
        :type key: tuple[Any, ...]
        :return: whether the key has one value of the right type per column
        :rtype: bool
        """
        return tuple(map(type, key)) == self.types

    def convert(self, key: tuple[Any, ...]) -> tuple[Any, ...]:
        """
        Converts the values to the types of their columns. A key with a
        missing part names no row and is returned as given.

        Example::

            types = KeyTypes("OrderKey", ("tenant_id", "code"), (int, str))
            types.convert(key=("1", "a"))  # (1, "a")
            types.convert(key=("1", None))  # ("1", None)

        :param key: one value per column
        :type key: tuple[Any, ...]
        :raises ValidationError: if a value does not fit the type of its column
        :return: the key with the values converted
        :rtype: tuple[Any, ...]
        """
        if self.fit(key=key) or None in key:
            return key
        typed = self.adapter.validate_python(dict(zip(self.columns, key)))
        return tuple(typed[column] for column in self.columns)

    def convert_single(self, value: Any) -> Any:
        """
        Converts the key of one column to its type.

        Example::

            KeyTypes("AlbumKey", ("id",), (int,)).convert_single(value="1")
            # -> 1

        :param value: value of the column
        :type value: Any
        :raises ValidationError: if the value does not fit the type, or the key
            has more columns
        :return: the value converted
        :rtype: Any
        """
        column = self.columns[0]
        return self.adapter.validate_python({column: value})[column]
