"""
Conversion of keys given by a user for a relation to the types of the columns
the relation references.
"""

from dataclasses import dataclass
from functools import cached_property, lru_cache
from typing import TYPE_CHECKING, Any

from ormar.fields.key_only import key_dict_type, type_adapter
from ormar.fields.link import (
    ColumnReader,
    column_python_type,
    column_value,
    field_reader,
    flat_field_from_columns,
    relation_keys,
)

if TYPE_CHECKING:  # pragma: no cover
    from ormar.models import Model


@dataclass(frozen=True)
class KeyConverter:
    """
    Converts the values of the fields a relation references to the types of
    their columns: ``"1"`` becomes ``1`` for an integer column, a string
    becomes a ``UUID``, a date or an enum member. Only the column types are
    used, so validators of the related models don't run.

    :ivar target: model the relation leads to
    :ivar fields: fields of the target the relation references
    """

    target: type["Model"]
    fields: tuple[str, ...]

    @cached_property
    def typed_readers(self) -> tuple[tuple[ColumnReader, Any], ...]:
        """
        :return: a reader and the python type of every column of every
            referenced field; a column two fields share is read from both
        :rtype: tuple[tuple[ColumnReader, Any], ...]
        """
        model_fields = self.target.ormar_config.model_fields
        return tuple(
            (
                field_reader(name=name, field=model_fields[name], column=column),
                column_python_type(model=self.target, column=column),
            )
            for name in self.fields
            for column in model_fields[name].column_aliases()
        )

    def is_typed(self, values: dict[str, Any]) -> bool:
        """
        Tells if each value has exactly the type of its column, so there is
        nothing to convert.

        Example::

            # Membership's key: tenant_id (integer), login (string)
            converter = KeyConverter(target=Membership, fields=("tenant_id", "login"))
            converter.is_typed(values={"tenant_id": 1, "login": "alice"})  # True
            converter.is_typed(values={"tenant_id": "1", "login": "alice"})  # False

        :param values: values by field name
        :type values: dict[str, Any]
        :return: whether the values have the types of the columns
        :rtype: bool
        """
        for read, python_type in self.typed_readers:
            if read(values).__class__ is not python_type:
                return False
        return True

    def convert(self, values: dict[str, Any]) -> dict[str, Any]:
        """
        Converts the values of the referenced fields. Other values in the
        dictionary stay as given, and the passed dictionary is not modified. A
        key with a missing part names no row and is returned as given.

        Example::

            # Membership's key: tenant_id (integer), login (string)
            converter = KeyConverter(target=Membership, fields=("tenant_id", "login"))
            converter.convert(values={"tenant_id": "1", "login": "alice"})
            # {"tenant_id": 1, "login": "alice"}

            converter.convert(values={"tenant_id": "x", "login": "alice"})
            # pydantic ValidationError: tenant_id is not an integer

            converter.convert(values={"tenant_id": None, "login": "alice"})
            # {"tenant_id": None, "login": "alice"}

        :param values: values by field name, a relation by its key or as a model
        :type values: dict[str, Any]
        :raises ValidationError: if a value does not fit the type of its column
        :return: the values with the referenced fields converted
        :rtype: dict[str, Any]
        """
        if self.is_typed(values=values):
            return values
        model_fields = self.target.ormar_config.model_fields
        columns = {
            column: column_value(model=self.target, data=values, column=column)
            for name in self.fields
            for column in model_fields[name].column_aliases()
        }
        if None in columns.values():
            return values
        key_type = key_dict_type(target=self.target, fields=self.fields)
        typed = type_adapter(python_type=key_type).validate_python(
            {
                name: flat_field_from_columns(
                    model=self.target, field=name, values=columns
                )
                for name in self.fields
            }
        )
        keys = relation_keys(model=self.target, fields=self.fields, values=typed)
        return {**values, **typed, **keys}


@lru_cache(maxsize=None)
def key_converter(target: type["Model"], fields: tuple[str, ...]) -> KeyConverter:
    """
    Gives the converter of a key, built once per related model and fields.

    :param target: model a relation leads to
    :type target: type[Model]
    :param fields: fields of the target the relation references
    :type fields: tuple[str, ...]
    :return: converter of the key
    :rtype: KeyConverter
    """
    return KeyConverter(target=target, fields=fields)
