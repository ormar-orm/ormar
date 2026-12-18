import base64
from typing import TYPE_CHECKING, Any, cast

from ormar.fields.parsers import decode_bytes, encode_json
from ormar.fields.relation_kind import REVERSE_FOREIGN_KEY, REVERSE_ONE_TO_ONE
from ormar.relations.utils import referent

if TYPE_CHECKING:  # pragma: no cover
    from ormar import Model
    from ormar.fields import ForeignKeyField
    from ormar.models.primary_key import PrimaryKey


class PydanticDescriptor:
    """
    Pydantic descriptor simply delegates everything to pydantic model
    """

    def __init__(self, name: str) -> None:
        self.name = name

    def __get__(self, instance: "Model", owner: type["Model"]) -> Any:
        value = instance.__dict__.get(self.name, None)
        return value

    def __set__(self, instance: "Model", value: Any) -> None:
        instance._internal_set(self.name, value)
        instance.set_save_status(False)


class JsonDescriptor:
    """
    Json descriptor dumps/loads strings to actual data on write/read
    """

    def __init__(self, name: str) -> None:
        self.name = name

    def __get__(self, instance: "Model", owner: type["Model"]) -> Any:
        value = instance.__dict__.get(self.name, None)
        return value

    def __set__(self, instance: "Model", value: Any) -> None:
        value = encode_json(value)
        instance._internal_set(self.name, value)
        instance.set_save_status(False)


class BytesDescriptor:
    """
    Bytes descriptor converts strings to bytes on write and converts bytes to str
    if represent_as_base64_str flag is set, so the value can be dumped to json
    """

    def __init__(self, name: str) -> None:
        self.name = name

    def __get__(self, instance: "Model", owner: type["Model"]) -> Any:
        value = instance.__dict__.get(self.name, None)
        field = instance.ormar_config.model_fields[self.name]
        if (
            value is not None
            and field.represent_as_base64_str
            and not isinstance(value, str)
        ):
            value = base64.b64encode(value).decode()
        return value

    def __set__(self, instance: "Model", value: Any) -> None:
        field = instance.ormar_config.model_fields[self.name]
        if isinstance(value, str):
            value = decode_bytes(
                value=value, represent_as_string=field.represent_as_base64_str
            )
        instance._internal_set(self.name, value)
        instance.set_save_status(False)


class PkDescriptor:
    """
    Descriptor of ``Model.pk``, reading and writing the key value through the
    model's ``PrimaryKey``.
    """

    def __init__(self, *, key: "PrimaryKey") -> None:
        """
        :param key: primary key of the model class
        :type key: PrimaryKey
        """
        self.key = key
        self.read = key.value

    def __get__(self, instance: "Model", owner: type["Model"]) -> Any:
        """
        :param instance: model instance
        :type instance: Model
        :param owner: model class
        :type owner: type[Model]
        :raises AttributeError: on class access, so the model metaclass resolves
            ``Model.pk`` to a key accessor for python-style filters
        :return: key value of the instance
        :rtype: Any
        """
        if instance is None:
            raise AttributeError("pk")
        return self.read(instance)

    def __set__(self, instance: "Model", value: Any) -> None:
        """
        Sets every key field of the instance and marks it as not saved.

        :param instance: model instance
        :type instance: Model
        :param value: new key value
        :type value: Any
        """
        instance.remember_persisted_key()
        for field_name, part in self.key.to_dict(value=value).items():
            if field_name in self.key.relation_parts:
                setattr(instance, field_name, part)
            else:
                instance._internal_set(name=field_name, value=part)
        instance.set_save_status(False)


REVERSE_KINDS = (REVERSE_FOREIGN_KEY, REVERSE_ONE_TO_ONE)
"""Kinds of the relations whose children hold the foreign key to the owner."""


class RelationDescriptor:
    """
    Relation descriptor expands the relation to initialize the related model
    before setting it to __dict__. Note that expanding also registers the
    related model in RelationManager.
    """

    def __init__(self, name: str) -> None:
        self.name = name

    def __get__(self, instance: "Model", owner: type["Model"]) -> Any:
        if self.name in instance._orm:
            return instance._orm.get(self.name)  # type: ignore
        return None  # pragma no cover

    def __set__(self, instance: "Model", value: Any) -> None:
        field = instance.ormar_config.model_fields[self.name]
        if value is None:
            instance._orm.detach(name=self.name)
        moved = (
            self._moved_children(
                instance=instance, field=cast("ForeignKeyField", field), value=value
            )
            if field.kind in REVERSE_KINDS
            else ()
        )
        field.expand_relationship(value=value, child=instance)
        # the foreign key of a child given to its parent changes: the child
        # is saved again, as after ``track.album = album``
        for child in moved:
            child.set_save_status(False)

        if not isinstance(instance.__dict__.get(self.name), list):
            instance.set_save_status(False)

    @staticmethod
    def _moved_children(
        instance: "Model", field: "ForeignKeyField", value: Any
    ) -> list["Model"]:
        """
        :param instance: parent given the children of a reverse relation
        :type instance: Model
        :param field: the reverse relation field of the parent
        :type field: ForeignKeyField
        :param value: the children, or one child, given to the parent
        :type value: Any
        :return: the given child models whose foreign key does not hold the
            row of the parent yet, so setting the relation changes it
        :rtype: list[Model]
        """
        foreign_key = cast(
            "ForeignKeyField",
            field.to.ormar_config.model_fields[field.get_related_name()],
        )
        link = foreign_key.link
        parent_values = link.values_for(related=instance)
        keyed = None not in parent_values.values()
        children = value if isinstance(value, list) else [value]
        moved = []
        for child in children:
            if not isinstance(child, field.to):
                continue
            parent = getattr(child, foreign_key.name)
            if referent(value=parent) is not instance and (
                not keyed or link.values_for(related=parent) != parent_values
            ):
                moved.append(child)
        return moved
