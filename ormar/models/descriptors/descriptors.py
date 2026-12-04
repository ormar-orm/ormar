import base64
from typing import TYPE_CHECKING, Any, Optional, cast

from ormar.fields.parsers import decode_bytes, encode_json
from ormar.relations.relation import RELATION_TYPE_BY_KIND, RelationType
from ormar.relations.relation_manager import RelationsManager

if TYPE_CHECKING:  # pragma: no cover
    from ormar import BaseField, Model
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


def unlink_cleared_relation(instance: "Model", field: "BaseField") -> None:
    """
    Before a relation holding one model is set to ``None``, unlinks the model it
    held on both sides, so ``album.tracks`` no longer lists ``track`` after
    ``track.album = None``. Replacing the model with another one is handled
    when the new one is registered (see ``RelationsManager.add``).

    :param instance: model the value is assigned on
    :type instance: Model
    :param field: assigned relation field
    :type field: BaseField
    """
    if RELATION_TYPE_BY_KIND.get(field.kind) != RelationType.PRIMARY:
        return
    previous = cast(Optional["Model"], instance._orm.get(field.name))
    if previous is None:
        return
    if field.virtual:
        RelationsManager.remove_parent(
            item=previous, parent=instance, name=field.get_related_name()
        )
    else:
        RelationsManager.remove_parent(item=instance, parent=previous, name=field.name)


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
            unlink_cleared_relation(instance=instance, field=field)
        field.expand_relationship(value=value, child=instance)

        if not isinstance(instance.__dict__.get(self.name), list):
            instance.set_save_status(False)
