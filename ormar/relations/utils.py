from typing import TYPE_CHECKING, Any
from weakref import ProxyTypes, proxy

from ormar.fields.foreign_key import ForeignKeyField

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model


def is_proxy(value: Any) -> bool:
    """
    :param value: a related model, or a weak proxy to one
    :type value: Any
    :return: whether the value is a weak proxy
    :rtype: bool
    """
    return isinstance(value, ProxyTypes)


def referent(value: Any) -> Any:
    """
    :param value: a related model, or a weak proxy to one
    :type value: Any
    :return: the model itself, the model a live proxy points to, or None for a
        proxy to a model that no longer exists
    :rtype: Any
    """
    try:
        return value.__repr__.__self__
    except ReferenceError:
        return None


def is_dead_proxy(value: Any) -> bool:
    """
    :param value: a related model, or a weak proxy to one
    :type value: Any
    :return: whether the value is a weak proxy to a model that no longer exists
    :rtype: bool
    """
    return is_proxy(value) and referent(value) is None


def is_replaceable_entry(entry: Any, child: Any) -> bool:
    """
    Checks if a listed entry of a relation can be replaced with the child
    that matched it: a dead weak proxy (its model no longer exists), or a weak
    proxy to this very child when the child itself is a strong reference.

    :param entry: model or weak proxy listed in the relation
    :type entry: Any
    :param child: model, or weak proxy to one, being added to the relation
    :type child: Any
    :return: whether the entry should be replaced with the child
    :rtype: bool
    """
    if not is_proxy(entry):
        return False
    listed_model = referent(entry)
    return listed_model is None or (not is_proxy(child) and listed_model is child)


def get_relations_sides_and_names(
    to_field: ForeignKeyField, parent: "Model", child: "Model"
) -> tuple["Model", "Model", str, str]:
    """
    Determines the names of child and parent relations names, as well as
    changes one of the sides of the relation into weakref.proxy to model.

    :param to_field: field with relation definition
    :type to_field: ForeignKeyField
    :param parent: parent model
    :type parent: Model
    :param child: child model
    :type child: Model
    :return: parent, child, child_name, to_name
    :rtype: tuple["Model", "Model", str, str]
    """
    to_name = to_field.name
    child_name = to_field.get_related_name()
    if to_field.virtual:
        child_name, to_name = to_name, child_name
        child, parent = parent, proxy(child)
    else:
        child = proxy(child)
    return parent, child, child_name, to_name
