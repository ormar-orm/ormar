from typing import Any
from weakref import ProxyTypes

from ormar.exceptions import ModelPersistenceError


def is_proxy(value: Any) -> bool:
    """
    :param value: a related model, or a weak proxy to one
    :type value: Any
    :return: whether the value is a weak proxy
    :rtype: bool
    """
    return type(value) in ProxyTypes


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


def is_replaceable_entry(entry: Any, child: Any, weak: bool) -> bool:
    """
    Checks if a weak proxy listed in a relation can be replaced with the child
    that matched it: a dead proxy (its model no longer exists), or a proxy to
    this very child when the child is added as a strong reference.

    :param entry: weak proxy listed in the relation
    :type entry: Any
    :param child: model being added to the relation
    :type child: Any
    :param weak: whether the child is added through a weak entry
    :type weak: bool
    :return: whether the entry should be replaced with the child
    :rtype: bool
    """
    listed_model = referent(entry)
    return listed_model is None or (not weak and listed_model is child)


def is_same_model(stored: Any, model: Any) -> bool:
    """
    Checks identity of a model held by a relation, seeing through weak proxies.

    :param stored: a related model, or a weak proxy to one, held by a relation
    :type stored: Any
    :param model: model to look for
    :type model: Any
    :return: whether ``stored`` is ``model`` itself, not only a model with
        the same key
    :rtype: bool
    """
    return referent(stored) is model


def required_key_error(
    children: str, owner_name: str, field_name: str
) -> ModelPersistenceError:
    """
    Builds the error raised before children with a required (not nullable)
    foreign key would be unlinked and kept, by ``remove()``, ``clear()`` or
    ``save_related()``; nothing is written when it is raised.

    Example::

        required_key_error(children="book 1", owner_name="album", field_name="author")
        # -> ModelPersistenceError("Cannot unlink book 1 from album: the foreign
        #    key 'author' is required, so it cannot be set to None. Delete it
        #    (keep_reversed=False) or move it to another album.")

    :param children: the children that would be unlinked, e.g. ``book 1``
    :type children: str
    :param owner_name: name of the model the children point at
    :type owner_name: str
    :param field_name: name of the children's foreign key
    :type field_name: str
    :return: the error raised before unlinking children whose foreign key is
        required, as it cannot be set to None
    :rtype: ModelPersistenceError
    """
    return ModelPersistenceError(
        f"Cannot unlink {children} from {owner_name}: the foreign key "
        f"'{field_name}' is required, so it cannot be set to None. Delete "
        f"it (keep_reversed=False) or move it to another {owner_name}."
    )
