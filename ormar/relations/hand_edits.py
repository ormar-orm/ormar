from enum import Enum
from typing import Any, NamedTuple, Optional
from weakref import ProxyTypes
from weakref import proxy as weak_proxy

from ormar.relations.utils import referent


class HandRemoval(NamedTuple):
    """
    A model removed from a relation list by hand: its entry as the list held
    it, and whether the model was linked to the owner then. A weak entry
    keeps the key of the row and the database key of the model too, so a
    model dropped since is still unlinked by its key.
    """

    entry: Any
    linked: bool
    row_key: Optional[int] = None
    pk: Any = None


class HandAddition(NamedTuple):
    """
    A model put into a relation list by hand: a weak reference to it, as the
    list holds it as long as it is listed, and the values of its foreign key
    to the owner's model when it was put there (None for many to many lists),
    so a later explicit move wins.
    """

    entry: Any
    parent_values: Optional[dict[str, Any]]


class HandAction(Enum):
    """What ``save_related()`` does with one edit made to a list by hand."""

    KEEP = "keep"
    """nothing: the edit is overtaken, e.g. the child moved since"""
    UNLINK = "unlink"
    """unlink the stored child in the database and in memory"""
    UNLINK_IN_MEMORY = "unlink_in_memory"
    """unlink a child that has no database row in memory only"""
    UNLINK_BY_KEY = "unlink_by_key"
    """unlink the row of a dropped child by its key"""
    LINK = "link"
    """link the child put into the list"""


class PlannedHandEdit(NamedTuple):
    """
    What ``save_related()`` does with one edit made to a list by hand,
    decided before it writes anything.
    """

    key: int
    """key of the edit in the record"""
    action: HandAction
    entry: Any
    """entry of the model, as the record holds it"""
    pk: Any
    """database key of a dropped model, for ``UNLINK_BY_KEY``"""
    added: bool
    """whether the model was put into the list, not removed from it"""


class HandEdits:
    """
    Models removed from and put into the list of a reverse or many to many
    relation by hand, waiting for ``save_related()`` to unlink or link them in
    the database (see ``RelationProxy.plan_hand_edits``).

    Only the last change of each model is kept, by the id of the model: a
    model put back after it was removed is linked, one removed after it was
    put there is unlinked when it was linked to the owner, and
    ``save_related()`` skips a model that is linked or unlinked already.

    A removed model is kept as the list held it: a strong entry stays strong,
    so the model and its id live on until the owner is saved or the list is
    loaded again, and a weak one stays weak. An added model is referred to
    weakly, as the list holds it while it is listed. A weak record matches
    only while its entry points at the model, as the id of a dropped model is
    reused.
    """

    __slots__ = ("added", "removed")

    def __init__(self) -> None:
        self.added: dict[int, HandAddition] = {}
        self.removed: dict[int, HandRemoval] = {}

    def __bool__(self) -> bool:
        """
        :return: whether any model waits to be linked or unlinked
        :rtype: bool
        """
        return bool(self.added or self.removed)

    def note_added(
        self, model: Any, entry: Any, parent_values: Optional[dict[str, Any]]
    ) -> None:
        """
        Records ``model`` put into the list by hand, in place of its removal.

        :param model: the model itself
        :type model: Any
        :param entry: entry of the model in the list
        :type entry: Any
        :param parent_values: values of its foreign key to the owner's model
        :type parent_values: Optional[dict[str, Any]]
        """
        key = id(model)
        removal = self.removed.get(key)
        if removal is not None and referent(value=removal.entry) is model:
            del self.removed[key]
        self.added[key] = HandAddition(
            entry=entry if type(entry) in ProxyTypes else weak_proxy(model),
            parent_values=parent_values,
        )

    def note_removed(self, model: Any, entry: Any, linked: bool) -> None:
        """
        Records ``model`` removed from the list by hand, in place of its
        addition.

        :param model: the model itself
        :type model: Any
        :param entry: entry of the model the list held
        :type entry: Any
        :param linked: whether the model was linked to the owner
        :type linked: bool
        """
        key = id(model)
        addition = self.added.get(key)
        if addition is not None and referent(value=addition.entry) is model:
            del self.added[key]
        if type(entry) in ProxyTypes:
            self.removed[key] = HandRemoval(
                entry=entry,
                linked=linked,
                row_key=model.__hash__(),
                pk=model.persisted_key if model.persisted else None,
            )
        else:
            self.removed[key] = HandRemoval(entry=entry, linked=linked)

    def take_held_removal(self, model: Any) -> bool:
        """
        Drops the record of ``model`` removed from the list by hand, when the
        record holds the model itself, as its relation lists it again.

        :param model: the model itself
        :type model: Any
        :return: whether the record held ``model``, so the list holds it now
        :rtype: bool
        """
        removal = self.removed.get(id(model))
        if removal is None or removal.entry is not model:
            return False
        del self.removed[id(model)]
        return True


class HandEditsPlan(NamedTuple):
    """The record of a list and the planned action of each of its edits."""

    record: HandEdits
    edits: list[PlannedHandEdit]
