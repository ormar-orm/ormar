from typing import Any, NamedTuple, Optional
from weakref import proxy as weak_proxy

from ormar.relations.utils import referent


class HandRemoval(NamedTuple):
    """
    A model removed from a relation list by hand: a weak reference to it, and
    the key of its row and its database key when it was removed, so a model
    dropped since is still unlinked by its key.
    """

    entry: Any
    row_key: int
    pk: Any


class HandAddition(NamedTuple):
    """
    A model put into a relation list by hand: a weak reference to it, and the
    values of its foreign key to the owner's model when it was put there (None
    for many to many lists), so a later explicit move wins.
    """

    entry: Any
    parent_values: Optional[dict[str, Any]]


class HandEdits:
    """
    Models removed from and put into the list of a reverse or many to many
    relation by hand, waiting for ``save_related()`` to unlink or link them in
    the database (see ``RelationProxy.save_hand_edits``).

    Only the last change of each model is kept, by the id of the model: a
    model put back after it was removed is linked, one removed after it was
    put there is unlinked, and ``save_related()`` skips a model that is linked
    or unlinked already. A record matches only while its entry still points
    at the model, as a weak entry does not keep the id from being reused.

    Models are referred to weakly, so the record keeps no model alive: a
    model removed by hand and dropped is freed, and its row is unlinked by key.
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

    def note_added(self, model: Any, parent_values: Optional[dict[str, Any]]) -> None:
        """
        Records ``model`` put into the list by hand, in place of its removal.

        :param model: the model itself
        :type model: Any
        :param parent_values: values of its foreign key to the owner's model
        :type parent_values: Optional[dict[str, Any]]
        """
        key = id(model)
        removal = self.removed.get(key)
        if removal is not None and referent(value=removal.entry) is model:
            del self.removed[key]
        self.added[key] = HandAddition(
            entry=weak_proxy(model), parent_values=parent_values
        )

    def note_removed(self, model: Any) -> None:
        """
        Records ``model`` removed from the list by hand, in place of its
        addition.

        :param model: the model itself
        :type model: Any
        """
        key = id(model)
        addition = self.added.get(key)
        if addition is not None and referent(value=addition.entry) is model:
            del self.added[key]
        self.removed[key] = HandRemoval(
            entry=weak_proxy(model),
            row_key=model.__hash__(),
            pk=model.persisted_key if model.persisted else None,
        )
