from typing import Any, Optional

from ormar.relations.utils import referent

DROP_PENDING_AFTER = 16
"""
Number of entries waiting to leave a list of a reverse relation past which,
when they are also more than half of the list, adding a child drops them first,
so children moving in and out without a read in between do not grow the list
without bound.
"""


class PendingEntries:
    """
    Entries of a ``RelationProxy`` that leave the list on the next read of its
    relation (see ``Relation._drop_pending``): entries of children that moved
    to another parent or to ``None``, and dead weak references.

    The entry of a moved child is recorded with its position, by the id of the
    model. A weak entry does not keep its model alive, so the id can be reused
    by a new model: a record only matches while its entry still points at the
    model, and every entry of a recorded model leaves with it.

    Dead weak references are not recorded, as their models have no id to key
    them by: the list is checked for them on the read once one is seen.
    """

    __slots__ = ("_moved", "_leaving", "_may_have_dead")

    def __init__(self) -> None:
        self._moved: dict[int, tuple[Any, int]] = {}
        self._leaving = 0
        self._may_have_dead = False

    def __bool__(self) -> bool:
        """
        :return: whether any entry waits to leave the list
        :rtype: bool
        """
        return bool(self._leaving or self._may_have_dead)

    def add(self, model: Any, entry: Any, position: int) -> None:
        """
        Records ``entry`` of ``model``, a child that moved out, listed at
        ``position``.

        A record of another entry under the same id belongs to a dead model
        whose id the child reuses (or to a second entry of the child, listed by
        hand): that entry is left to the check for dead weak references.

        :param model: the moved child itself, not a weak proxy
        :type model: Any
        :param entry: entry of the moved child, the model or a weak proxy to it
        :type entry: Any
        :param position: position of the entry in the list
        :type position: int
        """
        key = id(model)
        previous = self._moved.get(key)
        if previous is not None and previous[0] is not entry:
            self._may_have_dead = True
        self._moved[key] = (entry, position)
        self._leaving += 1

    def add_dead(self) -> None:
        """
        Notes that the list holds a dead weak reference, so the next read
        checks every entry.
        """
        self._may_have_dead = True

    def take(self, model: Any) -> Optional[tuple[Any, int]]:
        """
        Cancels the record of ``model`` coming back before its entry left the
        list.

        :param model: the model itself, not a weak proxy
        :type model: Any
        :return: the entry of ``model`` and its position when it moved out, or
            None when it has no record
        :rtype: Optional[tuple[Any, int]]
        """
        record = self._moved.get(id(model))
        if record is None or referent(value=record[0]) is not model:
            return None
        del self._moved[id(model)]
        self._leaving -= 1
        return record

    def keeps(self, entry: Any) -> bool:
        """
        :param entry: entry of the list, a model or a weak proxy to one
        :type entry: Any
        :return: whether ``entry`` stays in the list on the next read: it is
            not dead and its model has no record
        :rtype: bool
        """
        model = referent(value=entry)
        if model is None:
            return False
        record = self._moved.get(id(model))
        return record is None or referent(value=record[0]) is not model

    def fill_most_of(self, listed: int) -> bool:
        """
        :param listed: number of entries in the list
        :type listed: int
        :return: whether, by an approximate count (a dead entry counts only
            while it is recorded), more than ``DROP_PENDING_AFTER`` entries wait
            to leave and they are more than half of the list
        :rtype: bool
        """
        return self._leaving > DROP_PENDING_AFTER and self._leaving * 2 > listed
