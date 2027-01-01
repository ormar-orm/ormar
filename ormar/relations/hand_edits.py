import itertools
from enum import Enum
from typing import Any, NamedTuple, Optional
from weakref import ProxyTypes
from weakref import proxy as weak_proxy

from ormar.relations.utils import referent


class HandRemoval(NamedTuple):
    """
    A model removed from a relation list by hand: a weak reference to it,
    whether it was linked to the owner then, and the key of its row and its
    database key, so a model dropped since is still unlinked by its key.

    Example::

        album = await Album.objects.select_related(related="tracks").get()
        track = album.tracks.pop(index=0)  # the stored Track 1
        album._orm._relations["tracks"].hand_edits.removed
        # -> {id(track): HandRemoval(entry=<weakproxy to Track>, linked=True,
        #                            row_key=track.__hash__(), pk=1)}

    :ivar entry: weak proxy to the removed model
    :ivar linked: whether the model was linked to the owner when removed
    :ivar row_key: ``__hash__()`` of the model, the key of its row in the list
    :ivar pk: database key of the model, None when it has no stored row
    """

    entry: Any
    linked: bool
    row_key: int
    pk: Any


class HandAddition(NamedTuple):
    """
    A model put into a relation list by hand: a weak reference to it, as the
    list holds it as long as it is listed, and a weak reference to the parent
    its foreign key held when it was put there (None when it held none, and
    for many to many lists), so a parent given to it later wins.

    Example::

        album.tracks.append(Track(title="Three"))
        album._orm._relations["tracks"].hand_edits.added
        # -> {id(track): HandAddition(entry=<weakproxy to Track>, parent=None)}

    :ivar entry: weak proxy to the added model
    :ivar parent: weak proxy to the parent the model held then, or None
    """

    entry: Any
    parent: Any


class HandAction(Enum):
    """
    What ``save_related()`` does with one edit made to a list by hand:

    *  KEEP = nothing, the edit is overtaken, e.g. the child moved since
    *  UNLINK = unlink the stored child in the database and in memory
    *  UNLINK_IN_MEMORY = unlink a child that has no database row in memory only
    *  UNLINK_BY_KEY = unlink the row of a dropped child by its key
    *  LINK = link the child put into the list

    Example::

        track = album.tracks.pop(index=0)  # a stored track, kept alive
        album.tracks.append(Track(title="Three"))
        plan = await album.tracks.plan_hand_edits()
        [edit.action for edit in plan.edits]
        # -> [HandAction.UNLINK, HandAction.LINK]
    """

    KEEP = "keep"
    UNLINK = "unlink"
    UNLINK_IN_MEMORY = "unlink_in_memory"
    UNLINK_BY_KEY = "unlink_by_key"
    LINK = "link"


class PlannedHandEdit(NamedTuple):
    """
    What ``save_related()`` does with one edit made to a list by hand,
    decided before it writes anything (see ``RelationProxy.plan_hand_edits``).

    Example::

        track = album.tracks.pop(index=0)  # the stored Track 1
        plan = await album.tracks.plan_hand_edits()
        plan.edits
        # -> [PlannedHandEdit(key=id(track), action=HandAction.UNLINK,
        #                     entry=<weakproxy to Track>, pk=1, added=False)]

    :ivar key: key of the edit in the record
    :ivar action: what is done with the edit
    :ivar entry: entry of the model, as the record holds it
    :ivar pk: database key of a dropped model, for ``UNLINK_BY_KEY``
    :ivar added: whether the model was put into the list, not removed from it
    """

    key: int
    action: HandAction
    entry: Any
    pk: Any
    added: bool


class HandEdits:
    """
    Models removed from and put into the list of a reverse or many to many
    relation by hand, waiting for ``save_related()`` to unlink or link them in
    the database (see ``RelationProxy.plan_hand_edits``).

    Only the last change of each model is kept, by the id of the model: a
    model put back after it was removed is linked, one removed after it was
    put there is unlinked when it was linked to the owner, and
    ``save_related()`` skips a model that is linked or unlinked already.

    Models are referred to weakly, so the record keeps no model alive: a
    removed model dropped since is unlinked by its key. The id of a dropped
    model is reused by new models, so a record matches only while its entry
    points at the model, and the record of a dropped model moves to a key of
    its own when its id is taken.

    Example::

        record = HandEdits()
        bool(record)  # -> False
        record.note_added(model=tag, entry=tag, parent=None)
        record.added  # -> {id(tag): HandAddition(entry=<weakproxy>, parent=None)}
        record.note_removed(model=tag, entry=tag, linked=True)
        record.added  # -> {}, the removal replaces the addition
        record.removed  # -> {id(tag): HandRemoval(..., linked=True, ...)}
    """

    __slots__ = ("added", "removed", "_dropped_keys")

    def __init__(self) -> None:
        """
        Creates an empty record, built by ``Relation.hand_edits_record`` on
        the first edit of a list by hand.

        Example::

            record = HandEdits()
            record.added, record.removed  # -> ({}, {})

        :return: None
        :rtype: None
        """
        self.added: dict[int, HandAddition] = {}
        self.removed: dict[int, HandRemoval] = {}
        # keys of the records of dropped models, never an id
        self._dropped_keys = itertools.count(start=-1, step=-1)

    def __bool__(self) -> bool:
        """
        Tells whether the record still holds an edit; an empty record is
        dropped from its relation (``Relation.hand_edits`` set to None).

        Example::

            record = HandEdits()
            bool(record)  # -> False
            record.note_added(model=tag, entry=tag, parent=None)
            bool(record)  # -> True

        :return: whether any model waits to be linked or unlinked
        :rtype: bool
        """
        return bool(self.added or self.removed)

    def _free(self, records: dict[int, Any], model: Any) -> Optional[Any]:
        """
        Takes the record of ``model`` out of ``records``, so a new edit of the
        model replaces it. A record under the id of ``model`` that belongs to
        another, dropped model (ids are reused) is kept under a negative key
        of its own, and None is returned.

        Example::

            record = HandEdits()
            record.note_removed(model=tag, entry=tag, linked=True)
            record._free(records=record.removed, model=tag)
            # -> HandRemoval(entry=<weakproxy to tag>, linked=True, ...)
            record.removed  # -> {}

            # the id of tag is held by the record of a dropped model
            record.removed = {id(tag): HandRemoval(entry=<dead proxy>, ...)}
            record._free(records=record.removed, model=tag)  # -> None
            record.removed  # -> {-1: HandRemoval(entry=<dead proxy>, ...)}

        :param records: the added or the removed records
        :type records: dict[int, Any]
        :param model: the model itself
        :type model: Any
        :return: the record of ``model``, taken out; the record of another
            model under its id, one dropped since, moves to a key of its own
        :rtype: Optional[Any]
        """
        key = id(model)
        record = records.pop(key, None)
        if record is not None and referent(value=record.entry) is not model:
            records[next(self._dropped_keys)] = record
            return None
        return record

    def note_added(self, model: Any, entry: Any, parent: Any) -> None:
        """
        Records ``model`` put into the list by hand, in place of its removal,
        so ``save_related()`` links it. The model and its parent are held
        weakly.

        Example::

            record = HandEdits()
            record.note_removed(model=tag, entry=tag, linked=True)
            record.note_added(model=tag, entry=tag, parent=None)
            record.removed  # -> {}
            record.added  # -> {id(tag): HandAddition(entry=<weakproxy>, parent=None)}

        :param model: the model itself
        :type model: Any
        :param entry: entry of the model in the list
        :type entry: Any
        :param parent: the parent its foreign key holds, None for none
        :type parent: Any
        """
        self._free(records=self.removed, model=model)
        self._free(records=self.added, model=model)
        self.added[id(model)] = HandAddition(
            entry=entry if type(entry) in ProxyTypes else weak_proxy(model),
            parent=(
                parent
                if parent is None or type(parent) in ProxyTypes
                else weak_proxy(parent)
            ),
        )

    def note_removed(self, model: Any, entry: Any, linked: bool) -> None:
        """
        Records ``model`` removed from the list by hand, in place of its
        addition, so ``save_related()`` unlinks it. The database key is kept
        only for a stored or key-only model, so a dropped one is still
        unlinked by its key.

        Example::

            record = HandEdits()
            record.note_removed(model=track, entry=track, linked=True)
            record.removed
            # -> {id(track): HandRemoval(entry=<weakproxy>, linked=True,
            #                            row_key=track.__hash__(), pk=1)}
            # pk=None for a model never saved

        :param model: the model itself
        :type model: Any
        :param entry: entry of the model the list held
        :type entry: Any
        :param linked: whether the model was linked to the owner
        :type linked: bool
        """
        self._free(records=self.added, model=model)
        self._free(records=self.removed, model=model)
        self.removed[id(model)] = HandRemoval(
            entry=entry if type(entry) in ProxyTypes else weak_proxy(model),
            linked=linked,
            row_key=model.__hash__(),
            # a key-only model refers to a stored row
            pk=model.persisted_key if model.persisted or model.__pk_only__ else None,
        )

    def forget_removal(self, model: Any) -> None:
        """
        Drops the record of ``model`` removed from the list by hand, as its
        relation lists it again.

        Example::

            record.note_removed(model=tag, entry=tag, linked=True)
            record.forget_removal(model=tag)
            record.removed  # -> {}
            bool(record)  # -> False

        :param model: the model itself
        :type model: Any
        """
        self._free(records=self.removed, model=model)

    def forget_addition(self, model: Any) -> None:
        """
        Drops the record of ``model`` put into the list by hand, as ``add()``
        linked it in the database already.

        Example::

            record.note_added(model=tag, entry=tag, parent=None)
            record.forget_addition(model=tag)
            record.added  # -> {}

        :param model: the model itself
        :type model: Any
        """
        self._free(records=self.added, model=model)


class HandEditsPlan(NamedTuple):
    """
    The record of a list and the planned action of each of its edits, made by
    ``RelationProxy.plan_hand_edits`` and written by
    ``RelationProxy.save_hand_edits``.

    Example::

        track = album.tracks.pop(index=0)  # a stored track
        plan = await album.tracks.plan_hand_edits()
        plan.record is album._orm._relations["tracks"].hand_edits  # -> True
        [edit.action for edit in plan.edits]  # -> [HandAction.UNLINK]

    :ivar record: the record of the list when it was planned
    :ivar edits: the planned action of each edit
    """

    record: HandEdits
    edits: list[PlannedHandEdit]
