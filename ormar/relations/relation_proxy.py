import copy
import operator
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Generic,
    Iterable,
    Optional,
    TypeVar,
    cast,
)
from weakref import ProxyTypes

from typing_extensions import Self, SupportsIndex

import ormar
from ormar.exceptions import NoMatch, RelationshipInstanceError
from ormar.relations.querysetproxy import QuerysetProxy
from ormar.relations.utils import (
    is_dead_proxy,
    is_same_model,
    referent,
    required_key_error,
)

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model, RelationType
    from ormar.fields import ForeignKeyField
    from ormar.models import T
    from ormar.queryset import QuerySet
    from ormar.relations import Relation
    from ormar.relations.hand_edits import HandAddition, HandRemoval
    from ormar.relations.pending_entries import PendingEntries
else:
    T = TypeVar("T", bound="Model")


# set of the weak proxy types, for a hashed membership check per entry
WEAK_PROXY_TYPES = frozenset(ProxyTypes)

# a model removed from the list by hand that ``save_related()`` leaves as it is
KEEP = object()


def unhashable_entry(entry: Any) -> TypeError:
    """
    :param entry: entry without a hash added to a relation list
    :type entry: Any
    :return: the error to raise for it
    :rtype: TypeError
    """
    return TypeError(
        f"Relation lists only hold models, got unhashable '{type(entry).__name__}'"
    )


class RelationProxy(Generic[T], list[T]):
    """
    Proxy of the Relation that is a list with special methods.

    Its index cache (``_relation_cache``) maps the key of every listed row
    to the position of the first entry of that row, so membership checks and
    lookups run in O(1). Plain list edits (``del``, ``insert``, ``sort``, item
    assignment, ``extend``, ``+=`` ...) change only the list in memory and
    re-index it, in O(n).

    Only edits by hand list a row twice. ``_may_repeat`` notes that the list
    may hold a row twice, so a key that leaves its entry is handed to the next
    entry of its row; a list without repeated rows skips that search.
    """

    _may_repeat: bool = False

    def __init__(
        self,
        relation: "Relation",
        type_: "RelationType",
        to: type["T"],
        field_name: str,
        data_: Any = None,
    ) -> None:
        """
        Builds the list of related models of a reverse or many to many relation.

        :param relation: weak handle to the relation the proxy belongs to
            (``Relation._weak_self``), so the proxy does not keep the relation
            alive; it raises ``ReferenceError`` once the owner is gone
        :type relation: Relation
        :param type_: type of the relation
        :type type_: RelationType
        :param to: model the relation leads to
        :type to: type[Model]
        :param field_name: name of the relation field on the owner
        :type field_name: str
        :param data_: related models to hold; the callers leave out weak
            proxies to dead models
        :type data_: Any
        """
        self.relation: "Relation[T]" = relation
        self.type_: "RelationType" = type_
        self.field_name = field_name
        self._owner: "Model" = relation._owner
        self._to: type["T"] = to
        self._queryset_proxy: Optional[QuerysetProxy[T]] = None
        self._related_field_name: Optional[str] = None

        self._relation_cache: dict[int, int] = {}

        validated_data = []
        if data_ is not None:
            cache = self._relation_cache
            for position, model in enumerate(data_):
                if cache.setdefault(model.__hash__(), position) != position:
                    self._may_repeat = True
                validated_data.append(model)
        super().__init__(validated_data or ())

    @property
    def queryset_proxy(self) -> "QuerysetProxy[T]":
        """
        Builds the underlying ``QuerysetProxy`` on first access. Most
        ``RelationProxy`` instances are constructed during row materialization
        and never have any queryset method invoked on them, so deferring this
        allocation skips a non-trivial dict/setattr pair per relation.

        :return: lazily constructed (and cached) QuerysetProxy
        :rtype: QuerysetProxy
        """
        proxy = self._queryset_proxy
        if proxy is None:
            proxy = QuerysetProxy[T](
                relation=self.relation, to=self._to, type_=self.type_
            )
            self._queryset_proxy = proxy
        return proxy

    @property
    def related_field_name(self) -> str:
        """
        On first access calculates the name of the related field, later stored in
        _related_field_name property.

        :return: name of the related field
        :rtype: str
        """
        if self._related_field_name:
            return self._related_field_name
        owner_field = self._owner.ormar_config.model_fields[self.field_name]
        self._related_field_name = owner_field.get_related_name()

        return self._related_field_name

    def __getitem__(self, item: Any) -> "T":  # type: ignore
        return super().__getitem__(item)

    def append(self, item: "T") -> None:
        """
        Appends an item to the list in place, by hand: the item is listed but
        not linked to the owner.

        :param item: The generic item of the list
        :type item: T
        :raises TypeError: when ``item`` has no hash, the list stays as it was
        """
        entry = self._hand_added_entry(entry=item)
        model = referent(value=entry)
        listed = model is not None and self._lists_model(model=model)
        try:
            self._append_entry(item=entry, by_hand=True)
        except ReferenceError:
            # a dead entry has no key to index; the next read drops it
            list.append(self, entry)
        if model is not None and not listed:
            self._note_hand_edit(added=[model], removed=[])

    def _append_entry(self, item: Any, by_hand: bool = False) -> None:
        """
        Appends the entry of a child to the list and gives its row a key when
        the row is not listed yet. Used by the relation itself; ``append`` is
        the same edit made by hand, which appends nothing for a linked child
        the list lists already (see ``_take_linked``).

        :param item: model, or weak proxy to one, to list
        :type item: Any
        :param by_hand: whether the entry is appended by hand
        :type by_hand: bool
        """
        position = list.__len__(self)
        if self._relation_cache.setdefault(item.__hash__(), position) != position:
            if by_hand and self._take_linked(child=item):
                return
            self._may_repeat = True
        list.append(self, item)

    def __setitem__(self, index: Any, value: Any) -> None:
        """
        Replaces entries by hand, in memory only (see ``_edit``).

        :param index: position or slice to replace
        :type index: Any
        :param value: new entry, or entries for a slice
        :type value: Any
        :raises TypeError: when an entry has no hash, the list stays as it was
        """
        if isinstance(index, slice):
            value = self._hand_added(entries=value, take_linked=True)
        else:
            value = self._hand_added_entry(entry=value)
            self._take_linked(child=value)
        self._edit(change=lambda: list.__setitem__(self, index, value))

    def __delitem__(self, index: Any) -> None:
        """
        Removes entries by hand, in memory only (see ``_edit``).

        :param index: position or slice to remove
        :type index: Any
        """
        self._edit(change=lambda: list.__delitem__(self, index))

    def insert(self, index: SupportsIndex, item: "T") -> None:
        """
        Inserts an entry by hand, in memory only (see ``_edit``).

        :param index: position to insert at
        :type index: SupportsIndex
        :param item: entry to insert
        :type item: T
        :raises TypeError: when ``item`` has no hash, the list stays as it was
        """
        entry = self._hand_added_entry(entry=item)
        if not self._take_linked(child=entry):
            self._edit(change=lambda: list.insert(self, index, entry))

    def extend(self, items: Iterable["T"]) -> None:
        """
        Appends entries by hand, in memory only (see ``_edit``).

        :param items: entries to append; taken all before the list changes
        :type items: Iterable[T]
        :raises TypeError: when an entry has no hash, the list stays as it was
        """
        entries = self._hand_added(entries=items, take_linked=False)
        start = list.__len__(self)
        self._edit(change=lambda: list.extend(self, entries))
        if self._may_repeat:
            self._take_relisted(start=start)

    def __iadd__(self, items: Iterable["T"]) -> Self:  # type: ignore[override,misc]
        """
        Appends entries by hand with ``+=``, in memory only (see ``_edit``).

        :param items: entries to append; taken all before the list changes
        :type items: Iterable[T]
        :raises TypeError: when an entry has no hash, the list stays as it was
        :return: this list
        :rtype: RelationProxy
        """
        entries = self._hand_added(entries=items, take_linked=False)
        start = list.__len__(self)
        self._edit(change=lambda: list.extend(self, entries))
        if self._may_repeat:
            self._take_relisted(start=start)
        return self

    def __imul__(self, times: SupportsIndex) -> Self:
        """
        Repeats the entries by hand with ``*=``, in memory only (see ``_edit``).

        :param times: how many times the entries are listed
        :type times: SupportsIndex
        :return: this list
        :rtype: RelationProxy
        """
        self._edit(change=lambda: list.__imul__(self, times))
        return self

    def reverse(self) -> None:
        """
        Reverses the entries by hand, in memory only (see ``_edit``).
        """
        self._edit(change=lambda: list.reverse(self))

    def sort(
        self, *, key: Optional[Callable[["T"], Any]] = None, reverse: bool = False
    ) -> None:
        """
        Sorts the entries by hand, in memory only (see ``_edit``).

        :param key: sort key of an entry
        :type key: Optional[Callable[[T], Any]]
        :param reverse: whether to sort in descending order
        :type reverse: bool
        """
        self._edit(change=lambda: list.sort(self, key=key, reverse=reverse))

    def _hand_added(self, entries: Iterable[Any], take_linked: bool) -> list:
        """
        Takes the entries added to the list by hand. Each must have a hash
        before it is listed, so an entry without one (e.g. a dict) raises and
        leaves the list as it was, instead of failing the re-index of an
        already changed list.

        A weak proxy, e.g. ``other.tracks.append(album.tracks[0])``, is
        listed as a weak entry of this list's relation, so this list drops it
        too once its model is freed (see ``Relation._weak_entry``); a dead one
        is noted to leave the list on the next read of the relation.

        With ``take_linked`` a linked child the list lists already is taken
        by the list (see ``_take_linked``), as slice assignment needs; other
        edits take them after the change (see ``_take_relisted``).

        :param entries: entries to list
        :type entries: Iterable[Any]
        :param take_linked: take the linked children the list lists already
        :type take_linked: bool
        :raises TypeError: when an entry has no hash
        :return: the entries to list, weak ones of this relation
        :rtype: list
        """
        # inlined ``_hand_added_entry``: a call per entry slows ``extend`` ~20%
        taken = list(entries)
        cache = self._relation_cache
        # an empty list lists none of the entries
        check = take_linked and bool(cache)
        for position, entry in enumerate(taken):
            try:
                key = entry.__hash__()
            except ReferenceError:
                self._note_dead_entry()
                continue
            except TypeError:
                raise unhashable_entry(entry=entry) from None
            if type(entry) in WEAK_PROXY_TYPES:
                taken[position] = self._rewrapped(entry=entry)
            elif check and key in cache:
                self._take_linked(child=entry)
        return taken

    def _take_relisted(self, start: int) -> None:
        """
        Takes the linked children the list listed already and that an edit
        by hand appended again from ``start`` on (see ``_take_linked``), and
        removes their appended entries, so each is listed once.

        :param start: position of the first appended entry
        :type start: int
        """
        cache = self._relation_cache
        relisted = []
        for position in range(start, list.__len__(self)):
            entry = list.__getitem__(self, position)
            if type(entry) in WEAK_PROXY_TYPES:
                continue
            if cache.get(entry.__hash__()) != position and self._take_linked(
                child=entry
            ):
                relisted.append(position)
        if relisted:
            before = list.copy(self)
            for position in reversed(relisted):
                list.__delitem__(self, position)
            self._reindex(before=before)

    def _hand_added_entry(self, entry: Any) -> Any:
        """
        Takes one entry added to the list by hand, as ``_hand_added`` does.

        :param entry: entry to list
        :type entry: Any
        :raises TypeError: when the entry has no hash
        :return: the entry to list, a weak one of this relation
        :rtype: Any
        """
        try:
            entry.__hash__()
        except ReferenceError:
            self._note_dead_entry()
            return entry
        except TypeError:
            raise unhashable_entry(entry=entry) from None
        if type(entry) in WEAK_PROXY_TYPES:
            return self._rewrapped(entry=entry)
        return entry

    def _take_linked(self, child: Any) -> bool:
        """
        Makes the list hold ``child``, a linked child it lists already and
        that is added again by hand (see ``_hold``).

        :param child: entry added by hand
        :type child: Any
        :return: whether ``child`` was listed, so the edit lists it no more
        :rtype: bool
        """
        owner = referent(value=self._owner)
        if owner is None or type(child) in WEAK_PROXY_TYPES:
            return False
        index = self._relation_cache.get(child.__hash__())
        if (
            index is None
            or referent(value=list.__getitem__(self, index)) is not child
            or referent(
                value=getattr(child, "__dict__", {}).get(self.related_field_name)
            )
            is not owner
        ):
            return False
        self._hold(child=child, owner=owner)
        return True

    def _hold(self, child: "T", owner: "Model") -> None:
        """
        Registers the link of ``child`` from the owner's side, as
        ``album.tracks = [track]`` does: the list holds ``child`` (a weak entry
        of it becomes strong) and its foreign key refers back weakly.

        :param child: child linked to the owner
        :type child: T
        :param owner: the owner of the list
        :type owner: Model
        """
        owner._orm.add(
            parent=child,
            child=owner,
            field=cast(
                "ForeignKeyField", owner.ormar_config.model_fields[self.field_name]
            ),
        )

    def _note_dead_entry(self) -> None:
        """
        Notes a dead weak proxy added by hand, so the next read of the
        relation drops it, as it drops its own dead weak entries; nothing is
        noted for a list the relation no longer uses, or once it is gone.
        """
        try:
            relation = self.relation
            if relation.related_models is self:
                relation._pending_entries().add_dead()
        except ReferenceError:
            pass

    def _rewrapped(self, entry: Any) -> Any:
        """
        :param entry: live weak proxy added by hand
        :type entry: Any
        :return: a weak entry of this list's relation for the model of
            ``entry``, or ``entry`` when the relation is gone
        :rtype: Any
        """
        try:
            return self.relation._weak_entry(model=referent(value=entry))
        except ReferenceError:
            return entry

    def _edit(self, change: Callable[[], Any]) -> None:
        """
        Applies a plain list edit made by hand, then calls ``_hand_edited``
        with the entries listed before it, also when the edit raises part-way
        (e.g. a sort key that fails), as the list may have changed already.
        A hand edit changes only the list in memory: it neither links nor
        unlinks children, ``save_related()`` does (see ``save_hand_edits``).

        :param change: the edit of the list
        :type change: Callable[[], Any]
        """
        before = list.copy(self)
        try:
            change()
        finally:
            self._hand_edited(before=before)

    def _hand_edited(self, before: list) -> None:
        """
        Runs after every plain list edit made by hand that moves or replaces
        entries: re-indexes the list in O(n) and records the models it no
        longer or newly lists (see ``_note_hand_edit``). The relation's own
        changes use ``_append_entry`` and ``_pop_entry``; ``append`` and
        ``pop`` keep the index cache right themselves, in O(1).

        :param before: the entries listed before the edit
        :type before: list
        """
        self._reindex(before=before)
        listed_before = self._models_by_id(entries=before)
        listed_now = self._models_by_id(entries=list.__iter__(self))
        if listed_before.keys() != listed_now.keys():
            self._note_hand_edit(
                added=[
                    listed_now[key] for key in listed_now.keys() - listed_before.keys()
                ],
                removed=[
                    listed_before[key]
                    for key in listed_before.keys() - listed_now.keys()
                ],
            )

    @staticmethod
    def _models_by_id(entries: Iterable[Any]) -> dict[int, Any]:
        """
        :param entries: entries of the list
        :type entries: Iterable[Any]
        :return: each live model listed, by its id
        :rtype: dict[int, Any]
        """
        models = (referent(value=entry) for entry in entries)
        return {id(model): model for model in models if model is not None}

    def _note_hand_edit(self, added: list[Any], removed: list[Any]) -> None:
        """
        Records the models a hand edit put into or removed from the list, so
        ``save_related()`` links or unlinks them. Nothing is recorded for a
        list the relation no longer uses, or once the relation is gone.

        :param added: models put into the list
        :type added: list[Any]
        :param removed: models removed from the list
        :type removed: list[Any]
        """
        try:
            relation = self.relation
            if relation.related_models is not self:
                return
        except ReferenceError:
            return
        record = relation.hand_edits_record()
        for model in removed:
            record.note_removed(model=model)
        for model in added:
            record.note_added(
                model=model, parent_values=self._parent_values(model=model)
            )

    def _lists_model(self, model: Any) -> bool:
        """
        :param model: model to look for
        :type model: Any
        :return: whether the list lists ``model`` itself, in O(1) unless
            another instance of its row is listed first
        :rtype: bool
        """
        position = self._relation_cache.get(model.__hash__())
        if position is None:
            return False
        return (
            referent(value=list.__getitem__(self, position)) is model
            or self._find_by_identity(item=model) is not None
        )

    def _child_field(self) -> "ForeignKeyField":
        """
        :return: the foreign key of the children that points at the owner, or
            the field of the children leading back for many to many lists
        :rtype: ForeignKeyField
        """
        return cast(
            "ForeignKeyField",
            self._to.ormar_config.model_fields[self.related_field_name],
        )

    def _parent_values(self, model: Any) -> Optional[dict[str, Any]]:
        """
        :param model: child listed in a reverse foreign key list
        :type model: Any
        :return: the values of the foreign key of ``model`` to the owner's
            model, None for many to many lists
        :rtype: Optional[dict[str, Any]]
        """
        if self.type_ != ormar.RelationType.REVERSE:
            return None
        name = self.related_field_name
        # read from ``__dict__``, so no relation is built for a child without a
        # parent; a weak parent may be dropped and is read through the relation
        parent = getattr(model, "__dict__", {}).get(name)
        if type(parent) in WEAK_PROXY_TYPES:
            parent = getattr(model, name)
        return self._child_field().link.values_for(related=parent)

    def _points_at_owner(self, model: Any) -> bool:
        """
        :param model: child of a reverse foreign key list
        :type model: Any
        :return: whether the foreign key of ``model`` holds the owner, or
            another instance of the owner's row
        :rtype: bool
        """
        parent = getattr(model, self.related_field_name, None)
        if parent is None:
            return False
        owner = referent(value=self._owner)
        if referent(value=parent) is owner:
            return True
        link = self._child_field().link
        owner_values = link.values_for(related=owner)
        return (
            None not in owner_values.values()
            and link.values_for(related=parent) == owner_values
        )

    def _reindex(self, before: list) -> None:
        """
        Rebuilds the index cache from the list, in O(n): the key of each row
        points at its first entry. Entries waiting to leave the list (see
        ``PendingEntries``) stay out of it. A dead weak reference has no key
        to look up, so it keeps the key it had in the cache, found by its
        position in ``before``; a live entry of the row takes precedence.

        :param before: the entries listed when the cache was last right
        :type before: list
        """
        pending = self._pending()
        cache: dict[int, int] = {}
        dead: list[tuple[int, int]] = []
        keys_of_dead: Optional[dict[int, int]] = None
        may_repeat = False
        leaving: set[int] = set()
        for position, entry in enumerate(list.__iter__(self)):
            try:
                key = entry.__hash__()
            except ReferenceError:
                if keys_of_dead is None:
                    keys_of_dead = self._keys_by_entry(before=before)
                dead_key = keys_of_dead.get(id(entry))
                if dead_key is not None:
                    dead.append((dead_key, position))
                continue
            if pending is None or pending.keeps(entry):
                if cache.setdefault(key, position) != position:
                    may_repeat = True
            elif key in leaving:
                may_repeat = True
            else:
                leaving.add(key)
        if leaving and not leaving.isdisjoint(cache):
            # an entry waiting to leave may come back (see ``relist``)
            may_repeat = True
        for dead_key, position in dead:
            cache.setdefault(dead_key, position)
        self._relation_cache = cache
        if may_repeat != self._may_repeat:
            self._may_repeat = may_repeat

    def _keys_by_entry(self, before: list) -> dict[int, int]:
        """
        :param before: the entries listed when the cache was last right
        :type before: list
        :return: the cached key of each keyed entry of ``before``, by the id of
            the entry
        :rtype: dict[int, int]
        """
        return {
            id(before[position]): key
            for key, position in self._relation_cache.items()
            if position < len(before)
        }

    def _pending(self) -> Optional["PendingEntries"]:
        """
        :return: the entries of this list waiting to leave it, None when
            there are none, when the relation no longer uses this list, or
            when the relation is gone with its owner
        :rtype: Optional[PendingEntries]
        """
        try:
            return self.relation.pending_of(proxy=self)
        except ReferenceError:
            return None

    def update_cache(self, prev_hash: int, new_hash: int, item: "T") -> None:
        """
        Moves the cache entry of ``item`` from its old hash to the new one.
        This maintains the index cache, which allows O(1) indexing and
        existence checks.

        Only ``item`` itself is re-keyed: another model with the same key
        (e.g. a copy) is not in this relation. A relation without an entry for
        the old key does not list ``item`` and is skipped in O(1). When the
        key points at another instance of the row, listed first, that instance
        keeps the key and ``item`` is looked up in the list by identity, in
        O(n). When the key pointed at ``item``, it goes to the next entry of
        the old row, if one is listed (see ``_pass_key_on``). The new key
        points at the first entry of its row.

        :param prev_hash: The hash to update
        :type prev_hash: int
        :param new_hash: The new hash to update to
        :type new_hash: int
        :param item: model whose hash changed
        :type item: T
        """
        cache = self._relation_cache
        idx = cache.get(prev_hash)
        if idx is None:
            # nothing with this key is listed, as in most relations of a parent
            return
        if is_same_model(stored=list.__getitem__(self, idx), model=item):
            del cache[prev_hash]
            self._pass_key_on(key=prev_hash, start=idx + 1, leaving=None)
        else:
            idx = self._find_by_identity(item=item)
            if idx is None:
                return
        listed = cache.get(new_hash)
        if listed is None or listed > idx:
            cache[new_hash] = idx
        if listed is not None:
            self._may_repeat = True

    def _pass_key_on(
        self, key: int, start: int, leaving: Any, stop: Optional[int] = None
    ) -> None:
        """
        Hands ``key`` to the first entry of its row between ``start`` and
        ``stop`` that stays listed, so the row is still found when it is listed
        twice. Runs only when the list may list a row twice (``_may_repeat``),
        in O(n); otherwise it is a no-op, as is finding no such entry.

        :param key: key of the row
        :type key: int
        :param start: position to search from
        :type start: int
        :param leaving: the model leaving the list, whose other entries leave
            with it and do not take the key, or None
        :type leaving: Any
        :param stop: position to search up to, the end of the list for None
        :type stop: Optional[int]
        """
        if not self._may_repeat:
            return
        pending = self._pending()
        end = list.__len__(self) if stop is None else stop
        for position in range(start, end):
            entry = list.__getitem__(self, position)
            try:
                if entry.__hash__() != key:
                    continue
            except ReferenceError:
                continue
            if referent(value=entry) is leaving or (
                pending is not None and not pending.keeps(entry)
            ):
                continue
            self._relation_cache[key] = position
            return

    def _find_by_identity(self, item: "T") -> Optional[int]:
        """
        Finds the position of ``item`` itself in the list, in O(n), for when
        the index cache does not hold it.

        :param item: model to look for
        :type item: T
        :return: index of ``item``, or None when only other instances of its
            row (or no instance) are listed
        :rtype: Optional[int]
        """
        for idx, stored in enumerate(list.__iter__(self)):
            if is_same_model(stored=stored, model=item):
                return idx
        return None

    def forget(self, item: "T") -> Optional[int]:
        """
        Drops ``item`` from the index cache, so it no longer counts as listed,
        and returns its position; the owning relation drops the entry from the
        list on its next read (see ``Relation._drop_pending``). Only ``item``
        itself is forgotten, not another instance of its row: the key goes to
        the next entry of that row, if one is listed (see ``_pass_key_on``).

        The cached position is checked first, in O(1). When it holds another
        instance of the row, ``item`` is looked up in the list by identity, in
        O(n).

        :param item: model to forget
        :type item: T
        :return: position of ``item``, or None when it is not listed
        :rtype: Optional[int]
        """
        key = item.__hash__()
        position = self._relation_cache.get(key)
        if position is None:
            return None
        cached = list.__getitem__(self, position)
        if cached is item or is_same_model(stored=cached, model=item):
            del self._relation_cache[key]
            self._pass_key_on(key=key, start=position + 1, leaving=referent(value=item))
            return position
        return self._find_by_identity(item=item)

    def entries_without(self, pending: "PendingEntries") -> list["T"]:
        """
        Lists the entries kept on a read of the relation: without the entries
        waiting to leave the list (see ``PendingEntries.keeps``).

        :param pending: entries waiting to leave the list
        :type pending: PendingEntries
        :return: entries to keep
        :rtype: list[T]
        """
        return [entry for entry in list.__iter__(self) if pending.keeps(entry)]

    def find_entry(self, entry: Any, position: int) -> Optional[int]:
        """
        Finds ``entry`` itself in the list: at ``position``, or by identity in
        O(n) when plain list edits moved it.

        :param entry: entry to look for
        :type entry: Any
        :param position: where the entry was last known to be
        :type position: int
        :return: position of the entry, None when it is no longer listed
        :rtype: Optional[int]
        """
        if position < list.__len__(self) and list.__getitem__(self, position) is entry:
            return position
        return next(
            (
                index
                for index, listed in enumerate(list.__iter__(self))
                if listed is entry
            ),
            None,
        )

    def relist(self, item: "T", entry: Any, position: int) -> Optional[int]:
        """
        Lists ``item`` again under its key, when ``entry``, its entry that
        waited to leave the list, is still in the list (see ``find_entry``).

        :param item: model listed again
        :type item: T
        :param entry: the entry of ``item`` in the list
        :type entry: Any
        :param position: where the entry was when ``item`` moved out
        :type position: int
        :return: position of the entry, None when it is no longer listed
        :rtype: Optional[int]
        """
        found = self.find_entry(entry=entry, position=position)
        if found is None:
            return None
        key = item.__hash__()
        cache = self._relation_cache
        cached = cache.get(key)
        if cached is not None:
            self._may_repeat = True
        if cached is None or cached > found:
            cache[key] = found
            # an entry of the row listed by hand before it may stay listed too
            self._pass_key_on(key=key, start=0, leaving=None, stop=found)
        return found

    def position_of(self, item: Any) -> Optional[int]:
        """
        Looks up the position of the entry listed under the key of ``item`` in
        the index cache, in O(1).

        :param item: model, or live weak proxy to one, to look for
        :type item: Any
        :return: position of the entry of the row of ``item``, or None when
            the row is not listed
        :rtype: Optional[int]
        """
        return self._relation_cache.get(item.__hash__())

    def index(self, item: T, *args: Any) -> int:
        """
        Gets the index of the item in the list

        :param item: The item to get the index of
        :type item: "T"
        """
        return self._relation_cache[item.__hash__()]

    def pop(self, index: SupportsIndex = 0) -> T:
        """
        Pops the entry at ``index`` off the list and returns it, by default
        the first one. A pop by hand changes only the list in memory.

        :param index: The index to pop
        :type index: SupportsIndex
        :return: The item at the provided index
        :rtype: "T"
        """
        popped = self._pop_entry(index=index)
        model = referent(value=popped)
        if model is not None and not self._lists_model(model=model):
            self._note_hand_edit(added=[], removed=[model])
        return popped

    def _pop_entry(self, index: SupportsIndex) -> T:
        """
        Removes the entry at ``index`` and keeps the index cache right: the
        key of the removed entry goes, or moves to a later entry of its row,
        and the keys of the later entries move down by one, so removing the
        last entry is O(1). A dead weak reference at or after ``index`` has no
        key to look up, so the list is re-indexed instead, in O(n). Used by the
        relation itself; ``pop`` is the same edit made by hand.

        :param index: position of the entry, negative counts from the end
        :type index: SupportsIndex
        :raises IndexError: like ``list.pop``, for a position outside the list
        :return: the removed entry
        :rtype: T
        """
        length = list.__len__(self)
        position = operator.index(index)
        if position < 0:
            position += length
        if not 0 <= position < length:
            return list.pop(self, index)
        try:
            keys = [
                list.__getitem__(self, idx).__hash__()
                for idx in range(position, length)
            ]
        except ReferenceError:
            before = list.copy(self)
            removed = list.pop(self, position)
            self._reindex(before=before)
            return removed
        removed = list.pop(self, position)
        cache = self._relation_cache
        removed_key = keys[0]
        moves_key = cache.get(removed_key) == position
        if moves_key:
            del cache[removed_key]
        for idx in range(position + 1, length):
            key = keys[idx - position]
            cached = cache.get(key)
            if cached == idx:
                cache[key] = idx - 1
            elif cached is None and moves_key and key == removed_key:
                moves_key = self._is_leaving(entry=list.__getitem__(self, idx - 1))
                if not moves_key:
                    cache[key] = idx - 1
        return removed

    def _is_leaving(self, entry: Any) -> bool:
        """
        :param entry: entry of the list
        :type entry: Any
        :return: whether ``entry`` waits to leave the list, so it does not
            take the key of its row
        :rtype: bool
        """
        pending = self._pending()
        return pending is not None and not pending.keeps(entry)

    def __contains__(self, item: object) -> bool:
        """
        Checks whether the item exists in self. This relies
        on the relation cache, which is a hashmap of values
        in the list. It runs in O(1) time.

        :param item: The item to check if the list contains
        :type item: object
        """
        try:
            return item.__hash__() in self._relation_cache
        except ReferenceError:
            return False

    async def count(self, distinct: bool = True) -> int:  # type: ignore[override]
        """
        Returns count of related models. Delegates to ``QuerysetProxy.count``.

        Defined explicitly to shadow ``list.count`` so attribute lookup resolves
        to the relation-aware version without going through ``__getattribute__``
        on every attribute access.

        :param distinct: flag if the primary table rows should be distinct
        :type distinct: bool
        :return: number of related models
        :rtype: int
        """
        self._initialize_queryset()
        return await self.queryset_proxy.count(distinct=distinct)

    async def clear(self, keep_reversed: bool = True) -> int:  # type: ignore[override]
        """
        Removes all related models from the relation. Delegates to
        ``QuerysetProxy.clear``.

        Defined explicitly to shadow ``list.clear`` so attribute lookup resolves
        to the relation-aware version without going through ``__getattribute__``
        on every attribute access.

        :param keep_reversed: keep reversed FK rows in the database
        :type keep_reversed: bool
        :return: number of removed relation entries
        :rtype: int
        """
        self._initialize_queryset()
        return await self.queryset_proxy.clear(keep_reversed=keep_reversed)

    def __getattr__(self, item: str) -> Any:
        """
        Delegates calls for non existing attributes to QuerySetProxy.

        Private and dunder names are never delegated: a missing one raises
        ``AttributeError``, so probes like ``hasattr(proxy, "__setstate__")``
        and reads of internal attributes that are not set yet (on an instance
        built without ``__init__``) do not recurse into this method.

        :raises AttributeError: for a private or dunder name
        :param item: name of attribute/method
        :type item: str
        :return: method from QuerySetProxy if exists
        :rtype: method
        """
        if item.startswith("_"):
            raise AttributeError(item)
        self._initialize_queryset()
        return getattr(self.queryset_proxy, item)

    def __copy__(self) -> list["T"]:
        """
        A relation proxy belongs to the relation of its owner, so a copy of it
        is a plain list of the same related models::

            copy.copy(author.books)  # -> [Book(...), Book(...)]

        :return: list of the related models
        :rtype: list[T]
        """
        return [model for model in self if not is_dead_proxy(model)]

    def __deepcopy__(self, memo: dict[int, Any]) -> list["T"]:
        """
        A relation proxy belongs to the relation of its owner, so a deep copy
        of it is a plain list of deep copies of the related models.

        :param memo: models already copied in this deep copy, by id
        :type memo: dict[int, Any]
        :return: list of copies of the related models
        :rtype: list[T]
        """
        return [
            copy.deepcopy(model, memo) for model in self if not is_dead_proxy(model)
        ]

    def __reduce__(self) -> tuple[type[list], tuple[list["T"]]]:
        """
        A relation proxy belongs to the relation of its owner, so it is
        pickled as a plain list of the related models (see ``__copy__``)::

            pickle.loads(pickle.dumps(author.books))  # -> [Book(...), Book(...)]

        :return: how to rebuild the proxy: a list of the related models
        :rtype: tuple[type[list], tuple[list[T]]]
        """
        return list, (self.__copy__(),)

    def _clear(self) -> None:
        """
        Empties the list and its index; an empty list lists no row twice.
        """
        self._relation_cache.clear()
        self._may_repeat = False
        super().clear()

    def _initialize_queryset(self) -> None:
        """
        Initializes the QuerySetProxy if not yet initialized.
        """
        if not self._check_if_queryset_is_initialized():
            self.queryset_proxy.queryset = self._set_queryset()

    def _check_if_queryset_is_initialized(self) -> bool:
        """
        Checks if the QuerySetProxy is already set and ready. Reads the
        backing ``_queryset_proxy`` slot directly so the check itself does
        not force lazy construction of the proxy.

        :return: result of the check
        :rtype: bool
        """
        proxy = self._queryset_proxy
        return proxy is not None and proxy._queryset is not None

    def _verify_writable(self, item: "T") -> None:
        """
        Refuse relation changes that write read-only models: the through model
        of a many-to-many relation, or the child holding the foreign key.

        :raises ReadOnlyModelError: if the written model is read-only
        :param item: child added to or removed from the relation
        :type item: Model
        """
        if self.type_ == ormar.RelationType.MULTIPLE:
            self.relation.through.verify_writable()
        else:
            item.verify_writable()

    def _check_if_model_saved(self) -> None:
        """
        Verifies if the parent model of the relation has been already saved.
        Otherwise QuerySetProxy cannot filter by parent primary key.
        """
        pk_value = self._owner.pk
        if not pk_value:
            raise RelationshipInstanceError(
                "You cannot query relationships from unsaved model."
            )

    def _set_queryset(self) -> "QuerySet[T]":
        """
        Creates new QuerySet with relation model and pre filters it with currents
        parent model primary key, so all queries by definition are already related
        to the parent model only, without need for user to filter them.

        :return: initialized QuerySet
        :rtype: QuerySet
        """
        related_field_name = self.related_field_name
        key = self._owner.ormar_config.pk
        self._check_if_model_saved()
        kwargs = {
            f"{related_field_name}__{alias}": part
            for alias, part in zip(
                key.column_aliases(), key.flat_parts(value=self._owner.pk)
            )
        }
        queryset = (
            ormar.QuerySet(
                model_cls=self.relation.to, proxy_source_model=self._owner.__class__
            )
            .select_related(related_field_name)
            .filter(**kwargs)
        )
        return queryset

    async def remove(  # type: ignore
        self, item: "T", keep_reversed: bool = True
    ) -> None:
        """
        Removes the related from relation with parent.

        Through models are automatically deleted for m2m relations, before the
        child is removed from the relation in memory.

        For reverse FK relations keep_reversed flag marks if the reversed models
        should be kept or deleted from the database too (False means that models
        will be deleted, and not only removed from relation).

        A child removed from the list by hand, and not saved since, is removed
        too.

        :param item: child to remove from relation
        :type item: Model
        :param keep_reversed: flag if the reversed model should be kept or deleted too
        :type keep_reversed: bool
        :raises NoMatch: when the relation does not list ``item``
        :raises ModelPersistenceError: when ``item`` would be kept with its
            required foreign key set to None, before anything changes
        """
        self._verify_writable(item=item)
        removal_key = None
        if item not in self:
            removal_key = self._hand_removal_key(item=item)
            if removal_key is None:
                raise NoMatch(
                    f"Object {self._owner.get_name()} has no "
                    f"{item.get_name()} with given primary key!"
                )
        if keep_reversed:
            self._verify_unlinkable(item=item)
        await self._unlink(item=item, keep_reversed=keep_reversed)
        if removal_key is not None:
            self._forget_hand_removal(key=removal_key)

    def _verify_unlinkable(self, item: "T") -> None:
        """
        :param item: child of a reverse foreign key list to keep, unlinked
        :type item: Model
        :raises ModelPersistenceError: when the foreign key of the children
            is required, so it cannot be set to None
        """
        if (
            self.type_ == ormar.RelationType.REVERSE
            and not self._child_field().nullable
        ):
            raise required_key_error(
                children=f"{item.get_name()} {item.pk}",
                owner_name=self._owner.get_name(),
                field_name=self.related_field_name,
            )

    async def _unlink(self, item: "T", keep_reversed: bool) -> None:
        """
        Unlinks ``item`` from the owner in the database and in memory, with
        the relation signals: deletes the through model of a many to many
        relation, sets the foreign key of a reverse child to None and updates
        it, or deletes it with ``keep_reversed=False``. The list no longer
        lists ``item``.

        :param item: child to unlink
        :type item: Model
        :param keep_reversed: keep a reverse child, unlinked, instead of
            deleting it
        :type keep_reversed: bool
        """
        await self._owner.signals.pre_relation_remove.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
        )
        if self.type_ == ormar.RelationType.MULTIPLE:
            await self.queryset_proxy.delete_through_instance(child_pk=item.pk)
        if item in self:
            self._pop_entry(index=self._relation_cache[item.__hash__()])
        self._unlink_in_memory(item=item)
        if self.type_ != ormar.RelationType.MULTIPLE:
            if keep_reversed:
                setattr(item, self.related_field_name, None)
                await item.update()
            else:
                await item.delete()
        await self._owner.signals.post_relation_remove.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
        )

    def _unlink_in_memory(self, item: "T") -> None:
        """
        Unlinks ``item`` from the owner in memory: a many to many item no
        longer lists the owner, and the foreign key of a reverse child no
        longer holds it.

        :param item: child to unlink
        :type item: Model
        """
        relation_name = self.related_field_name
        if self.type_ == ormar.RelationType.MULTIPLE:
            item._orm.remove(name=relation_name, child=self._owner)
        else:
            # the foreign key may hold another instance of the owner row
            item._orm.detach(name=relation_name)
        self.relation.remove(child=item)

    def _hand_removal_key(self, item: "T") -> Optional[int]:
        """
        :param item: child the list does not list
        :type item: Model
        :return: the key of the record of ``item`` as a child removed from the
            list by hand that ``save_related()`` would unlink, None when it
            has none
        :rtype: Optional[int]
        """
        record = self.relation.hand_edits
        removal = None if record is None else record.removed.get(id(item))
        if removal is None or self._removal_target(removal=removal) is not item:
            return None
        return id(item)

    def _forget_hand_removal(self, key: int) -> None:
        """
        Drops the record of a child removed from the list by hand once it is
        unlinked; the relation keeps no empty record.

        :param key: key of the record
        :type key: int
        """
        relation = self.relation
        record = relation.hand_edits
        if record is not None:
            record.removed.pop(key, None)
            if not record:
                relation.hand_edits = None

    def _removal_target(self, removal: "HandRemoval") -> Any:
        """
        Decides what ``save_related()`` does for a model removed from the list
        by hand: nothing (``KEEP``) when its row is listed again or, for a
        reverse foreign key, when the model points at another parent or at
        none since; else it unlinks the model, or its row by key (None) when
        the model was dropped.

        :param removal: record of the removed model
        :type removal: HandRemoval
        :return: the model to unlink, None to unlink its row by key, or KEEP
        :rtype: Any
        """
        model = referent(value=removal.entry)
        if model is None:
            listed = removal.pk is None or removal.row_key in self._relation_cache
            return KEEP if listed else None
        if model.__hash__() in self._relation_cache or (
            self.type_ == ormar.RelationType.REVERSE
            and not self._points_at_owner(model=model)
        ):
            return KEEP
        return model

    async def verify_hand_edits(self) -> None:
        """
        Checks, before ``save_related()`` writes anything, that every child of
        a reverse foreign key list removed by hand can be unlinked.

        :raises ModelPersistenceError: when a removed child stored in the
            database points at the owner and its foreign key is required
        """
        record = self.relation.hand_edits
        if (
            record is None
            or self.type_ != ormar.RelationType.REVERSE
            or self._child_field().nullable
        ):
            return
        for removal in record.removed.values():
            target = self._removal_target(removal=removal)
            if target is KEEP:
                continue
            if target is None:
                if not await self._stored_row(pk=removal.pk).exists():
                    continue
                children = f"{self._to.get_name()} {removal.pk}"
            elif not target.persisted:
                continue
            else:
                children = f"{target.get_name()} {target.pk}"
            raise required_key_error(
                children=children,
                owner_name=self._owner.get_name(),
                field_name=self.related_field_name,
            )

    async def save_hand_edits(self) -> int:
        """
        Writes the edits made to the list by hand, for ``save_related()``,
        once the owner is saved: a child removed from the list is unlinked as
        by ``remove()`` (a reverse child is kept, its foreign key set to None),
        and a child put into it is linked as by ``add()``. The order of the
        list is not saved. Each edit leaves the record once it is written.

        :return: number of children linked or unlinked
        :rtype: int
        """
        relation = self.relation
        record = relation.hand_edits
        if record is None:
            return 0
        count = 0
        for key, removal in list(record.removed.items()):
            count += await self._save_removal(removal=removal)
            record.removed.pop(key, None)
        for key, addition in list(record.added.items()):
            count += await self._save_addition(addition=addition)
            record.added.pop(key, None)
        # edits made meanwhile, e.g. by a signal receiver, wait for the next save
        if relation.hand_edits is record and not record:
            relation.hand_edits = None
        return count

    async def _save_removal(self, removal: "HandRemoval") -> int:
        """
        :param removal: record of a model removed from the list by hand
        :type removal: HandRemoval
        :return: number of children unlinked in the database
        :rtype: int
        """
        target = self._removal_target(removal=removal)
        if target is KEEP:
            return 0
        if target is None:
            # the model was dropped: its row is unlinked by key, without signals
            if self.type_ == ormar.RelationType.MULTIPLE:
                removed = await self.queryset_proxy.delete_through_instance(
                    child_pk=removal.pk
                )
            else:
                removed = await self._stored_row(pk=removal.pk).update(
                    each=False, **{self.related_field_name: None}
                )
            return int(bool(removed))
        if not target.persisted:
            self._unlink_in_memory(item=target)
            return 0
        await self._unlink(item=target, keep_reversed=True)
        return 1

    async def _save_addition(self, addition: "HandAddition") -> int:
        """
        :param addition: record of a model put into the list by hand
        :type addition: HandAddition
        :return: number of children linked in the database
        :rtype: int
        """
        model = referent(value=addition.entry)
        if model is None or not self._lists_model(model=model):
            return 0
        if self.type_ == ormar.RelationType.REVERSE:
            parent_values = cast(dict, self._parent_values(model=model))
            # a parent set since the model was put into the list wins
            if self._points_at_owner(model=model) or (
                parent_values != addition.parent_values
                and any(value is not None for value in parent_values.values())
            ):
                return 0
        elif not model.persisted:
            # the through model refers to the row of the item
            await model.upsert(__force_save__=True)
        await self.add(model)
        return 1

    def _stored_row(self, pk: Any) -> "QuerySet[T]":
        """
        :param pk: primary key of a child dropped after it was removed from
            the list by hand
        :type pk: Any
        :return: queryset of its row while the row points at the owner
        :rtype: QuerySet
        """
        return ormar.QuerySet(model_cls=self._to).filter(
            pk=pk, **{self.related_field_name: referent(value=self._owner)}
        )

    async def add(self, item: "T", **kwargs: Any) -> None:
        """
        Adds child model to relation.

        For ManyToMany relations through instance is automatically created,
        adding an already linked child updates the existing through instance.
        For reverse ForeignKey relations child is inserted if it does not exist
        in the database yet (also when its pk is already set), otherwise updated.

        :param kwargs: dict of additional keyword arguments for through instance
        :type kwargs: Any
        :param item: child to add to relation
        :type item: Model
        """
        self._verify_writable(item=item)
        relation_name = self.related_field_name
        await self._owner.signals.pre_relation_add.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
            passed_kwargs=kwargs,
        )
        self._check_if_model_saved()
        if self.type_ == ormar.RelationType.MULTIPLE:
            await self.queryset_proxy.upsert_through_instance(item, **kwargs)
            setattr(self._owner, self.field_name, item)
        else:
            # a saved child is known to exist, so only an unsaved one (i.e. with
            # a preset pk) needs the existence check; read it before setattr
            # marks the child as unsaved
            check_exists = not item.saved
            setattr(item, relation_name, self._owner)
            self._hold(child=item, owner=referent(value=self._owner))
            await item.upsert(__force_save__=check_exists)
        await self._owner.signals.post_relation_add.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
            passed_kwargs=kwargs,
        )
