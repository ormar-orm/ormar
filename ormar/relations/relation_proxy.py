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
    Union,
    cast,
)
from weakref import ProxyTypes

from typing_extensions import Self, SupportsIndex

import ormar
from ormar.exceptions import NoMatch, RelationshipInstanceError
from ormar.relations.hand_edits import HandAction, HandEditsPlan, PlannedHandEdit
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
    from ormar.relations.hand_edits import HandAddition, HandEdits, HandRemoval
    from ormar.relations.pending_entries import PendingEntries
else:
    T = TypeVar("T", bound="Model")


# set of the weak proxy types, for a hashed membership check per entry
WEAK_PROXY_TYPES = frozenset(ProxyTypes)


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
            self._note_hand_edit(added=[(model, entry)], removed=[])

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
            added = value
        else:
            value = self._hand_added_entry(entry=value)
            self._take_linked(child=value)
            added = [value]
        self._edit(
            change=lambda: list.__setitem__(self, index, value),
            added=added,
            removed=self._entries_at(index=index),
        )

    def __delitem__(self, index: Any) -> None:
        """
        Removes entries by hand, in memory only (see ``_edit``).

        :param index: position or slice to remove
        :type index: Any
        """
        self._edit(
            change=lambda: list.__delitem__(self, index),
            removed=self._entries_at(index=index),
        )

    def _entries_at(self, index: Any) -> list:
        """
        Reads the entries an edit by hand at ``index`` removes, before the
        edit, so they are recorded as removed (see ``_edit``).

        Example::

            # album.tracks lists One, Two
            album.tracks._entries_at(index=0)  # -> [One]
            album.tracks._entries_at(index=slice(0, 2))  # -> [One, Two]
            album.tracks._entries_at(index=5)  # -> []

        :param index: position or slice of an edit by hand
        :type index: Any
        :return: the entries listed there, none for a position outside the
            list, as the edit raises then
        :rtype: list
        """
        try:
            entries = list.__getitem__(self, index)
        except (IndexError, TypeError):
            return []
        return entries if isinstance(index, slice) else [entries]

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
            self._edit(change=lambda: list.insert(self, index, entry), added=[entry])

    def extend(self, items: Iterable["T"]) -> None:
        """
        Appends entries by hand, in memory only (see ``_edit``).

        :param items: entries to append; taken all before the list changes
        :type items: Iterable[T]
        :raises TypeError: when an entry has no hash, the list stays as it was
        """
        entries = self._hand_added(entries=items, take_linked=False)
        start = list.__len__(self)
        self._edit(change=lambda: list.extend(self, entries), added=entries)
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
        self._edit(change=lambda: list.extend(self, entries), added=entries)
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
        self._edit(
            change=lambda: list.__imul__(self, times),
            removed=list.copy(self) if operator.index(times) <= 0 else [],
        )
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

    def _edit(
        self,
        change: Callable[[], Any],
        added: Iterable[Any] = (),
        removed: Iterable[Any] = (),
    ) -> None:
        """
        Applies a plain list edit made by hand, then re-indexes the list in
        O(n) with the entries listed before it, also when the edit raises
        part-way (e.g. a sort key that fails), as the list may have changed
        already. A hand edit changes only the list in memory: it neither links
        nor unlinks children, ``save_related()`` does (see
        ``plan_hand_edits``), so the models the edit put into or removed from
        the list are recorded (see ``_note_hand_edit``). The relation's own
        changes use ``_append_entry`` and ``_pop_entry``.

        Example::

            # what ``del album.tracks[0]`` runs, the list listing One, Two
            album.tracks._edit(
                change=lambda: list.__delitem__(album.tracks, 0),
                removed=album.tracks._entries_at(index=0),
            )
            album.tracks  # -> [Two]
            album._orm._relations["tracks"].hand_edits.removed
            # -> {id(one): HandRemoval(entry=<weakproxy to One>, linked=True, ...)}

        :param change: the edit of the list
        :type change: Callable[[], Any]
        :param added: entries the edit puts into the list
        :type added: Iterable[Any]
        :param removed: entries the edit removes from the list
        :type removed: Iterable[Any]
        """
        before = list.copy(self)
        # a model listed already is not put into the list
        added_models = self._unlisted_models(entries=added)
        try:
            change()
        except BaseException:
            # an edit that raises puts nothing into the list
            added_models = []
            raise
        finally:
            self._reindex(before=before)
            # a model still listed by another entry is not removed
            removed_models = self._unlisted_models(entries=removed)
            if added_models or removed_models:
                self._note_hand_edit(added=added_models, removed=removed_models)

    def _unlisted_models(self, entries: Iterable[Any]) -> list[tuple[Any, Any]]:
        """
        Picks the models of ``entries`` the list does not list (any more), so
        an edit that leaves a model listed, e.g. a duplicate appended, records
        nothing for it. Dead weak entries are skipped.

        Example::

            # album.tracks lists One
            album.tracks._unlisted_models(entries=[one, three])
            # -> [(three, three)], One is listed

        :param entries: entries put into or removed from the list
        :type entries: Iterable[Any]
        :return: the live models of the entries that the list does not list,
            each with its entry
        :rtype: list[tuple[Any, Any]]
        """
        cache = self._relation_cache
        unlisted = []
        for entry in entries:
            model = referent(value=entry) if type(entry) in WEAK_PROXY_TYPES else entry
            # ``_lists_model`` inlined for the common miss of the index cache
            if model is not None and (
                model.__hash__() not in cache or not self._lists_model(model=model)
            ):
                unlisted.append((model, entry))
        return unlisted

    def live_models(self) -> list["T"]:
        """
        Returns the models the list holds, without its dead weak entries;
        ``ManyToManyDescriptor`` reads them before an assignment to tell the
        models the assignment puts into the list.

        Example::

            album.tracks.live_models()  # -> [One, Two]

        :return: the live models the list holds, in its order
        :rtype: list[T]
        """
        return [
            model
            for entry in list.copy(self)
            if (model := referent(value=entry)) is not None
        ]

    def note_assigned(self, listed_before: list["T"]) -> None:
        """
        Records the models an assignment of the relation (``post.tags =
        [tag]``) put into the list as put there by hand, so ``save_related()``
        links them, without relation signals, as after ``append()``.

        Example::

            listed = post.tags.live_models()  # -> [news]
            # post.tags = [news, tech] assigns, then calls
            post.tags.note_assigned(listed_before=listed)
            post._orm._relations["tags"].hand_edits.added
            # -> {id(tech): HandAddition(entry=<weakproxy to tech>, parent=None)}

        :param listed_before: the live models the list held before the
            assignment
        :type listed_before: list[T]
        """
        listed = {id(model) for model in listed_before}
        added = [
            (model, entry)
            for entry in list.copy(self)
            if (model := referent(value=entry)) is not None and id(model) not in listed
        ]
        if added:
            self._note_hand_edit(added=added, removed=[])

    def _note_hand_edit(
        self, added: list[tuple[Any, Any]], removed: list[tuple[Any, Any]]
    ) -> None:
        """
        Records the models a hand edit put into or removed from the list, so
        ``save_related()`` links or unlinks them. Nothing is recorded for a
        list the relation no longer uses, or once the relation is gone.

        Example::

            album.tracks._note_hand_edit(added=[(three, three)], removed=[(one, one)])
            record = album._orm._relations["tracks"].hand_edits
            record.added  # -> {id(three): HandAddition(entry=..., parent=None)}
            record.removed  # -> {id(one): HandRemoval(entry=..., linked=True, ...)}

        :param added: models put into the list, with their entries
        :type added: list[tuple[Any, Any]]
        :param removed: models removed from the list, with their entries
        :type removed: list[tuple[Any, Any]]
        """
        try:
            relation = self.relation
            if relation.related_models is not self:
                return
        except ReferenceError:
            return
        record = relation.hand_edits_record()
        for model, entry in removed:
            record.note_removed(
                model=model, entry=entry, linked=self._links_owner(model=model)
            )
        # read once: a child put into the list mostly holds no parent
        name = (
            self.related_field_name
            if self.type_ == ormar.RelationType.REVERSE
            else None
        )
        for model, entry in added:
            record.note_added(
                model=model,
                entry=entry,
                parent=None if name is None else self._held_parent(model=model),
            )

    def _lists_model(self, model: Any) -> bool:
        """
        Tells whether the list lists this very instance; another instance
        of the same row does not count.

        Example::

            # album.tracks lists One (Track id=1)
            album.tracks._lists_model(model=one)  # -> True
            album.tracks._lists_model(model=Track(id=1, title="One"))  # -> False

        :param model: model to look for
        :type model: Any
        :return: whether the list lists ``model`` itself, in O(1) unless
            another instance of its row is listed first
        :rtype: bool
        """
        position = self._relation_cache.get(model.__hash__())
        if position is None:
            return False
        # a position past the end is left by an edit bypassing the list
        return (
            position < list.__len__(self)
            and referent(value=list.__getitem__(self, position)) is model
        ) or self._find_by_identity(item=model) is not None

    def _related_model(self, item: Any) -> tuple["T", bool]:
        """
        Turns the child given to ``add()`` or ``remove()`` into the child model:
        a model as it is, a key or a dict holding only the key into the child
        the list lists under that key, or else into the key-only model built
        from it, and a dict with more fields into the full model (see
        ``ForeignKeyField.related_model_of``). Tells also whether the child was
        given by its key, so only its foreign key is written.

        Example::

            # post.tags lists news (Tag id=1)
            post.tags._related_model(item={"id": 1})  # (news, True)
            post.tags._related_model(item=2)  # (key-only Tag(id=2), True)
            post.tags._related_model(item={"id": 1, "name": "x"})
            # (Tag(id=1, name="x"), False)
            post.tags._related_model(item=news)  # (news, False)

        :param item: child model, dict, key or composite key tuple
        :type item: Any
        :raises RelationshipInstanceError: for a model of another class or a key
            of another type
        :return: the child model, and whether it was given by its key
        :rtype: tuple[Model, bool]
        """
        field = self._owner_field()
        owner = cast("Model", referent(value=self._owner))
        model = cast("T", field.related_model_of(value=item, parent=owner))
        if model is item or not model.__pk_only__:
            return model, False
        position = self.position_of(item=model)
        # a position past the end is left by an edit bypassing the list
        if position is None or position >= list.__len__(self):
            return model, True
        listed = referent(value=list.__getitem__(self, position))
        return (model if listed is None else cast("T", listed)), True

    def _key_of_dict(self, item: dict) -> Any:
        """
        Reads the key of a child given as a dict, converted to the types of the
        key fields as for a child given to ``add()``.

        Example::

            # album.tracks lists Track models, whose key is id
            album.tracks._key_of_dict(item={"id": "4", "title": "x"})  # 4
            album.tracks._key_of_dict(item={"title": "x"})  # None

        :param item: values of the child, other fields than the key are ignored
        :type item: dict
        :raises ValidationError: if a value does not fit the type of its field
        :raises QueryDefinitionError: if the values don't match the key's columns
        :return: key of the child, ``None`` when the dict lacks a part of it
        :rtype: Any
        """
        child_key = self._to.ormar_config.pk
        key = child_key.lookup(kwargs=item)
        if key is None:
            return None
        typed = self._owner_field().typed_key_only(value=key)
        return child_key.value_from(data=vars(typed))

    def _owner_field(self) -> "ForeignKeyField":
        """
        Returns the field on the owner's side of the relation, the one this
        list is the value of.

        Example::

            album.tracks._owner_field()  # -> Album.ormar_config.model_fields["tracks"]
            post.tags._owner_field()  # -> Post.ormar_config.model_fields["tags"]

        :return: the relation field of the owner
        :rtype: ForeignKeyField
        """
        return cast(
            "ForeignKeyField", self._owner.ormar_config.model_fields[self.field_name]
        )

    def _child_field(self) -> "ForeignKeyField":
        """
        Returns the field on the children's side of the relation.

        Example::

            album.tracks._child_field()  # -> Track.ormar_config.model_fields["album"]
            post.tags._child_field()  # -> Tag.ormar_config.model_fields["posts"]

        :return: the foreign key of the children that points at the owner, or
            the field of the children leading back for many to many lists
        :rtype: ForeignKeyField
        """
        return cast(
            "ForeignKeyField",
            self._to.ormar_config.model_fields[self.related_field_name],
        )

    def _held_parent(self, model: Any) -> Any:
        """
        Reads the parent a reverse child holds as it is, without restoring a
        dropped weak parent (see ``_parent_of``), e.g. to record it when the
        child is put into the list by hand.

        Example::

            album = await Album.objects.select_related(related="tracks").get()
            album.tracks._held_parent(model=album.tracks[0])
            # -> <weakproxy to album>
            album.tracks._held_parent(model=Track(title="new"))  # -> None

        :param model: child listed in a reverse foreign key list
        :type model: Any
        :return: the parent the foreign key relation of ``model`` holds, a
            model or a weak proxy to one (maybe dropped), or None; no relation
            is built for a child without one
        :rtype: Any
        """
        relation = model._orm._relations.get(self.related_field_name)
        return None if relation is None else relation.related_models

    def _parent_of(self, model: Any) -> Any:
        """
        Reads the parent of a reverse child (see ``_held_parent``); a dropped
        weak parent is read through the relation, which restores it from its
        key.

        Example::

            album.tracks._parent_of(model=one)  # -> album (as a weak proxy)
            # once the album One held is dropped, its key-only copy:
            album.tracks._parent_of(model=one)  # -> Album(id=1), key-only
            album.tracks._parent_of(model=Track(title="new"))  # -> None

        :param model: child listed in a reverse foreign key list
        :type model: Any
        :return: the parent the foreign key of ``model`` holds, or None
        :rtype: Any
        """
        parent = self._held_parent(model=model)
        if type(parent) in WEAK_PROXY_TYPES and referent(value=parent) is None:
            parent = getattr(model, self.related_field_name)
        return parent

    def _links_owner(self, model: Any) -> bool:
        """
        Tells whether ``model`` is linked to the owner in memory, so removing
        it from the list by hand is recorded as an unlink to write.

        Example::

            album.tracks._links_owner(model=one)  # -> True, one.album is album
            album.tracks._links_owner(model=Track(title="new"))  # -> False
            post.tags._links_owner(model=news)  # -> True when news.posts lists post

        :param model: child of the list
        :type model: Any
        :return: whether ``model`` is linked to the owner: its foreign key
            holds the owner row, or for many to many it lists the owner
        :rtype: bool
        """
        if self.type_ == ormar.RelationType.REVERSE:
            parent = model.__dict__.get(self.related_field_name)
            # the common case, a child holding the owner itself, is checked first
            return parent is not None and (
                referent(value=parent) is referent(value=self._owner)
                or self._points_at_owner(model=model)
            )
        # the slot in ``__dict__`` may hold a placeholder, the relation holds the list
        relation = model._orm._relations.get(self.related_field_name)
        back = None if relation is None else relation.related_models
        return isinstance(back, RelationProxy) and referent(value=self._owner) in back

    def _points_at_owner(self, model: Any) -> bool:
        """
        Tells whether the foreign key of a reverse child refers to the owner's
        row, by instance or by the key values.

        Example::

            # album is Album(id=1)
            album.tracks._points_at_owner(model=one)  # -> True, holds album
            track = Track(title="n", album=Album(id=1, name="Blue"))
            album.tracks._points_at_owner(model=track)  # -> True, same row
            track = Track(title="n", album=Album(id=2, name="Red"))
            album.tracks._points_at_owner(model=track)  # -> False

        :param model: child of a reverse foreign key list
        :type model: Any
        :return: whether the foreign key of ``model`` holds the owner, or
            another instance of the owner's row
        :rtype: bool
        """
        parent = self._parent_of(model=model)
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
        removed = self._unlisted_models(entries=(popped,))
        if removed:
            self._note_hand_edit(added=[], removed=removed)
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
            f"{related_field_name}__{alias}__exact": part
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
        self, item: Union["T", dict[str, Any], Any], keep_reversed: bool = True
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

        Example::

            album = await Album.objects.select_related(related="tracks").get()
            track = album.tracks[0]
            await album.tracks.remove(item=track)  # track.album is None, row updated
            await album.tracks.remove(item=track)  # raises NoMatch, not listed

            track = album.tracks.pop(index=0)  # removed by hand
            await album.tracks.remove(item=track)  # unlinked in the database now

            await post.tags.remove(item=news)  # the through row is deleted
            await post.tags.remove(item={"id": 2})  # by the key, as a dict
            await post.tags.remove(item=3)  # or as the key itself
            await album.tracks.remove(item={"id": 4, "title": "x"})
            # only the key of a dict is read; only the album column is written

        :param item: child to remove from relation: a model, a dict, its key or
            a composite key tuple
        :type item: Union[Model, dict[str, Any], Any]
        :param keep_reversed: flag if the reversed model should be kept or deleted too
        :type keep_reversed: bool
        :raises NoMatch: when the relation does not list ``item``
        :raises ModelPersistenceError: when ``item`` would be kept with its
            required foreign key set to None, before anything changes
        :raises RelationshipInstanceError: for a model of another class or a key
            of another type, before anything changes
        :raises ValidationError: if a part of a composite key does not fit the type
            of its field
        :raises QueryDefinitionError: for a composite key dict giving its columns
            conflicting values or too few values, before anything changes
        """
        if isinstance(item, dict):
            # only the key of the dict names the child to remove
            item = self._key_of_dict(item=item)
        item, by_key = self._related_model(item=item)
        self._verify_writable(item=item)
        removed_by_hand = item not in self
        if removed_by_hand and not self._is_removed_by_hand(item=item):
            raise NoMatch(
                f"Object {self._owner.get_name()} has no "
                f"{item.get_name()} with given primary key!"
            )
        if keep_reversed:
            self._verify_unlinkable(item=item)
        await self._owner.signals.pre_relation_remove.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
        )
        await self._unlink(item=item, keep_reversed=keep_reversed, by_key=by_key)
        if removed_by_hand:
            self._forget_hand_removal(item=item)
        await self._owner.signals.post_relation_remove.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
        )

    def _verify_unlinkable(self, item: "T") -> None:
        """
        Checks that a reverse child can be kept unlinked, before ``remove()``
        changes anything; many to many items and nullable foreign keys pass.

        Example::

            # Book.author = ForeignKey(Album, nullable=False, related_name="books")
            album.books._verify_unlinkable(item=book)
            # raises ModelPersistenceError: Cannot unlink book 1 from album: ...
            album.tracks._verify_unlinkable(item=track)  # -> None, nullable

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

    async def _unlink(
        self, item: "T", keep_reversed: bool, by_key: bool = False
    ) -> None:
        """
        Unlinks ``item`` from the owner in the database and in memory, without
        the relation signals (``remove()`` sends them): deletes the through
        model of a many to many relation, sets the foreign key of a reverse
        child to None and updates it, or deletes it with
        ``keep_reversed=False``. The list no longer lists ``item``.

        Example::

            # album.tracks lists track and other
            await album.tracks._unlink(item=track, keep_reversed=True)
            album.tracks  # -> [other], track.album -> None
            await Track.objects.get(id=track.id)  # -> album=None in the row
            await album.tracks._unlink(item=other, keep_reversed=False)
            # other is deleted from the database

        :param item: child to unlink
        :type item: Model
        :param keep_reversed: keep a reverse child, unlinked, instead of
            deleting it
        :type keep_reversed: bool
        :param by_key: the child was given by its key, so only its foreign key
            is written
        :type by_key: bool
        """
        if self.type_ == ormar.RelationType.MULTIPLE:
            await self.queryset_proxy.delete_through_instance(child_pk=item.pk)
        if item in self:
            self._pop_entry(index=self._relation_cache[item.__hash__()])
        self._unlink_in_memory(item=item)
        if self.type_ != ormar.RelationType.MULTIPLE:
            if keep_reversed:
                setattr(item, self.related_field_name, None)
                await item.update(
                    _columns=self._written_columns(item=item, by_key=by_key)
                )
            else:
                await item.delete()

    def _written_columns(self, item: "T", by_key: bool) -> Optional[list[str]]:
        """
        Names the columns a link change of a reverse child writes: only its
        foreign key when the child holds only its key or was given by its key
        (its other values may be edits not meant to be saved), else all.

        Example::

            album.tracks._written_columns(item=track, by_key=True)  # ["album"]
            album.tracks._written_columns(item=track, by_key=False)  # None, all

        :param item: reverse child linked or unlinked
        :type item: Model
        :param by_key: the child was given by its key
        :type by_key: bool
        :return: the foreign key field, or None for all columns
        :rtype: Optional[list[str]]
        """
        if item.__pk_only__ or by_key:
            return [self.related_field_name]
        return None

    def _unlink_in_memory(self, item: "T") -> None:
        """
        Unlinks ``item`` from the owner in memory: a many to many item no
        longer lists the owner, and the foreign key of a reverse child no
        longer holds it.

        Example::

            # album.tracks lists only track
            album.tracks._unlink_in_memory(item=track)
            album.tracks  # -> [], track.album -> None
            # the row of track still holds the album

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

    def _is_removed_by_hand(self, item: "T") -> bool:
        """
        Tells whether ``remove()`` may unlink ``item`` that the list no longer
        lists, because it was taken out by hand and is still linked.

        Example::

            track = album.tracks.pop(index=0)
            album.tracks._is_removed_by_hand(item=track)  # -> True
            album.tracks._is_removed_by_hand(item=Track(title="new"))  # -> False

        :param item: child the list does not list
        :type item: Model
        :return: whether ``item`` was removed from the list by hand and
            ``save_related()`` would unlink it
        :rtype: bool
        """
        record = self.relation.hand_edits
        removal = None if record is None else record.removed.get(id(item))
        return (
            removal is not None
            and referent(value=removal.entry) is item
            and self._removal_action(removal=removal)
            in (HandAction.UNLINK, HandAction.UNLINK_IN_MEMORY)
        )

    def _forget_hand_removal(self, item: "T") -> None:
        """
        Drops the record of ``item``, removed from the list by hand, once it
        is unlinked; an empty record is dropped.

        Example::

            track = album.tracks.pop(index=0)
            album.tracks._forget_hand_removal(item=track)
            album._orm._relations["tracks"].hand_edits  # -> None

        :param item: the unlinked child
        :type item: Model
        """
        relation = self.relation
        record = cast("HandEdits", relation.hand_edits)
        del record.removed[id(item)]
        if not record:
            relation.hand_edits = None

    def _removal_action(self, removal: "HandRemoval") -> HandAction:
        """
        Decides what ``save_related()`` does with a model removed from the
        list by hand: nothing when it was not linked to the owner then, when
        its row is listed again or, for a reverse foreign key, when the model
        was given another parent since; else it unlinks the model, or its row
        by key when the model was dropped.

        Example::

            track = album.tracks.pop(index=0)  # stored, linked to album
            record = album._orm._relations["tracks"].hand_edits
            removal = record.removed[id(track)]
            album.tracks._removal_action(removal=removal)  # -> HandAction.UNLINK
            album.tracks.append(item=track)  # listed again
            album.tracks._removal_action(removal=removal)  # -> HandAction.KEEP
            # once track is dropped, not listed -> HandAction.UNLINK_BY_KEY

        :param removal: record of the removed model
        :type removal: HandRemoval
        :return: the action
        :rtype: HandAction
        """
        model = referent(value=removal.entry)
        if model is None:
            if (
                not removal.linked
                or removal.pk is None
                or removal.row_key in self._relation_cache
            ):
                return HandAction.KEEP
            return HandAction.UNLINK_BY_KEY
        if (
            not removal.linked
            or model.__hash__() in self._relation_cache
            or (
                self.type_ == ormar.RelationType.REVERSE
                and self._parent_of(model=model) is not None
                and not self._points_at_owner(model=model)
            )
        ):
            return HandAction.KEEP
        # a key-only model refers to a stored row
        if model.persisted or model.__pk_only__:
            return HandAction.UNLINK
        return HandAction.UNLINK_IN_MEMORY

    def _addition_action(self, addition: "HandAddition") -> HandAction:
        """
        Decides what ``save_related()`` does with a model put into the list by
        hand: nothing when the list no longer lists it or, for a reverse
        foreign key, when the model holds the owner already or was given
        another parent since; else it links the model.

        Example::

            three = Track(title="Three")
            album.tracks.append(item=three)
            record = album._orm._relations["tracks"].hand_edits
            album.tracks._addition_action(addition=record.added[id(three)])
            # -> HandAction.LINK; after three.album = other_album -> KEEP

        :param addition: record of the added model
        :type addition: HandAddition
        :return: the action
        :rtype: HandAction
        """
        model = referent(value=addition.entry)
        if model is None or not self._lists_model(model=model):
            return HandAction.KEEP
        if self.type_ == ormar.RelationType.REVERSE and (
            self._points_at_owner(model=model)
            or self._given_parent_since(model=model, addition=addition)
        ):
            return HandAction.KEEP
        return HandAction.LINK

    def _given_parent_since(self, model: Any, addition: "HandAddition") -> bool:
        """
        Tells a parent given to ``model`` since it was put into the list by
        hand, which wins over the edit, by the parent instance, not by its
        key: a key changed since is still the same parent.

        Example::

            three = Track(title="Three")
            album.tracks.append(item=three)
            addition = album._orm._relations["tracks"].hand_edits.added[id(three)]
            album.tracks._given_parent_since(model=three, addition=addition)
            # -> False
            three.album = other_album
            album.tracks._given_parent_since(model=three, addition=addition)
            # -> True

        :param model: child put into the list by hand
        :type model: Any
        :param addition: record of the child
        :type addition: HandAddition
        :return: whether the foreign key of ``model`` holds another parent
            than the one it held then
        :rtype: bool
        """
        current = self._parent_of(model=model)
        if current is None:
            return False
        if addition.parent is None:
            return True
        held = referent(value=addition.parent)
        if held is not None:
            return referent(value=current) is not held
        # the parent held then was dropped: a key-only parent restored from
        # its key is still that parent
        return not current.__pk_only__

    async def plan_hand_edits(self) -> HandEditsPlan:
        """
        Decides, before ``save_related()`` writes anything, what it does with
        each edit made to the list by hand (see ``save_hand_edits``), so a
        child that cannot be unlinked raises before anything is written.

        Example::

            track = album.tracks.pop(index=0)  # a stored track
            album.tracks.append(Track(title="Three"))
            plan = await album.tracks.plan_hand_edits()
            [(edit.action, edit.added) for edit in plan.edits]
            # -> [(HandAction.UNLINK, False), (HandAction.LINK, True)]

            book = album.books.pop(index=0)  # Book.author is not nullable
            await album.books.plan_hand_edits()  # raises ModelPersistenceError

        :raises ModelPersistenceError: when a removed child stored in the
            database points at the owner and its foreign key is required
        :return: the record and the action of each of its edits
        :rtype: HandEditsPlan
        """
        record = cast("HandEdits", self.relation.hand_edits)
        edits = [
            PlannedHandEdit(
                key=key,
                action=self._removal_action(removal=removal),
                entry=removal.entry,
                pk=removal.pk,
                added=False,
            )
            for key, removal in record.removed.items()
        ] + [
            PlannedHandEdit(
                key=key,
                action=self._addition_action(addition=addition),
                entry=addition.entry,
                pk=None,
                added=True,
            )
            for key, addition in record.added.items()
        ]
        if (
            self.type_ == ormar.RelationType.REVERSE
            and not self._child_field().nullable
        ):
            for edit in edits:
                await self._verify_planned_unlink(edit=edit)
        return HandEditsPlan(record=record, edits=edits)

    async def _verify_planned_unlink(self, edit: PlannedHandEdit) -> None:
        """
        Checks one planned edit of a list whose children's foreign key is
        required: unlinking a stored child, or the row of a dropped one that
        still points at the owner, would set the key to None, so it raises.

        Example::

            book = album.books.pop(index=0)  # Book.author is not nullable
            edit = PlannedHandEdit(
                key=id(book), action=HandAction.UNLINK, entry=book, pk=1, added=False
            )
            await album.books._verify_planned_unlink(edit=edit)
            # raises ModelPersistenceError: Cannot unlink book 1 from album: ...
            # a LINK or KEEP edit -> None

        :param edit: planned edit of a list of children with a required key
        :type edit: PlannedHandEdit
        :raises ModelPersistenceError: when the edit unlinks a stored child,
            or the row of a dropped child that still points at the owner
        """
        if edit.action == HandAction.UNLINK:
            model = referent(value=edit.entry)
            children = f"{model.get_name()} {model.pk}"
        elif edit.action == HandAction.UNLINK_BY_KEY and (
            await self._stored_row(pk=edit.pk).exists()
        ):
            children = f"{self._to.get_name()} {edit.pk}"
        else:
            return
        raise required_key_error(
            children=children,
            owner_name=self._owner.get_name(),
            field_name=self.related_field_name,
        )

    async def save_hand_edits(self, plan: HandEditsPlan, save_all: bool) -> int:
        """
        Writes the edits made to the list by hand, for ``save_related()``,
        once the owner is saved, as ``plan_hand_edits`` decided: a child
        removed from the list is unlinked as by ``remove()`` (a reverse child
        is kept, its foreign key set to None), and a child put into it is
        linked; the loop of ``save_related()`` over the list then saves the
        children linked in memory. No relation signals are sent: edits by hand
        are a safety net, ``add()`` and ``remove()`` are the relation API. The
        order of the list is not saved. Each edit leaves the record once it is
        written; the edits made meanwhile wait for the next save. A list
        loaded again since the plan writes nothing.

        Example::

            track = album.tracks.pop(index=0)  # stored Track One
            album.tracks.append(Track(title="Three"))  # not saved yet
            plan = await album.tracks.plan_hand_edits()
            await album.tracks.save_hand_edits(plan=plan, save_all=False)
            # -> 1: One is unlinked in the database, Three is linked in memory
            # and saved later by the loop of ``save_related()``
            album._orm._relations["tracks"].hand_edits  # -> None

        :param plan: the plan of the edits
        :type plan: HandEditsPlan
        :param save_all: whether ``save_related()`` saves every child of the
            list anyway
        :type save_all: bool
        :return: number of children linked or unlinked here
        :rtype: int
        """
        relation = self.relation
        record = plan.record
        if relation.hand_edits is not record:
            return 0
        count = 0
        for edit in plan.edits:
            model = referent(value=edit.entry)
            if edit.action == HandAction.LINK:
                count += await self._link_added(item=model, save_all=save_all)
            else:
                count += await self._apply_hand_removal(edit=edit, model=model)
            (record.added if edit.added else record.removed).pop(edit.key, None)
        if relation.hand_edits is record and not record:
            relation.hand_edits = None
        return count

    async def _apply_hand_removal(self, edit: PlannedHandEdit, model: Any) -> int:
        """
        Writes one planned removal (see ``HandAction``): unlinks the model in
        the database and in memory, in memory only, or its row by key.

        Example::

            track = album.tracks.pop(index=0)  # stored, linked to album
            plan = await album.tracks.plan_hand_edits()  # action UNLINK
            await album.tracks._apply_hand_removal(edit=plan.edits[0], model=track)
            # -> 1, track.album -> None in memory and in the database
            # UNLINK_BY_KEY (track dropped) -> 1 when its row still pointed
            # at album, else 0; UNLINK_IN_MEMORY and KEEP -> 0

        :param edit: planned edit of a model removed from the list by hand
        :type edit: PlannedHandEdit
        :param model: the model, None when it was dropped
        :type model: Any
        :return: number of children unlinked in the database here
        :rtype: int
        """
        if edit.action == HandAction.UNLINK:
            await self._unlink(item=model, keep_reversed=True)
            return 1
        if edit.action == HandAction.UNLINK_IN_MEMORY:
            self._unlink_in_memory(item=model)
            return 0
        if edit.action == HandAction.UNLINK_BY_KEY:
            # the model was dropped: its row is unlinked by key
            if self.type_ == ormar.RelationType.MULTIPLE:
                removed = await self.queryset_proxy.delete_through_instance(
                    child_pk=edit.pk
                )
            else:
                removed = await self._stored_row(pk=edit.pk).update(
                    each=False, **{self.related_field_name: None}
                )
            return int(bool(removed))
        return 0

    async def _link_added(self, item: "T", save_all: bool) -> int:
        """
        Links ``item``, put into the list by hand, without relation signals.
        A many to many item stored in the database and not changed since, or
        a key-only one, gets its through model row, with the through model
        fields it carries, unless the loop saves it anyway; a row already
        holding those values is not written and counts 0. A key-only
        reverse child, which the loop skips, gets its foreign key written.
        Other children are linked in memory, and the loop of
        ``save_related()`` over the list saves them, with their own relations
        first under ``follow=True``.

        Example::

            await post.tags._link_added(item=news, save_all=False)
            # -> 1, news is saved: its through row is written here
            await post.tags._link_added(item=news, save_all=False)
            # -> 0, the row is stored already
            await post.tags._link_added(item=Tag(name="new"), save_all=False)
            # -> 0, registered in memory, saved by the loop
            await album.tracks._link_added(item=Track(title="Three"), save_all=False)
            # -> 0, track.album -> album, saved by the loop

        :param item: child to link
        :type item: Model
        :param save_all: whether the loop saves every child of the list
        :type save_all: bool
        :return: number of through rows inserted or changed, or of children
            linked in the database, here
        :rtype: int
        """
        if self.type_ == ormar.RelationType.MULTIPLE:
            written = False
            if item.__pk_only__ or (item.persisted and item.saved and not save_all):
                # the loop skips saved items: their row is written here
                self._check_if_model_saved()
                written = await self.queryset_proxy.link_through_instance(
                    child=item, **self.through_values(item=item)
                )
            self._register_on_owner(item=item)
            return int(written)
        setattr(item, self.related_field_name, self._owner)
        self._hold(child=item, owner=referent(value=self._owner))
        if not item.__pk_only__:
            return 0
        # the loop skips key-only models: only the foreign key is written
        await item.update(_columns=[self.related_field_name])
        return 1

    def _register_on_owner(self, item: "T") -> None:
        """
        Registers a many to many ``item`` linked by the relation itself on
        both sides in memory, so it is not recorded as put into the list by
        hand, as an assignment of the relation is.

        Example::

            post.tags._register_on_owner(item=news)
            post.tags  # -> [news]
            news.posts  # -> [post]
            post._orm._relations["tags"].hand_edits  # -> None

        :param item: the linked item
        :type item: Model
        """
        owner = referent(value=self._owner)
        owner.ormar_config.model_fields[self.field_name].expand_relationship(
            value=item, child=owner
        )

    def through_values(self, item: "T") -> dict[str, Any]:
        """
        Gives the values of the through model an item of a many to many list
        carries, used to fill the through row when the item is linked. A
        generated primary key of the through model and its relations are left
        out; a natural key is kept. Columns the through model was loaded without
        are left out too: a stored link keeps their values and a new one gets
        their defaults.

        Example::

            post = Post(
                id=1, title="t", tags=[{"id": 1, "posttag": {"sort": 5}}, {"id": 2}]
            )
            post.tags.through_values(item=post.tags[0])
            # -> {"sort": 5}

            post.tags.through_values(item=post.tags[1])
            # -> {}

            tags = Post.objects.select_related("tags")
            post = await tags.exclude_fields("posttag__sort").get(id=1)
            post.tags.through_values(item=post.tags[0])
            # -> {}

        :param item: item of a many to many list
        :type item: Model
        :return: the fields of the through model the item carries, without
            its generated primary key, its relations and the columns it was
            loaded without, for the through row
        :rtype: dict[str, Any]
        """
        through = getattr(item, self.relation.through.get_name(), None)
        if not through:
            return {}
        # a generated key of the through row is left out, so a link of another
        # owner dumped with it can't collide with it; a natural key is kept
        through_key = through.ormar_config.pk
        through_fields = through.ormar_config.model_fields
        return through.model_dump(
            exclude={
                *(
                    name
                    for name in through_key.fields
                    if through_key.autoincrement or through_fields[name].has_default()
                ),
                *through.extract_related_names(),
                *through._unloaded_fields(),
            }
        )

    def _stored_row(self, pk: Any) -> "QuerySet[T]":
        """
        Builds the queryset of a dropped child's row, matching only while the
        row still points at the owner, to check or unlink it by key.

        Example::

            await album.tracks._stored_row(pk=1).count()  # -> 1, Track 1 of album
            await album.tracks._stored_row(pk=999).count()  # -> 0
            await album.tracks._stored_row(pk=1).update(each=False, album=None)

        :param pk: primary key of a child dropped after it was removed from
            the list by hand
        :type pk: Any
        :return: queryset of its row while the row points at the owner
        :rtype: QuerySet
        """
        return ormar.QuerySet(model_cls=self._to).filter(
            pk=pk,
            **{f"{self.related_field_name}__exact": referent(value=self._owner)},
        )

    async def add(self, item: Union["T", dict[str, Any], Any], **kwargs: Any) -> None:
        """
        Adds child model to relation.

        For ManyToMany relations through instance is automatically created,
        adding an already linked child updates the existing through instance.
        For reverse ForeignKey relations child is inserted if it does not exist
        in the database yet (also when its pk is already set), otherwise updated.
        The child may be given by its key or a dict, as when the relation is
        assigned; the relation signals get the model built from it. A child
        given by its key gets only its foreign key written, also when the list
        lists it. Through model values inside a dict are ignored: pass them as
        keyword arguments.

        Example::

            await post.tags.add(item=news)  # the through row is written
            await post.tags.add(item={"id": 2}, pinned=True)  # key-only Tag(id=2)
            await album.tracks.add(item=5)  # only the album column of track 5
            await plan.tenants.add(item=(1, "a"))  # a composite key
            await post.tags.add(item=album)  # raises RelationshipInstanceError

        :param kwargs: dict of additional keyword arguments for through instance
        :type kwargs: Any
        :param item: child to add to relation: a model, a dict, its key or a
            composite key tuple
        :type item: Union[Model, dict[str, Any], Any]
        :raises RelationshipInstanceError: for a model of another class or a key
            of another type, before anything changes
        :raises ValidationError: if a part of a composite key does not fit the type
            of its field
        :raises QueryDefinitionError: for a composite key dict giving its columns
            conflicting values or too few values, before anything changes
        """
        item, by_key = self._related_model(item=item)
        self._verify_writable(item=item)
        await self._owner.signals.pre_relation_add.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
            passed_kwargs=kwargs,
        )
        await self._link(item=item, by_key=by_key, through_values=kwargs)
        await self._owner.signals.post_relation_add.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
            passed_kwargs=kwargs,
        )

    async def _link(
        self,
        item: "T",
        by_key: bool = False,
        through_values: Optional[dict[str, Any]] = None,
    ) -> None:
        """
        Links ``item`` to the owner in the database and in memory, without the
        relation signals (``add()`` sends them): upserts the through model of
        a many to many item with ``kwargs``, or sets the foreign key of a
        reverse child and upserts it.

        Example::

            await album.tracks._link(item=track)
            track.album  # -> album, and the row of track holds the album
            await album.tracks._link(item=track, by_key=True)
            # only the album column of the row is written
            await post.tags._link(item=news, through_values={"pinned": True})
            # the through row of news is written with pinned=True

        :param item: child to link
        :type item: Model
        :param by_key: the child was given by its key, so only its foreign key
            is written
        :type by_key: bool
        :param through_values: fields of the through model
        :type through_values: Optional[dict[str, Any]]
        """
        self._check_if_model_saved()
        if self.type_ == ormar.RelationType.MULTIPLE:
            await self.queryset_proxy.upsert_through_instance(
                child=item, **(through_values or {})
            )
            self._register_on_owner(item=item)
            record = self.relation.hand_edits
            if record is not None:
                # linked now: save_related() would write its row over this one
                record.forget_addition(model=item)
        else:
            # a saved child is known to exist, so only an unsaved one (i.e. with
            # a preset pk) needs the existence check; read it before setattr
            # marks the child as unsaved
            check_exists = not item.saved
            setattr(item, self.related_field_name, self._owner)
            self._hold(child=item, owner=referent(value=self._owner))
            await item.upsert(
                __force_save__=check_exists,
                _columns=self._written_columns(item=item, by_key=by_key),
            )
