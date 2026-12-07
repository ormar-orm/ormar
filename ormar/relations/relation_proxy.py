import copy
from typing import TYPE_CHECKING, Any, Generic, Iterable, Iterator, Optional, TypeVar

from typing_extensions import SupportsIndex

import ormar
from ormar.exceptions import NoMatch, RelationshipInstanceError
from ormar.relations.querysetproxy import QuerysetProxy
from ormar.relations.utils import is_dead_proxy, is_same_model, is_same_row, referent

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model, RelationType
    from ormar.models import T
    from ormar.queryset import QuerySet
    from ormar.relations import Relation
else:
    T = TypeVar("T", bound="Model")


class RelationProxy(Generic[T], list[T]):
    """
    Proxy of the Relation that is a list with special methods.
    """

    def __init__(
        self,
        relation: "Relation",
        type_: "RelationType",
        to: type["T"],
        field_name: str,
        data_: Any = None,
    ) -> None:
        self.relation: "Relation[T]" = relation
        self.type_: "RelationType" = type_
        self.field_name = field_name
        self._owner: "Model" = self.relation.manager.owner
        self._to: type["T"] = to
        self._queryset_proxy: Optional[QuerysetProxy[T]] = None
        self._related_field_name: Optional[str] = None

        self._relation_cache: dict[int, int] = {}

        validated_data = []
        if data_ is not None:
            idx = 0
            for d in data_:
                self._relation_cache[d.__hash__()] = idx
                validated_data.append(d)
                idx += 1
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

    def _drop_pending(self) -> None:
        """
        Removes the entries of children that moved to another parent and still
        wait to leave the list (see ``Relation._clean_related``), so a proxy
        held across such moves reads and edits the list as the relation lists
        it::

            tracks = album.tracks
            track.album = other_album
            tracks.insert(0, new_track)  # positions count without ``track``
        """
        if self.relation._to_remove:
            self.relation._clean_related()

    # the reads below check for pending removals inline, as they are hot paths
    def __getitem__(self, item: Any) -> "T":  # type: ignore
        if self.relation._to_remove:
            self.relation._clean_related()
        return list.__getitem__(self, item)

    def __len__(self) -> int:
        if self.relation._to_remove:
            self.relation._clean_related()
        return list.__len__(self)

    def __iter__(self) -> Iterator["T"]:
        if self.relation._to_remove:
            self.relation._clean_related()
        return list.__iter__(self)

    def __reversed__(self) -> Iterator["T"]:
        self._drop_pending()
        return super().__reversed__()

    def __setitem__(self, index: Any, value: Any) -> None:
        self._drop_pending()
        super().__setitem__(index, value)

    def __delitem__(self, index: Any) -> None:
        self._drop_pending()
        super().__delitem__(index)

    def __iadd__(self, other: Iterable["T"]) -> "RelationProxy[T]":  # type: ignore[override,misc]
        self._drop_pending()
        return super().__iadd__(other)

    def insert(self, index: SupportsIndex, item: "T") -> None:
        """
        Inserts an item into the list in place, like ``list.insert``.

        :param index: position to insert at
        :type index: SupportsIndex
        :param item: The generic item of the list
        :type item: T
        """
        self._drop_pending()
        super().insert(index, item)

    def extend(self, items: Iterable["T"]) -> None:
        """
        Extends the list in place, like ``list.extend``.

        :param items: items to add at the end
        :type items: Iterable[T]
        """
        self._drop_pending()
        super().extend(items)

    def sort(self, *args: Any, **kwargs: Any) -> None:
        """
        Sorts the list in place, like ``list.sort``.
        """
        self._drop_pending()
        super().sort(*args, **kwargs)

    def reverse(self) -> None:
        """
        Reverses the list in place, like ``list.reverse``.
        """
        self._drop_pending()
        super().reverse()

    def append(self, item: "T") -> None:
        """
        Appends an item to the list in place

        :param item: The generic item of the list
        :type item: T
        """
        idx = list.__len__(self)
        self._relation_cache[item.__hash__()] = idx
        super().append(item)

    def update_cache(self, prev_hash: int, new_hash: int, item: "T") -> None:
        """
        Moves the cache entry of ``item`` from its old hash to the new one.
        This maintains the index cache, which allows O(1) indexing and
        existence checks.

        Only ``item`` itself is re-keyed: another model with the same key
        (e.g. a copy) is not in this relation. A relation without an entry for
        the old key does not list ``item`` and is skipped in O(1). When the
        entry does not hold ``item`` (stale after a plain list edit like
        ``del proxy[0]``), the item is looked up in the list by identity, in
        O(n), and the stale entry is dropped.

        :param prev_hash: The hash to update
        :type prev_hash: int
        :param new_hash: The new hash to update to
        :type new_hash: int
        :param item: model whose hash changed
        :type item: T
        """
        idx = self._relation_cache.get(prev_hash)
        if idx is None:
            # nothing with this key is listed, as in most relations of a parent
            return
        if idx >= list.__len__(self) or not is_same_model(
            stored=list.__getitem__(self, idx), model=item
        ):
            idx = self._find_by_identity(item=item)
            if idx is None:
                return
        del self._relation_cache[prev_hash]
        self._relation_cache[new_hash] = idx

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
        and returns its position; the owning relation removes the entry from
        the list later (see ``Relation._clean_related``). Only ``item`` itself
        is forgotten, not another instance of its row.

        The cached position is checked first, in O(1). When it is out of date
        (after a plain list edit like ``del proxy[0]``), ``item`` is looked up
        in the list by identity, in O(n).

        :param item: model to forget
        :type item: T
        :return: position of ``item``, or None when it is not listed
        :rtype: Optional[int]
        """
        key = item.__hash__()
        position = self._relation_cache.get(key)
        if position is None:
            return None
        try:
            cached = list.__getitem__(self, position)
        except IndexError:
            cached = None
        if cached is item or (
            cached is not None and is_same_model(stored=cached, model=item)
        ):
            del self._relation_cache[key]
            return position
        if not is_same_row(stored=cached, key=key):
            del self._relation_cache[key]
        return self._find_by_identity(item=item)

    def _drop_positions(self, positions: set[int]) -> None:
        """
        Removes the entries at ``positions`` and the dead weak references in
        place, in one pass, and rebuilds the index cache.

        :param positions: positions of the entries to remove
        :type positions: set[int]
        """
        kept: list["T"] = []
        cache: dict[int, int] = {}
        for position, entry in enumerate(list.__iter__(self)):
            if position in positions:
                continue
            try:
                cache[entry.__hash__()] = len(kept)
            except ReferenceError:
                continue
            kept.append(entry)
        list.__setitem__(self, slice(None), kept)
        self._relation_cache = cache

    def index(self, item: T, *args: Any) -> int:
        """
        Gets the index of the item in the list

        :param item: The item to get the index of
        :type item: "T"
        """
        self._drop_pending()
        return self._relation_cache[item.__hash__()]

    def _get_list_of_missing_weakrefs(self) -> set[int]:
        """
        Iterates through the list and checks for weakrefs.

        :return: The set of missing weakref indices
        :rtype: set[int]
        """
        to_remove = set()
        for ind, relation_child in enumerate(self[:]):
            if referent(relation_child) is None:
                to_remove.add(ind)

        return to_remove

    def pop(self, index: SupportsIndex = 0) -> T:
        """
        Pops the index off the list and returns it. By default,
        it pops off the element at index 0.
        This also clears the value from the relation cache.

        :param index: The index to pop
        :type index: SupportsIndex
        :return: The item at the provided index
        :rtype: "T"
        """
        self._drop_pending()
        position = range(list.__len__(self))[index]
        item = list.__getitem__(self, position)

        # Try to delete it, but do it a long way
        # if weakly-referenced thing doesn't exist
        try:
            self._relation_cache.pop(item.__hash__())
        except ReferenceError:
            for hash_, idx in self._relation_cache.items():
                if idx == position:
                    self._relation_cache.pop(hash_)
                    break

        for idx in range(position + 1, list.__len__(self)):
            try:
                self._relation_cache[list.__getitem__(self, idx).__hash__()] -= 1
            except ReferenceError:
                # a dead weak reference has no key to shift
                continue

        return super().pop(position)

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

    def _clear(self) -> None:
        self._relation_cache.clear()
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

        :param item: child to remove from relation
        :type item: Model
        :param keep_reversed: flag if the reversed model should be kept or deleted too
        :type keep_reversed: bool
        """
        self._verify_writable(item=item)
        if item not in self:
            raise NoMatch(
                f"Object {self._owner.get_name()} has no "
                f"{item.get_name()} with given primary key!"
            )
        await self._owner.signals.pre_relation_remove.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
        )

        if self.type_ == ormar.RelationType.MULTIPLE:
            await self.queryset_proxy.delete_through_instance(item)

        self._drop_pending()
        self.pop(self._relation_cache[item.__hash__()])

        relation_name = self.related_field_name
        relation = item._orm._get(relation_name)
        # if relation is None:  # pragma nocover
        #     raise ValueError(
        #         f"{self._owner.get_name()} does not have relation {relation_name}"
        #     )
        if relation:
            relation.remove(self._owner)
        self.relation.remove(item)
        if self.type_ != ormar.RelationType.MULTIPLE:
            if keep_reversed:
                setattr(item, relation_name, None)
                await item.update()
            else:
                await item.delete()
        await self._owner.signals.post_relation_remove.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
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
        new_idx = len(self) if item not in self else self.index(item)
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
            await item.upsert(__force_save__=check_exists)
        self._relation_cache[item.__hash__()] = new_idx
        await self._owner.signals.post_relation_add.send(
            sender=self._owner.__class__,
            instance=self._owner,
            child=item,
            relation_name=self.field_name,
            passed_kwargs=kwargs,
        )
