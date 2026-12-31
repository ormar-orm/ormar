import itertools
from enum import Enum
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Generic,
    Iterator,
    Optional,
    TypeVar,
    Union,
    cast,
)
from weakref import ProxyTypes
from weakref import proxy as weak_proxy

import ormar  # noqa I100
from ormar.exceptions import RelationshipInstanceError  # noqa I100
from ormar.fields.relation_kind import (
    FORWARD_FOREIGN_KEY,
    FORWARD_ONE_TO_ONE,
    MANY_TO_MANY,
    REVERSE_FOREIGN_KEY,
    REVERSE_ONE_TO_ONE,
    THROUGH,
)
from ormar.relations.hand_edits import HandEdits
from ormar.relations.pending_entries import PendingEntries
from ormar.relations.relation_proxy import RelationProxy
from ormar.relations.utils import (
    is_dead_proxy,
    is_replaceable_entry,
    is_same_model,
    referent,
)

if TYPE_CHECKING:  # pragma no cover
    from ormar.fields import ForeignKeyField
    from ormar.models import Model, NewBaseModel, T
    from ormar.relations import RelationsManager
else:
    T = TypeVar("T", bound="Model")


class RelationType(Enum):
    """
    Different types of relations supported by ormar:

    *  ForeignKey and both sides of OneToOne = PRIMARY
    *  reverse ForeignKey = REVERSE
    *  ManyToMany = MULTIPLE
    *  field leading to a through model = THROUGH
    """

    PRIMARY = 1
    REVERSE = 2
    MULTIPLE = 3
    THROUGH = 4


RELATION_TYPE_BY_KIND = {
    FORWARD_FOREIGN_KEY: RelationType.PRIMARY,
    REVERSE_FOREIGN_KEY: RelationType.REVERSE,
    FORWARD_ONE_TO_ONE: RelationType.PRIMARY,
    REVERSE_ONE_TO_ONE: RelationType.PRIMARY,
    MANY_TO_MANY: RelationType.MULTIPLE,
    THROUGH: RelationType.THROUGH,
}
"""Type of the relation registered for a relation field, by the field's kind."""


SINGLE_MODEL_TYPES = (RelationType.PRIMARY, RelationType.THROUGH)
"""Types of the relations holding one model, not a list."""


def entry_died_callback(relation: "Relation") -> Callable[[Any], None]:
    """
    Builds the callback of the weak entries of a list (see
    ``Relation._weak_entry``). It refers to the relation only through
    ``relation``, a weak handle, so the relation and its callback form no
    reference cycle.

    :param relation: weak handle to the relation owning the list
    :type relation: Relation
    :return: callback noting a dead entry in the list of ``relation``
    :rtype: Callable[[Any], None]
    """

    def entry_died(entry: Any) -> None:
        """
        Notes that the list holds a dead entry, so its next read drops it.
        Nothing is left to note when the relation is gone first.

        :param entry: the dead weak entry
        :type entry: Any
        """
        try:
            relation._pending_entries().add_dead()
        except ReferenceError:
            pass

    return entry_died


class DroppedParent:
    """
    Stands for the parent of a model unpickled without it, only to be dropped
    at once (see ``DROPPED_PARENT``).
    """


DROPPED_PARENT: Any = weak_proxy(DroppedParent())
"""Weak proxy to a model that no longer exists (see ``Relation.refer_to_key``)."""

UNREAD_KEY = ...
"""Key of a parent whose row exists, but whose referenced ``to_field`` value was
not read from the database (see ``Relation.stored_key``)."""


def is_key_unread(field: "ForeignKeyField", parent: Any) -> bool:
    """
    Tells why ``parent`` holds no value for ``field``: the value was not read
    from its database row, or there is none (a model not saved yet, or a row
    storing ``NULL``).

    Example::

        # City.country references Country.iso (to_field="iso")
        country = await Country.objects.exclude_fields("iso").get(id=5)
        is_key_unread(field=field, parent=country)
        # -> True

        country = await Country.objects.get(id=6)  # its iso is NULL
        is_key_unread(field=field, parent=country)
        # -> False

    :param field: foreign key referencing ``parent``
    :type field: ForeignKeyField
    :param parent: related model without a key, or a weak proxy to one
    :type parent: Any
    :return: whether the row of ``parent`` exists, but its key was not read
    :rtype: bool
    """
    model = referent(value=parent)
    if model is None or not model._orm_persisted:
        return False
    return model.__pk_only__ or not model._unloaded_fields().isdisjoint(
        field.target_fields()
    )


class ParentKey:
    """
    The key the children of one foreign key store for a parent they refer to
    weakly, shared by all of them and kept current by the parent (see
    ``RelationsManager.refresh_children_keys``). A child restores a key-only
    parent of this key once the parent is dropped (see ``Relation.get``), also
    a child no longer in the parent's list, e.g. one taken out by hand.

    Example::

        album.tracks = [track]
        del album.tracks[0]
        album.id = 101
        del album
        track.album  # -> Album(id=101), key-only

    It holds no model, so the parent and its children form no reference cycle.
    """

    __slots__ = ("field", "value")

    def __init__(self, field: "ForeignKeyField", value: Any) -> None:
        """
        Creates the key cell the children of ``field`` share for one parent;
        built by ``RelationsManager.key_cell`` for a live parent, and with
        a pickled key for a parent left out of the pickle.

        Example::

            field = Track.ormar_config.model_fields["album"]
            ParentKey(field=field, value=5).value
            # -> 5

        :param field: the children's foreign key
        :type field: ForeignKeyField
        :param value: current key of the parent (see ``parent_key``)
        :type value: Any
        """
        self.field = field
        self.value = value

    def refresh(self, parent: Any) -> None:
        """
        Reads the key of ``parent`` again, after it changed.

        Example::

            key = ParentKey(field=field, value=5)
            album.id = 7
            key.value  # -> 5, only the cells of ``key_cell`` refresh themselves
            key.refresh(parent=album)
            key.value  # -> 7

        :param parent: the parent, or a weak proxy to it
        :type parent: Any
        """
        self.value = self.field.parent_key(parent=parent)


class Relation(Generic[T]):
    """
    Keeps related Models and handles adding/removing of the children.
    """

    # key of the parent a foreign key relation refers to weakly, shared with
    # the parent (see ``_remember_parent_key``); a class default, so relations
    # holding no weak parent do not store it
    _parent_key: Optional[ParentKey] = None
    # called when the model of a weak entry of the list dies (see
    # ``_weak_entry``); a class default, so relations with no weak entry in
    # a list do not store it
    _entry_died: Optional[Callable[[Any], None]] = None
    # models removed from or put into the list by hand, waiting for
    # ``save_related()`` (see ``RelationProxy.save_hand_edits``); a class
    # default, so relations never edited by hand do not store it
    hand_edits: Optional[HandEdits] = None

    def __init__(
        self,
        manager: "RelationsManager",
        type_: RelationType,
        field_name: str,
        to: type["T"],
        through: Optional[type["Model"]] = None,
    ) -> None:
        """
        Initialize the Relation and keep the related models either as instances of
        passed Model, or as a RelationProxy which is basically a list of models with
        some special behavior, as it exposes QuerySetProxy and allows querying the
        related models already pre filtered by parent model.

        The relation keeps only the (weak) owner of the ``manager``, not the
        manager itself, and its proxies refer back to it weakly, so the manager,
        the relation and its related models are freed by reference counting
        when the owner is dropped.

        :param manager: relations manager of the owner
        :type manager: RelationsManager
        :param type_: type of the relation
        :type type_: RelationType
        :param field_name: name of the relation field
        :type field_name: str
        :param to: model to which relation leads to
        :type to: type[Model]
        :param through: model through which relation goes for m2m relations
        :type through: type[Model]
        """
        self._owner: "Model" = manager.owner
        # weak handle to this relation shared by all its proxies, built with
        # the first proxy (see ``_new_proxy``)
        self._weak_self: Optional["Relation[T]"] = None
        self._type: RelationType = type_
        # entries that leave the list on its next read, built on the first one
        # and None again when none is left, so a check for None is enough
        self._pending: Optional[PendingEntries] = None
        self.to: type["T"] = to
        self._through = through
        self.field_name: str = field_name
        # ``RelationProxy`` is built lazily on the first reverse/m2m use
        # (``add`` / ``get`` / ``_drop_pending``) to avoid the per-model
        # allocation when the relation is never read.
        self.related_models: Optional[Union[RelationProxy, "Model"]] = None

    def _ensure_proxy(self) -> RelationProxy:
        """
        Materialize and cache the ``RelationProxy`` for reverse/m2m relations
        on first use. Safe to call multiple times — subsequent calls return
        the cached proxy.

        :return: the relation's ``RelationProxy``
        :rtype: RelationProxy
        """
        proxy = self.related_models
        if not isinstance(proxy, RelationProxy):
            proxy = self._new_proxy(data=None)
            self.related_models = proxy
        return proxy

    @property
    def is_many_to_many(self) -> bool:
        """
        Tells if the relation is a many to many one. Its related models list
        the owner back, so a changed key of the owner re-keys their lists too
        (see ``_update_cache_of_relations``).

        Example::

            post = Post(id=1, title="t", tags=[{"id": 1}])
            post._orm._relations["tags"].is_many_to_many  # True
            track = Track(id=1, album=1)
            track._orm._relations["album"].is_many_to_many  # False

        :return: whether the relation is a many to many relation, whose related
            models list the owner back
        :rtype: bool
        """
        return self._type == RelationType.MULTIPLE

    def live_models(self) -> Iterator["Model"]:
        """
        Yields the live models this relation links to the owner: the held
        model, or the models of the list and those removed from it by hand,
        which stay linked until ``save_related()``. Reads the relation as it
        is stored, so no list is built and no freed parent is restored.

        Example::

            post = Post(id=1, title="t", tags=[{"id": 1}, {"id": 2}])
            list(post._orm._relations["tags"].live_models())
            # -> [Tag(id=1), Tag(id=2)]

            tag = post.tags.pop(0)
            list(post._orm._relations["tags"].live_models())
            # -> [Tag(id=2), Tag(id=1)]

        :return: the live linked models
        :rtype: Iterator[Model]
        """
        related: Any = self.related_models
        entries: Iterator[Any] = (
            list.__iter__(related)
            if isinstance(related, RelationProxy)
            else iter((related,))
        )
        if self.hand_edits is not None:
            entries = itertools.chain(
                entries,
                (removal.entry for removal in self.hand_edits.removed.values()),
            )
        for entry in entries:
            model = referent(value=entry)
            if model is not None:
                yield model

    def clear(self) -> None:
        if self._type in SINGLE_MODEL_TYPES:
            self.related_models = None
            self._parent_key = None
            self._owner.__dict__[self.field_name] = None
        elif self.related_models is not None:
            self.remove_all()
            self._owner.__dict__[self.field_name] = None

    @property
    def through(self) -> type["Model"]:
        if not self._through:  # pragma: no cover
            raise RelationshipInstanceError("Relation does not have through model!")
        return self._through

    def _weak_handle(self) -> "Relation[T]":
        """
        :return: weak handle to this relation, shared by its proxies and by
            the callback of its weak entries, built on first use
        :rtype: Relation
        """
        weak_self = self._weak_self
        if weak_self is None:
            weak_self = self._weak_self = weak_proxy(self)
        return weak_self

    def _weak_entry(self, model: "Model") -> "Model":
        """
        Builds the weak proxy to ``model`` that this relation holds, the only
        place weak entries are made. A weak entry of a list notes the list
        when its model dies, so the next read of the relation drops the dead
        entry (see ``_drop_pending``)::

            track.album = album  # album.tracks lists a weak proxy to track
            del track
            album.tracks  # -> []

        :param model: model to refer to weakly
        :type model: Model
        :return: weak proxy to ``model``
        :rtype: Model
        """
        entry_died = self._entry_died
        if entry_died is None:
            if self._type in SINGLE_MODEL_TYPES:
                return weak_proxy(model)
            entry_died = self._entry_died = entry_died_callback(
                relation=self._weak_handle()
            )
        return weak_proxy(model, entry_died)

    def _new_proxy(self, data: Optional[list["Model"]]) -> RelationProxy:
        """
        Builds a ``RelationProxy`` of this relation.

        The proxy refers to the relation through ``_weak_self``, a weak handle
        shared by all proxies of this relation, so the relation is not kept
        in a reference cycle with its own proxy.

        :param data: models the proxy holds, None for an empty proxy
        :type data: Optional[list[Model]]
        :return: a ``RelationProxy`` of this relation holding ``data``
        :rtype: RelationProxy
        """
        return RelationProxy(
            relation=self._weak_handle(),
            type_=self._type,
            to=self.to,
            field_name=self.field_name,
            data_=data,
        )

    def _drop_pending(self) -> None:
        """
        Drops the entries of children that moved to another parent and the
        dead weak references from the ``RelationProxy``. Marking them and
        dropping them at once, on the next read of the relation, keeps moving
        many children out of one parent linear.

        The relation gets a new proxy, so a loop over the previous one keeps
        its positions::

            for track in album.tracks:
                track.album = other_album
                album.tracks  # the loop still visits every track

        A proxy held from before shows the moved children until the relation is
        read again, and is a detached copy afterwards. Called only while some
        entries are pending.
        """
        proxy = cast("RelationProxy", self.related_models)
        pending = cast(PendingEntries, self._pending)
        # cleared first: a model dying while the list is rebuilt notes a new
        # dead entry (see ``_weak_entry``)
        self._pending = None
        proxy = self._new_proxy(data=proxy.entries_without(pending=pending))
        self.related_models = proxy
        self._owner.__dict__[self.field_name] = proxy

    def pending_of(self, proxy: RelationProxy) -> Optional[PendingEntries]:
        """
        :param proxy: a list of this relation
        :type proxy: RelationProxy
        :return: the entries of ``proxy`` waiting to leave it, None when none
            waits or when the relation no longer uses ``proxy``
        :rtype: Optional[PendingEntries]
        """
        return self._pending if self.related_models is proxy else None

    def has_pending(self) -> bool:
        """
        :return: whether some entries wait to leave the list on the next read
            of the relation, so the list in the owner's ``__dict__`` still
            shows them
        :rtype: bool
        """
        return self._pending is not None

    def hand_edits_record(self) -> HandEdits:
        """
        Returns the record of the edits made to the list by hand, creating it
        on the first edit; ``hand_edits`` stays None for a list never edited
        by hand, so ``save_related()`` skips it.

        Example::

            relation = album._orm._relations["tracks"]
            relation.hand_edits  # -> None
            record = relation.hand_edits_record()
            relation.hand_edits is record  # -> True
            relation.hand_edits_record() is record  # -> True

        :return: the models removed from or put into the list by hand, built on
            first use
        :rtype: HandEdits
        """
        if self.hand_edits is None:
            self.hand_edits = HandEdits()
        return self.hand_edits

    def _pending_entries(self) -> PendingEntries:
        """
        :return: the entries waiting to leave the list, built on first use
        :rtype: PendingEntries
        """
        if self._pending is None:
            self._pending = PendingEntries()
        return self._pending

    def _find_existing(
        self, child: Union["NewBaseModel", type["NewBaseModel"]]
    ) -> Optional[int]:
        """
        Find child model in RelationProxy if exists.

        :param child: child model to find
        :type child: Model
        :return: index of child in RelationProxy
        :rtype: Optional[ind]
        """
        if not isinstance(self.related_models, RelationProxy):  # pragma nocover
            raise ValueError("Cannot find existing models in parent relation type")

        return self.related_models.position_of(item=child)

    def _relation_field(self) -> "ForeignKeyField":
        """
        Looks up the owner's field of this relation.

        :return: the owner's field of this relation, looked up on demand so
            relations do not keep a reference to it
        :rtype: ForeignKeyField
        """
        return cast(
            "ForeignKeyField", self._owner.ormar_config.model_fields[self.field_name]
        )

    def _unlink_replaced(self, previous: "Model", new: "Model") -> None:
        """
        Unlinks the owner from ``previous``, the model this relation held, when
        ``new``, a model of another row, replaces it. A foreign key to other
        columns than the primary key (``to_field``) set by value to the same
        row builds a model without the primary key, so the target values of
        both models are compared too::

            address.country = "pl"  # same row as the held Country(iso="pl")

        :param previous: model, or weak proxy to one, the relation held
        :type previous: Model
        :param new: model, or weak proxy to one, that replaces it
        :type new: Model
        """
        field = self._relation_field()
        if field.to_field is not None and not field.virtual:
            link = field.link
            if link.values_for(related=previous) == link.values_for(related=new):
                return
        self._unlink_owner_from(previous=previous, field=field)

    def _unlink_owner_from(self, previous: "Model", field: "ForeignKeyField") -> None:
        """
        Removes the owner from the other side of ``previous``, the model this
        relation held, so a track moved to another album or set to ``None`` is
        no longer listed in the previous ``album.tracks``.

        :param previous: model, or weak proxy to one, the relation held
        :type previous: Model
        :param field: the owner's field of this relation
        :type field: ForeignKeyField
        """
        previous._orm.unlink(
            name=field.get_related_name(), child=referent(value=self._owner)
        )

    def unlink(self, child: "Model") -> None:
        """
        Removes ``child``, a model that moved to another parent or to ``None``,
        from this relation, when it is the very instance this relation lists or
        holds. Another instance of the row (a copy, or a model loaded
        separately) does not unlink the listed one.

        A listed child is marked and leaves the list on its next read (see
        ``_drop_pending``), so moving many children out of one parent does
        not shift the list once per child.

        :param child: model that no longer points at the owner
        :type child: Model
        """
        related = self.related_models
        if related is None:
            return
        if self._type == RelationType.PRIMARY:
            if is_same_model(stored=related, model=child):
                self.related_models = None
                self._parent_key = None
                self._owner.__dict__.pop(self.field_name, None)
            return
        proxy = cast("RelationProxy", related)
        position = proxy.forget(item=child)
        if position is not None:
            self._pending_entries().add(
                model=child, entry=list.__getitem__(proxy, position), position=position
            )

    def detach(self) -> None:
        """
        Sets a relation holding one model to ``None`` and removes the owner from
        the other side of the model it held, so ``album.tracks`` no longer lists
        ``track`` after ``track.album = None``. Relations holding many models are
        left unchanged.
        """
        if self._type != RelationType.PRIMARY:
            return
        # a dropped parent is restored first (see ``get``)
        previous = self.get()
        if previous is None:
            return
        self._unlink_owner_from(
            previous=previous,  # type: ignore[arg-type]
            field=self._relation_field(),
        )
        self.related_models = None
        self._parent_key = None
        self._owner.__dict__.pop(self.field_name, None)

    def add(self, child: "Model", weak: bool = False) -> bool:
        """
        Adds child Model to relation, either sets child as related model or adds
        it to the list in RelationProxy depending on relation type.

        With ``weak`` the relation refers to ``child`` through a weak entry (see
        ``_weak_entry``), built only when the child is not listed yet, so
        registering a listed child again allocates nothing, and a list that
        holds the child keeps holding it.

        For reverse / many-to-many relations the ``RelationProxy`` itself is
        stored under ``_owner.__dict__[relation_name]``, so a single O(1)
        membership check on the proxy's hash cache covers both the relation
        bookkeeping and the pydantic-visible ``__dict__`` slot — no parallel
        list, no second linear scan.

        :param child: model to add to relation
        :type child: Model
        :param weak: refer to ``child`` weakly
        :type weak: bool
        :return: whether a reverse foreign key list held ``child`` itself
            already and keeps holding it
        :rtype: bool
        """
        relation_name = self.field_name
        if self._type in SINGLE_MODEL_TYPES:
            previous: "Model" = self.related_models  # type: ignore[assignment]
            if weak and type(child) not in ProxyTypes:
                if (
                    type(previous) in ProxyTypes
                    and self._parent_key is not None
                    and referent(value=previous) is child
                ):
                    # the same parent, referred to weakly already: it keeps
                    # the key current (see ``ParentKey``)
                    return False
                child = self._weak_entry(model=child)
            if (
                previous is not None
                and previous is not child
                and self._type == RelationType.PRIMARY
            ):
                # Models compare by hash, as in the lists of reverse relations,
                # so a weak proxy matches its model. The cached hash is read
                # directly on this hot path; a dead proxy has no owner to unlink.
                try:
                    replaced = (
                        getattr(previous, "__cached_hash__", None)
                        or previous.__hash__()
                    ) != (getattr(child, "__cached_hash__", None) or child.__hash__())
                except ReferenceError:
                    replaced = False
                if replaced:
                    self._unlink_replaced(previous=previous, new=child)
            self.related_models = child
            self._owner.__dict__[relation_name] = child
            # ``is_proxy`` inlined for this hot path
            if type(child) in ProxyTypes:
                self._remember_parent_key(parent=child)
            elif self._parent_key is not None:
                self._parent_key = None
            return False
        if type(child) in ProxyTypes:
            # a weak entry taken from another list: the list never held its
            # model, so it lists it weakly, watched for its death
            child, weak = referent(value=child), True
        proxy = self._ensure_proxy()
        reindexed = False
        while True:
            try:
                existing_index = self._find_existing(child)
                if self._pending is not None:
                    existing_index = self._keep_pending(
                        proxy=proxy, child=child, existing_index=existing_index
                    )
                if existing_index is None:
                    pending = self._pending
                    if pending is not None and pending.fill_most_of(
                        listed=list.__len__(proxy)
                    ):
                        # new children moving out without a read in between
                        # would otherwise grow the list without bound
                        self._drop_pending()
                        proxy = cast("RelationProxy", self.related_models)
                    if self.hand_edits is not None:
                        # a child removed by hand and linked again is not unlinked
                        self.hand_edits.forget_removal(model=child)
                    proxy._append_entry(
                        item=self._weak_entry(model=child) if weak else child
                    )
                    self._owner.__dict__[relation_name] = proxy
                    return False
                index: int = existing_index
                entry = list.__getitem__(proxy, index)
                break
            except IndexError:
                # The key of the row points past the end of the list: the pk
                # of a model listed by hand, not linked, changed and its entry
                # was removed, so the list never learnt of it. The first read
                # of the stale position raises, before anything changed:
                # re-index and look the child up once more.
                if reindexed:
                    raise
                reindexed = True
                proxy._reindex(before=list.copy(proxy))
        if entry is child:
            # many to many lists keep both sides strong
            return self._type is RelationType.REVERSE
        # ``type(...) in ProxyTypes`` is ``is_proxy`` inlined for this hot path
        if type(entry) in ProxyTypes and is_replaceable_entry(
            entry=entry, child=child, weak=weak
        ):
            # A weak proxy to the same child is listed when its forward relation
            # was registered first (it was built with the owner as its parent):
            # the strong reference keeps it alive. A dead proxy's slot goes to
            # the new child instead of being cleaned up with it.
            list.__setitem__(
                proxy, index, self._weak_entry(model=child) if weak else child
            )
        return False

    def _keep_pending(
        self, proxy: RelationProxy, child: "Model", existing_index: Optional[int]
    ) -> Optional[int]:
        """
        Keeps the entry of ``child`` in place when it moved out and comes back
        before the entry left the list, so ``track.album = None; track.album =
        album`` changes nothing, as when it never moved. Its row is then not
        listed, or listed by a dead weak reference only (a copy of the child
        added meanwhile and gone since). No entry is written for the child
        while its record lasts, so the record matches only the entry it was
        made for.

        :param proxy: the relation's proxy
        :type proxy: RelationProxy
        :param child: model added to the relation
        :type child: Model
        :param existing_index: position of the entry listed under the key of
            ``child``, if any
        :type existing_index: Optional[int]
        :return: position of the entry to keep for ``child``, None when it is
            not listed
        :rtype: Optional[int]
        """
        if existing_index is not None:
            listed_model = referent(value=list.__getitem__(proxy, existing_index))
            if listed_model is referent(value=child):
                return self._keep_listed(
                    proxy=proxy, model=listed_model, index=existing_index
                )
            if listed_model is not None:
                return existing_index
        pending = cast(PendingEntries, self._pending)
        record = pending.take(model=referent(value=child))
        if record is None:
            return existing_index
        entry, position = record
        kept_index = proxy.relist(item=child, entry=entry, position=position)
        if not pending:
            self._pending = None
        return existing_index if kept_index is None else kept_index

    def _keep_listed(self, proxy: RelationProxy, model: "Model", index: int) -> int:
        """
        Keeps ``model`` listed once, at ``index``, when it comes back after it
        was appended to the list again by hand (``tracks.append(track)``)
        while its previous entry waited to leave: the record is cancelled and
        that previous entry is removed from the list now.

        :param proxy: the relation's proxy
        :type proxy: RelationProxy
        :param model: the child itself, listed at ``index``
        :type model: Model
        :param index: position of the entry of ``model`` to keep
        :type index: int
        :return: position of the kept entry
        :rtype: int
        """
        pending = self._pending_entries()
        record = pending.take(model=model)
        if record is not None:
            entry, position = record
            previous = proxy.find_entry(entry=entry, position=position)
            if previous is not None and previous != index:
                proxy._pop_entry(index=previous)
                index -= previous < index
        if not pending:
            self._pending = None
        return index

    def remove(self, child: Union["NewBaseModel", type["NewBaseModel"]]) -> None:
        """
        Removes child Model from relation, either sets None as related model or removes
        it from the list in RelationProxy depending on relation type. A list not
        built yet holds nothing to remove.

        :param child: model to remove from relation
        :type child: Model
        """
        relation_name = self.field_name
        if self._type == RelationType.PRIMARY:
            # a dropped parent is restored first (see ``get``)
            if self.get() == child:
                self.related_models = None
                self._parent_key = None
                del self._owner.__dict__[relation_name]
        elif self.related_models is not None:
            position = self._find_existing(child)
            if position is not None:
                self.related_models._pop_entry(index=position)  # type: ignore

    def remove_all(self) -> None:
        """
        Empties the list of a reverse or many to many relation at once, with
        the entries waiting to leave it and the dead weak references, in O(n).
        """
        proxy = self.related_models
        if isinstance(proxy, RelationProxy):
            proxy._clear()
            self._pending = None
            if self.hand_edits is not None:
                # the list is the database's again: unsaved edits by hand are gone
                self.hand_edits = None

    def get(self) -> Optional[Union[list["Model"], "Model"]]:
        """
        Return the related model or models from RelationProxy.

        For reverse / many-to-many relations the ``RelationProxy`` is
        materialized on first read so callers always see a list-like
        return value (even when no children have been registered yet).

        :return: related model/models if set
        :rtype: Optional[Union[list[Model], Model]]
        """
        # every read of the relation passes through, so the pending entries
        # are dropped here; nothing is pending mostly
        if self._pending is not None:
            self._drop_pending()
        if self._type == RelationType.PRIMARY and is_dead_proxy(
            value=self.related_models
        ):
            if not self._restore_parent():
                self.related_models = None
                self._parent_key = None
                self._owner.__dict__.pop(self.field_name, None)
        if self.related_models is None and self._type in (
            RelationType.REVERSE,
            RelationType.MULTIPLE,
        ):
            return self._ensure_proxy()
        return self.related_models

    def copy_to(
        self, manager: "RelationsManager", copy_value: Callable[[Any], Any]
    ) -> "Relation":
        """
        Build this relation for a copy of its owner, held by the copy's
        ``manager``, with each live related model replaced by
        ``copy_value(model)``. Nothing is registered on the related models,
        so they do not change::

            # shallow copy: the copy holds the same related models
            relation.copy_to(manager=copied._orm, copy_value=lambda model: model)

        :param manager: relations manager of the copy
        :type manager: RelationsManager
        :param copy_value: returns the model the copy holds for a related model
        :type copy_value: Callable[[Any], Any]
        :return: relation of the copy
        :rtype: Relation
        """
        copied: Relation = Relation(
            manager=manager,
            type_=self._type,
            field_name=self.field_name,
            to=self.to,
            through=self._through,
        )
        related = self.related_models
        if is_dead_proxy(value=related):
            if self._parent_key is not None:
                # the copy restores the parent on its first read, as the owner
                copied.related_models = related
                copied._parent_key = self._parent_key
            return copied
        if isinstance(related, RelationProxy):
            # the entries waiting to leave are left out without dropping them
            # here, so a list held from the owner stays its relation's list
            entries = (
                related.entries_without(pending=self._pending)
                if self._pending is not None
                else related
            )
            copied.related_models = copied._new_proxy(
                data=[
                    copied._copied_entry(entry=copy_value(model))
                    for model in entries
                    if not is_dead_proxy(value=model)
                ]
            )
        elif related is not None:
            # the copy holds a parent the owner refers to weakly itself: the
            # parent does not list the copy, so this is no reference cycle,
            # and the copy keeps the parent's later key changes
            copied.related_models = copy_value(referent(value=related))
        return copied

    def _copied_entry(self, entry: Any) -> Any:
        """
        :param entry: entry of another relation's list copied into this one
        :type entry: Any
        :return: ``entry``, or for a weak entry a weak entry of this relation,
            so the list of this relation is noted when its model dies
        :rtype: Any
        """
        if type(entry) in ProxyTypes:
            return self._weak_entry(model=referent(value=entry))
        return entry

    def _remember_parent_key(self, parent: "Model") -> None:
        """
        Keeps the key of ``parent``, held through a weak proxy, when this is a
        foreign key relation (the side holding the columns): the parent holds
        the owner and may be dropped first, and the owner keeps its foreign key
        then (see ``get``). The key is shared with the parent, which keeps it
        current (see ``ParentKey``). The reverse side of a one-to-one holds no
        column and keeps no key.

        Example::

            field = Track.ormar_config.model_fields["album"]
            album = await Album.objects.select_related(related="tracks").get()  # id 1
            track = album.tracks[0]  # holds a weak proxy to album
            relation = track._orm._relations["album"]
            relation._parent_key is album._orm.key_cell(field=field)  # -> True
            relation._parent_key.value  # -> 1
            del album
            track.album  # -> Album(id=1), key-only, restored from the key

        :param parent: weak proxy to the parent
        :type parent: Model
        """
        field = self._relation_field()
        if not field.virtual:
            self._parent_key = parent._orm.key_cell(field=field)

    def stored_key(self, field: "ForeignKeyField") -> Any:
        """
        Returns the key of the parent a foreign key relation holds, for
        ``pickle`` to keep it when the parent itself is not pickled. A parent
        that was dropped is not built again only to read its key.

        Example::

            # a track of Album(id=5)
            relation.stored_key(field=field)
            # -> 5

            # a track of Album(name="Blue"), not saved yet
            relation.stored_key(field=field)
            # -> None

            # City.country (to_field="iso"), the country loaded without "iso"
            relation.stored_key(field=field)
            # -> UNREAD_KEY

        :param field: the owner's field of this relation, passed in as it is
            the same for all the models of a list
        :type field: ForeignKeyField
        :return: key of the parent, None without a parent or for a parent
            without a key, ``UNREAD_KEY`` for a key that was not loaded
        :rtype: Any
        """
        parent = self.related_models
        if parent is None:
            return None
        if self._parent_key is not None:
            # the parent is referred to weakly and may be dropped already
            key = self._parent_key.value
        else:
            key = field.parent_key(parent=parent)
        if key is None and is_key_unread(field=field, parent=parent):
            return UNREAD_KEY
        return key

    def holds_parent(
        self, field: "ForeignKeyField", parent: "Model", parent_key: Any
    ) -> bool:
        """
        Tells if a foreign key relation holds ``parent`` or another instance of
        its row. A parent that was freed is compared by its remembered key,
        without building it again.

        Example::

            # a track of Album(id=5)
            relation.holds_parent(field=field, parent=Album(id=5), parent_key=5)
            # -> True

            relation.holds_parent(field=field, parent=Album(id=6), parent_key=6)
            # -> False

        :param field: the owner's field of this relation
        :type field: ForeignKeyField
        :param parent: parent to look for
        :type parent: Model
        :param parent_key: key of ``parent`` (see ``ForeignKeyField.parent_key``),
            None for a parent without one, found only as the very instance
        :type parent_key: Any
        :return: whether the relation holds the row of ``parent``
        :rtype: bool
        """
        if is_same_model(stored=self.related_models, model=parent):
            return True
        return parent_key is not None and self.stored_key(field=field) == parent_key

    def refer_to_key(self, key: ParentKey) -> None:
        """
        Makes a foreign key relation of an unpickled model refer to a parent
        that was not pickled, as if that parent was loaded and dropped since:
        the first read of the relation builds the key-only parent (see
        ``_restore_parent``), so models whose parent is never read do not pay
        for it.

        Example::

            field = Track.ormar_config.model_fields["album"]
            relation = track._orm._get("album")
            relation.refer_to_key(key=ParentKey(field=field, value=5))
            track.album
            # -> Album(id=5), key-only, built by this read

        :param key: key of the parent, may be shared by many relations
        :type key: ParentKey
        """
        self.related_models = DROPPED_PARENT
        self._parent_key = key

    def _restore_parent(self) -> bool:
        """
        Replaces the weak proxy to a dropped parent with a key-only parent of
        the remembered key, registered as for a row loaded from the database:
        the owner holds the parent, and the parent lists the owner weakly::

            author = await Author.objects.select_related("books").get()
            book = author.books[0]
            del author
            book.author  # -> Author(id=1), key-only

        The key is kept until ``add`` holds the restored parent, so another
        thread reading the relation meanwhile finds the key or the parent.

        :return: whether the relation holds a restored parent
        :rtype: bool
        """
        parent_key = self._parent_key
        if parent_key is None:
            # no key was remembered, or another thread restored the parent
            return not is_dead_proxy(value=self.related_models)
        if parent_key.value is None:
            return False
        field = self._relation_field()
        try:
            parent = field.construct_key_only_model(value=parent_key.value)
        except RelationshipInstanceError:
            # a key of another type, set with ``model_construct()``: read as
            # None, as the dropped parent was before
            return False
        field.register_relation(model=parent, child=referent(value=self._owner))
        return True

    def __repr__(self) -> str:  # pragma no cover
        if self._pending is not None:
            self._drop_pending()
        return str(self.related_models)
