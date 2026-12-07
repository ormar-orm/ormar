from enum import Enum
from typing import TYPE_CHECKING, Any, Callable, Generic, Optional, TypeVar, Union, cast
from weakref import ProxyTypes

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


class Relation(Generic[T]):
    """
    Keeps related Models and handles adding/removing of the children.
    """

    _forgotten: Optional[dict[int, int]] = None
    """Positions of the children in ``_to_remove`` that moved out, by the id of
    the model (its key can change meanwhile), so one moving back keeps its
    entry; built on the first such move."""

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

        :param manager: reference to relation manager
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
        self.manager = manager
        self._owner: "Model" = manager.owner
        self._type: RelationType = type_
        self._to_remove: set = set()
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
            proxy = RelationProxy(
                relation=self,
                type_=self._type,
                to=self.to,
                field_name=self.field_name,
            )
            self.related_models = proxy
        return proxy

    def clear(self) -> None:
        if self._type in (RelationType.PRIMARY, RelationType.THROUGH):
            self.related_models = None
            self._owner.__dict__[self.field_name] = None
        elif self.related_models is not None:
            related_models = cast("RelationProxy", self.related_models)
            related_models._clear()
            self._to_remove = set()
            self._forgotten = None
            self._owner.__dict__[self.field_name] = None

    @property
    def through(self) -> type["Model"]:
        if not self._through:  # pragma: no cover
            raise RelationshipInstanceError("Relation does not have through model!")
        return self._through

    def _new_proxy(self, data: list["Model"]) -> RelationProxy:
        """
        Builds a ``RelationProxy`` of this relation.

        :param data: models the proxy holds
        :type data: list[Model]
        :return: a ``RelationProxy`` of this relation holding ``data``
        :rtype: RelationProxy
        """
        return RelationProxy(
            relation=self,
            type_=self._type,
            to=self.to,
            field_name=self.field_name,
            data_=data,
        )

    def _drop_pending(self) -> None:
        """
        Drops the entries marked in ``_to_remove`` from the ``RelationProxy``:
        dead weak references, and children that moved to another parent.
        Marking them and dropping them at once, on the next read of the
        relation, keeps moving many children out of one parent linear.

        The relation gets a new proxy, so a loop over the previous one keeps
        its positions; a proxy held from before shows the moved children until
        the relation is read again::

            for track in album.tracks:
                track.album = other_album
                album.tracks  # the loop still visits every track
        """
        if not self._to_remove:
            return
        proxy = cast("RelationProxy", self.related_models)
        proxy = self._new_proxy(data=proxy._kept_entries(positions=self._to_remove))
        self.related_models = proxy
        self._owner.__dict__[self.field_name] = proxy
        self._to_remove = set()
        self._forgotten = None

    def _edit(self, edited: RelationProxy, edit: Callable[[], Any]) -> Any:
        """
        Runs ``edit``, a plain list edit by position of ``edited`` (``insert``,
        ``pop``, ``del``, ``sort``...), keeping the marks in ``_to_remove`` on
        the entries they were made for, wherever the edit moves them.

        :param edited: the proxy edited
        :type edited: RelationProxy
        :param edit: the edit
        :type edit: Callable[[], Any]
        :return: what ``edit`` returns
        :rtype: Any
        """
        if not self._to_remove or edited is not self.related_models:
            return edit()
        marked = self._occurrences(entries=edited, positions=self._to_remove)
        result = edit()
        moved = self._positions_of(entries=edited, occurrences=marked)
        self._to_remove = set(moved.values())
        if self._forgotten:
            self._forgotten = {
                key: moved[position]
                for key, position in self._forgotten.items()
                if position in moved
            }
        return result

    @staticmethod
    def _occurrences(
        entries: RelationProxy, positions: set[int]
    ) -> dict[tuple[int, int], int]:
        """
        Names the entries at ``positions`` by object and occurrence, as one
        object can be listed twice (e.g. appended by hand).

        :param entries: the list
        :type entries: RelationProxy
        :param positions: positions to name
        :type positions: set[int]
        :return: position by (object id, how many times it is listed before)
        :rtype: dict[tuple[int, int], int]
        """
        ids = {id(list.__getitem__(entries, position)) for position in positions}
        seen: dict[int, int] = {}
        named = {}
        for position, entry in enumerate(list.__iter__(entries)):
            key = id(entry)
            if key in ids:
                occurrence = seen.get(key, 0)
                seen[key] = occurrence + 1
                if position in positions:
                    named[(key, occurrence)] = position
        return named

    @staticmethod
    def _positions_of(
        entries: RelationProxy, occurrences: dict[tuple[int, int], int]
    ) -> dict[int, int]:
        """
        :param entries: the list after an edit
        :type entries: RelationProxy
        :param occurrences: positions before the edit, named by ``_occurrences``
        :type occurrences: dict[tuple[int, int], int]
        :return: new position by position before the edit, for the named
            entries still listed
        :rtype: dict[int, int]
        """
        ids = {key for key, _ in occurrences}
        seen: dict[int, int] = {}
        moved = {}
        for position, entry in enumerate(list.__iter__(entries)):
            key = id(entry)
            if key in ids:
                occurrence = seen.get(key, 0)
                seen[key] = occurrence + 1
                previous = occurrences.get((key, occurrence))
                if previous is not None:
                    moved[previous] = position
        return moved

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

        if child not in self.related_models:
            return None
        else:
            # We need to clear the weakrefs that don't point to anything anymore
            # There's an assumption here that if some of the related models
            # went out of scope, then they all did, so we can just check the first one
            first = list.__getitem__(self.related_models, 0)
            # ``is_dead_proxy`` inlined for this hot path
            if type(first) in ProxyTypes and referent(first) is None:
                missing = self.related_models._get_list_of_missing_weakrefs()
                self._to_remove.update(missing)
            return self.related_models._relation_cache[
                child.__hash__()  # type: ignore[call-arg]
            ]

    def _relation_field(self) -> "ForeignKeyField":
        """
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
        previous._orm.unlink(name=field.get_related_name(), child=referent(self._owner))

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
                self._owner.__dict__.pop(self.field_name, None)
            return
        position = cast("RelationProxy", related).forget(item=child)
        if position is not None:
            self._to_remove.add(position)
            if self._forgotten is None:
                self._forgotten = {}
            self._forgotten[id(referent(child))] = position

    def detach(self) -> None:
        """
        Sets a relation holding one model to ``None`` and removes the owner from
        the other side of the model it held, so ``album.tracks`` no longer lists
        ``track`` after ``track.album = None``. Relations holding many models are
        left unchanged.
        """
        previous = self.related_models
        if previous is None or self._type != RelationType.PRIMARY:
            return
        self._unlink_owner_from(
            previous=previous,  # type: ignore[arg-type]
            field=self._relation_field(),
        )
        self.related_models = None
        self._owner.__dict__.pop(self.field_name, None)

    def add(self, child: "Model") -> None:
        """
        Adds child Model to relation, either sets child as related model or adds
        it to the list in RelationProxy depending on relation type.

        For reverse / many-to-many relations the ``RelationProxy`` itself is
        stored under ``_owner.__dict__[relation_name]``, so a single O(1)
        membership check on the proxy's hash cache covers both the relation
        bookkeeping and the pydantic-visible ``__dict__`` slot — no parallel
        list, no second linear scan.

        :param child: model to add to relation
        :type child: Model
        """
        relation_name = self.field_name
        if self._type in (RelationType.PRIMARY, RelationType.THROUGH):
            previous: "Model" = self.related_models  # type: ignore[assignment]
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
            return
        proxy = self._ensure_proxy()
        # ``_find_existing`` is the membership check *plus* a dead-weakref
        # probe — when a hash collision lands on a stale entry we need that
        # probe to populate ``_to_remove`` so the next ``get()`` triggers
        # ``_drop_pending``.
        existing_index = self._find_existing(child)
        if existing_index is None:
            if self._forgotten and self._keep_pending(proxy=proxy, child=child):
                return
            pending = len(self._to_remove)
            if pending > 16 and pending * 2 > list.__len__(proxy):
                # new children moving out without a read in between would
                # otherwise grow the list without bound
                self._drop_pending()
                proxy = cast("RelationProxy", self.related_models)
            proxy.append(child)
            self._owner.__dict__[relation_name] = proxy
            return
        entry = list.__getitem__(proxy, existing_index)
        if entry is child:
            return
        # ``type(...) in ProxyTypes`` is ``is_proxy`` inlined for this hot path
        if type(entry) in ProxyTypes and is_replaceable_entry(entry=entry, child=child):
            # A weak proxy to the same child is listed when its forward relation
            # was registered first (it was built with the owner as its parent):
            # the strong reference keeps it alive. A dead proxy's slot goes to
            # the new child instead of being cleaned up with it.
            list.__setitem__(proxy, existing_index, child)
            self._to_remove.discard(existing_index)

    def _keep_pending(self, proxy: RelationProxy, child: "Model") -> bool:
        """
        Keeps ``child`` in place when it moved out and comes back before its
        entry left the list, so ``track.album = None; track.album = album``
        changes nothing, as when it never moved.

        :param proxy: the relation's proxy
        :type proxy: RelationProxy
        :param child: model added to the relation
        :type child: Model
        :return: whether ``child`` was kept in place
        :rtype: bool
        """
        model = referent(child)
        position = cast(dict, self._forgotten).pop(id(model), None)
        if position is None or position not in self._to_remove:
            return False
        if referent(list.__getitem__(proxy, position)) is not model:
            return False
        self._to_remove.discard(position)
        proxy._relation_cache[child.__hash__()] = position
        return True

    def remove(self, child: Union["NewBaseModel", type["NewBaseModel"]]) -> None:
        """
        Removes child Model from relation, either sets None as related model or removes
        it from the list in RelationProxy depending on relation type.

        :param child: model to remove from relation
        :type child: Model
        """
        relation_name = self.field_name
        if self._type == RelationType.PRIMARY:
            if self.related_models == child:
                self.related_models = None
                del self._owner.__dict__[relation_name]
        else:
            position = self._find_existing(child)
            if position is not None:
                self.related_models.pop(position)  # type: ignore

    def get(self) -> Optional[Union[list["Model"], "Model"]]:
        """
        Return the related model or models from RelationProxy.

        For reverse / many-to-many relations the ``RelationProxy`` is
        materialized on first read so callers always see a list-like
        return value (even when no children have been registered yet).

        :return: related model/models if set
        :rtype: Optional[Union[list[Model], Model]]
        """
        # the same check as in ``_drop_pending``, made here first as every
        # read of the relation passes through, and nothing is pending mostly
        if self._to_remove:
            self._drop_pending()
        if self._type == RelationType.PRIMARY and is_dead_proxy(self.related_models):
            self.related_models = None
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
        self._drop_pending()
        copied: Relation = Relation(
            manager=manager,
            type_=self._type,
            field_name=self.field_name,
            to=self.to,
            through=self._through,
        )
        related = self.related_models
        if is_dead_proxy(related):
            return copied
        if isinstance(related, RelationProxy):
            copied.related_models = copied._new_proxy(
                data=[
                    copy_value(model) for model in related if not is_dead_proxy(model)
                ]
            )
        elif related is not None:
            copied.related_models = copy_value(related)
        return copied

    def __repr__(self) -> str:  # pragma no cover
        self._drop_pending()
        return str(self.related_models)
