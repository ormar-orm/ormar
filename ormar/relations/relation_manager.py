from typing import TYPE_CHECKING, Any, Callable, Optional, Sequence, Union, cast
from weakref import proxy

from ormar.relations.relation import RELATION_TYPE_BY_KIND, ParentKey, Relation
from ormar.relations.relation_proxy import RelationProxy

if TYPE_CHECKING:  # pragma no cover
    from ormar.fields import ForeignKeyField
    from ormar.models import Model, NewBaseModel


def changes_key_part(name: str, key_owner: "Model", related: "Model") -> bool:
    """
    Tells if registering ``related`` changes the primary key of the model storing
    the foreign key ``name``, a part of that primary key. A model being built holds the
    value registered next already, and a loaded one often gets another instance
    of the same row, so mostly the key stays as it is.

    Example::

        # Ledger key: (user -> User, year)
        ledger = Ledger(user=User(id=1), year=7)
        changes_key_part(name="user", key_owner=ledger, related=User(id=1))
        # -> False

        changes_key_part(name="user", key_owner=ledger, related=User(id=2))
        # -> True

    :param name: name of the foreign key, a part of the primary key
    :type name: str
    :param key_owner: model storing the foreign key
    :type key_owner: Model
    :param related: model about to be registered for the foreign key
    :type related: Model
    :return: whether the primary key of ``key_owner`` changes
    :rtype: bool
    """
    held = key_owner.__dict__.get(name)
    if held is None or held is related:
        return held is None
    relation = key_owner._orm._relations.get(name)
    if relation is None or relation.related_models is None:
        # the value given at init is registered now
        return False
    field = key_owner.ormar_config.pk.relation_parts[name]
    # the remembered key of a held model that was freed, the current one else
    held_key = relation.stored_key(field=field)
    return bool(held_key != field.parent_key(parent=related))


class RelationsManager:
    """
    Manages relations on a Model, each Model has it's own instance.
    """

    # keys of the owner stored by the children referring to it weakly, one per
    # foreign key (see ``key_cell``); a class default, so a model no child
    # refers to weakly does not store it
    _parent_keys: Optional[dict["ForeignKeyField", ParentKey]] = None

    def __init__(
        self,
        field_map: Optional[dict[str, "ForeignKeyField"]] = None,
        owner: Optional["Model"] = None,
    ) -> None:
        self.owner = proxy(owner)
        # ``_field_map`` lets ``_get`` build a ``Relation`` lazily by name.
        # Holding only the field reference (not a constructed Relation) is
        # what skips the per-FK Relation/RelationProxy/QuerysetProxy
        # allocation tree on every ``Model.__init__``. The map is the model's
        # ``extract_related_field_map()``, shared by all its instances, so it
        # is only read here.
        self._field_map: dict[str, "ForeignKeyField"] = (
            field_map if field_map is not None else {}
        )
        self._relations: dict[str, Relation] = dict()

    def __contains__(self, item: str) -> bool:
        """
        Checks if relation with given name is already registered.

        :param item: name of attribute
        :type item: str
        :return: result of the check
        :rtype: bool
        """
        return item in self._field_map

    def clear(self) -> None:
        for relation in self._relations.values():
            relation.clear()

    def get(self, name: str) -> Optional[Union["Model", Sequence["Model"]]]:
        """
        Returns the related model/models if relation is set.
        Actual call is delegated to Relation instance registered under relation name.

        :param name: name of the relation
        :type name: str
        :return: related model or list of related models if set
        :rtype: Optional[Union[Model, list[Model]]
        """
        relation = self._get(name)
        if relation is not None:
            return relation.get()
        return None  # pragma nocover

    @staticmethod
    def add(parent: "Model", child: "Model", field: "ForeignKeyField") -> None:
        """
        Adds relation on both sides -> meaning on both child and parent models.

        ``child``, the model declaring ``field``, holds ``parent``, and
        ``parent`` refers back to ``child`` weakly (see
        ``Relation._weak_entry``), so the two do not form a reference cycle.
        The weak side, on ``parent``, is registered first when ``field`` is
        declared on ``child`` (``track.album = album`` lists the track in
        ``album.tracks`` before the track holds the album), and last when
        ``field`` is the reverse side (``album.tracks = [track]`` lists the
        track in ``album.tracks`` before the track refers to the album).

        A reverse foreign key list that holds ``child`` already (``Album(
        tracks=[track])`` or ``select_related("tracks")``, then ``track.album =
        album``) keeps holding it, and ``child`` refers back weakly instead.

        Another value of a foreign key that is part of the primary key of the
        model storing it changes that primary key: the key of its row is
        remembered for the next write, and its hash and the key its children keep
        are refreshed (see ``NewBaseModel._refresh_key``).

        :param parent: parent model on which relation should be registered
        :type parent: Model
        :param child: child model to register
        :type child: Model
        :param field: field with relation definition
        :type field: ForeignKeyField
        """
        back_relation = parent._orm._get(field.get_related_name())
        owner_relation = child._orm._get(field.name)
        virtual = field.virtual
        # the model storing the foreign key holds the set value, also when it
        # was loaded without the key (see ``_unloaded_fields``)
        key_owner = parent if virtual else child
        if key_owner.__ormar_unloaded__:
            key_owner._mark_loaded(
                name=field.get_related_name() if virtual else field.name
            )
        changes_key = field.links_primary_key and changes_key_part(
            name=field.get_related_name() if virtual else field.name,
            key_owner=key_owner,
            related=child if virtual else parent,
        )
        if changes_key:
            key_owner.remember_persisted_key()
        if virtual:
            if owner_relation is not None:
                owner_relation.add(child=parent)
            if back_relation is not None:
                back_relation.add(child=child, weak=True)
        else:
            held = back_relation is not None and back_relation.add(
                child=child, weak=True
            )
            if owner_relation is not None:
                owner_relation.add(child=parent, weak=held)
        if changes_key:
            key_owner._refresh_key()

    def detach(self, name: str) -> None:
        """
        Sets the relation with given name to ``None`` when it holds one model,
        and removes the owner from the other side of that model, so
        ``album.tracks`` no longer lists ``track`` after ``track.album = None``.
        Relations holding many models are left unchanged.

        :param name: name of the relation
        :type name: str
        """
        cast(Relation, self._get(name)).detach()

    def unlink(self, name: str, child: "Model") -> None:
        """
        Removes ``child``, a model that moved to another parent or to ``None``,
        from the relation with given name (see ``Relation.unlink``).

        :param name: name of the relation
        :type name: str
        :param child: model that no longer points at the owner
        :type child: Model
        """
        relation = self._get(name)
        if relation is not None:
            relation.unlink(child=child)

    def key_cell(self, field: "ForeignKeyField") -> ParentKey:
        """
        Returns the ``ParentKey`` of the owner for the children of ``field``:
        one shared object per foreign key, which the children that hold the
        owner weakly keep, so they still know its key once it is dropped.

        Example::

            field = Track.ormar_config.model_fields["album"]
            key = album._orm.key_cell(field=field)  # album.id == 1
            key.value  # -> 1
            album._orm.key_cell(field=field) is key  # -> True

        :param field: foreign key of a child referring to the owner weakly
        :type field: ForeignKeyField
        :return: the key of the owner shared by the children of ``field``,
            built on first use
        :rtype: ParentKey
        """
        keys = self._parent_keys
        if keys is None:
            keys = self._parent_keys = {}
        key = keys.get(field)
        if key is None:
            key = keys[field] = ParentKey(
                field=field, value=field.parent_key(parent=self.owner)
            )
        return key

    def refresh_children_keys(self) -> None:
        """
        Passes the new key of the owner (its primary key, or a field a
        ``to_field`` foreign key references) to the children that refer to it
        weakly, listed or not, so they keep the current key once the owner is
        dropped. Models whose primary key holds the foreign key to the owner get
        a new key with it, so they refresh their own children the same way.
        Called when a field of the owner changes its key.

        Example::

            key = album._orm.key_cell(field=Track.ormar_config.model_fields["album"])
            key.value  # -> 1
            album.id = 101  # setting the field calls refresh_children_keys()
            key.value  # -> 101

            # Ledger key: (user -> User, year), Entry.ledger -> Ledger
            user = User(id=1)
            ledger = Ledger(user=user, year=7, entries=[Entry(id=1)])
            user.id = 2
            entry = ledger.entries[0]
            del ledger
            entry.ledger.pk  # -> (2, 7)

        :return: None
        :rtype: None
        """
        if self._parent_keys is not None:
            owner = self.owner
            for key in self._parent_keys.values():
                key.refresh(parent=owner)
        for name in self.owner.extract_key_child_names():
            relation = self._relations.get(name)
            if relation is not None:
                for child in relation.live_models():
                    child._refresh_key()

    def remove(
        self, name: str, child: Union["NewBaseModel", type["NewBaseModel"]]
    ) -> None:
        """
        Removes given child from relation with given name.
        Since you can have many relations between two models you need to pass a name
        of relation from which you want to remove the child.

        :param name: name of the relation
        :type name: str
        :param child: child to remove from relation
        :type child: Union[Model, type[Model]]
        """
        relation = self._get(name)
        if relation:
            relation.remove(child)

    @staticmethod
    def remove_parent(
        item: Union["NewBaseModel", type["NewBaseModel"]], parent: "Model", name: str
    ) -> None:
        """
        Removes given parent from relation with given name.
        Since you can have many relations between two models you need to pass a name
        of relation from which you want to remove the parent.

        :param item: model with parent registered
        :type item: Union[Model, type[Model]]
        :param parent: parent Model
        :type parent: Model
        :param name: name of the relation
        :type name: str
        """
        relation_name = item.ormar_config.model_fields[name].get_related_name()
        item._orm.remove(name, parent)
        parent._orm.remove(relation_name, item)

    def copy_to(
        self,
        target: "RelationsManager",
        copy_value: Callable[[Any], Any],
    ) -> None:
        """
        Fill ``target``, the empty manager of a copy of the owner, with the
        owner's relations (see ``Relation.copy_to``) and set the relation
        values in the copy's ``__dict__``: the copied related models where the
        owner holds its related models, ``copy_value(value)`` for other values
        (``None`` or ``[]`` of a relation without models).

        :param target: relations manager of the copy
        :type target: RelationsManager
        :param copy_value: returns the value the copy holds for a related model
            or another value of the owner
        :type copy_value: Callable[[Any], Any]
        """
        owner_values = self.owner.__dict__
        copy_values = target.owner.__dict__
        for name, relation in self._relations.items():
            target._relations[name] = relation.copy_to(
                manager=target, copy_value=copy_value
            )
        for name in self._field_map.keys() & owner_values.keys():
            value = owner_values[name]
            source = self._relations.get(name)
            if source is not None and value is source.related_models:
                copy_values[name] = target._relations[name].related_models
            else:
                copy_values[name] = copy_value(value)

    def hand_edited_list(self, name: str) -> Optional[RelationProxy]:
        """
        Returns the list of a relation edited by hand, so ``save_related()``
        plans and writes its edits; other relations are skipped without
        building them.

        Example::

            album = await Album.objects.select_related(related="tracks").get()
            album._orm.hand_edited_list(name="tracks")  # -> None
            track = album.tracks.pop(index=0)
            album._orm.hand_edited_list(name="tracks") is album.tracks  # -> True

        :param name: name of a reverse or many to many relation
        :type name: str
        :return: the list of the relation when it was edited by hand since it
            was loaded or saved, else None; no relation is built for it
        :rtype: Optional[RelationProxy]
        """
        relation = self._relations.get(name)
        if relation is None or relation.hand_edits is None:
            return None
        return cast(RelationProxy, relation.get())

    def forget_hand_edits(self) -> None:
        """
        Drops the edits made by hand to every relation list, so
        ``save_related()`` writes none of them; used after ``load()`` and
        unpickling, as the lists they assign are no edits by hand.

        Example::

            track = album.tracks.pop(index=0)
            album._orm.forget_hand_edits()
            album._orm.hand_edited_list(name="tracks")  # -> None
            await album.save_related()  # track keeps its album in the database

        :return: None
        :rtype: None
        """
        for relation in self._relations.values():
            relation.hand_edits = None

    def _get(self, name: str) -> Optional[Relation]:
        """
        Return the ``Relation`` for ``name``, building it on first access.

        Relations are constructed lazily so that ``Model.__init__`` does
        not allocate a ``Relation`` (and, transitively, ``RelationProxy`` /
        ``QuerysetProxy``) for every declared FK on every instance — most
        of which are never read on row-materialization paths.

        :param name: name of the relation
        :type name: str
        :return: existing or freshly constructed Relation, or None if the
            name does not correspond to a declared relation
        :rtype: ormar.relations.relation.Relation
        """
        relation = self._relations.get(name)
        if relation is not None:
            return relation
        field = self._field_map.get(name)
        if field is None:
            return None
        relation = Relation(
            manager=self,
            type_=RELATION_TYPE_BY_KIND[field.kind],
            field_name=field.name,
            to=field.to,
            through=getattr(field, "through", None),
        )
        self._relations[name] = relation
        return relation
