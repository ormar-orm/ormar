"""
Seeded random sequences of relation operations, with the relation invariants
of ``tests/relation_invariants.py`` checked after every step.

Each seed is one test case. A failing case prints its trail of steps; rerun it
with ``pytest "...::test_memory_ops[seed_17]"``. Minimal trails found while
debugging go into ``REGRESSION_TRAILS``.

``OPS`` is the registry of operations. An operation with a ``disabled`` reason
does not run yet; a fix enables it by deleting its ``disabled=`` line, or for
the operations listed as ``(name, reason)`` pairs by blanking the reason.
``ORMAR_INVARIANT_OPS=reassign_twin_linked,unlink_twin_linked`` runs those
disabled operations too, ``ORMAR_INVARIANT_OPS=all`` runs every operation,
and ``ORMAR_INVARIANT_SEEDS=500`` runs more seeds. The defaults (30 memory and 10
database seeds) keep the pull request CI short; the nightly
``relation-invariants`` workflow runs 300 on every backend.

Semantics the invariants encode:

- links are symmetric per database row, not per Python instance
- ``pop()``, ``del`` and the growing list methods (``append``, ``insert``,
  ``extend``, ``__setitem__``, ``+=``) change only the list in memory: a child
  taken out keeps its foreign key, a child put in does not get one, so those
  links are exempt from the symmetry check until they are two-sided again or
  an operation changes the instance holding them; while exempt they must last
- the graph held by the world stays alive and unchanged through a full
  garbage collection, so a child keeps its parent and a parent its children
- an operation leaves no two of the instances it was given holding each other
  strongly through one link, so they are freed without the cyclic garbage
  collector once dropped. Not checked yet: links through a many to many field
  (both sides hold the other one), and a child a growing list method put in a
  list that did not list that very instance (a twin of a listed row, or a
  child taken out by hand): it may hold the owner itself, and the list holds
  it too
"""

import gc
import itertools
import operator
import os
import random
import weakref
from dataclasses import dataclass
from functools import partial
from typing import Any, Awaitable, Callable, Iterator, NamedTuple, Optional, cast

import pytest

import ormar
from ormar.fields import ForeignKeyField
from ormar.fields.link import key_value
from ormar.fields.relation_kind import FORWARD_ONE_TO_ONE
from ormar.relations.hand_edits import HandEdits
from ormar.relations.utils import referent
from tests.allocation_counters import frozen_heap
from tests.lifespan import init_tests
from tests.model_zoo import (
    LOADS,
    ZOO_MODELS,
    Account,
    Album,
    Comment,
    Course,
    Enrollment,
    Label,
    Mark,
    Node,
    Order,
    OrderLine,
    Passport,
    Person,
    Post,
    Profile,
    Sticker,
    Student,
    Tag,
    Track,
    load_query,
    zoo_config,
)
from tests.relation_invariants import (
    Edge,
    RelationReport,
    RowKey,
    check_relations,
    foreign_key_values,
    forward_keys,
    graph_edges,
    held_models,
    reachable_models,
    row_key,
    stored_key_mismatches,
    strong_links_both_ways,
    surviving_edges,
)

MEMORY = "memory"
DATABASE = "database"

STEP_COUNT = 40
MEMORY_SEEDS = int(os.getenv("ORMAR_INVARIANT_SEEDS", "30"))
DATABASE_SEEDS = int(os.getenv("ORMAR_INVARIANT_SEEDS", "10"))
REQUESTED_OPS = set(os.getenv("ORMAR_INVARIANT_OPS", "").split(","))

POST_TAG = Post.ormar_config.model_fields["tags"].through
MODELS_BY_NAME = {model.__name__: model for model in (*ZOO_MODELS, POST_TAG)}

FOREIGN_KEYS = (
    (Track, "album"),
    (Passport, "holder"),
    (Node, "parent"),
    (Sticker, "label"),
    (OrderLine, "order"),
    (Comment, "profile"),
)
"""Foreign keys set by the operations, as ``(child model, field name)``."""

REVERSE_LISTS = (
    (Album, "tracks"),
    (Node, "children"),
    (Label, "stickers"),
    (Order, "lines"),
    (Profile, "comments"),
)
"""Reverse foreign key lists, as ``(owner model, field name)``."""

MANY_TO_MANY_LISTS = (
    (Post, "tags"),
    (Tag, "posts"),
    (Course, "students"),
    (Student, "courses"),
)
"""Many to many lists, both sides, as ``(owner model, field name)``."""

RELATION_LISTS = (*REVERSE_LISTS, *MANY_TO_MANY_LISTS)
"""Every relation list changed by the operations: reverse and many to many."""

INITIAL_ROWS = {
    Album: 3,
    Track: 4,
    Person: 2,
    Passport: 2,
    Node: 4,
    Label: 2,
    Sticker: 3,
    Post: 2,
    Tag: 3,
    Student: 2,
    Course: 2,
    Order: 2,
    OrderLine: 3,
    Account: 3,
    Comment: 3,
    Mark: 2,
}
"""Number of rows of each model a world starts with, none of them linked."""

ROW_VALUES: dict[type[ormar.Model], Callable[[int], dict]] = {
    Label: lambda number: {"id": number, "code": f"L{number}"},
    Order: lambda number: {"tenant_id": 1, "number": number},
}
"""Values of initial row ``number`` where more than ``{"id": number}``."""


KEYED_PARENTS: dict[type[ormar.Model], tuple[tuple[str, ...], str]] = {
    Profile: (("account",), "comments"),
    Enrollment: (("student", "course"), "marks"),
}
"""
Models whose primary key is made of foreign keys, mapped to ``(foreign keys of
the key, name of the list of children)``. No row of them exists at the start:
operations build them.
"""


class Ref(NamedTuple):
    """
    An instance named by its row and its position among the held instances of
    that row (``twin``), so a trail can be replayed.
    """

    model_name: str
    pk: Any
    twin: int


class Step(NamedTuple):
    """One operation of a trail with its arguments; instances given as ``Ref``."""

    op_name: str
    args: tuple


class ExemptLink(NamedTuple):
    """
    A link a list change made one-sided on purpose: ``source`` holds
    ``target`` through ``field_name``, ``target`` does not hold it back.
    ``list_owner`` owns the list the change edited. The instances are weak
    references, so the exemption follows primary key changes and keeps no
    instance alive.
    """

    source: weakref.ref
    field_name: str
    back_name: str
    target: weakref.ref
    list_owner: weakref.ref

    def edge(self) -> Optional[Edge]:
        """
        :return: the link as rows, with the current primary keys, or None when
            an instance went out of scope
        :rtype: Optional[Edge]
        """
        source, target = self.source(), self.target()
        alive = source is not None and target is not None
        return (
            Edge(
                source=row_key(model=cast(ormar.Model, source)),
                field_name=self.field_name,
                back_name=self.back_name,
                target=row_key(model=cast(ormar.Model, target)),
            )
            if alive
            else None
        )

    def holds(self, back: bool) -> bool:
        """
        Called while both instances live.

        :param back: whether to look at the link back, from the target
        :type back: bool
        :return: whether the source instance holds the target instance, or
            with ``back`` the target the source (other instances of the rows
            do not count)
        :rtype: bool
        """
        holder, held = (
            (self.target(), self.source()) if back else (self.source(), self.target())
        )
        relation_name = self.back_name if back else self.field_name
        return any(
            model is held
            for model in held_models(
                model=cast(ormar.Model, holder), relation_name=relation_name
            )
        )


class World:
    """
    The instances an op sequence works on. Every instance an operation builds
    or loads is held, so nothing goes out of scope during a sequence.
    """

    def __init__(self, kind: str, rng: random.Random) -> None:
        """
        :param kind: ``MEMORY`` or ``DATABASE``
        :type kind: str
        :param rng: random generator of the sequence
        :type rng: random.Random
        """
        self.kind = kind
        self.rng = rng
        self.held: list[ormar.Model] = []
        self.held_ids: set[int] = set()
        self.held_by_class: dict[type[ormar.Model], list[ormar.Model]] = {}
        self.exempt_links: list[ExemptLink] = []
        self.next_pk: dict[type[ormar.Model], int] = {}
        self.dropped: Callable[[], Optional[ormar.Model]] = lambda: None
        # instances a growing in-memory list change linked, by id; a weak
        # reference tells a live instance from a new one reusing its id, as an
        # instance released but still reached keeps the mark
        self.listed_in_memory: dict[int, weakref.ref] = {}
        # owner and item of each growing in-memory list change that put in an
        # instance the list did not list
        self.put_in_unlisted: list[tuple[weakref.ref, weakref.ref]] = []
        # owner, list name and item of each many to many assignment not saved
        # by the owner yet
        self.assigned: list[tuple[weakref.ref, str, weakref.ref]] = []

    def hold(self, models: list[ormar.Model]) -> None:
        """
        Hold the instances and everything reachable from them.

        :param models: instances to hold
        :type models: list[ormar.Model]
        """
        for model in reachable_models(roots=models):
            if id(model) not in self.held_ids:
                self.held.append(model)
                self.held_ids.add(id(model))
                self.held_by_class.setdefault(type(model), []).append(model)

    def release(self, model: ormar.Model) -> None:
        """
        Stop holding an instance.

        :param model: held instance
        :type model: ormar.Model
        """
        self.held = [held for held in self.held if held is not model]
        self.held_by_class[type(model)] = [
            held for held in self.held_by_class[type(model)] if held is not model
        ]
        self.held_ids.discard(id(model))

    def take_assigned(self, owner: ormar.Model) -> list[tuple[str, ormar.Model]]:
        """
        :param owner: instance about to be saved
        :type owner: ormar.Model
        :return: ``(list name, item)`` of the items assigned to a many to many
            list of the owner and still listed by it; their records are taken
            out, as the save writes them
        :rtype: list[tuple[str, ormar.Model]]
        """
        taken = [entry for entry in self.assigned if entry[0]() is owner]
        self.assigned = [entry for entry in self.assigned if entry not in taken]
        return [
            (list_name, item)
            for _, list_name, item_ref in taken
            if (item := item_ref()) is not None
            and any(
                model is item
                for model in held_models(model=owner, relation_name=list_name)
            )
        ]

    def is_listed_in_memory(self, model: ormar.Model) -> bool:
        """
        :param model: instance
        :type model: ormar.Model
        :return: whether a growing in-memory list change linked the instance
        :rtype: bool
        """
        listed = self.listed_in_memory.get(id(model))
        return listed is not None and listed() is model

    def put_in_unlisted_rows(self) -> set[frozenset]:
        """
        :return: the rows of each owner and item in ``put_in_unlisted``, while
            both instances live
        :rtype: set[frozenset]
        """
        pairs = (
            (owner_ref(), item_ref()) for owner_ref, item_ref in self.put_in_unlisted
        )
        return {
            frozenset((row_key(model=owner), row_key(model=item)))
            for owner, item in pairs
            if owner is not None and item is not None
        }

    def instances(self, model_cls: type[ormar.Model]) -> list[ormar.Model]:
        """
        :param model_cls: model class
        :type model_cls: type[ormar.Model]
        :return: held instances of the model with a primary key, in the order
            they were held (key-only stubs of a ``to_field`` relation have none)
        :rtype: list[ormar.Model]
        """
        return [
            model
            for model in self.held_by_class.get(model_cls, [])
            if model.pk is not None
        ]

    def fresh_pk(self, model_cls: type[ormar.Model]) -> int:
        """
        :param model_cls: model class
        :type model_cls: type[ormar.Model]
        :return: a primary key no row of the model uses yet
        :rtype: int
        """
        self.next_pk[model_cls] = self.next_pk.get(model_cls, 100) + 1
        return self.next_pk[model_cls]

    def exempt_edges(self) -> frozenset[Edge]:
        """
        :return: the exempt links as rows, with the current primary keys
        :rtype: frozenset[Edge]
        """
        edges = (link.edge() for link in self.exempt_links)
        return frozenset(edge for edge in edges if edge is not None)

    def expire_exemptions(self, touched: set[int]) -> None:
        """
        Drop the exemptions that ended: an instance of the link went out of
        scope, the target instance links back again, or the step touched the
        instance holding the link and the link is gone. The others must still
        exist.

        :param touched: ids of the instances the step was given
        :type touched: set[int]
        """
        self.exempt_links = [
            link
            for link in self.exempt_links
            if link.edge() is not None
            and not link.holds(back=True)
            and (link.holds(back=False) or id(link.source()) not in touched)
        ]

    def touched_ids(self, args: tuple) -> set[int]:
        """
        :param args: step arguments, instances given as ``Ref``
        :type args: tuple
        :return: ids of the instances in the arguments
        :rtype: set[int]
        """
        return {id(model) for model in self.given_models(args=args)}

    def given_models(self, args: tuple) -> list[ormar.Model]:
        """
        :param args: step arguments, instances given as ``Ref``
        :type args: tuple
        :return: the instances in the arguments
        :rtype: list[ormar.Model]
        """
        return [
            item
            for value in self.resolve(value=args)
            for item in (value if isinstance(value, tuple) else (value,))
            if isinstance(item, ormar.Model)
        ]

    def ref(self, value: Any) -> Any:
        """
        :param value: step argument
        :type value: Any
        :return: a ``Ref`` for a held instance, a tuple of them for a tuple,
            other values unchanged
        :rtype: Any
        """
        if isinstance(value, tuple):
            return tuple(self.ref(value=item) for item in value)
        if not isinstance(value, ormar.Model):
            return value
        twins = [
            model
            for model in self.instances(model_cls=type(value))
            if model.pk == value.pk
        ]
        twin = next(index for index, model in enumerate(twins) if model is value)
        return Ref(model_name=type(value).__name__, pk=value.pk, twin=twin)

    def resolve(self, value: Any) -> Any:
        """
        :param value: step argument
        :type value: Any
        :return: the held instance for a ``Ref``, a tuple of them for a tuple,
            other values unchanged
        :rtype: Any
        """
        if isinstance(value, tuple) and not isinstance(value, Ref):
            return tuple(self.resolve(value=item) for item in value)
        if not isinstance(value, Ref):
            return value
        twins = [
            model
            for model in self.instances(model_cls=MODELS_BY_NAME[value.model_name])
            if model.pk == value.pk
        ]
        return twins[value.twin]


def listed_by_row(owner: ormar.Model, list_name: str) -> dict:
    """
    :param owner: instance owning the relation list
    :type owner: ormar.Model
    :param list_name: name of the relation list
    :type list_name: str
    :return: instances listed by a relation list of the owner, by row
    :rtype: dict
    """
    return {
        row_key(model=item): item
        for item in held_models(model=owner, relation_name=list_name)
    }


def linked_rows(world: World, model_cls: type[ormar.Model], field_name: str) -> dict:
    """
    Rows each held row of a model links to through one relation, joined over
    all held instances of the row: links count per row, not per instance.

    :param world: world of the sequence
    :type world: World
    :param model_cls: model holding the relation
    :type model_cls: type[ormar.Model]
    :param field_name: name of the relation
    :type field_name: str
    :return: linked rows by row
    :rtype: dict
    """
    links: dict = {}
    for model in world.instances(model_cls=model_cls):
        links.setdefault(row_key(model=model), set()).update(
            listed_by_row(owner=model, list_name=field_name)
        )
    return links


class LinkIndex:
    """
    Instance pairs linked through one relation, by the rows of the pair,
    collected from both sides of the relation, and the rows linked to a
    key-only stub: a related instance without a primary key, e.g. the parent
    of a ``to_field`` foreign key loaded without it, whose row the harness
    cannot tell apart from the held instances of that row.
    """

    def __init__(
        self, world: World, model_cls: type[ormar.Model], field_name: str
    ) -> None:
        """
        :param world: world of the sequence
        :type world: World
        :param model_cls: model holding the relation
        :type model_cls: type[ormar.Model]
        :param field_name: name of the relation
        :type field_name: str
        """
        field = model_cls.ormar_config.model_fields[field_name]
        self.pairs: dict[tuple, set[tuple[int, int]]] = {}
        self.stub_linked: set = set()
        for model in world.instances(model_cls=model_cls):
            for related in held_models(model=model, relation_name=field_name):
                self.add(model=model, related=related)
        for related in world.instances(model_cls=field.to):
            for model in held_models(
                model=related, relation_name=field.get_related_name()
            ):
                self.add(model=model, related=related)

    def add(self, model: ormar.Model, related: ormar.Model) -> None:
        """
        Record a linked pair.

        :param model: instance holding the relation
        :type model: ormar.Model
        :param related: related instance
        :type related: ormar.Model
        """
        self.pairs.setdefault(
            (row_key(model=model), row_key(model=related)), set()
        ).add((id(model), id(related)))
        if related.pk is None:
            self.stub_linked.add(row_key(model=model))

    def is_fresh(self, model: ormar.Model, related: ormar.Model) -> bool:
        """
        :param model: instance holding the relation
        :type model: ormar.Model
        :param related: related instance
        :type related: ormar.Model
        :return: whether no other instance pair links the rows of the pair
        :rtype: bool
        """
        linked = self.pairs.get((row_key(model=model), row_key(model=related)), set())
        return linked <= {(id(model), id(related))}

    def moves_alone(self, model: ormar.Model) -> bool:
        """
        :param model: instance holding the relation
        :type model: ormar.Model
        :return: whether the row of the instance is linked to each of its
            related rows through one instance pair only, holding this
            instance, and to no key-only stub (it may stand for a row held
            through another instance), so moving the instance leaves no other
            instance of either row linked
        :rtype: bool
        """
        row = row_key(model=model)
        return row not in self.stub_linked and all(
            len(linked) == 1 and next(iter(linked))[0] == id(model)
            for (model_row, related_row), linked in self.pairs.items()
            if model_row == row
        )


def free_parents(
    world: World, child_cls: type[ormar.Model], field_name: str
) -> list[ormar.Model]:
    """
    Parents a child can be linked to: every held parent, or for a one to one
    relation the parents whose row no held child points to.

    :param world: world of the sequence
    :type world: World
    :param child_cls: model holding the foreign key
    :type child_cls: type[ormar.Model]
    :param field_name: name of the foreign key
    :type field_name: str
    :return: candidate parents
    :rtype: list[ormar.Model]
    """
    field = child_cls.ormar_config.model_fields[field_name]
    unique = field.kind == FORWARD_ONE_TO_ONE
    taken = {
        row_key(model=parent)
        for child in world.instances(model_cls=child_cls)
        for parent in held_models(model=child, relation_name=field_name)
    }
    return [
        parent
        for parent in world.instances(model_cls=field.to)
        if not unique or row_key(model=parent) not in taken
    ]


def new_child_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(child model name, field name, parent or None)`` for a new child
    :rtype: list[tuple]
    """
    return [
        (child_cls.__name__, field_name, parent)
        for child_cls, field_name in FOREIGN_KEYS
        for parent in [
            None,
            *free_parents(world=world, child_cls=child_cls, field_name=field_name),
        ]
    ]


async def init_child(
    world: World, model_name: str, field_name: str, parent: Optional[ormar.Model]
) -> list[ormar.Model]:
    """
    Build a new child in memory with its foreign key set at init.

    :param world: world of the sequence
    :type world: World
    :param model_name: name of the model of the new child
    :type model_name: str
    :param field_name: name of the foreign key
    :type field_name: str
    :param parent: parent to link, or None
    :type parent: Optional[ormar.Model]
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    model_cls = MODELS_BY_NAME[model_name]
    world.hold(
        models=[
            model_cls(**{"id": world.fresh_pk(model_cls=model_cls), field_name: parent})
        ]
    )
    return []


def key_child_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(child model name, field name, parent, as_dict)`` for a new
        child given the key of a parent with its whole key set, as a value or
        as a dict
    :rtype: list[tuple]
    """
    return [
        (model_name, field_name, parent, as_dict)
        for model_name, field_name, parent in new_child_candidates(world=world)
        if parent is not None
        and has_whole_key(parent=parent, field_name=field_name, model_name=model_name)
        for as_dict in (False, True)
    ]


def has_whole_key(parent: ormar.Model, field_name: str, model_name: str) -> bool:
    """
    :param parent: parent to link
    :type parent: ormar.Model
    :param field_name: name of the foreign key
    :type field_name: str
    :param model_name: name of the model holding the foreign key
    :type model_name: str
    :return: whether every field of the parent the foreign key references is set
    :rtype: bool
    """
    key = parent_key(parent=parent, field_name=field_name, model_name=model_name)
    return None not in key.values()


def parent_key(parent: ormar.Model, field_name: str, model_name: str) -> dict:
    """
    :param parent: parent to link
    :type parent: ormar.Model
    :param field_name: name of the foreign key
    :type field_name: str
    :param model_name: name of the model holding the foreign key
    :type model_name: str
    :return: the fields of the parent the foreign key references
    :rtype: dict
    """
    field = cast(
        ForeignKeyField,
        MODELS_BY_NAME[model_name].ormar_config.model_fields[field_name],
    )
    values = {name: getattr(parent, name) for name in field.target_fields()}
    return {
        name: value.pk if isinstance(value, ormar.Model) else value
        for name, value in values.items()
    }


async def init_child_by_key(
    world: World,
    model_name: str,
    field_name: str,
    parent: ormar.Model,
    as_dict: bool,
    constructed: bool = False,
) -> list[ormar.Model]:
    """
    Build a new child in memory with its foreign key given at init as the key
    of the parent, so it gets a key-only parent.

    :param world: world of the sequence
    :type world: World
    :param model_name: name of the model of the new child
    :type model_name: str
    :param field_name: name of the foreign key
    :type field_name: str
    :param parent: parent whose key is given
    :type parent: ormar.Model
    :param as_dict: give the key as a dict instead of a value
    :type as_dict: bool
    :param constructed: build the child with ``model_construct()``
    :type constructed: bool
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    model_cls = MODELS_BY_NAME[model_name]
    key = parent_key(parent=parent, field_name=field_name, model_name=model_name)
    values = tuple(key.values())
    value = key if as_dict else values[0] if len(values) == 1 else values
    build = model_cls.model_construct if constructed else model_cls
    child_values: dict[str, Any] = {
        "id": world.fresh_pk(model_cls=model_cls),
        field_name: value,
    }
    world.hold(models=[build(**child_values)])
    return []


def through_dict_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(tag,)`` for every held tag, to be given to a new post as a
        dict of its key and the values of the through model
    :rtype: list[tuple]
    """
    return [(tag,) for tag in world.instances(model_cls=Tag)]


async def init_m2m_through_dict(world: World, tag: Tag) -> list[ormar.Model]:
    """
    Build a new post in memory with a tag given as a dict of the tag's key and
    the values of the through model, so the post gets a key-only tag holding
    the through values.

    :param world: world of the sequence
    :type world: World
    :param tag: tag whose key is given
    :type tag: Tag
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    post = Post(
        id=world.fresh_pk(model_cls=Post),
        tags=[{"id": tag.id, POST_TAG.get_name(): {}}],
    )
    world.hold(models=[post])
    return []


async def create_m2m_by_key(world: World, tag: Tag, as_dict: bool) -> list[ormar.Model]:
    """
    Build a new post with a tag given by its key only, without the values of
    the through model, save it and its relations: the tag is linked with the
    through model defaults and its row is not written.

    :param world: world of the sequence
    :type world: World
    :param tag: tag whose key is given
    :type tag: Tag
    :param as_dict: give the key as a dict with the through field set to
        None instead of the bare key
    :type as_dict: bool
    :return: the created post
    :rtype: list[ormar.Model]
    """
    value = {"id": tag.id, POST_TAG.get_name(): None} if as_dict else tag.id
    post = await Post(id=world.fresh_pk(model_cls=Post), tags=[value]).save()
    await post.save_related()
    assert await stored_pks(owner=post, list_name="tags") == {tag.id}
    world.hold(models=[post])
    return [post]


async def create_child(
    world: World, model_name: str, field_name: str, parent: Optional[ormar.Model]
) -> list[ormar.Model]:
    """
    Create a new child in the database with its foreign key set.

    :param world: world of the sequence
    :type world: World
    :param model_name: name of the model of the new child
    :type model_name: str
    :param field_name: name of the foreign key
    :type field_name: str
    :param parent: parent to link, or None
    :type parent: Optional[ormar.Model]
    :return: the created child
    :rtype: list[ormar.Model]
    """
    model_cls = MODELS_BY_NAME[model_name]
    child_values: dict[str, Any] = {
        "id": world.fresh_pk(model_cls=model_cls),
        field_name: parent,
    }
    child = await model_cls.objects.create(**child_values)
    world.hold(models=[child])
    return [child]


def keyed_parent_candidates(
    world: World, models: tuple[type[ormar.Model], ...]
) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :param models: models of ``KEYED_PARENTS`` to build
    :type models: tuple[type[ormar.Model], ...]
    :return: ``(model name, owners, children)`` for a new parent whose key
        refers to the owners and is not taken by a held instance, with up to
        two children whose rows have no parent
    :rtype: list[tuple]
    """
    candidates: list[tuple] = []
    for model_cls in models:
        key_names, list_name = KEYED_PARENTS[model_cls]
        fields = model_cls.ormar_config.model_fields
        child_cls = fields[list_name].to
        links = linked_rows(
            world=world,
            model_cls=child_cls,
            field_name=fields[list_name].get_related_name(),
        )
        children: dict = {}
        for child in world.instances(model_cls=child_cls):
            if not links[row_key(model=child)]:
                children.setdefault(row_key(model=child), child)
        sample = world.rng.sample(list(children.values()), k=min(2, len(children)))
        taken = {parent.pk for parent in world.instances(model_cls=model_cls)}
        owners_of_key = [
            world.instances(model_cls=fields[name].to) for name in key_names
        ]
        candidates.extend(
            (model_cls.__name__, owners, tuple(sample))
            for owners in itertools.product(*owners_of_key)
            if key_value(parts=tuple(owner.pk for owner in owners)) not in taken
        )
    return candidates


async def build_keyed_parent(
    world: World,
    model_name: str,
    owners: tuple,
    children: tuple,
    constructed: bool = False,
) -> list[ormar.Model]:
    """
    Build a parent whose primary key is made of foreign keys in memory, with
    its owners and its children given at once.

    :param world: world of the sequence
    :type world: World
    :param model_name: name of the model of the parent
    :type model_name: str
    :param owners: models the key refers to
    :type owners: tuple
    :param children: children to put in the list
    :type children: tuple
    :param constructed: build the parent with ``model_construct()``
    :type constructed: bool
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    model_cls = MODELS_BY_NAME[model_name]
    key_names, list_name = KEYED_PARENTS[model_cls]
    build = model_cls.model_construct if constructed else model_cls
    values: dict[str, Any] = {**dict(zip(key_names, owners)), list_name: list(children)}
    world.hold(models=[build(**values)])
    return []


async def create_keyed_parent(
    world: World, model_name: str, owners: tuple, children: tuple
) -> list[ormar.Model]:
    """
    Create a parent whose primary key is made of foreign keys in the
    database, and link its children to it.

    :param world: world of the sequence
    :type world: World
    :param model_name: name of the model of the parent
    :type model_name: str
    :param owners: models the key refers to
    :type owners: tuple
    :param children: children to link
    :type children: tuple
    :return: the parent and the children
    :rtype: list[ormar.Model]
    """
    model_cls = MODELS_BY_NAME[model_name]
    key_names, list_name = KEYED_PARENTS[model_cls]
    key_values: dict[str, Any] = dict(zip(key_names, owners))
    parent = await model_cls.objects.create(**key_values)
    for child in children:
        await getattr(parent, list_name).add(child)
    world.hold(models=[parent])
    return [parent, *children]


def keyed_parent_move_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(account, profile)`` to move a profile to an account whose row
        has no profile, from the list of that account; the rows of the profile
        and of its account have no other held instance, which would keep the
        old link
    :rtype: list[tuple]
    """
    taken = {profile.pk for profile in world.instances(model_cls=Profile)}
    free_accounts = [
        account
        for account in world.instances(model_cls=Account)
        if account.pk not in taken
    ]
    return [
        (account, profile)
        for profile in world.instances(model_cls=Profile)
        if not has_twin(world=world, model=profile)
        and not any(
            has_twin(world=world, model=held)
            for held in held_models(model=profile, relation_name="account")
        )
        for account in free_accounts
    ]


async def move_keyed_parent(
    world: World, account: Account, profile: Profile
) -> list[ormar.Model]:
    """
    Give a profile to another account from the account's side, which changes
    the primary key of the profile.

    :param world: world of the sequence
    :type world: World
    :param account: account to put the profile in
    :type account: Account
    :param profile: held profile
    :type profile: Profile
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    account.profiles = [profile]
    assert profile.pk == account.id
    return []


def foreign_key_candidates(
    world: World, linked: bool, to_none: bool, twin_linked: bool = False
) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :param linked: pick children whose row already has a parent
    :type linked: bool
    :param to_none: set the key to None instead of another parent
    :type to_none: bool
    :param twin_linked: pick the linked children that do not move alone (see
        ``LinkIndex.moves_alone``): another instance pair links the child row
        to a parent row, or the child row is linked to a key-only stub
    :type twin_linked: bool
    :return: ``(child, field name, parent or None)`` to set a foreign key to
        another row than the current one, a parent no other instance pair
        links to the child row
    :rtype: list[tuple]
    """
    candidates: list[tuple] = []
    for child_cls, field_name in FOREIGN_KEYS:
        links = linked_rows(world=world, model_cls=child_cls, field_name=field_name)
        index = LinkIndex(world=world, model_cls=child_cls, field_name=field_name)
        parents = (
            [None]
            if to_none
            else free_parents(world=world, child_cls=child_cls, field_name=field_name)
        )
        for child in world.instances(model_cls=child_cls):
            child_links = links[row_key(model=child)]
            if bool(child_links) is not linked or (
                linked and index.moves_alone(model=child) is twin_linked
            ):
                continue
            candidates.extend(
                (child, field_name, parent)
                for parent in parents
                if parent is None
                or (
                    row_key(model=parent) not in child_links
                    and index.is_fresh(model=child, related=parent)
                )
            )
    return candidates


def twin_attach_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(child, field name, parent)`` where the child holds no parent
        and another instance of its row is linked to the row of the parent
    :rtype: list[tuple]
    """
    candidates: list[tuple] = []
    for child_cls, field_name in FOREIGN_KEYS:
        links = linked_rows(world=world, model_cls=child_cls, field_name=field_name)
        parents = world.instances(
            model_cls=child_cls.ormar_config.model_fields[field_name].to
        )
        for child in world.instances(model_cls=child_cls):
            if held_models(model=child, relation_name=field_name):
                continue
            candidates.extend(
                (child, field_name, parent)
                for parent in parents
                if row_key(model=parent) in links[row_key(model=child)]
            )
    return candidates


def reattach_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(child, field name, parent)`` to set a foreign key to the very
        parent instance it already holds, as ``track.album = album`` after
        ``Album(tracks=[track])``; the parent is one the world holds, not a
        key-only parent restored after a dropped one
    :rtype: list[tuple]
    """
    candidates: list[tuple] = []
    for child_cls, field_name in FOREIGN_KEYS:
        parents = world.instances(
            model_cls=child_cls.ormar_config.model_fields[field_name].to
        )
        candidates.extend(
            (child, field_name, parent)
            for child in world.instances(model_cls=child_cls)
            for held in held_models(model=child, relation_name=field_name)
            for parent in parents
            if parent is held
        )
    return candidates


async def set_foreign_key(
    world: World, child: ormar.Model, field_name: str, parent: Optional[ormar.Model]
) -> list[ormar.Model]:
    """
    Set a foreign key, and in the database world save the child, so the
    rows keep the links the instances hold (a one to one key the database
    still holds would block linking its parent again).

    :param world: world of the sequence
    :type world: World
    :param child: instance holding the foreign key
    :type child: ormar.Model
    :param field_name: name of the foreign key
    :type field_name: str
    :param parent: parent to link, or None
    :type parent: Optional[ormar.Model]
    :return: the child in the database world, no model in memory
    :rtype: list[ormar.Model]
    """
    setattr(child, field_name, parent)
    if world.kind == MEMORY:
        return []
    await child.update()
    return [child]


def many_to_many_assign_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(owner, list name, items)`` to assign a many to many list, the
        items of distinct rows the owner row does not list, and not linked to
        it through other instances
    :rtype: list[tuple]
    """
    candidates: list[tuple] = []
    for owner_cls, list_name in MANY_TO_MANY_LISTS:
        index = LinkIndex(world=world, model_cls=owner_cls, field_name=list_name)
        first_of_each_row: dict = {}
        for item in world.instances(
            model_cls=owner_cls.ormar_config.model_fields[list_name].to
        ):
            first_of_each_row.setdefault(row_key(model=item), item)
        for owner in world.instances(model_cls=owner_cls):
            listed = listed_by_row(owner=owner, list_name=list_name)
            items = [
                item
                for row, item in first_of_each_row.items()
                if row not in listed and index.is_fresh(model=owner, related=item)
            ]
            if items:
                sample = world.rng.sample(items, k=min(2, len(items)))
                candidates.append((owner, list_name, tuple(sample)))
    return candidates


async def assign_many_to_many(
    world: World, owner: ormar.Model, list_name: str, items: tuple
) -> list[ormar.Model]:
    """
    Assign a many to many list in memory: both sides list each other, and
    ``save_related()`` of the owner writes the through rows. A new primary key
    of an item does not reach the list of the owner, as after a growing list
    change (see ``change_pk_listed_in_memory``).

    :param world: world of the sequence
    :type world: World
    :param owner: instance owning the relation list
    :type owner: ormar.Model
    :param list_name: name of the relation list
    :type list_name: str
    :param items: items to put in the list
    :type items: tuple
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    setattr(owner, list_name, list(items))
    world.listed_in_memory.update(
        (id(model), weakref.ref(model)) for model in (owner, *items)
    )
    world.assigned.extend(
        (weakref.ref(owner), list_name, weakref.ref(item)) for item in items
    )
    return []


def reverse_assign_candidates(
    world: World, linked: bool, twin_linked: bool = False
) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :param linked: assign children whose row has a parent already
    :type linked: bool
    :param twin_linked: with ``linked``, assign the children that do not move
        alone (see ``LinkIndex.moves_alone``): another instance pair links the
        child row to a parent row, or the child row is linked to a key-only
        stub
    :type twin_linked: bool
    :return: ``(owner, list name, children)`` to assign a reverse list, the
        children of distinct rows and not linked to the owner row through other
        instances
    :rtype: list[tuple]
    """
    candidates: list[tuple] = []
    for owner_cls, list_name in REVERSE_LISTS:
        field = owner_cls.ormar_config.model_fields[list_name]
        back_name = field.get_related_name()
        links = linked_rows(world=world, model_cls=field.to, field_name=back_name)
        index = LinkIndex(world=world, model_cls=field.to, field_name=back_name)
        first_of_each_row: dict = {}
        for child in world.instances(model_cls=field.to):
            first_of_each_row.setdefault(row_key(model=child), child)
        for owner in world.instances(model_cls=owner_cls):
            children = [
                child
                for row, child in first_of_each_row.items()
                if bool(links[row]) is linked
                and (not linked or index.moves_alone(model=child) is not twin_linked)
                and index.is_fresh(model=child, related=owner)
            ]
            if children:
                sample = world.rng.sample(children, k=min(2, len(children)))
                candidates.append((owner, list_name, tuple(sample)))
    return candidates


async def assign_list(
    world: World, owner: ormar.Model, list_name: str, children: tuple
) -> list[ormar.Model]:
    """
    Assign a reverse relation list in memory.

    :param world: world of the sequence
    :type world: World
    :param owner: instance owning the relation list
    :type owner: ormar.Model
    :param list_name: name of the relation list
    :type list_name: str
    :param children: children to put in the list
    :type children: tuple
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    setattr(owner, list_name, list(children))
    return []


def save_owner_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(owner,)`` of every held owner of a reverse list with no
        relation list edited by hand: the ``save_related`` ops save those
    :rtype: list[tuple]
    """
    return [
        (owner,)
        for owner_cls, _ in REVERSE_LISTS
        for owner in world.instances(model_cls=owner_cls)
        if not hand_edited_lists(model=owner)
    ]


async def save_owner(world: World, owner: ormar.Model) -> list[ormar.Model]:
    """
    Save an owner with ``save_related()``: every held instance of a row with
    no other held instance that is marked as saved then matches its database
    row, so a child given to a parent by ``owner.children = [...]`` is
    written with its new parent.

    :param world: world of the sequence
    :type world: World
    :param owner: held owner of a reverse list
    :type owner: ormar.Model
    :return: the held saved instances of rows with no twin
    :rtype: list[ormar.Model]
    """
    await owner.save_related()
    world.hold(models=[owner])
    return [
        model
        for model in world.held
        if model.saved
        and model.pk is not None
        and not has_twin(world=world, model=model)
    ]


class ListMutation(NamedTuple):
    """
    An in-memory change of a relation list.

    :param apply: makes the change, given the owner, the list name, the list
        and the extra item a growing change puts in
    :param min_length: shortest list the change applies to
    :param grows: whether the change puts the extra item in
    """

    apply: Callable[[ormar.Model, str, Any, Optional[ormar.Model]], Any]
    min_length: int
    grows: bool


LIST_MUTATIONS = {
    "pop_first": ListMutation(
        apply=lambda owner, name, items, extra: items.pop(0), min_length=1, grows=False
    ),
    "pop_last": ListMutation(
        apply=lambda owner, name, items, extra: items.pop(len(items) - 1),
        min_length=1,
        grows=False,
    ),
    "pop_negative": ListMutation(
        apply=lambda owner, name, items, extra: items.pop(-1), min_length=1, grows=False
    ),
    "del_first": ListMutation(
        apply=lambda owner, name, items, extra: items.__delitem__(0),
        min_length=1,
        grows=False,
    ),
    "append": ListMutation(
        apply=lambda owner, name, items, extra: items.append(extra),
        min_length=0,
        grows=True,
    ),
    "insert_first": ListMutation(
        apply=lambda owner, name, items, extra: items.insert(0, extra),
        min_length=0,
        grows=True,
    ),
    "extend": ListMutation(
        apply=lambda owner, name, items, extra: items.extend([extra]),
        min_length=0,
        grows=True,
    ),
    "setitem_first": ListMutation(
        apply=lambda owner, name, items, extra: items.__setitem__(0, extra),
        min_length=1,
        grows=True,
    ),
    "iadd": ListMutation(
        apply=lambda owner, name, items, extra: setattr(
            owner, name, operator.iadd(items, [extra])
        ),
        min_length=0,
        grows=True,
    ),
}
"""In-memory list changes by name."""


def list_mutation_candidates(world: World, mutation_name: str) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :param mutation_name: name of the change in ``LIST_MUTATIONS``
    :type mutation_name: str
    :return: ``(owner, list name, mutation name, extra item or None)``
    :rtype: list[tuple]
    """
    mutation = LIST_MUTATIONS[mutation_name]
    return [
        (owner, list_name, mutation_name, extra)
        for owner_cls, list_name in RELATION_LISTS
        for owner in world.instances(model_cls=owner_cls)
        for listed in [listed_by_row(owner=owner, list_name=list_name)]
        if len(listed) >= mutation.min_length
        for extra in (
            [
                item
                for item in world.instances(
                    model_cls=owner_cls.ormar_config.model_fields[list_name].to
                )
                if row_key(model=item) not in listed
            ]
            if mutation.grows
            else [None]
        )
    ]


async def mutate_list(
    world: World,
    owner: ormar.Model,
    list_name: str,
    mutation_name: str,
    extra: Optional[ormar.Model],
) -> list[ormar.Model]:
    """
    Change a relation list in memory only. The links it takes out or puts in
    become one-sided and are exempt from the symmetry check: every held
    instance of a row taken out keeps its link to the owner row, and must:
    the links are collected before the change, and each must still be held
    by the same instance after it, which the row-level checks cannot see when
    a twin keeps the link or the owner itself is taken out.

    :param world: world of the sequence
    :type world: World
    :param owner: instance owning the list
    :type owner: ormar.Model
    :param list_name: name of the relation list
    :type list_name: str
    :param mutation_name: name of the change in ``LIST_MUTATIONS``
    :type mutation_name: str
    :param extra: item a growing change puts in, None for the others
    :type extra: Optional[ormar.Model]
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    field = owner.ormar_config.model_fields[list_name]
    back_name = field.get_related_name()
    before = listed_by_row(owner=owner, list_name=list_name)
    linking_back = [
        (item, target)
        for item in world.instances(model_cls=field.to)
        for target in held_models(model=item, relation_name=back_name)
        if row_key(model=target) == row_key(model=owner)
    ]
    mutation = LIST_MUTATIONS[mutation_name]
    if mutation.grows and all(
        model is not extra
        for model in held_models(model=owner, relation_name=list_name)
    ):
        world.put_in_unlisted.append((weakref.ref(owner), weakref.ref(extra)))
    mutation.apply(owner, list_name, getattr(owner, list_name), extra)
    after = listed_by_row(owner=owner, list_name=list_name)
    world.listed_in_memory.update(
        (id(model), weakref.ref(model))
        for row in after.keys() - before.keys()
        for model in (owner, after[row])
    )
    removed = before.keys() - after.keys()
    dropped = [
        (row_key(model=item), row_key(model=target))
        for item, target in linking_back
        if row_key(model=item) in removed
        and not any(
            model is target
            for model in held_models(model=item, relation_name=back_name)
        )
    ]
    assert dropped == [], f"{mutation_name} dropped the link back of {dropped}"
    world.exempt_links.extend(
        ExemptLink(
            source=weakref.ref(item),
            field_name=back_name,
            back_name=list_name,
            target=weakref.ref(target),
            list_owner=weakref.ref(owner),
        )
        for item, target in linking_back
        if row_key(model=item) in removed
    )
    world.exempt_links.extend(
        ExemptLink(
            source=weakref.ref(owner),
            field_name=list_name,
            back_name=back_name,
            target=weakref.ref(after[row]),
            list_owner=weakref.ref(owner),
        )
        for row in after.keys() - before.keys()
    )
    return []


def has_twin(world: World, model: ormar.Model) -> bool:
    """
    :param world: world of the sequence
    :type world: World
    :param model: held instance
    :type model: ormar.Model
    :return: whether another held instance has the same row
    :rtype: bool
    """
    return any(
        other is not model and other.pk == model.pk
        for other in world.instances(model_cls=type(model))
    )


def row_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(instance,)`` for every held instance of a model of
        ``INITIAL_ROWS``
    :rtype: list[tuple]
    """
    return [
        (model,)
        for model_cls in INITIAL_ROWS
        for model in world.instances(model_cls=model_cls)
    ]


def linked_only_as_parent(model: ormar.Model) -> bool:
    """
    :param model: held instance
    :type model: ormar.Model
    :return: whether the instance lists children of a reverse foreign key or
        one to one, and its other links are the foreign keys of its primary key
        only, which a key-only parent restored for the children holds too
    :rtype: bool
    """
    fields = model.ormar_config.model_fields
    linked = [
        name
        for name in model.extract_related_names()
        if name not in model.ormar_config.pk.relation_parts
        and held_models(model=model, relation_name=name)
    ]
    return bool(linked) and all(
        fields[name].virtual and not fields[name].is_multi for name in linked
    )


def own_pk_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(instance,)`` for every held instance of a model of
        ``INITIAL_ROWS`` with an ``id`` primary key
    :rtype: list[tuple]
    """
    return [
        (model,)
        for (model,) in row_candidates(world=world)
        if model.ormar_config.pk.fields == ("id",)
    ]


def pk_change_candidates(world: World, kind: str) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :param kind: ``"listed_in_memory"`` for instances a growing in-memory
        list change linked (both sides, for many to many), ``"twin"`` for
        other instances whose row has another held instance, ``"plain"`` for
        the rest
    :type kind: str
    :return: ``(instance,)`` whose primary key to change
    :rtype: list[tuple]
    """
    return [
        (model,)
        for (model,) in own_pk_candidates(world=world)
        if (
            "listed_in_memory"
            if world.is_listed_in_memory(model=model)
            else "twin"
            if has_twin(world=world, model=model)
            else "plain"
        )
        == kind
    ]


async def change_pk(world: World, model: ormar.Model) -> list[ormar.Model]:
    """
    Give an instance a new primary key in memory.

    :param world: world of the sequence
    :type world: World
    :param model: held instance
    :type model: ormar.Model
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    model.id = world.fresh_pk(model_cls=type(model))
    return []


async def make_twin(world: World, model: ormar.Model) -> list[ormar.Model]:
    """
    Build another, unlinked instance of the same row in memory.

    :param world: world of the sequence
    :type world: World
    :param model: held instance
    :type model: ormar.Model
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    world.hold(
        models=[
            type(model)(**model.model_dump(exclude=set(model.extract_related_names())))
        ]
    )
    return []


async def reloaded(model: Any) -> ormar.Model:
    """
    :param model: saved instance
    :type model: Any
    :return: another instance of its row, loaded from the database
    :rtype: ormar.Model
    """
    return await type(model).objects.get(pk=model.pk)


async def load_twin(world: World, model: ormar.Model) -> list[ormar.Model]:
    """
    Load another instance of the same row from the database.

    :param world: world of the sequence
    :type world: World
    :param model: held instance
    :type model: ormar.Model
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    loaded = await reloaded(model=model)
    assert hand_edited_lists(model=loaded) == []
    world.hold(models=[loaded])
    return []


def hand_edited_lists(model: ormar.Model) -> list[str]:
    """
    :param model: instance
    :type model: ormar.Model
    :return: names of the relation lists of the instance that keep edits
        made by hand for ``save_related()``
    :rtype: list[str]
    """
    return [
        name
        for name, relation in model._orm._relations.items()
        if relation.hand_edits is not None
    ]


def related_ids(model: ormar.Model) -> set[int]:
    """
    :param model: held instance
    :type model: ormar.Model
    :return: ids of the instances the relations of the model hold
    :rtype: set[int]
    """
    return {
        id(related)
        for relation_name in model._orm._relations
        for related in held_models(model=model, relation_name=relation_name)
    }


def drop_candidates(world: World, linked: bool) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :param linked: pick instances that hold or are held by a relation; a
        linked instance is left out when another held instance of its row
        exists (the parent lists the row through one instance only, so
        freeing it empties the parent's list while the twin still links the
        parent: the known limitation in ``docs/relations/foreign-key.md``,
        pinned by ``test_rows_listed_through_one_instance_leave_with_it``),
        and in the database world when it holds a one to
        one key (its row keeps the parent taken, which the world no longer
        sees)
    :type linked: bool
    :return: ``(instance,)`` to stop holding
    :rtype: list[tuple]
    """
    referenced = {
        related_id for model in world.held for related_id in related_ids(model=model)
    }
    return [
        (model,)
        for (model,) in row_candidates(world=world)
        if (id(model) in referenced or bool(related_ids(model=model))) is linked
        and not (
            linked
            and (
                has_twin(world=world, model=model)
                or (world.kind == DATABASE and holds_one_to_one(model=model))
            )
        )
    ]


def holds_one_to_one(model: ormar.Model) -> bool:
    """
    :param model: held instance
    :type model: ormar.Model
    :return: whether the instance holds the parent of a one to one key
    :rtype: bool
    """
    fields = model.ormar_config.model_fields
    return any(
        fields[relation_name].kind == FORWARD_ONE_TO_ONE
        and bool(held_models(model=model, relation_name=relation_name))
        for relation_name in forward_keys(model=model)
    )


async def drop(world: World, model: ormar.Model) -> list[ormar.Model]:
    """
    Stop holding an instance; ``run_step`` then collects the garbage and
    checks that the instance lives exactly when the held graph reaches it,
    and that the links the other held instances keep through strong
    references stay (a parent lists a child weakly, so the child is freed and
    leaves the list).

    :param world: world of the sequence
    :type world: World
    :param model: held instance
    :type model: ormar.Model
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    world.release(model=model)
    world.dropped = weakref.ref(model)
    return []


def parent_drop_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(instance,)`` for every held instance linked only as the
        parent of a reverse foreign key or one to one (see
        ``linked_only_as_parent``), and listing exactly the held instances whose
        foreign key holds it, so after it is dropped its children alone refer
        to it; a ``Label`` is left out, as the key-only label restored from a
        ``to_field`` key has no pk, so the checks see another row
    :rtype: list[tuple]
    """
    candidates = []
    keyed_parents = [
        (model,)
        for model_cls in KEYED_PARENTS
        for model in world.instances(model_cls=model_cls)
    ]
    for (model,) in [*row_candidates(world=world), *keyed_parents]:
        if type(model) is Label or not linked_only_as_parent(model=model):
            continue
        listed = {
            id(child)
            for relation_name in model.extract_related_names()
            if model.ormar_config.model_fields[relation_name].virtual
            for child in held_models(model=model, relation_name=relation_name)
        }
        holders = {
            id(held)
            for held in world.held
            for relation_name in forward_keys(model=held)
            if any(
                parent is model
                for parent in held_models(model=held, relation_name=relation_name)
            )
        }
        if holders == listed:
            candidates.append((model,))
    return candidates


async def drop_parent(world: World, model: ormar.Model) -> list[ormar.Model]:
    """
    Stop holding a parent, collect the garbage and read every foreign key of
    the held instances, as a user does. A child the parent held refers to it
    weakly: once the parent is gone, the child reads a key-only parent of the
    same row, which lists the child. Every held foreign key keeps its value,
    and the key-only parents are held from then on.

    :param world: world of the sequence
    :type world: World
    :param model: held parent
    :type model: ormar.Model
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    world.release(model=model)
    keys = {id(held): foreign_key_values(model=held) for held in world.held}
    world.dropped = weakref.ref(model)
    del model
    gc.collect()
    for held in world.held:
        for relation_name in forward_keys(model=held):
            getattr(held, relation_name)
    assert {id(held): foreign_key_values(model=held) for held in world.held} == keys
    world.hold(models=list(world.held))
    return []


class ListChange(NamedTuple):
    """
    A database change of a relation list.

    :param apply: awaitable change, given the list and the item
    :param pick: which items of ``item_picks`` the change takes
    :param reload_item: load the item again from the database before the change
    :param writes: whether the item rows are written (and compared after)
    :param links_row: whether the item holds an instance of the owner row after
    """

    apply: Callable[[Any, Optional[ormar.Model]], Awaitable[Any]]
    pick: str
    reload_item: bool = False
    writes: bool = True
    links_row: bool = False


LIST_CHANGES = {
    "add": ListChange(
        apply=lambda items, item: items.add(item), pick="addable", links_row=True
    ),
    "add_twin": ListChange(
        apply=lambda items, item: items.add(item),
        pick="addable_twin",
        links_row=True,
    ),
    "add_move": ListChange(apply=lambda items, item: items.add(item), pick="moving"),
    "add_move_twin_linked": ListChange(
        apply=lambda items, item: items.add(item), pick="moving_twin"
    ),
    # a key takes the listed child; an unlisted key builds an instance the
    # world does not hold, so only listed items are given by their key
    "add_listed_by_key": ListChange(
        apply=lambda items, item: items.add(cast(ormar.Model, item).pk),
        pick="listed",
        links_row=True,
    ),
    "remove": ListChange(apply=lambda items, item: items.remove(item), pick="listed"),
    "remove_by_key": ListChange(
        apply=lambda items, item: items.remove(cast(ormar.Model, item).pk),
        pick="listed",
    ),
    "remove_delete": ListChange(
        apply=lambda items, item: items.remove(item, keep_reversed=False),
        pick="listed",
        writes=False,
    ),
    "remove_twin_linked": ListChange(
        apply=lambda items, item: items.remove(item), pick="listed_twin"
    ),
    "remove_other_instance": ListChange(
        apply=lambda items, item: items.remove(item), pick="listed", reload_item=True
    ),
    "clear": ListChange(
        apply=lambda items, item: items.clear(keep_reversed=True), pick="none"
    ),
    "clear_delete": ListChange(
        apply=lambda items, item: items.clear(keep_reversed=False),
        pick="none",
        writes=False,
    ),
}
"""Database list changes by name."""


class ItemState(NamedTuple):
    """How an item stands to the owner of a relation list."""

    item: ormar.Model
    free: bool
    """the item row has no parent or this one (always, for many to many)"""
    fresh: bool
    """no other instance pair links the owner row and the item row"""
    links_back: bool
    """the owner lists this very instance and the instance lists the owner"""
    moves_alone: bool
    """the item moves alone, see ``LinkIndex.moves_alone``"""


def item_states(world: World, owner: ormar.Model, list_name: str) -> list[ItemState]:
    """
    :param world: world of the sequence
    :type world: World
    :param owner: instance owning the relation list
    :type owner: ormar.Model
    :param list_name: name of the relation list
    :type list_name: str
    :return: how each held item of a relation list stands to its owner
    :rtype: list[ItemState]
    """
    field = owner.ormar_config.model_fields[list_name]
    back_name = field.get_related_name()
    owner_row = {row_key(model=owner)}
    links = linked_rows(world=world, model_cls=field.to, field_name=back_name)
    index = LinkIndex(world=world, model_cls=type(owner), field_name=list_name)
    back_index = LinkIndex(world=world, model_cls=field.to, field_name=back_name)
    listed = listed_by_row(owner=owner, list_name=list_name)
    return [
        ItemState(
            item=item,
            free=field.is_multi or links[row] <= owner_row,
            fresh=index.is_fresh(model=owner, related=item),
            links_back=listed.get(row) is item
            and any(
                model is owner
                for model in held_models(model=item, relation_name=back_name)
            ),
            moves_alone=back_index.moves_alone(model=item),
        )
        for item in world.instances(model_cls=field.to)
        for row in [row_key(model=item)]
    ]


def item_picks(world: World, owner: ormar.Model, list_name: str) -> dict[str, list]:
    """
    Items of each ``ListChange.pick`` for a relation list of the owner:

    - ``addable``: free and fresh items (see ``ItemState``)
    - ``addable_twin``: free items whose row is linked to the owner row through
      other instances of the item or of the owner
    - ``moving``: items whose row has another parent, that move alone (see
      ``LinkIndex.moves_alone``)
    - ``moving_twin``: items whose row has another parent, that do not move
      alone
    - ``listed``: listed instances that link back to the owner instance, no
      other instance pair linking the two rows
    - ``listed_twin``: the same, with another instance pair linking the rows
    - ``none``: no item

    :param world: world of the sequence
    :type world: World
    :param owner: instance owning the relation list
    :type owner: ormar.Model
    :param list_name: name of the relation list
    :type list_name: str
    :return: items by pick
    :rtype: dict[str, list]
    """
    states = item_states(world=world, owner=owner, list_name=list_name)
    return {
        "addable": [state.item for state in states if state.free and state.fresh],
        "addable_twin": [
            state.item for state in states if state.free and not state.fresh
        ],
        "moving": [
            state.item for state in states if not state.free and state.moves_alone
        ],
        "moving_twin": [
            state.item for state in states if not state.free and not state.moves_alone
        ],
        "listed": [state.item for state in states if state.links_back and state.fresh],
        "listed_twin": [
            state.item for state in states if state.links_back and not state.fresh
        ],
        "none": [None],
    }


def list_change_candidates(world: World, change_name: str) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :param change_name: name of the change in ``LIST_CHANGES``
    :type change_name: str
    :return: ``(owner, list name, change name, item or None)``
    :rtype: list[tuple]
    """
    pick = LIST_CHANGES[change_name].pick
    return [
        (owner, list_name, change_name, item)
        for owner_cls, list_name in RELATION_LISTS
        for owner in world.instances(model_cls=owner_cls)
        for item in item_picks(world=world, owner=owner, list_name=list_name)[pick]
    ]


async def change_list(
    world: World,
    owner: ormar.Model,
    list_name: str,
    change_name: str,
    item: Optional[ormar.Model],
) -> list[ormar.Model]:
    """
    Change a relation list in the database. A change linking the item checks
    it holds an instance of the owner row after.

    :param world: world of the sequence
    :type world: World
    :param owner: instance owning the relation list
    :type owner: ormar.Model
    :param list_name: name of the relation list
    :type list_name: str
    :param change_name: name of the change in ``LIST_CHANGES``
    :type change_name: str
    :param item: item the change takes, None for a change of the whole list
    :type item: Optional[ormar.Model]
    :return: the items whose rows the change wrote
    :rtype: list[ormar.Model]
    """
    change = LIST_CHANGES[change_name]
    items = getattr(owner, list_name)
    target = await reloaded(model=item) if change.reload_item else item
    touched = (
        [target]
        if target is not None
        else held_models(model=owner, relation_name=list_name)
    )
    world.hold(models=touched)
    await change.apply(items, target)
    if change.pick == "none":
        # clear() leaves the list as the database holds it
        assert list_name not in hand_edited_lists(model=owner)
    back_name = owner.ormar_config.model_fields[list_name].get_related_name()
    assert not change.links_row or row_key(model=owner) in {
        row_key(model=model)
        for model in held_models(
            model=cast(ormar.Model, target), relation_name=back_name
        )
    }, f"{change_name} left the item without the owner row"
    return touched if change.writes else []


def edited_items(world: World, owner: ormar.Model) -> list[ormar.Model]:
    """
    :param world: world of the sequence
    :type world: World
    :param owner: held instance
    :type owner: ormar.Model
    :return: the items of the links an in-memory change of a relation list
        of the owner made one-sided
    :rtype: list[ormar.Model]
    """
    items = [
        link.target() if link.source() is owner else link.source()
        for link in world.exempt_links
        if link.list_owner() is owner
    ]
    return [item for item in items if item is not None]


def save_related_candidates(world: World, twin_linked: bool) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :param twin_linked: take the owners whose row, or the row of an item of
        their edited links, has other held instances, or with a child put
        into a reverse list by hand that a twin of its current parent lists,
        instead of the others
    :type twin_linked: bool
    :return: ``(owner,)`` of every held instance with a relation list edited
        by hand since it was loaded or saved
    :rtype: list[tuple]
    """
    owners = {
        id(owner): owner
        for owner_cls, list_name in RELATION_LISTS
        for owner in world.instances(model_cls=owner_cls)
        if owner._orm.hand_edited_list(name=list_name) is not None
    }
    return [
        (owner,)
        for owner in owners.values()
        if twin_linked
        == (
            any(
                has_twin(world=world, model=model)
                for model in (owner, *edited_items(world=world, owner=owner))
            )
            or twin_lists_added_child(world=world, owner=owner)
        )
    ]


def twin_lists_added_child(world: World, owner: ormar.Model) -> bool:
    """
    :param world: world of the sequence
    :type world: World
    :param owner: held instance with a relation list edited by hand
    :type owner: ormar.Model
    :return: whether a child put into a reverse list of the owner by hand is
        listed by another held instance of the row of its current parent, so
        linking it to the owner leaves that instance listing it
    :rtype: bool
    """
    for owner_cls, list_name in REVERSE_LISTS:
        items = (
            owner._orm.hand_edited_list(name=list_name)
            if isinstance(owner, owner_cls)
            else None
        )
        if items is None:
            continue
        back_name = owner_cls.ormar_config.model_fields[list_name].get_related_name()
        added = cast(HandEdits, items.relation.hand_edits).added.values()
        children = [
            child
            for addition in list(added)
            if (child := referent(value=addition.entry)) is not None
        ]
        for child in children:
            for parent in held_models(model=child, relation_name=back_name):
                if any(
                    twin is not parent
                    and row_key(model=twin) == row_key(model=parent)
                    and any(
                        model is child
                        for model in held_models(model=twin, relation_name=list_name)
                    )
                    for twin in world.instances(model_cls=type(parent))
                ):
                    return True
    return False


async def save_related(world: World, owner: ormar.Model) -> list[ormar.Model]:
    """
    Save the edits made by hand to the relation lists of the owner. The links
    the edits made one-sided are two-sided again, or gone, after it, unless a
    later change of the item's foreign key won, so their exemptions end then.

    :param world: world of the sequence
    :type world: World
    :param owner: instance owning the edited lists
    :type owner: ormar.Model
    :return: the items of the edited links that now hold the owner row or
        no parent, whose rows the save wrote
    :rtype: list[ormar.Model]
    """
    items = edited_items(world=world, owner=owner)
    linked = {
        id(model)
        for link in world.exempt_links
        for ends in [(link.source(), link.target())]
        if any(model is owner for model in ends)
        for model in ends
    }
    added = [*listed_additions(owner=owner), *world.take_assigned(owner=owner)]
    await owner.save_related()
    unlinked = [
        (list_name, item.pk)
        for list_name, item in added
        if item.pk not in await stored_pks(owner=owner, list_name=list_name)
    ]
    assert unlinked == [], f"save_related() left {unlinked} without a through row"
    # every edit is written or overtaken: none is kept for a later save
    assert hand_edited_lists(model=owner) == []
    world.hold(models=[owner])
    # the save links or unlinks both sides of each changed link
    world.expire_exemptions(touched={id(owner), *linked})
    left = [
        item
        for item in edited_items(world=world, owner=owner)
        if not holds_other_parent(item=item, owner=owner)
    ]
    assert left == [], f"save_related() left the hand edits of {left} one-sided"
    return [
        item
        for item in items
        if parent_keys(item=item, owner=owner)
        and not holds_other_parent(item=item, owner=owner)
    ]


def listed_additions(owner: ormar.Model) -> list[tuple[str, ormar.Model]]:
    """
    :param owner: held instance
    :type owner: ormar.Model
    :return: ``(list name, item)`` of the items put into a many to many list
        of the owner by hand or by an assignment, still listed by it
    :rtype: list[tuple[str, ormar.Model]]
    """
    return [
        (list_name, item)
        for owner_cls, list_name in MANY_TO_MANY_LISTS
        if isinstance(owner, owner_cls)
        and (items := owner._orm.hand_edited_list(name=list_name)) is not None
        for addition in list(cast(HandEdits, items.relation.hand_edits).added.values())
        if (item := referent(value=addition.entry)) is not None
        and any(
            model is item for model in held_models(model=owner, relation_name=list_name)
        )
    ]


async def stored_pks(owner: ormar.Model, list_name: str) -> set[Any]:
    """
    :param owner: saved instance
    :type owner: ormar.Model
    :param list_name: name of a many to many list
    :type list_name: str
    :return: keys of the rows the owner row is linked to through the list
    :rtype: set[Any]
    """
    stored = await type(owner).objects.select_related(list_name).get(pk=owner.pk)
    return {item.pk for item in getattr(stored, list_name)}


def parent_keys(item: ormar.Model, owner: ormar.Model) -> list[str]:
    """
    :param item: instance of an edited link
    :type item: ormar.Model
    :param owner: owner of the edited list
    :type owner: ormar.Model
    :return: the foreign keys of the item to the model of the owner
    :rtype: list[str]
    """
    return [
        name
        for name in forward_keys(model=item)
        if item.ormar_config.model_fields[name].to is type(owner)
    ]


def holds_other_parent(item: ormar.Model, owner: ormar.Model) -> bool:
    """
    :param item: instance of an edited link
    :type item: ormar.Model
    :param owner: owner of the edited list
    :type owner: ormar.Model
    :return: whether a foreign key of the item to the model of the owner holds
        another row than the owner's, set after the edit, which wins over it
    :rtype: bool
    """
    return any(
        row_key(model=parent) != row_key(model=owner)
        for name in parent_keys(item=item, owner=owner)
        for parent in held_models(model=item, relation_name=name)
    )


def load_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(model name, pk)`` of every held row of a model in ``LOADS``
    :rtype: list[tuple]
    """
    return [
        (model_cls.__name__, pk)
        for model_cls in LOADS
        for pk in dict.fromkeys(model.pk for model in world.instances(model_cls))
    ]


async def load(world: World, model_name: str, pk: Any) -> list[ormar.Model]:
    """
    Load a row with its relations from the database.

    :param world: world of the sequence
    :type world: World
    :param model_name: name of the model to load
    :type model_name: str
    :param pk: primary key of the row
    :type pk: Any
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    loaded = await load_query(model_cls=MODELS_BY_NAME[model_name]).get(pk=pk)
    assert hand_edited_lists(model=loaded) == []
    world.hold(models=[loaded])
    return []


def load_all_candidates(world: World) -> list[tuple]:
    """
    :param world: world of the sequence
    :type world: World
    :return: ``(instance,)`` for every held instance of a model in ``LOADS``
    :rtype: list[tuple]
    """
    return [
        (model,)
        for model_cls in LOADS
        for model in world.instances(model_cls=model_cls)
    ]


async def load_all(world: World, model: ormar.Model) -> list[ormar.Model]:
    """
    Reload a held instance in place with its relations.

    :param world: world of the sequence
    :type world: World
    :param model: held instance
    :type model: ormar.Model
    :return: no model written to the database
    :rtype: list[ormar.Model]
    """
    await model.load_all(order_by=LOADS[type(model)][1])
    world.hold(models=[model])
    return []


@dataclass(frozen=True)
class Op:
    """
    One operation of the registry.

    :param name: name used in trails
    :param candidates: arguments the operation can take in a world
    :param run: runs the operation, returns the models it wrote
    :param worlds: worlds the operation runs in
    :param disabled: why the operation does not run yet, empty when it runs
    :param collects: collect the garbage after the operation and check that
        the graph held by the world stayed alive and unchanged
    :param kept_edges: links of the graph the other held instances keep
        through the operation, for ``collects``
    """

    name: str
    candidates: Callable[[World], list[tuple]]
    run: Callable[..., Awaitable[list[ormar.Model]]]
    worlds: tuple[str, ...] = (MEMORY, DATABASE)
    disabled: str = ""
    collects: bool = False
    kept_edges: Callable[..., frozenset[Edge]] = graph_edges


TWIN_LINKS = (
    "remove() unlinks only the instances it is given, another instance of the"
    " child or parent row linked to the same rows keeps the link"
)
"""Reason of ``remove()`` of a row that other instance pairs link too."""

TWIN_MOVES = (
    "moving a child to another parent or to None removes only that instance"
    " from the parent instance it holds (the #2057 release note says only the"
    " listed instance is removed): another instance of the child row keeps"
    " its link to the old parent row, and another instance of the old parent"
    " row, a key-only stub included, keeps listing the child (the docs do not"
    " mention this)"
)
"""Reason of the moves of a child row that other instance pairs link too."""

CLEAR_SKIPS_TWINS = (
    "clear() leaves instances it does not hold in the list linked: twins of the"
    " owner still list the cleared children, and a child put in the list by hand"
    " or by another twin is judged by its foreign key in memory, not by its row"
)
"""Reason of ``clear()``, which unlinks only the instances the list holds."""
LOAD_ALL_KEEPS_OLD_CHILDREN = (
    "load_all() clears only the side of the reloaded instance (Relation.clear()),"
    " so children it held before that the database does not link to it keep"
    " pointing at it while its list no longer holds them, as on 0.31"
)
"""Reason of ``load_all()``, whose old children stay one-sided."""

DELETES_ROWS = (
    "the world keeps the deleted rows, so later steps write to rows that are"
    " gone or delete parents of other rows"
)
"""Reason of the list changes that delete the rows of their items."""


OPS = (
    Op(
        name="init_child",
        candidates=new_child_candidates,
        run=init_child,
        worlds=(MEMORY,),
    ),
    Op(
        name="init_child_by_key",
        candidates=key_child_candidates,
        run=init_child_by_key,
        worlds=(MEMORY,),
    ),
    Op(
        name="construct_child_by_key",
        candidates=key_child_candidates,
        run=partial(init_child_by_key, constructed=True),
        worlds=(MEMORY,),
    ),
    Op(
        name="init_m2m_through_dict",
        candidates=through_dict_candidates,
        run=init_m2m_through_dict,
        worlds=(MEMORY,),
    ),
    Op(
        name="create_m2m_by_key",
        candidates=through_dict_candidates,
        run=partial(create_m2m_by_key, as_dict=False),
        worlds=(DATABASE,),
    ),
    Op(
        name="create_m2m_by_key_dict",
        candidates=through_dict_candidates,
        run=partial(create_m2m_by_key, as_dict=True),
        worlds=(DATABASE,),
    ),
    Op(
        name="create_child",
        candidates=new_child_candidates,
        run=create_child,
        worlds=(DATABASE,),
    ),
    Op(
        name="init_keyed_parent",
        candidates=partial(keyed_parent_candidates, models=(Profile, Enrollment)),
        run=build_keyed_parent,
        worlds=(MEMORY,),
    ),
    Op(
        name="construct_keyed_parent",
        candidates=partial(keyed_parent_candidates, models=(Profile, Enrollment)),
        run=partial(build_keyed_parent, constructed=True),
        worlds=(MEMORY,),
    ),
    Op(
        name="create_keyed_parent",
        candidates=partial(keyed_parent_candidates, models=(Profile,)),
        run=create_keyed_parent,
        worlds=(DATABASE,),
    ),
    Op(
        name="move_keyed_parent",
        candidates=keyed_parent_move_candidates,
        run=move_keyed_parent,
        worlds=(MEMORY,),
    ),
    Op(
        name="attach",
        candidates=partial(foreign_key_candidates, linked=False, to_none=False),
        run=set_foreign_key,
    ),
    Op(
        name="attach_twin",
        candidates=twin_attach_candidates,
        run=set_foreign_key,
    ),
    Op(
        name="reassign",
        candidates=partial(foreign_key_candidates, linked=True, to_none=False),
        run=set_foreign_key,
    ),
    Op(
        name="reassign_twin_linked",
        candidates=partial(
            foreign_key_candidates, linked=True, to_none=False, twin_linked=True
        ),
        run=set_foreign_key,
        disabled=TWIN_MOVES,
    ),
    Op(
        name="reattach_same",
        candidates=reattach_candidates,
        run=set_foreign_key,
    ),
    Op(
        name="unlink",
        candidates=partial(foreign_key_candidates, linked=True, to_none=True),
        run=set_foreign_key,
    ),
    Op(
        name="unlink_twin_linked",
        candidates=partial(
            foreign_key_candidates, linked=True, to_none=True, twin_linked=True
        ),
        run=set_foreign_key,
        disabled=TWIN_MOVES,
    ),
    Op(
        name="assign_list",
        candidates=partial(reverse_assign_candidates, linked=False),
        run=assign_list,
    ),
    Op(
        name="assign_list_move",
        candidates=partial(reverse_assign_candidates, linked=True),
        run=assign_list,
    ),
    Op(
        name="assign_list_move_twin_linked",
        candidates=partial(reverse_assign_candidates, linked=True, twin_linked=True),
        run=assign_list,
        disabled=TWIN_MOVES,
    ),
    Op(
        name="save_owner",
        candidates=save_owner_candidates,
        run=save_owner,
        worlds=(DATABASE,),
    ),
    *(
        Op(
            name=mutation_name,
            candidates=partial(list_mutation_candidates, mutation_name=mutation_name),
            run=mutate_list,
            disabled=disabled,
        )
        for mutation_name, disabled in (
            ("pop_first", ""),
            ("pop_last", ""),
            ("append", ""),
            ("pop_negative", ""),
            ("del_first", ""),
            ("insert_first", ""),
            ("extend", ""),
            ("setitem_first", ""),
            ("iadd", ""),
        )
    ),
    *(
        Op(
            name=f"change_pk_{kind}",
            candidates=partial(pk_change_candidates, kind=kind),
            run=change_pk,
            worlds=(MEMORY,),
            disabled=disabled,
        )
        for kind, disabled in (
            ("plain", ""),
            (
                "twin",
                "a twin taking a new pk leaves the other twin's row unlisted",
            ),
            (
                "listed_in_memory",
                "a list does not learn of a new pk of an instance an in-memory"
                " list change put in without linking it, as nothing links the"
                " instance back to the list, so its index cache keeps the old"
                " key (a documented limitation); a twin of the instance linked"
                " to the owner is left unlisted as with change_pk_twin",
            ),
        )
    ),
    Op(
        name="make_twin",
        candidates=row_candidates,
        run=make_twin,
        worlds=(MEMORY,),
    ),
    Op(
        name="load_twin",
        candidates=row_candidates,
        run=load_twin,
        worlds=(DATABASE,),
    ),
    Op(
        name="drop_unlinked",
        candidates=partial(drop_candidates, linked=False),
        run=drop,
        collects=True,
        kept_edges=surviving_edges,
    ),
    Op(
        name="drop_linked",
        candidates=partial(drop_candidates, linked=True),
        run=drop,
        collects=True,
        kept_edges=surviving_edges,
    ),
    Op(
        name="drop_parent",
        candidates=parent_drop_candidates,
        run=drop_parent,
        collects=True,
    ),
    *(
        Op(
            name=change_name,
            candidates=partial(list_change_candidates, change_name=change_name),
            run=change_list,
            worlds=(DATABASE,),
            disabled=disabled,
        )
        for change_name, disabled in (
            ("add", ""),
            ("add_listed_by_key", ""),
            ("remove", ""),
            ("remove_by_key", ""),
            ("remove_delete", DELETES_ROWS),
            ("add_twin", ""),
            ("remove_twin_linked", TWIN_LINKS),
            ("add_move", ""),
            ("add_move_twin_linked", TWIN_MOVES),
            (
                "remove_other_instance",
                "remove() of another instance of the row leaves the held instance"
                " linked (ValueError for many to many)",
            ),
            ("clear", CLEAR_SKIPS_TWINS),
            ("clear_delete", f"{CLEAR_SKIPS_TWINS}; {DELETES_ROWS}"),
        )
    ),
    Op(name="load", candidates=load_candidates, run=load, worlds=(DATABASE,)),
    Op(
        name="assign_many_to_many",
        candidates=many_to_many_assign_candidates,
        run=assign_many_to_many,
    ),
    Op(
        name="save_related",
        candidates=partial(save_related_candidates, twin_linked=False),
        run=save_related,
        worlds=(DATABASE,),
    ),
    Op(
        name="save_related_twin_linked",
        candidates=partial(save_related_candidates, twin_linked=True),
        run=save_related,
        worlds=(DATABASE,),
        disabled=TWIN_LINKS,
    ),
    Op(
        name="load_all",
        candidates=load_all_candidates,
        run=load_all,
        worlds=(DATABASE,),
        disabled=LOAD_ALL_KEEPS_OLD_CHILDREN,
    ),
)
"""Every operation; ``disabled`` ones run when named in ``ORMAR_INVARIANT_OPS``."""

OPS_BY_NAME = {op.name: op for op in OPS}
ENABLED_OPS = tuple(
    op
    for op in OPS
    if not op.disabled or op.name in REQUESTED_OPS or "all" in REQUESTED_OPS
)

REGRESSION_TRAILS = {
    # a post given a tag by its key only, without through values, got no
    # through row from save_related()
    "save_related_links_tag_given_by_key": (
        DATABASE,
        [
            Step(
                op_name="create_m2m_by_key",
                args=(Ref(model_name="Tag", pk=2, twin=0),),
            ),
            Step(
                op_name="create_m2m_by_key_dict",
                args=(Ref(model_name="Tag", pk=1, twin=0),),
            ),
        ],
    ),
    # a saved child given to another album by ``album.tracks = [track]`` stayed
    # marked as saved, so ``save_related()`` kept its old album in the database
    "assign_list_move_then_save": (
        DATABASE,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=2, twin=0),
                ),
            ),
            Step(
                op_name="assign_list_move",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    (Ref(model_name="Track", pk=1, twin=0),),
                ),
            ),
            Step(op_name="save_owner", args=(Ref(model_name="Album", pk=1, twin=0),)),
        ],
    ),
    # changing the key of a post listing a tag (given at init, here as a dict
    # with the through values) left the post under its old key in tag.posts
    "change_pk_of_post_built_with_tags": (
        MEMORY,
        [
            Step(
                op_name="init_m2m_through_dict",
                args=(Ref(model_name="Tag", pk=2, twin=0),),
            ),
            Step(
                op_name="change_pk_plain",
                args=(Ref(model_name="Post", pk=101, twin=0),),
            ),
        ],
    ),
    # changing the key of a post that popped a tag by hand left the post under
    # its old key in tag.posts, which lists it until save_related()
    "change_pk_of_post_after_a_hand_pop": (
        MEMORY,
        [
            Step(
                op_name="assign_list",
                args=(
                    Ref(model_name="Post", pk=1, twin=0),
                    "tags",
                    (Ref(model_name="Tag", pk=2, twin=0),),
                ),
            ),
            Step(
                op_name="pop_last",
                args=(Ref(model_name="Post", pk=1, twin=0), "tags", "pop_last", None),
            ),
            Step(
                op_name="change_pk_plain",
                args=(Ref(model_name="Post", pk=1, twin=0),),
            ),
        ],
    ),
    # the same from the other side of the many to many relation
    "change_pk_of_tag_after_a_hand_pop": (
        MEMORY,
        [
            Step(
                op_name="assign_list",
                args=(
                    Ref(model_name="Tag", pk=2, twin=0),
                    "posts",
                    (Ref(model_name="Post", pk=1, twin=0),),
                ),
            ),
            Step(
                op_name="pop_first",
                args=(Ref(model_name="Tag", pk=2, twin=0), "posts", "pop_first", None),
            ),
            Step(
                op_name="change_pk_plain",
                args=(Ref(model_name="Tag", pk=2, twin=0),),
            ),
        ],
    ),
    # a child listed by its parent and then given that parent again held it
    # strongly, as the list held the child: a cycle
    "reattach_listed_child_to_its_parent": (
        MEMORY,
        [
            Step(
                op_name="assign_list",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    (Ref(model_name="Track", pk=1, twin=0),),
                ),
            ),
            Step(
                op_name="reattach_same",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
        ],
    ),
    # a child linked to its parent and then appended to the parent's list by
    # hand was listed twice, and the two held each other strongly: a cycle
    "append_linked_child_by_hand": (
        MEMORY,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="append",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "append",
                    Ref(model_name="Track", pk=1, twin=0),
                ),
            ),
        ],
    ),
    # a harness regression trail: it runs the disabled change_pk_twin, and
    # guards the per-row symmetry check against a false report found while
    # writing the harness, not a fix of ormar
    "harness_twin_changes_pk_while_listed": (
        MEMORY,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(op_name="make_twin", args=(Ref(model_name="Track", pk=1, twin=0),)),
            Step(
                op_name="change_pk_twin", args=(Ref(model_name="Track", pk=1, twin=1),)
            ),
            Step(
                op_name="pop_first",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "pop_first",
                    None,
                ),
            ),
        ],
    ),
    # a hand ``del`` left the index cache stale: linking a listed child again
    # raised IndexError
    "del_first_then_relink": (
        MEMORY,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=2, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="del_first",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "del_first",
                    None,
                ),
            ),
            Step(
                op_name="reassign",
                args=(
                    Ref(model_name="Track", pk=2, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
        ],
    ),
    # a hand ``insert()`` left the index cache stale, pointing the keys at the
    # entries before the insert
    "insert_first_then_unlink": (
        MEMORY,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="insert_first",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "insert_first",
                    Ref(model_name="Track", pk=2, twin=0),
                ),
            ),
            Step(
                op_name="unlink",
                args=(Ref(model_name="Track", pk=1, twin=0), "album", None),
            ),
        ],
    ),
    # item assignment left the key of the replaced child in the index cache
    "setitem_first_then_pop": (
        MEMORY,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=2, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="setitem_first",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "setitem_first",
                    Ref(model_name="Track", pk=3, twin=0),
                ),
            ),
            Step(
                op_name="pop_first",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "pop_first",
                    None,
                ),
            ),
        ],
    ),
    # ``+=`` raised RelationshipInstanceError; a child listed by hand is listed
    # once when linked
    "iadd_then_attach_it": (
        MEMORY,
        [
            Step(
                op_name="iadd",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "iadd",
                    Ref(model_name="Track", pk=2, twin=0),
                ),
            ),
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=2, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
        ],
    ),
    # a child listed by ``extend()`` is listed once when linked
    "extend_then_attach_it": (
        MEMORY,
        [
            Step(
                op_name="extend",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "extend",
                    Ref(model_name="Track", pk=2, twin=0),
                ),
            ),
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=2, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
        ],
    ),
    # guards the first-wins index cache: when the first entry of a row listed
    # twice moves out, its key goes to the twin (``_pass_key_on``), so the
    # twin stays listed
    "twin_listed_by_hand_keeps_its_row_when_first_unlinked": (
        MEMORY,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(op_name="make_twin", args=(Ref(model_name="Track", pk=1, twin=0),)),
            Step(
                op_name="append",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "append",
                    Ref(model_name="Track", pk=1, twin=1),
                ),
            ),
            Step(
                op_name="attach_twin",
                args=(
                    Ref(model_name="Track", pk=1, twin=1),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="unlink",
                args=(Ref(model_name="Track", pk=1, twin=0), "album", None),
            ),
        ],
    ),
    # a freed child stayed in its parent's list as a dead weak entry
    "attach_then_drop_child": (
        MEMORY,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(op_name="drop_linked", args=(Ref(model_name="Track", pk=1, twin=0),)),
        ],
    ),
    # changing the pk of a parent whose one to one child was freed raised
    # ReferenceError
    "attach_one_to_one_then_drop_child_and_change_parent_pk": (
        MEMORY,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Passport", pk=1, twin=0),
                    "holder",
                    Ref(model_name="Person", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="drop_linked", args=(Ref(model_name="Passport", pk=1, twin=0),)
            ),
            Step(
                op_name="change_pk_plain",
                args=(Ref(model_name="Person", pk=1, twin=0),),
            ),
        ],
    ),
    "add_then_remove_through_model": (
        DATABASE,
        [
            Step(
                op_name="add",
                args=(
                    Ref(model_name="Course", pk=1, twin=0),
                    "students",
                    "add",
                    Ref(model_name="Student", pk=2, twin=0),
                ),
            ),
            Step(op_name="load", args=("Student", 2)),
            Step(
                op_name="remove",
                args=(
                    Ref(model_name="Course", pk=1, twin=0),
                    "students",
                    "remove",
                    Ref(model_name="Student", pk=2, twin=0),
                ),
            ),
        ],
    ),
    "clear_unlinks_reverse_children": (
        DATABASE,
        [
            *(
                Step(
                    op_name="add",
                    args=(
                        Ref(model_name="Album", pk=1, twin=0),
                        "tracks",
                        "add",
                        Ref(model_name="Track", pk=pk, twin=0),
                    ),
                )
                for pk in (1, 2)
            ),
            Step(
                op_name="clear",
                args=(Ref(model_name="Album", pk=1, twin=0), "tracks", "clear", None),
            ),
        ],
    ),
    # remove(keep_reversed=False) of a child given its parent on its own side
    # left the deleted child holding the parent
    "remove_delete_unlinks_the_child": (
        DATABASE,
        [
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="remove_delete",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "remove_delete",
                    Ref(model_name="Track", pk=1, twin=0),
                ),
            ),
        ],
    ),
    "clear_delete_unlinks_reverse_children": (
        DATABASE,
        [
            *(
                Step(
                    op_name="add",
                    args=(
                        Ref(model_name="Album", pk=1, twin=0),
                        "tracks",
                        "add",
                        Ref(model_name="Track", pk=pk, twin=0),
                    ),
                )
                for pk in (1, 2)
            ),
            Step(
                op_name="clear_delete",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "clear_delete",
                    None,
                ),
            ),
        ],
    ),
    # save_related() left a child deleted from the list by hand linked in the
    # database
    "save_related_unlinks_child_deleted_by_hand": (
        DATABASE,
        [
            Step(
                op_name="add",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "add",
                    Ref(model_name="Track", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="del_first",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "del_first",
                    None,
                ),
            ),
            Step(op_name="save_related", args=(Ref(model_name="Album", pk=1, twin=0),)),
        ],
    ),
    # a child appended by hand and moved to another parent since keeps the
    # other parent when the first one is saved
    "save_related_keeps_child_moved_after_append": (
        DATABASE,
        [
            Step(
                op_name="append",
                args=(
                    Ref(model_name="Album", pk=1, twin=0),
                    "tracks",
                    "append",
                    Ref(model_name="Track", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="attach",
                args=(
                    Ref(model_name="Track", pk=1, twin=0),
                    "album",
                    Ref(model_name="Album", pk=2, twin=0),
                ),
            ),
            Step(op_name="save_related", args=(Ref(model_name="Album", pk=1, twin=0),)),
        ],
    ),
    # save_related() linked a saved item appended by hand to a many to many
    # list only with save_all=True, and never unlinked one popped by hand
    "save_related_links_and_unlinks_many_to_many_items": (
        DATABASE,
        [
            Step(
                op_name="append",
                args=(
                    Ref(model_name="Post", pk=1, twin=0),
                    "tags",
                    "append",
                    Ref(model_name="Tag", pk=1, twin=0),
                ),
            ),
            Step(op_name="save_related", args=(Ref(model_name="Post", pk=1, twin=0),)),
            Step(
                op_name="pop_first",
                args=(Ref(model_name="Post", pk=1, twin=0), "tags", "pop_first", None),
            ),
            Step(op_name="save_related", args=(Ref(model_name="Post", pk=1, twin=0),)),
        ],
    ),
    # an item linked from the other side by a save and then popped by hand
    # was taken for an item never linked, so the save left it linked
    "save_related_unlinks_item_linked_from_the_other_side": (
        DATABASE,
        [
            Step(
                op_name="append",
                args=(
                    Ref(model_name="Tag", pk=1, twin=0),
                    "posts",
                    "append",
                    Ref(model_name="Post", pk=1, twin=0),
                ),
            ),
            Step(op_name="save_related", args=(Ref(model_name="Tag", pk=1, twin=0),)),
            Step(
                op_name="pop_negative",
                args=(
                    Ref(model_name="Post", pk=1, twin=0),
                    "tags",
                    "pop_negative",
                    None,
                ),
            ),
            Step(op_name="save_related", args=(Ref(model_name="Post", pk=1, twin=0),)),
        ],
    ),
    "clear_unlinks_many_to_many_items": (
        DATABASE,
        [
            Step(
                op_name="add",
                args=(
                    Ref(model_name="Course", pk=1, twin=0),
                    "students",
                    "add",
                    Ref(model_name="Student", pk=2, twin=0),
                ),
            ),
            Step(
                op_name="clear",
                args=(
                    Ref(model_name="Course", pk=1, twin=0),
                    "students",
                    "clear",
                    None,
                ),
            ),
        ],
    ),
    # a saved tag given to a post by ``post.tags = [tag]`` got no through row
    # from ``post.save_related()``
    "assign_many_to_many_then_save": (
        DATABASE,
        [
            Step(
                op_name="assign_many_to_many",
                args=(
                    Ref(model_name="Post", pk=1, twin=0),
                    "tags",
                    (Ref(model_name="Tag", pk=1, twin=0),),
                ),
            ),
            Step(op_name="save_related", args=(Ref(model_name="Post", pk=1, twin=0),)),
        ],
    ),
    # a child taken out of its parent's list by hand missed the parent's new
    # primary key, and listing it again kept the old one: once the parent was
    # dropped, the child read a key-only parent of the old key
    "relisted_child_keeps_the_new_key_of_its_dropped_parent": (
        MEMORY,
        [
            Step(
                op_name="assign_list",
                args=(
                    Ref(model_name="Album", pk=3, twin=0),
                    "tracks",
                    (
                        Ref(model_name="Track", pk=2, twin=0),
                        Ref(model_name="Track", pk=4, twin=0),
                    ),
                ),
            ),
            Step(
                op_name="del_first",
                args=(
                    Ref(model_name="Album", pk=3, twin=0),
                    "tracks",
                    "del_first",
                    None,
                ),
            ),
            Step(
                op_name="change_pk_plain", args=(Ref(model_name="Album", pk=3, twin=0),)
            ),
            Step(
                op_name="assign_list_move",
                args=(
                    Ref(model_name="Album", pk=101, twin=0),
                    "tracks",
                    (
                        Ref(model_name="Track", pk=4, twin=0),
                        Ref(model_name="Track", pk=2, twin=0),
                    ),
                ),
            ),
            Step(
                op_name="drop_parent", args=(Ref(model_name="Album", pk=101, twin=0),)
            ),
        ],
    ),
    # a parent whose key is a foreign key could register its children before
    # that foreign key (by the hash seed), so they remembered no key: once the
    # parent was dropped, they read None and update() wrote NULL
    "child_of_a_loaded_parent_keyed_by_a_foreign_key": (
        DATABASE,
        [
            Step(
                op_name="create_keyed_parent",
                args=(
                    "Profile",
                    (Ref(model_name="Account", pk=1, twin=0),),
                    (Ref(model_name="Comment", pk=1, twin=0),),
                ),
            ),
            Step(op_name="load", args=("Profile", 1)),
            Step(
                op_name="drop_parent", args=(Ref(model_name="Profile", pk=1, twin=1),)
            ),
        ],
    ),
    # the same with a key of two foreign keys, built in memory
    "child_of_a_dropped_parent_keyed_by_two_foreign_keys": (
        MEMORY,
        [
            Step(
                op_name="init_keyed_parent",
                args=(
                    "Enrollment",
                    (
                        Ref(model_name="Student", pk=1, twin=0),
                        Ref(model_name="Course", pk=2, twin=0),
                    ),
                    (Ref(model_name="Mark", pk=1, twin=0),),
                ),
            ),
            Step(
                op_name="drop_parent",
                args=(Ref(model_name="Enrollment", pk=(1, 2), twin=0),),
            ),
        ],
    ),
    # the child kept the old key of a parent moved from the list of another
    # account, and of one whose account changed its key
    "child_follows_the_key_of_a_moved_parent": (
        MEMORY,
        [
            Step(
                op_name="construct_keyed_parent",
                args=(
                    "Profile",
                    (Ref(model_name="Account", pk=1, twin=0),),
                    (Ref(model_name="Comment", pk=1, twin=0),),
                ),
            ),
            Step(
                op_name="move_keyed_parent",
                args=(
                    Ref(model_name="Account", pk=2, twin=0),
                    Ref(model_name="Profile", pk=1, twin=0),
                ),
            ),
            Step(
                op_name="change_pk_plain",
                args=(Ref(model_name="Account", pk=2, twin=0),),
            ),
            # reading the key of a profile whose account was freed raised
            # ReferenceError
            Step(
                op_name="drop_parent",
                args=(Ref(model_name="Profile", pk=101, twin=0),),
            ),
        ],
    ),
}
"""
Minimal trails, replayed step by step with all their operations, disabled ones
included. Trails named ``harness_`` guard the harness itself.
"""

create_test_database = init_tests(zoo_config)


@pytest.fixture(autouse=True)
def sequence_heap() -> Iterator[None]:
    """
    Move the objects alive before the test out of the garbage collector's
    reach while it runs, so the full collection after a ``drop`` step scans
    only the objects of the sequence.
    """
    with frozen_heap():
        yield


async def clear_tables() -> None:
    """Delete every zoo row, children first."""
    await Node.objects.update(each=True, parent=None)
    await POST_TAG.objects.delete(each=True)
    for model_cls in reversed(ZOO_MODELS):
        await model_cls.objects.delete(each=True)


async def new_world(kind: str, seed: int) -> World:
    """
    Build a world with the initial rows, in memory or saved.

    :param kind: ``MEMORY`` or ``DATABASE``
    :type kind: str
    :param seed: seed of the random generator
    :type seed: int
    :return: the world
    :rtype: World
    """
    world = World(kind=kind, rng=random.Random(seed))
    build = {
        MEMORY: lambda model_cls, values: model_cls(**values),
        DATABASE: lambda model_cls, values: model_cls.objects.create(**values),
    }[kind]
    for model_cls, count in INITIAL_ROWS.items():
        values_of = ROW_VALUES.get(model_cls, lambda number: {"id": number})
        for number in range(1, count + 1):
            built = build(model_cls, values_of(number))
            world.hold(models=[await built if kind == DATABASE else built])
    return world


async def run_step(world: World, step: Step) -> None:
    """
    Run one step and check the invariants after it.

    :param world: world of the sequence
    :type world: World
    :param step: step to run
    :type step: Step
    """
    op = OPS_BY_NAME[step.op_name]
    touched = world.touched_ids(args=step.args)
    kept = (
        op.kept_edges(roots=[model for model in world.held if id(model) not in touched])
        if op.collects
        else frozenset()
    )
    given = [weakref.ref(model) for model in world.given_models(args=step.args)]
    written = await op.run(world, *world.resolve(value=step.args))
    if op.collects:
        gc.collect()
        assert graph_edges(roots=world.held) == kept
        dropped = world.dropped()
        reached = reachable_models(roots=world.held)
        assert dropped is None or any(model is dropped for model in reached)
        if dropped is not None:
            # the held graph keeps it alive, so the world holds it again
            world.hold(models=[dropped])
    world.expire_exemptions(touched=touched)
    assert (
        check_relations(models=world.held, exempt_edges=world.exempt_edges())
        == RelationReport()
    )
    assert await stored_key_mismatches(models=written) == {}
    checked = [model for model in (ref() for ref in given) if model is not None]
    put_in_unlisted = world.put_in_unlisted_rows()
    assert {
        link
        for link in strong_links_both_ways(models=checked)
        if not is_many_to_many(link=link)
        and frozenset((link.source, link.target)) not in put_in_unlisted
    } == set()


def is_many_to_many(link: Edge) -> bool:
    """
    :param link: link between two instances
    :type link: Edge
    :return: whether the link goes through a many to many field
    :rtype: bool
    """
    model = MODELS_BY_NAME[link.source.model_name]
    return bool(model.ormar_config.model_fields[link.field_name].is_multi)


def next_step(world: World, ops: list[Op]) -> Step:
    """
    Pick a random operation among those with candidates, and its arguments.
    The step names instances by ``Ref`` only, so no candidate stays held.

    :param world: world of the sequence
    :type world: World
    :param ops: operations to pick from
    :type ops: list[Op]
    :return: the step
    :rtype: Step
    """
    candidates = {op.name: op.candidates(world) for op in ops}
    op_name = world.rng.choice([name for name, args in candidates.items() if args])
    return Step(
        op_name=op_name, args=world.ref(value=world.rng.choice(candidates[op_name]))
    )


async def run_sequence(world: World) -> None:
    """
    Run ``STEP_COUNT`` random steps, printing each before it runs, so a
    failure shows its trail.

    :param world: world of the sequence
    :type world: World
    """
    ops = [op for op in ENABLED_OPS if world.kind in op.worlds]
    for step_number in range(STEP_COUNT):
        step = next_step(world=world, ops=ops)
        print(f"step {step_number}: {step!r}")
        await run_step(world=world, step=step)


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", [f"seed_{seed}" for seed in range(MEMORY_SEEDS)])
async def test_memory_ops(seed: str) -> None:
    world = await new_world(kind=MEMORY, seed=int(seed.removeprefix("seed_")))
    await run_sequence(world=world)


@pytest.mark.asyncio
@pytest.mark.parametrize("seed", [f"seed_{seed}" for seed in range(DATABASE_SEEDS)])
async def test_database_ops(seed: str) -> None:
    async with zoo_config.database:
        await clear_tables()
        world = await new_world(kind=DATABASE, seed=int(seed.removeprefix("seed_")))
        await run_sequence(world=world)


def test_owner_given_a_child_a_twin_of_its_parent_lists_is_twin_linked() -> None:
    """
    ``twin_lists_added_child()`` finds the twin listing the added child. The
    random sequences reached that branch only by chance, and adding ops
    shifts their choices, so the branch is covered here on every backend.
    """
    world = World(kind=MEMORY, rng=random.Random(0))
    parent = Album(id=2)
    twin = Album(id=2)
    track = Track(id=1, album=parent)
    twin.tracks.append(track)
    owner = Album(id=1)
    owner.tracks.append(track)
    world.hold(models=[owner, parent, twin, track])

    # the owner and the track have no twins: only the twin listing the track
    # makes the owner twin linked
    candidates = save_related_candidates(world=world, twin_linked=True)
    assert any(candidate is owner for (candidate,) in candidates)


@pytest.mark.asyncio
@pytest.mark.parametrize("trail_name", REGRESSION_TRAILS)
async def test_regression_trail(trail_name: str) -> None:
    kind, steps = REGRESSION_TRAILS[trail_name]
    async with zoo_config.database:
        await clear_tables()
        world = await new_world(kind=kind, seed=0)
        for step in steps:
            await run_step(world=world, step=step)


STUB_MOVE_START = [
    Step(
        op_name="create_child",
        args=("Sticker", "label", Ref(model_name="Label", pk=1, twin=0)),
    ),
    Step(op_name="load_twin", args=(Ref(model_name="Sticker", pk=101, twin=0),)),
]
"""Steps leaving a second instance of a sticker holding a key-only label stub."""

STUB_MOVES = {
    "reassign": (
        Step(
            op_name="unlink",
            args=(
                Ref(model_name="Sticker", pk=101, twin=0),
                "label",
                None,
            ),
        ),
        (
            Ref(model_name="Sticker", pk=101, twin=1),
            "label",
            Ref(model_name="Label", pk=1, twin=0),
        ),
        ("reassign", "reassign_twin_linked"),
    ),
    "add_move": (
        Step(
            op_name="remove",
            args=(
                Ref(model_name="Label", pk=1, twin=0),
                "stickers",
                "remove",
                Ref(model_name="Sticker", pk=101, twin=0),
            ),
        ),
        (
            Ref(model_name="Label", pk=1, twin=0),
            "stickers",
            Ref(model_name="Sticker", pk=101, twin=1),
        ),
        ("add_move", "add_move_twin_linked"),
    ),
}
"""
Moves of the sticker instance holding a key-only label stub to the full
instance of the stub's label row: the step unlinking the other sticker
instance, the instances of the move, and the operation that moves alone and
the one for twin-linked moves. The stub keeps listing the sticker, like
another instance of a parent row does, so only the twin-linked operation may
pick the move.
"""


def move_instances(args: tuple) -> tuple:
    """
    :param args: candidate of a foreign key change or of a list change
    :type args: tuple
    :return: the arguments without the name of a list change
    :rtype: tuple
    """
    return tuple(value for value in args if value not in LIST_CHANGES)


@pytest.mark.asyncio
@pytest.mark.parametrize("move_name", STUB_MOVES)
async def test_moving_off_a_key_only_stub_is_twin_linked(move_name: str) -> None:
    before, instances, op_names = STUB_MOVES[move_name]
    async with zoo_config.database:
        await clear_tables()
        world = await new_world(kind=DATABASE, seed=0)
        for step in [*STUB_MOVE_START, before]:
            await run_step(world=world, step=step)
        picked_by = [
            op_name
            for op_name in op_names
            if instances
            in [
                move_instances(args=world.ref(value=args))
                for args in OPS_BY_NAME[op_name].candidates(world)
            ]
        ]
    assert picked_by == [op_names[1]]


def test_child_put_by_hand_into_a_list_while_a_twin_parent_lists_it() -> None:
    world = World(kind=MEMORY, rng=random.Random(0))
    listing_twin = Album(id=1)
    track = Track(id=1, album=listing_twin)
    parent = Album(id=1, tracks=[track])
    owner = Album(id=2)
    owner.tracks.append(track)
    world.hold(models=[listing_twin, track, parent, owner])

    assert twin_lists_added_child(world=world, owner=owner)
    assert save_related_candidates(world=world, twin_linked=True) == [(owner,)]


@pytest.mark.asyncio
async def test_exemption_lasts_until_the_target_links_back() -> None:
    world = World(kind=MEMORY, rng=random.Random(0))
    album = Album(id=1)
    track = Track(id=1, album=album)
    world.hold(models=[album, track])
    await mutate_list(
        world=world,
        owner=album,
        list_name="tracks",
        mutation_name="pop_first",
        extra=None,
    )
    world.expire_exemptions(touched=set())
    kept = list(world.exempt_edges())
    album.tracks.append(track)
    world.expire_exemptions(touched=set())
    assert (kept, world.exempt_links) == (
        [
            Edge(
                source=row_key(model=track),
                field_name="album",
                back_name="tracks",
                target=row_key(model=album),
            )
        ],
        [],
    )


def pop_and_unlink(
    owner: ormar.Model, name: str, items: Any, extra: Optional[ormar.Model]
) -> None:
    """
    Pop the first item and drop its link back to the owner, as a broken
    ``pop()`` would.

    :param owner: instance owning the list
    :type owner: ormar.Model
    :param name: name of the list
    :type name: str
    :param items: the list
    :type items: Any
    :param extra: unused, no item is put in
    :type extra: Optional[ormar.Model]
    """
    back_name = owner.ormar_config.model_fields[name].get_related_name()
    setattr(items.pop(0), back_name, None)


def single_track() -> tuple[ormar.Model, list[ormar.Model]]:
    """
    :return: album 1 and its track 1
    :rtype: tuple[ormar.Model, list[ormar.Model]]
    """
    album = Album(id=1)
    return album, [album, Track(id=1, album=album)]


def twin_tracks() -> tuple[ormar.Model, list[ormar.Model]]:
    """
    :return: album 1 and two instances of track 1 linked to it, one listed
    :rtype: tuple[ormar.Model, list[ormar.Model]]
    """
    album = Album(id=1)
    return album, [album, Track(id=1, album=album), Track(id=1, album=album)]


def self_parented_node() -> tuple[ormar.Model, list[ormar.Model]]:
    """
    :return: node 1 parenting itself
    :rtype: tuple[ormar.Model, list[ormar.Model]]
    """
    node = Node(id=1)
    node.parent = node
    return node, [node]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("build", "list_name"),
    [
        pytest.param(single_track, "tracks", id="single"),
        pytest.param(twin_tracks, "tracks", id="twin_keeps_the_row_linked"),
        pytest.param(self_parented_node, "children", id="owner_taken_out"),
    ],
)
async def test_pop_dropping_the_kept_link_is_reported(
    monkeypatch: pytest.MonkeyPatch,
    build: Callable[[], tuple[ormar.Model, list[ormar.Model]]],
    list_name: str,
) -> None:
    monkeypatch.setitem(
        LIST_MUTATIONS,
        "pop_unlinking",
        ListMutation(apply=pop_and_unlink, min_length=1, grows=False),
    )
    world = World(kind=MEMORY, rng=random.Random(0))
    owner, models = build()
    world.hold(models=models)
    with pytest.raises(AssertionError, match="pop_unlinking dropped the link back"):
        await mutate_list(
            world=world,
            owner=owner,
            list_name=list_name,
            mutation_name="pop_unlinking",
            extra=None,
        )


@pytest.mark.asyncio
async def test_load_all_leaves_old_children_pointing_at_the_owner() -> None:
    """The reason ``load_all`` is disabled, see ``LOAD_ALL_KEEPS_OLD_CHILDREN``."""
    async with zoo_config.database:
        await clear_tables()
        world = await new_world(kind=DATABASE, seed=0)
        album, track = world.resolve(
            value=(
                Ref(model_name="Album", pk=1, twin=0),
                Ref(model_name="Track", pk=1, twin=0),
            )
        )
        track.album = album
        op = OPS_BY_NAME["load_all"]
        assert (album,) in op.candidates(world)
        assert await op.run(world, album) == []
        report = check_relations(models=world.held, exempt_edges=world.exempt_edges())
        assert (
            Edge(
                source=RowKey(model_name="Track", pk=1),
                field_name="album",
                back_name="tracks",
                target=RowKey(model_name="Album", pk=1),
            )
            in report.one_sided_edges
        )
