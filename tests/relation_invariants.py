"""
Invariants of the relations registered between live model instances.

``check_relations`` inspects the relations of the given instances and returns a
``RelationReport``; a clean report equals ``RelationReport()``::

    assert check_relations(models=[album, track]) == RelationReport()

The checks:

- both sides of a relation agree, per database row: when an instance of row A
  lists row B, some instance of row B lists row A back (twins of a row loaded
  separately share their links)
- the index cache of a relation list matches the list
- no dead weak reference is visible in a relation list
- ``dict(model)`` and ``str(model)`` show no dead weak reference, checked
  before the relations are read (reading drops dead references)
- the foreign key slot in ``__dict__`` holds the related model of the relation,
  and a relation list slot holds that list or an empty placeholder (the list
  is built lazily)
- a child keeps its parent: a foreign key never holds a dead weak reference,
  which reads as None and makes ``update()`` write NULL; reading any relation
  never raises ``ReferenceError``
- an exempt one-sided link (see ``check_relations``) still exists
- the key a parent shares with the children that refer to it weakly is its
  current key, as they read it once the parent is freed
- the cached hash of an instance matches its current primary key

``strong_links_both_ways`` finds two instances holding each other strongly
through the two sides of one link, which only the cyclic garbage collector
frees once they are dropped.

``stored_key_mismatches`` compares the foreign keys of saved instances with
their database rows.

Every check builds the full set of findings and compares it, so no line runs
only when something is wrong.
"""

from dataclasses import dataclass, field
from typing import Any, Iterable, NamedTuple, cast

import ormar
from ormar.fields import ForeignKeyField
from ormar.relations.relation_proxy import RelationProxy
from ormar.relations.utils import is_dead_proxy, is_proxy, referent


class RowKey(NamedTuple):
    """
    Database row of an instance: its model name and primary key. An instance
    without a primary key (a key-only stub of a ``to_field`` relation) is a
    row of its own, named by its id.
    """

    model_name: str
    pk: Any


class Edge(NamedTuple):
    """
    A link listed by an instance of ``source``: its relation ``field_name``
    holds an instance of ``target``, and ``back_name`` is the relation of the
    target that should list ``source`` back.
    """

    source: RowKey
    field_name: str
    back_name: str
    target: RowKey

    def reversed(self) -> "Edge":
        """
        :return: the link the target should hold back
        :rtype: Edge
        """
        return Edge(
            source=self.target,
            field_name=self.back_name,
            back_name=self.field_name,
            target=self.source,
        )


class Slot(NamedTuple):
    """One relation of one instance, named for reports."""

    owner: RowKey
    field_name: str


@dataclass
class RelationReport:
    """
    Findings of ``check_relations``; empty when every invariant holds.

    :param one_sided_edges: links whose target row does not list the source back
    :param stale_caches: relation lists whose index cache does not match them,
        mapped to ``(cache, expected)``
    :param dead_entries: relation lists showing a dead weak reference
    :param dead_in_views: relations shown by ``dict(model)`` or ``str(model)``
        as a dead weak reference or a list holding one
    :param unsynced_slots: relations whose ``__dict__`` slot holds something
        else than the relation
    :param lost_keys: foreign keys holding a dead weak reference: the parent
        went out of scope and the child reads its key as None
    :param vanished_exemptions: exempt one-sided links that no longer exist,
        e.g. a ``pop()`` that also cleared the foreign key of the child
    :param stale_parent_keys: keys a parent shares with its children that are
        not its current key, by the parent and the foreign key of the children,
        mapped to ``(shared, current)``
    :param stale_hashes: instances whose cached hash is not the one of their
        current primary key
    """

    one_sided_edges: set[Edge] = field(default_factory=set)
    stale_caches: dict[Slot, tuple[dict, dict]] = field(default_factory=dict)
    dead_entries: set[Slot] = field(default_factory=set)
    dead_in_views: set[Slot] = field(default_factory=set)
    unsynced_slots: set[Slot] = field(default_factory=set)
    lost_keys: set[Slot] = field(default_factory=set)
    vanished_exemptions: set[Edge] = field(default_factory=set)
    stale_parent_keys: dict[Slot, tuple[Any, Any]] = field(default_factory=dict)
    stale_hashes: set[RowKey] = field(default_factory=set)


def row_key(model: ormar.Model) -> RowKey:
    """
    :param model: model instance
    :type model: ormar.Model
    :return: the row of the instance
    :rtype: RowKey
    """
    pk = model.pk
    return RowKey(
        model_name=type(model).__name__,
        pk=pk if pk is not None else f"no pk, id {id(model):#x}",
    )


def stored_value(model: ormar.Model, relation_name: str) -> Any:
    """
    :param model: model instance
    :type model: ormar.Model
    :param relation_name: name of the relation
    :type relation_name: str
    :return: what the relation stores: a model, a weak proxy, a list or None
    :rtype: Any
    """
    relation = model._orm._relations.get(relation_name)
    return None if relation is None else relation.related_models


def held_models(model: ormar.Model, relation_name: str) -> list[ormar.Model]:
    """
    Models held by one relation of an instance, as stored, without the dead
    weak references.

    :param model: model instance
    :type model: ormar.Model
    :param relation_name: name of the relation
    :type relation_name: str
    :return: live related models, weak proxies resolved
    :rtype: list[ormar.Model]
    """
    stored = referent(value=stored_value(model=model, relation_name=relation_name))
    entries = list(list.__iter__(stored)) if isinstance(stored, list) else [stored]
    live = (referent(value=entry) for entry in entries)
    return [related for related in live if related is not None]


def strong_links_both_ways(models: Iterable[ormar.Model]) -> set[Edge]:
    """
    Links between two of the given instances that each holds strongly, so the
    pair is a reference cycle. An instance linked to itself (a node that is
    its own parent) is a cycle of the data and is not reported.

    :param models: instances to check
    :type models: Iterable[ormar.Model]
    :return: the links, once from each side
    :rtype: set[Edge]
    """
    checked = list(models)
    checked_ids = {id(model) for model in checked}
    links: set[Edge] = set()
    for model in checked:
        fields = model.ormar_config.model_fields
        for relation_name in model.extract_related_names():
            back_name = fields[relation_name].get_related_name()
            links.update(
                Edge(
                    source=row_key(model=model),
                    field_name=relation_name,
                    back_name=back_name,
                    target=row_key(model=related),
                )
                for related in strongly_held_models(
                    model=model, relation_name=relation_name
                )
                if related is not model
                and id(related) in checked_ids
                and any(
                    held is model
                    for held in strongly_held_models(
                        model=related, relation_name=back_name
                    )
                )
            )
    return links


def reachable_models(roots: Iterable[ormar.Model]) -> list[ormar.Model]:
    """
    Every live instance reachable from the roots through registered
    relations, through models included, in a stable order: the roots first,
    then relations by name and lists in their order.

    :param roots: instances to start from
    :type roots: Iterable[ormar.Model]
    :return: reachable instances, each once
    :rtype: list[ormar.Model]
    """
    found: dict[int, ormar.Model] = {}
    pending = list(roots)[::-1]
    while pending:
        model = pending.pop()
        if id(model) in found:
            continue
        found[id(model)] = model
        pending.extend(
            related
            for relation_name in sorted(model._orm._relations, reverse=True)
            for related in held_models(model=model, relation_name=relation_name)[::-1]
        )
    return list(found.values())


def graph_edges(roots: Iterable[ormar.Model]) -> frozenset[Edge]:
    """
    :param roots: instances to start from
    :type roots: Iterable[ormar.Model]
    :return: links of every instance reachable from the roots
    :rtype: frozenset[Edge]
    """
    return frozenset(
        edge
        for model in reachable_models(roots=roots)
        for edge in model_edges(model=model)
    )


def strongly_held_models(model: ormar.Model, relation_name: str) -> list[ormar.Model]:
    """
    :param model: model instance
    :type model: ormar.Model
    :param relation_name: name of the relation
    :type relation_name: str
    :return: models one relation of an instance holds by strong references,
        which keep them alive; weak proxies are left out
    :rtype: list[ormar.Model]
    """
    stored = stored_value(model=model, relation_name=relation_name)
    if stored is None or is_proxy(stored):
        return []
    entries = list(list.__iter__(stored)) if isinstance(stored, list) else [stored]
    return [entry for entry in entries if not is_proxy(entry)]


def surviving_edges(roots: Iterable[ormar.Model]) -> frozenset[Edge]:
    """
    Links left once the garbage is collected while only the roots are held:
    the links between the instances the roots reach through strong
    references, as a model listed only through weak proxies is freed.

    :param roots: instances to start from
    :type roots: Iterable[ormar.Model]
    :return: links that survive between the instances kept alive
    :rtype: frozenset[Edge]
    """
    alive: dict[int, ormar.Model] = {}
    pending = list(roots)
    while pending:
        model = pending.pop()
        if id(model) not in alive:
            alive[id(model)] = model
            pending.extend(
                related
                for relation_name in model._orm._relations
                for related in strongly_held_models(
                    model=model, relation_name=relation_name
                )
            )
    return frozenset(
        edge
        for model in alive.values()
        for edge in model_edges(model=model)
        if any(
            row_key(model=related) == edge.target
            for related in held_models(model=model, relation_name=edge.field_name)
            if id(related) in alive
        )
    )


def model_edges(model: ormar.Model) -> set[Edge]:
    """
    Links listed by the relation fields of one instance (through relations
    hold no back link and are skipped).

    :param model: model instance
    :type model: ormar.Model
    :return: links of the instance
    :rtype: set[Edge]
    """
    fields = model.ormar_config.model_fields
    return {
        Edge(
            source=row_key(model=model),
            field_name=relation_name,
            back_name=fields[relation_name].get_related_name(),
            target=row_key(model=related),
        )
        for relation_name in model.extract_related_names()
        for related in held_models(model=model, relation_name=relation_name)
    }


def forward_keys(model: ormar.Model) -> list[str]:
    """
    :param model: model instance
    :type model: ormar.Model
    :return: names of the foreign keys and one to one fields the instance holds
    :rtype: list[str]
    """
    fields = model.ormar_config.model_fields
    return [
        relation_name
        for relation_name in sorted(model.extract_related_names())
        if not fields[relation_name].virtual and not fields[relation_name].is_multi
    ]


def relation_lists(model: ormar.Model) -> dict[str, RelationProxy]:
    """
    :param model: model instance
    :type model: ormar.Model
    :return: relation lists (reverse and many to many) built on the instance
    :rtype: dict[str, RelationProxy]
    """
    return {
        relation_name: relation.related_models
        for relation_name, relation in model._orm._relations.items()
        if type(relation.related_models) is RelationProxy
    }


def expected_cache(entries: list) -> dict[int, int]:
    """
    :param entries: entries of a relation list
    :type entries: list
    :return: the index cache matching the live entries: the key of each row
        points at the first entry of that row
    :rtype: dict[int, int]
    """
    cache: dict[int, int] = {}
    for index, entry in enumerate(entries):
        model = referent(value=entry)
        if model is not None:
            cache.setdefault(hash(model), index)
    return cache


def stale_caches(model: ormar.Model) -> dict[Slot, tuple[dict, dict]]:
    """
    Relation lists whose index cache does not match their live entries. A
    list with dead entries is reported by ``dead_entries`` instead.

    :param model: model instance
    :type model: ormar.Model
    :return: stale caches with the expected cache
    :rtype: dict[Slot, tuple[dict, dict]]
    """
    stale = {}
    for relation_name, proxy in relation_lists(model=model).items():
        entries = list(list.__iter__(proxy))
        expected = expected_cache(entries=entries)
        has_dead = any(is_dead_proxy(value=entry) for entry in entries)
        if not has_dead and proxy._relation_cache != expected:
            stale[Slot(owner=row_key(model=model), field_name=relation_name)] = (
                dict(proxy._relation_cache),
                expected,
            )
    return stale


def dead_entries(model: ormar.Model) -> set[Slot]:
    """
    Relation lists of the instance that show a dead weak reference when read
    through the attribute.

    :param model: model instance
    :type model: ormar.Model
    :return: lists showing dead entries
    :rtype: set[Slot]
    """
    return {
        Slot(owner=row_key(model=model), field_name=relation_name)
        for relation_name in relation_lists(model=model)
        if any(is_dead_proxy(value=entry) for entry in getattr(model, relation_name))
    }


def unsynced_slots(model: ormar.Model) -> set[Slot]:
    """
    Relations whose ``__dict__`` slot does not hold the relation: a foreign
    key slot holding another model than the relation, or a relation list slot
    holding another non-empty list than the relation.

    :param model: model instance
    :type model: ormar.Model
    :return: unsynced slots
    :rtype: set[Slot]
    """
    mismatched_keys = {
        relation_name
        for relation_name in forward_keys(model=model)
        if referent(value=model.__dict__.get(relation_name))
        is not next(iter(held_models(model=model, relation_name=relation_name)), None)
    }
    mismatched_lists = {
        relation_name
        for relation_name, proxy in relation_lists(model=model).items()
        if model.__dict__.get(relation_name)
        and model.__dict__.get(relation_name) is not proxy
    }
    return {
        Slot(owner=row_key(model=model), field_name=relation_name)
        for relation_name in mismatched_keys | mismatched_lists
    }


def dead_foreign_keys(model: ormar.Model) -> set[str]:
    """
    :param model: model instance
    :type model: ormar.Model
    :return: foreign keys whose relation holds a dead weak reference
    :rtype: set[str]
    """
    return {
        relation_name
        for relation_name in forward_keys(model=model)
        if is_dead_proxy(value=stored_value(model=model, relation_name=relation_name))
    }


def shows_dead_reference(value: Any) -> bool:
    """
    :param value: value of a relation as a view of the model shows it
    :type value: Any
    :return: whether it is a dead weak reference or a list holding one
    :rtype: bool
    """
    entries = value if isinstance(value, list) else [value]
    return any(is_dead_proxy(value=entry) for entry in entries)


def dead_in_views(model: ormar.Model) -> set[Slot]:
    """
    Relations that ``dict(model)`` or ``str(model)`` (built from
    ``__repr_args__``) show as a dead weak reference.

    :param model: model instance
    :type model: ormar.Model
    :return: relations shown dead
    :rtype: set[Slot]
    """
    related_names = model.extract_related_names()
    views = (dict(model), dict(model.__repr_args__()))
    return {
        Slot(owner=row_key(model=model), field_name=relation_name)
        for view in views
        for relation_name, value in view.items()
        if relation_name in related_names and shows_dead_reference(value=value)
    }


def lost_keys(model: ormar.Model, dead: set[str]) -> set[Slot]:
    """
    Foreign keys of the instance whose parent went out of scope and that read
    as None: the relation holds a dead weak reference, and the instance keeps
    no key of the parent to restore it from. Every key is read through the
    attribute, which must not raise ``ReferenceError`` (reading replaces the
    dead reference, so it comes after). That read drops the dead reference, so
    a later check no longer reports the same key.

    :param model: model instance
    :type model: ormar.Model
    :param dead: foreign keys found dead before anything read the relations
        (see ``dead_foreign_keys``)
    :type dead: set[str]
    :return: lost keys
    :rtype: set[Slot]
    """
    dead = dead | dead_foreign_keys(model=model)
    read = {
        relation_name: getattr(model, relation_name)
        for relation_name in forward_keys(model=model)
    }
    return {
        Slot(owner=row_key(model=model), field_name=relation_name)
        for relation_name in dead
        if read[relation_name] is None
    }


def stale_parent_keys(model: ormar.Model) -> dict[Slot, tuple[Any, Any]]:
    """
    :param model: model instance
    :type model: ormar.Model
    :return: keys the instance shares with its children that are not its
        current key, mapped to ``(shared, current)``
    :rtype: dict[Slot, tuple[Any, Any]]
    """
    keys = {
        Slot(owner=row_key(model=model), field_name=foreign_key.name): (
            parent_key.value,
            foreign_key.parent_key(parent=model),
        )
        for foreign_key, parent_key in (model._orm._parent_keys or {}).items()
    }
    return {slot: values for slot, values in keys.items() if values[0] != values[1]}


def has_stale_hash(model: ormar.Model) -> bool:
    """
    :param model: model instance
    :type model: ormar.Model
    :return: whether the instance has a primary key and a cached hash that is
        not the one of that key
    :rtype: bool
    """
    cached = model.__cached_hash__
    pk = model.pk
    return cached is not None and pk is not None and cached != hash((pk, type(model)))


def read_relation_lists(model: ormar.Model) -> None:
    """
    Read every relation list of the instance through its attribute, as a user
    does, so changes ormar applies on access (a removal kept pending until the
    next read) are applied before the lists are checked. Foreign keys are not
    read here, as reading one drops a dead reference ``lost_keys`` reports.

    :param model: model instance
    :type model: ormar.Model
    """
    for relation_name in relation_lists(model=model):
        getattr(model, relation_name)


def check_relations(
    models: Iterable[ormar.Model], exempt_edges: frozenset[Edge] = frozenset()
) -> RelationReport:
    """
    Check the relation invariants of the given instances.

    :param models: instances to check, their relation lists read first as a
        user reads them; links to instances outside of them are checked
        against what is reachable from them
    :type models: Iterable[ormar.Model]
    :param exempt_edges: one-sided links that are expected, e.g. a child taken
        out of a reverse list with ``pop()`` keeps its foreign key; each must
        still exist
    :type exempt_edges: frozenset[Edge]
    :return: findings, equal to ``RelationReport()`` when all invariants hold
    :rtype: RelationReport
    """
    roots = reachable_models(roots=models)
    dead_keys = {id(model): dead_foreign_keys(model=model) for model in roots}
    shown_dead = {slot for model in roots for slot in dead_in_views(model=model)}
    for model in roots:
        read_relation_lists(model=model)
    checked = reachable_models(roots=models)
    edges = graph_edges(roots=checked)
    return RelationReport(
        one_sided_edges={
            edge for edge in edges - exempt_edges if edge.reversed() not in edges
        },
        stale_caches={
            slot: caches
            for model in checked
            for slot, caches in stale_caches(model=model).items()
        },
        dead_entries={slot for model in checked for slot in dead_entries(model=model)},
        dead_in_views=shown_dead,
        unsynced_slots={
            slot for model in checked for slot in unsynced_slots(model=model)
        },
        lost_keys={
            slot
            for model in checked
            for slot in lost_keys(model=model, dead=dead_keys.get(id(model), set()))
        },
        vanished_exemptions=set(exempt_edges - edges),
        stale_parent_keys={
            slot: values
            for model in checked
            for slot, values in stale_parent_keys(model=model).items()
        },
        stale_hashes={
            row_key(model=model) for model in checked if has_stale_hash(model=model)
        },
    )


def foreign_key_values(model: ormar.Model) -> dict[str, Any]:
    """
    Foreign key values of an instance as the database stores them: the
    referenced pk, or the ``to_field`` value.

    :param model: model instance
    :type model: ormar.Model
    :return: foreign key values by relation name, unset keys left out
    :rtype: dict[str, Any]
    """
    fields = model.ormar_config.model_fields
    return {
        relation_name: cast(ForeignKeyField, fields[relation_name]).flat_value(
            related=related
        )
        for relation_name in forward_keys(model=model)
        for related in held_models(model=model, relation_name=relation_name)
    }


async def stored_key_mismatches(
    models: Iterable[ormar.Model],
) -> dict[RowKey, tuple[dict, dict]]:
    """
    Saved instances whose foreign keys differ from their database row, so a
    later ``update()`` would write back links the row does not hold.

    :param models: saved instances
    :type models: Iterable[ormar.Model]
    :return: mismatches mapped to ``(in memory, stored)`` foreign keys
    :rtype: dict[RowKey, tuple[dict, dict]]
    """
    compared = {
        row_key(model=model): (
            foreign_key_values(model=model),
            foreign_key_values(model=await type(model).objects.get(pk=model.pk)),
        )
        for model in models
    }
    return {row: values for row, values in compared.items() if values[0] != values[1]}
