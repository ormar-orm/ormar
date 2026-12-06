from typing import Any, ForwardRef, Optional

import pytest

import ormar
from tests.relation_maps import default_map, expanded_tree, path_count
from tests.settings import create_config

base_ormar_config = create_config()
GRAPH_SIZE = 6


def make_graph_model(index: int, targets: list[type[ormar.Model]]) -> type[ormar.Model]:
    """
    Create a model with a foreign key and a many to many relation to each of
    the given models, so every model of the graph is related to every other one
    and the number of relation paths grows factorially.

    :param index: number of the model in the graph
    :type index: int
    :param targets: models to point the relations at
    :type targets: list[type[ormar.Model]]
    :return: new model class
    :rtype: type[ormar.Model]
    """
    attrs: dict[str, Any] = {
        "ormar_config": base_ormar_config.copy(tablename=f"shared_tree_{index}"),
        "__annotations__": {"id": int, "name": str},
        "id": ormar.Integer(primary_key=True),
        "name": ormar.String(max_length=100, default="node"),
    }
    for target in targets:
        target_name = target.ormar_config.tablename
        attrs["__annotations__"][f"fk_{target_name}"] = Optional[target]
        attrs[f"fk_{target_name}"] = ormar.ForeignKey(
            to=target, related_name=f"fk_from_{index}", nullable=True
        )
        attrs["__annotations__"][f"m2m_{target_name}"] = Optional[
            list[target]  # type: ignore[valid-type]
        ]
        attrs[f"m2m_{target_name}"] = ormar.ManyToMany(
            to=target, related_name=f"m2m_from_{index}"
        )
    return type(f"SharedTree{index}", (ormar.Model,), attrs)


GRAPH: list[type[ormar.Model]] = []
for graph_index in range(GRAPH_SIZE):
    GRAPH.append(make_graph_model(index=graph_index, targets=list(GRAPH)))
Leaf = GRAPH[-1]

PersonRef = ForwardRef("Person")
CycleARef = ForwardRef("CycleA")


class Mentorship(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="shared_tree_mentorships")

    id: int = ormar.Integer(primary_key=True)
    since: int = ormar.Integer(default=2020)


class Person(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="shared_tree_people")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    manager: Optional[PersonRef] = ormar.ForeignKey(  # type: ignore
        to=PersonRef, related_name="reports"
    )
    coworkers: Optional[list[PersonRef]] = ormar.ManyToMany(  # type: ignore
        to=PersonRef, related_name="coworker_of"
    )
    mentors: Optional[list[PersonRef]] = ormar.ManyToMany(  # type: ignore
        to=PersonRef, through=Mentorship, related_name="mentees"
    )


Person.update_forward_refs()


class Document(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="shared_tree_documents")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    created_by: Optional[Person] = ormar.ForeignKey(
        to=Person, related_name="created_documents"
    )
    updated_by: Optional[Person] = ormar.ForeignKey(
        to=Person, related_name="updated_documents"
    )


class Badge(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="shared_tree_badges")

    id: int = ormar.Integer(primary_key=True)
    owner: Optional[Person] = ormar.ForeignKey(to=Person)
    awarded_by: Optional[Person] = ormar.ForeignKey(
        to=Person, related_name="awarded_badges"
    )


class CycleC(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="shared_tree_cycle_c")

    id: int = ormar.Integer(primary_key=True)
    next_a: Optional[CycleARef] = ormar.ForeignKey(  # type: ignore
        to=CycleARef, related_name="previous_c"
    )


class CycleB(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="shared_tree_cycle_b")

    id: int = ormar.Integer(primary_key=True)
    next_c: Optional[CycleC] = ormar.ForeignKey(to=CycleC, related_name="previous_b")


class CycleA(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="shared_tree_cycle_a")

    id: int = ormar.Integer(primary_key=True)
    next_b: Optional[CycleB] = ormar.ForeignKey(to=CycleB, related_name="previous_a")


CycleC.update_forward_refs()

RELATED_TO_SELF = [Person, Mentorship, Document, Badge, CycleA, CycleB, CycleC]


def all_models() -> list[type[ormar.Model]]:
    """
    Every concrete ormar model defined so far in the test session, leaving out
    the classes whose definition raised.

    :return: model classes
    :rtype: list[type[ormar.Model]]
    """
    found: list[type[ormar.Model]] = []
    pending = list(ormar.Model.__subclasses__())
    while pending:
        model = pending.pop()
        pending.extend(model.__subclasses__())
        if (
            "__ormar_fields_validators__" in vars(model)
            and not model.ormar_config.abstract
        ):
            found.append(model)
    return found


def build_people() -> dict[str, ormar.Model]:
    """
    Instances of the self related models linked through every relation.

    :return: instances by name
    :rtype: dict[str, ormar.Model]
    """
    boss = Person(id=1, name="Boss")
    ann = Person(id=2, name="Ann", manager=boss, coworkers=[boss])
    bob = Person(id=3, name="Bob", manager=ann, coworkers=[ann, boss], mentors=[ann])
    document = Document(id=1, title="Plan", created_by=ann, updated_by=bob)
    Document(id=2, title="Notes", created_by=bob, updated_by=bob)
    badge = Badge(id=1, owner=bob, awarded_by=boss)
    cycle_c = CycleC(id=1)
    cycle_b = CycleB(id=1, next_c=cycle_c)
    cycle_a = CycleA(id=1, next_b=cycle_b)
    cycle_c.next_a = cycle_a  # type: ignore[assignment]
    return {
        "boss": boss,
        "ann": ann,
        "bob": bob,
        "document": document,
        "badge": badge,
        "cycle_a": cycle_a,
        "cycle_b": cycle_b,
        "cycle_c": cycle_c,
    }


@pytest.mark.parametrize("model", RELATED_TO_SELF)
def test_default_map_of_self_related_models_equals_the_expanded_paths(model):
    assert default_map(model=model) == expanded_tree(model=model)


def test_relations_to_the_same_model_get_their_own_subtrees():
    tree = default_map(model=Person)
    assert {
        "manager",
        "reports",
        "coworkers",
        "coworker_of",
        "mentors",
        "mentees",
        "created_documents",
        "updated_documents",
        "badges",
        "awarded_badges",
    } == set(tree)
    reached_from_person = {
        "awarded_badges": ...,
        "badges": ...,
        "created_documents": ...,
        "updated_documents": ...,
    }
    for relation in ("manager", "reports", "coworkers", "mentors", "mentees"):
        assert tree[relation] == reached_from_person
    assert tree["created_documents"] is Ellipsis
    document_tree = default_map(model=Document)
    assert document_tree["created_by"] == document_tree["updated_by"]
    assert default_map(model=CycleA) == {
        "next_b": {"next_c": ...},
        "previous_c": {"previous_b": ...},
    }


def test_default_map_equals_the_expanded_paths_for_every_model():
    models = all_models()
    assert Leaf in models
    for model in models:
        assert default_map(model=model) == expanded_tree(model=model), model


def test_dense_graph_default_map_equals_the_expanded_paths():
    assert path_count(tree=expanded_tree(model=Leaf)) == 3840
    for model in GRAPH:
        assert default_map(model=model) == expanded_tree(model=model)


@pytest.mark.parametrize(
    "options",
    [
        {},
        {"exclude": {"manager"}},
        {"exclude": {"coworkers": {"manager"}}},
        {"include": {"id", "name", "mentors"}},
        {"exclude_through_models": True},
        {"mode": "json"},
    ],
)
def test_dumps_of_self_related_models_match_the_expanded_paths(options):
    for name, instance in build_people().items():
        model = type(instance)
        expected = instance.model_dump(
            relation_map=expanded_tree(model=model), **options
        )
        assert instance.model_dump(**options) == expected, name


def test_dumps_do_not_modify_the_default_map():
    root = GRAPH[0](id=1)
    middle = GRAPH[1](id=1, fk_shared_tree_0=root, m2m_shared_tree_0=[root])
    leaf = Leaf(id=1, fk_shared_tree_0=root, fk_shared_tree_1=middle)
    node = Leaf._default_relation_map()
    snapshot = default_map(model=Leaf)
    for options in (
        {},
        {"exclude": {"fk_shared_tree_0"}},
        {"exclude": {"fk_shared_tree_1": {"fk_shared_tree_0": {"fk_from_1"}}}},
        {"include": {"id", "fk_shared_tree_1"}},
        {"exclude_through_models": True},
    ):
        leaf.model_dump(**options)
        middle.model_dump(**options)
    Leaf.get_pydantic(exclude={"fk_shared_tree_1__fk_shared_tree_0"})
    assert Leaf._default_relation_map() is node
    assert default_map(model=Leaf) == snapshot


def test_default_map_is_rebuilt_when_a_relation_is_registered():
    node = Leaf._default_relation_map()
    assert "extras" not in node["fk_shared_tree_0"]

    class Extra(ormar.Model):
        ormar_config = base_ormar_config.copy(tablename="shared_tree_extras")

        id: int = ormar.Integer(primary_key=True)
        node: Optional[GRAPH[0]] = ormar.ForeignKey(GRAPH[0])  # type: ignore

    rebuilt = Leaf._default_relation_map()
    assert rebuilt is not node
    assert rebuilt["fk_shared_tree_0"]["extras"] is Ellipsis
    assert default_map(model=Extra) == expanded_tree(model=Extra)


def test_path_relation_map_repr():
    assert (
        repr(CycleA._default_relation_map()["next_b"])
        == "PathRelationMap(cycleb below {cyclea})"
    )
