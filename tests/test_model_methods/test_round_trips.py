"""
Round-trip matrix: every relation graph of the zoo through every way of
rebuilding a model (pickle, dump and init, validation, copies).

A path with ``disabled`` (or ``changes_original``) set does not run (or skips
the unchanged-original check) yet, the text says why; a fix enables it by
deleting that line.
"""

import copy
import gc
import pickle
from typing import Any, Awaitable, Callable, NamedTuple

import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.model_zoo import (
    Album,
    Course,
    Label,
    Node,
    Passport,
    Person,
    Post,
    Sticker,
    Student,
    Tag,
    Track,
    zoo_config,
)
from tests.relation_invariants import RelationReport, check_relations

create_test_database = init_tests(zoo_config)


class RoundTrip(NamedTuple):
    """
    A way of rebuilding a model.

    :param rebuild: returns the rebuilt model
    :param disabled: why the path does not run yet, empty when it runs
    :param changes_original: why the path changes the original model, empty
        when it does not; the check that the original stays unchanged skips
        the path until it is fixed
    """

    rebuild: Callable[[ormar.Model], ormar.Model]
    disabled: str = ""
    changes_original: str = ""


COPIES = "#2065: copies share the relations of the original"

PATHS = {
    "pickle": RoundTrip(
        rebuild=lambda model: pickle.loads(pickle.dumps(model)),
        changes_original="__getstate__() writes the dump into the relation slots"
        " of the original's __dict__",
    ),
    "dump_init": RoundTrip(rebuild=lambda model: type(model)(**model.model_dump())),
    "model_validate": RoundTrip(
        rebuild=lambda model: type(model).model_validate(model.model_dump())
    ),
    "model_validate_json": RoundTrip(
        rebuild=lambda model: type(model).model_validate_json(model.model_dump_json())
    ),
    "copy": RoundTrip(rebuild=copy.copy, disabled=COPIES),
    "deepcopy": RoundTrip(rebuild=copy.deepcopy, disabled=COPIES),
    "model_copy": RoundTrip(rebuild=lambda model: model.model_copy(), disabled=COPIES),
    "model_copy_deep": RoundTrip(
        rebuild=lambda model: model.model_copy(deep=True), disabled=COPIES
    ),
}
"""Ways of rebuilding a model, by name."""


async def init_with_parent_dict() -> ormar.Model:
    """
    :return: a child built with its parent given as a dict
    :rtype: ormar.Model
    """
    return Track(id=1, album={"id": 1})


async def no_relation_set() -> ormar.Model:
    """
    :return: a model with no relation set
    :rtype: ormar.Model
    """
    return Track(id=9)


def loaded(
    model_cls: type[ormar.Model], related: list[str], order: list[str]
) -> Callable[[], Awaitable[ormar.Model]]:
    """
    :return: loads row 1 of the model with its relations
    :rtype: Callable[[], Awaitable[ormar.Model]]
    """
    return lambda: model_cls.objects.select_related(related).order_by(order).get(pk=1)


GRAPHS: dict[str, Callable[[], Awaitable[ormar.Model]]] = {
    "fk_init_with_dict": init_with_parent_dict,
    "no_relation_set": no_relation_set,
    "fk_child_loaded": loaded(model_cls=Track, related=["album"], order=["id"]),
    "reverse_fk_loaded": loaded(
        model_cls=Album, related=["tracks"], order=["id", "tracks__id"]
    ),
    "m2m_loaded": loaded(model_cls=Post, related=["tags"], order=["id", "tags__id"]),
    "m2m_reverse_loaded": loaded(
        model_cls=Tag, related=["posts"], order=["id", "posts__id"]
    ),
    "o2o_loaded": loaded(model_cls=Passport, related=["holder"], order=["id"]),
    "o2o_reverse_loaded": loaded(model_cls=Person, related=["passport"], order=["id"]),
    "self_reference_loaded": loaded(
        model_cls=Node, related=["children", "parent"], order=["id", "children__id"]
    ),
    "composite_through_loaded": loaded(
        model_cls=Student,
        related=["enrollments", "courses"],
        order=["id", "courses__id"],
    ),
    "to_field_loaded": loaded(model_cls=Sticker, related=["label"], order=["id"]),
    "to_field_reverse_loaded": loaded(
        model_cls=Label, related=["stickers"], order=["id", "stickers__id"]
    ),
}
"""Relation graphs to rebuild, by name."""

ENABLED_CASES = [
    (graph_name, path_name)
    for graph_name in GRAPHS
    for path_name, path in PATHS.items()
    if not path.disabled
]
"""``(graph name, path name)`` of every enabled case."""


def as_params(cases: list[tuple[str, str]]) -> list[Any]:
    """
    :return: the cases as pytest params named ``graph-path``
    :rtype: list[Any]
    """
    return [pytest.param(*case, id="-".join(case)) for case in cases]


@pytest_asyncio.fixture(autouse=True, scope="module")
async def rows(create_test_database: Any) -> None:
    """Save one row of each graph, with two related rows where a list is loaded."""
    async with zoo_config.database:
        album = await Album.objects.create(id=1)
        for pk in (1, 2):
            await Track.objects.create(id=pk, album=album)
        post = await Post.objects.create(id=1)
        for pk in (1, 2):
            await post.tags.add(await Tag.objects.create(id=pk))
        await Passport.objects.create(id=1, holder=await Person.objects.create(id=1))
        root = await Node.objects.create(id=1)
        for pk in (2, 3):
            await Node.objects.create(id=pk, parent=root)
        course = await Course.objects.create(id=1)
        await course.students.add(await Student.objects.create(id=1), grade="A")
        label = await Label.objects.create(id=1, code="L1")
        for pk in (1, 2):
            await Sticker.objects.create(id=pk, label=label)


@pytest.mark.asyncio
@pytest.mark.parametrize("graph_name, path_name", as_params(cases=ENABLED_CASES))
async def test_rebuilt_model_matches_original(graph_name: str, path_name: str) -> None:
    async with zoo_config.database:
        original = await GRAPHS[graph_name]()
    result = PATHS[path_name].rebuild(original)
    expected = original.model_dump()
    assert result.model_dump() == expected
    assert hash(result) == hash(original)
    related = {name: getattr(result, name) for name in result.extract_related_names()}
    assert related.keys() == original.extract_related_names()
    assert check_relations(models=[result]) == RelationReport()
    del original
    gc.collect()
    assert result.model_dump() == expected
    assert check_relations(models=[result]) == RelationReport()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "graph_name, path_name",
    as_params(
        cases=[case for case in ENABLED_CASES if not PATHS[case[1]].changes_original]
    ),
)
async def test_rebuilding_leaves_original_unchanged(
    graph_name: str, path_name: str
) -> None:
    async with zoo_config.database:
        original = await GRAPHS[graph_name]()
    before = original.model_dump()
    PATHS[path_name].rebuild(original)
    assert original.model_dump() == before
    assert check_relations(models=[original]) == RelationReport()
