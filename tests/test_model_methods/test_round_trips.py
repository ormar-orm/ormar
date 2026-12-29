"""
Round-trip matrix: every relation graph of the zoo through every way of
rebuilding a model (pickle, dump and init, validation, copies).

A path with ``changes_original`` or ``dies_with_original`` set skips that
check yet, the text says why; a fix enables the check by deleting that line.
"""

import gc
from typing import Any, AsyncIterator, Awaitable, Callable, NamedTuple

import pytest
import pytest_asyncio

import ormar
from tests.allocation_counters import frozen_heap
from tests.lifespan import init_tests
from tests.model_zoo import (
    Account,
    Album,
    Comment,
    Course,
    Label,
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
from tests.rebuild_paths import REBUILDS
from tests.relation_invariants import RelationReport, check_relations

create_test_database = init_tests(zoo_config)


class RoundTrip(NamedTuple):
    """
    A way of rebuilding a model, from ``REBUILDS``.

    :param changes_original: why the path changes the original model, empty
        when it does not; the check that the original stays unchanged skips
        the path until it is fixed
    :param dies_with_original: why the rebuilt graph breaks once the original
        is collected, empty when it does not; the check skips the path
    """

    changes_original: str = ""
    dies_with_original: str = ""


SHARED_CHILDREN = (
    "a shallow copy shares the related models of the original, which hold the"
    " original weakly: once it is collected they lose their foreign key or"
    " show a dead entry (see drop_linked in the op sequences)"
)


PATHS = {
    "pickle": RoundTrip(
        changes_original="__getstate__() writes the dump into the relation slots"
        " of the original's __dict__",
    ),
    "dump_init": RoundTrip(),
    "model_validate": RoundTrip(),
    "model_validate_json": RoundTrip(),
    "copy": RoundTrip(dies_with_original=SHARED_CHILDREN),
    "deepcopy": RoundTrip(),
    "model_copy": RoundTrip(dies_with_original=SHARED_CHILDREN),
    "model_copy_deep": RoundTrip(),
}
"""Ways of rebuilding a model, by name in ``REBUILDS``."""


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
    model_cls: type[ormar.Model], pk: Any = 1
) -> Callable[[], Awaitable[ormar.Model]]:
    """
    :param model_cls: model to load
    :type model_cls: type[ormar.Model]
    :param pk: primary key of the row, 1 by default
    :type pk: Any
    :return: loads a row of the model with the relations of ``LOADS``
    :rtype: Callable[[], Awaitable[ormar.Model]]
    """
    return lambda: load_query(model_cls=model_cls).get(pk=pk)


GRAPHS: dict[str, Callable[[], Awaitable[ormar.Model]]] = {
    "fk_init_with_dict": init_with_parent_dict,
    "no_relation_set": no_relation_set,
    "fk_child_loaded": loaded(model_cls=Track),
    "reverse_fk_loaded": loaded(model_cls=Album),
    "m2m_loaded": loaded(model_cls=Post),
    "m2m_reverse_loaded": loaded(model_cls=Tag),
    "o2o_loaded": loaded(model_cls=Passport),
    "o2o_reverse_loaded": loaded(model_cls=Person),
    "self_reference_loaded": loaded(model_cls=Node),
    "composite_through_loaded": loaded(model_cls=Student),
    "to_field_loaded": loaded(model_cls=Sticker),
    "to_field_reverse_loaded": loaded(model_cls=Label),
    "composite_fk_loaded": loaded(model_cls=OrderLine),
    "composite_fk_reverse_loaded": loaded(model_cls=Order, pk=(1, 1)),
    "fk_to_a_key_of_fk_loaded": loaded(model_cls=Comment),
    "reverse_fk_of_a_key_of_fk_loaded": loaded(model_cls=Profile),
    "reverse_fk_in_a_key_loaded": loaded(model_cls=Account),
}
"""Relation graphs to rebuild, by name."""

CASES = [(graph_name, path_name) for graph_name in GRAPHS for path_name in PATHS]
"""``(graph name, path name)`` of every case."""


def as_params(cases: list[tuple[str, str]]) -> list[Any]:
    """
    :param cases: ``(graph name, path name)`` cases
    :type cases: list[tuple[str, str]]
    :return: the cases as pytest params named ``graph-path``
    :rtype: list[Any]
    """
    return [pytest.param(*case, id="-".join(case)) for case in cases]


@pytest_asyncio.fixture(autouse=True, scope="module")
async def rows(create_test_database: Any) -> AsyncIterator[None]:
    """
    Save one row of each graph, with two related rows where a list is loaded,
    and keep the database connected for the whole module.

    :param create_test_database: fixture creating the tables
    :type create_test_database: Any
    """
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
        order = await Order.objects.create(tenant_id=1, number=1)
        for pk in (1, 2):
            await OrderLine.objects.create(id=pk, order=order)
        account = await Account.objects.create(id=1)
        profile = await Profile.objects.create(account=account)
        for pk in (1, 2):
            await Comment.objects.create(id=pk, profile=profile)
        yield


@pytest.mark.asyncio
@pytest.mark.parametrize("graph_name, path_name", as_params(cases=CASES))
async def test_rebuilt_model_matches_original(graph_name: str, path_name: str) -> None:
    original = await GRAPHS[graph_name]()
    result = REBUILDS[path_name](original)
    assert result.model_dump() == original.model_dump()
    assert hash(result) == hash(original)
    related = {name: getattr(result, name) for name in result.extract_related_names()}
    assert related.keys() == original.extract_related_names()
    assert check_relations(models=[result]) == RelationReport()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "graph_name, path_name",
    as_params(cases=[case for case in CASES if not PATHS[case[1]].dies_with_original]),
)
async def test_rebuilt_model_survives_the_original(
    graph_name: str, path_name: str
) -> None:
    with frozen_heap():
        original = await GRAPHS[graph_name]()
        result = REBUILDS[path_name](original)
        expected = original.model_dump()
        del original
        gc.collect()
        assert result.model_dump() == expected
        assert check_relations(models=[result]) == RelationReport()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "graph_name, path_name",
    as_params(cases=[case for case in CASES if not PATHS[case[1]].changes_original]),
)
async def test_rebuilding_leaves_original_unchanged(
    graph_name: str, path_name: str
) -> None:
    original = await GRAPHS[graph_name]()
    before = original.model_dump()
    REBUILDS[path_name](original)
    assert original.model_dump() == before
    assert check_relations(models=[original]) == RelationReport()
