"""
A parent lists a child linked from the child's side (``track.album = album``)
through a weak proxy, so the parent does not keep the child alive. Once such a
child is freed, the parent's list no longer shows it, whatever reads the list.
"""

import copy
import gc
import json
import pickle
import weakref
from typing import Any, Awaitable, Callable, NamedTuple, Union

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import TypeAdapter

import ormar
from tests.lifespan import init_tests
from tests.model_zoo import (
    Album,
    Label,
    Node,
    Order,
    OrderLine,
    Passport,
    Person,
    Post,
    Sticker,
    Tag,
    Track,
    zoo_config,
)

create_test_database = init_tests(zoo_config)

CHILDREN = 3


class Shape(NamedTuple):
    """
    A relation whose parent lists its children weakly.

    :param build_parent: builds the parent
    :param build_child: builds the child with the given number
    :param link: links the child to the parent from the child's side
    :param list_name: name of the parent's list of children
    """

    build_parent: Callable[[], ormar.Model]
    build_child: Callable[[int], ormar.Model]
    link: Callable[[ormar.Model, ormar.Model], None]
    list_name: str


def link_track(child: Any, parent: Any) -> None:
    child.album = parent


def link_tag(child: Any, parent: Any) -> None:
    child.posts = [parent]


def link_post(child: Any, parent: Any) -> None:
    child.tags = [parent]


def link_node(child: Any, parent: Any) -> None:
    child.parent = parent


def link_sticker(child: Any, parent: Any) -> None:
    child.label = parent


def link_line(child: Any, parent: Any) -> None:
    child.order = parent


SHAPES = {
    "reverse_fk": Shape(
        build_parent=lambda: Album(id=1),
        build_child=lambda pk: Track(id=pk),
        link=link_track,
        list_name="tracks",
    ),
    "m2m_declared_side": Shape(
        build_parent=lambda: Post(id=1),
        build_child=lambda pk: Tag(id=pk),
        link=link_tag,
        list_name="tags",
    ),
    "m2m_reverse_side": Shape(
        build_parent=lambda: Tag(id=1),
        build_child=lambda pk: Post(id=pk),
        link=link_post,
        list_name="posts",
    ),
    "self_reference": Shape(
        build_parent=lambda: Node(id=100),
        build_child=lambda pk: Node(id=pk),
        link=link_node,
        list_name="children",
    ),
    "to_field": Shape(
        build_parent=lambda: Label(id=1, code="L1"),
        build_child=lambda pk: Sticker(id=pk),
        link=link_sticker,
        list_name="stickers",
    ),
    "composite_key": Shape(
        build_parent=lambda: Order(tenant_id=1, number=1),
        build_child=lambda pk: OrderLine(id=pk),
        link=link_line,
        list_name="lines",
    ),
}

DEAD_POSITIONS = {
    "first": (0,),
    "middle": (1,),
    "last": (2,),
    "all": (0, 1, 2),
}


class Linked(NamedTuple):
    """
    A parent listing children, some of them freed.

    :param parent: the parent
    :param alive: the children still held, in the order of the list
    """

    parent: ormar.Model
    alive: list[ormar.Model]


def linked_with_dead(shape: Shape, dead: tuple[int, ...]) -> Linked:
    """
    :param shape: relation to build
    :type shape: Shape
    :param dead: positions of the children to free
    :type dead: tuple[int, ...]
    :return: the parent and the children kept alive
    :rtype: Linked
    """
    parent = shape.build_parent()
    children = [shape.build_child(pk) for pk in range(1, CHILDREN + 1)]
    for child in children:
        shape.link(child, parent)
    alive = [child for position, child in enumerate(children) if position not in dead]
    del children, child
    gc.collect()
    return Linked(parent=parent, alive=alive)


def pks(models: Any) -> list[Any]:
    """
    :param models: models, or their dumps
    :type models: Any
    :return: primary keys of ``models``
    :rtype: list[Any]
    """
    return [model.pk for model in models]


def dumped_pks(dumped: list[dict]) -> list[Any]:
    """
    :param dumped: dumps of children
    :type dumped: list[dict]
    :return: primary keys of the dumped children
    :rtype: list[Any]
    """
    return [child["id"] for child in dumped]


def read_len(linked: Linked, shape: Shape) -> Any:
    return len(getattr(linked.parent, shape.list_name))


def read_iter(linked: Linked, shape: Shape) -> Any:
    return pks(getattr(linked.parent, shape.list_name))


def read_getitem(linked: Linked, shape: Shape) -> Any:
    children = getattr(linked.parent, shape.list_name)
    return [children[index].pk for index in range(len(children))]


def read_slice(linked: Linked, shape: Shape) -> Any:
    return pks(getattr(linked.parent, shape.list_name)[:])


def read_contains(linked: Linked, shape: Shape) -> Any:
    children = getattr(linked.parent, shape.list_name)
    return [child.pk for child in linked.alive if child in children]


def read_index(linked: Linked, shape: Shape) -> Any:
    children = getattr(linked.parent, shape.list_name)
    return [children[children.index(child)].pk for child in linked.alive]


def read_dump(linked: Linked, shape: Shape) -> Any:
    return dumped_pks(dumped=linked.parent.model_dump()[shape.list_name])


def read_dump_json(linked: Linked, shape: Shape) -> Any:
    dumped = json.loads(linked.parent.model_dump_json())
    return dumped_pks(dumped=dumped[shape.list_name])


def read_type_adapter(linked: Linked, shape: Shape) -> Any:
    dumped = TypeAdapter(type(linked.parent)).dump_python(linked.parent)
    return dumped_pks(dumped=dumped[shape.list_name])


def read_pickle(linked: Linked, shape: Shape) -> Any:
    return pks(getattr(pickle.loads(pickle.dumps(linked.parent)), shape.list_name))


def read_copy(linked: Linked, shape: Shape) -> Any:
    return pks(getattr(copy.copy(linked.parent), shape.list_name))


def read_deepcopy(linked: Linked, shape: Shape) -> Any:
    return pks(getattr(copy.deepcopy(linked.parent), shape.list_name))


def read_repr(linked: Linked, shape: Shape) -> Any:
    assert "to NoneType" not in repr(linked.parent)
    return pks(getattr(linked.parent, shape.list_name))


def read_dict(linked: Linked, shape: Shape) -> Any:
    return pks(dict(linked.parent)[shape.list_name])


def read_str(linked: Linked, shape: Shape) -> Any:
    assert "to NoneType" not in str(linked.parent)
    return pks(getattr(linked.parent, shape.list_name))


READS = {
    "len": read_len,
    "iter": read_iter,
    "getitem": read_getitem,
    "slice": read_slice,
    "contains": read_contains,
    "index": read_index,
    "model_dump": read_dump,
    "model_dump_json": read_dump_json,
    "type_adapter": read_type_adapter,
    "pickle": read_pickle,
    "copy": read_copy,
    "deepcopy": read_deepcopy,
    "repr": read_repr,
    "dict": read_dict,
    "str": read_str,
}


def expected(linked: Linked, read_name: str) -> Any:
    """
    :param linked: the parent and its children kept alive
    :type linked: Linked
    :param read_name: name of the read in ``READS``
    :type read_name: str
    :return: what the read gives when the list shows only the live children
    :rtype: Any
    """
    if read_name == "len":
        return len(linked.alive)
    return pks(linked.alive)


@pytest.mark.parametrize("read_name", READS)
@pytest.mark.parametrize("dead_name", DEAD_POSITIONS)
@pytest.mark.parametrize("shape_name", SHAPES)
def test_list_leaves_out_freed_children(
    shape_name: str, dead_name: str, read_name: str
) -> None:
    shape = SHAPES[shape_name]
    linked = linked_with_dead(shape=shape, dead=DEAD_POSITIONS[dead_name])
    assert READS[read_name](linked, shape) == expected(
        linked=linked, read_name=read_name
    )


def test_list_shows_a_child_linked_again_after_a_freed_one() -> None:
    album = Album(id=1)
    track = Track(id=1)
    track.album = album
    del track
    gc.collect()
    track = Track(id=1, name="again")
    track.album = album
    assert [listed.name for listed in album.tracks] == ["again"]


def test_list_drops_a_freed_child_after_another_moved_out() -> None:
    album = Album(id=1)
    moved, freed, kept = Track(id=1), Track(id=2), Track(id=3)
    for track in (moved, freed, kept):
        track.album = album
    moved.album = None
    del freed
    gc.collect()
    assert pks(album.tracks) == [3]


def test_list_drops_a_child_freed_while_another_moved_out_and_back() -> None:
    album = Album(id=1)
    moved, freed = Track(id=1), Track(id=2)
    moved.album = album
    freed.album = album
    moved.album = None
    del freed
    gc.collect()
    moved.album = album
    assert pks(album.tracks) == [1]


def test_copy_lists_children_weakly_for_itself() -> None:
    album = Album(id=1)
    track = Track(id=1)
    track.album = album
    copied = copy.copy(album)
    del track
    gc.collect()
    assert (len(album.tracks), len(copied.tracks)) == (0, 0)


def test_child_freed_after_its_parent_is_gone() -> None:
    album = Album(id=1)
    track = Track(id=1)
    track.album = album
    entry = list.__getitem__(album.tracks, 0)
    track.album = None
    album_ref = weakref.ref(album)
    del album
    gc.collect()
    assert album_ref() is None
    del track
    gc.collect()
    with pytest.raises(ReferenceError):
        entry.pk


def test_list_taken_before_a_child_was_freed_keeps_its_entry() -> None:
    album = Album(id=1)
    track = Track(id=1)
    track.album = album
    tracks = album.tracks
    del track
    gc.collect()
    with pytest.raises(ReferenceError):
        list(tracks)[0].pk
    assert len(album.tracks) == 0


class HandEdit(NamedTuple):
    """
    A hand edit putting an entry of another list into a list that holds two
    linked children.

    :param apply: puts the entry into the list
    :param kept: positions of the linked children left once the moved
        entry's model is freed
    """

    apply: Callable[[list, Any], None]
    kept: tuple[int, ...]


def hand_setitem(children: list, entry: Any) -> None:
    children[0] = entry


def hand_slice_assign(children: list, entry: Any) -> None:
    children[1:1] = [entry]


def hand_iadd(children: list, entry: Any) -> None:
    children += [entry]


HAND_EDITS = {
    "append": HandEdit(
        apply=lambda children, entry: children.append(entry), kept=(0, 1)
    ),
    "insert": HandEdit(
        apply=lambda children, entry: children.insert(0, entry), kept=(0, 1)
    ),
    "extend": HandEdit(
        apply=lambda children, entry: children.extend([entry]), kept=(0, 1)
    ),
    "iadd": HandEdit(apply=hand_iadd, kept=(0, 1)),
    "setitem": HandEdit(apply=hand_setitem, kept=(1,)),
    "slice_assign": HandEdit(apply=hand_slice_assign, kept=(0, 1)),
}

MOVE_SHAPES = ("reverse_fk", "m2m_declared_side")

LINKED_PARENTS: dict[str, Callable[[Any], list]] = {
    "reverse_fk": lambda child: [child.album],
    "m2m_declared_side": lambda child: list(child.posts),
}


@pytest.mark.parametrize("freed_before_edit", (False, True), ids=("live", "dead"))
@pytest.mark.parametrize("edit_name", HAND_EDITS)
@pytest.mark.parametrize("shape_name", MOVE_SHAPES)
def test_entry_moved_to_another_list_by_hand_leaves_it_when_freed(
    shape_name: str, edit_name: str, freed_before_edit: bool
) -> None:
    shape = SHAPES[shape_name]
    edit = HAND_EDITS[edit_name]
    source, target = shape.build_parent(), shape.build_parent()
    moved = shape.build_child(1)
    shape.link(moved, source)
    entry = list.__getitem__(getattr(source, shape.list_name), 0)
    kept = [shape.build_child(pk) for pk in (2, 3)]
    for child in kept:
        shape.link(child, target)
    if freed_before_edit:
        del moved
        gc.collect()
    edit.apply(getattr(target, shape.list_name), entry)
    del entry
    if not freed_before_edit:
        del moved
    gc.collect()
    alive = [kept[position].pk for position in edit.kept]
    dumped = TypeAdapter(type(target)).dump_python(target, mode="json")
    assert (
        pks(getattr(target, shape.list_name)),
        dumped_pks(dumped[shape.list_name]),
    ) == (
        alive,
        alive,
    )


def test_dead_entry_added_by_hand_to_a_detached_list_leaves_the_relation_alone() -> (
    None
):
    album, other = Album(id=1), Album(id=2)
    track = Track(id=1)
    track.album = album
    entry = list.__getitem__(album.tracks, 0)
    leaving, kept = Track(id=2), Track(id=3)
    leaving.album = other
    kept.album = other
    held = other.tracks
    leaving.album = None
    current = other.tracks
    del track
    gc.collect()
    held.append(entry)
    assert (other.tracks is current, pks(current)) == (True, [3])


def test_entry_added_by_hand_to_a_list_of_a_freed_owner_stays_as_given() -> None:
    album = Album(id=1)
    track = Track(id=1)
    track.album = album
    entry = list.__getitem__(album.tracks, 0)
    gone = Album(id=2)
    children = gone.tracks
    del gone
    gc.collect()
    children.append(entry)
    assert list.__getitem__(children, 0) is entry


def test_dead_entry_added_by_hand_to_a_list_of_a_freed_owner_stays_as_given() -> None:
    album = Album(id=1)
    track = Track(id=1)
    track.album = album
    entry = list.__getitem__(album.tracks, 0)
    gone = Album(id=2)
    children = gone.tracks
    del gone, track
    gc.collect()
    children.append(entry)
    assert list.__getitem__(children, 0) is entry


@pytest.mark.parametrize("shape_name", MOVE_SHAPES)
def test_rows_listed_through_one_instance_leave_with_it(shape_name: str) -> None:
    # documented limitation: the parent lists the row through its first
    # instance only, so freeing it leaves the second instance's link
    # one-sided
    shape = SHAPES[shape_name]
    parent = shape.build_parent()
    child = shape.build_child(1)
    shape.link(child, parent)
    same_row = shape.build_child(1)
    shape.link(same_row, parent)
    del child
    gc.collect()
    assert (
        list(getattr(parent, shape.list_name)),
        [listed is parent for listed in LINKED_PARENTS[shape_name](same_row)],
    ) == ([], [True])


@pytest.mark.asyncio
async def test_list_taken_before_a_child_was_freed_loads_from_the_database() -> None:
    async with zoo_config.database:
        async with zoo_config.database.transaction(force_rollback=True):
            album = await Album.objects.create(id=1)
            await Track.objects.create(id=1, album=album)
            track = Track(id=2)
            track.album = album
            tracks = album.tracks
            del track
            gc.collect()
            assert pks(await tracks.all()) == [1]


def test_one_to_one_parent_changes_pk_after_its_child_is_freed() -> None:
    person = Person(id=1)
    passport = Passport(id=1)
    passport.holder = person
    del passport
    gc.collect()
    person.id = 5
    assert (person.id, person.passport) == (5, None)


def test_freed_children_need_no_gc() -> None:
    gc.disable()
    try:
        album = Album(id=1)
        tracks = [Track(id=pk) for pk in range(1, CHILDREN + 1)]
        for track in tracks:
            track.album = album
            track.album = album
        assert {weakref.getweakrefcount(track) for track in tracks} == {2}
        refs = [weakref.ref(track) for track in tracks]
        album_ref = weakref.ref(album)
        del tracks, track
        assert [ref() for ref in refs] == [None] * CHILDREN
        assert len(album.tracks) == 0
        del album
        assert album_ref() is None
    finally:
        gc.enable()


# the routes only serialize models held by the test and never query the
# database, so the app has no lifespan connecting to it
app = FastAPI()
HELD: dict[str, Linked] = {}


@app.get("/album", response_model=Album)
async def get_album() -> ormar.Model:
    return HELD["linked"].parent


@app.get("/post", response_model=Post)
async def get_post() -> ormar.Model:
    return HELD["linked"].parent


@pytest.mark.asyncio
@pytest.mark.parametrize("dead_name", DEAD_POSITIONS)
@pytest.mark.parametrize(
    "shape_name, path", [("reverse_fk", "/album"), ("m2m_declared_side", "/post")]
)
async def test_fastapi_response_leaves_out_freed_children(
    shape_name: str, path: str, dead_name: str
) -> None:
    shape = SHAPES[shape_name]
    linked = linked_with_dead(shape=shape, dead=DEAD_POSITIONS[dead_name])
    HELD["linked"] = linked
    transport = ASGITransport(app=app)
    client = AsyncClient(transport=transport, base_url="http://testserver")
    async with client:
        response = await client.get(path)
    HELD.clear()
    dumped = response.json()[shape.list_name]
    assert dumped_pks(dumped=dumped) == pks(linked.alive)


PASSED: dict[str, ormar.Model] = {}


@app.get("/passed", response_model=Union[Album, Post, Tag, Person])
async def get_passed() -> ormar.Model:
    return PASSED["parent"]


def passed_to_setattr(cls: Any, name: str, entry: Any) -> ormar.Model:
    parent = cls(id=2)
    setattr(parent, name, [entry])
    return parent


PASS_PATHS: dict[str, Callable[[Any, str, Any], ormar.Model]] = {
    "init": lambda cls, name, entry: cls(id=2, **{name: [entry]}),
    "setattr": passed_to_setattr,
    "model_construct": lambda cls, name, entry: cls.model_construct(
        id=2, **{name: [entry]}
    ),
    "model_validate": lambda cls, name, entry: cls.model_validate(
        {"id": 2, name: [entry]}
    ),
    "update_from_dict": lambda cls, name, entry: cls(id=2).update_from_dict(
        {name: [entry]}
    ),
    "model_copy": lambda cls, name, entry: cls(id=2).model_copy(update={name: [entry]}),
}


async def first_read_attribute(parent: ormar.Model, name: str) -> Any:
    value = getattr(parent, name)
    return list(value) if isinstance(value, list) else value


async def first_read_model_dump(parent: ormar.Model, name: str) -> Any:
    return parent.model_dump()[name]


async def first_read_type_adapter(parent: ormar.Model, name: str) -> Any:
    return TypeAdapter(type(parent)).dump_python(parent, mode="json")[name]


async def first_read_fastapi(parent: ormar.Model, name: str) -> Any:
    PASSED["parent"] = parent
    transport = ASGITransport(app=app)
    client = AsyncClient(transport=transport, base_url="http://testserver")
    async with client:
        response = await client.get("/passed")
    PASSED.clear()
    return response.json()[name]


# each read is the first one after the child is freed: a read of the relation
# drops the dead entry, which would hide a dump that cannot do it itself
FIRST_READS: dict[str, Callable[[ormar.Model, str], Awaitable[Any]]] = {
    "attribute": first_read_attribute,
    "model_dump": first_read_model_dump,
    "type_adapter": first_read_type_adapter,
    "fastapi": first_read_fastapi,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("read_name", FIRST_READS)
@pytest.mark.parametrize("path_name", PASS_PATHS)
@pytest.mark.parametrize(
    "shape_name", ("reverse_fk", "m2m_declared_side", "m2m_reverse_side")
)
async def test_entry_of_another_list_passed_to_a_relation_leaves_it_when_freed(
    shape_name: str, path_name: str, read_name: str
) -> None:
    shape = SHAPES[shape_name]
    source = shape.build_parent()
    child = shape.build_child(1)
    shape.link(child, source)
    entry = list.__getitem__(getattr(source, shape.list_name), 0)
    parent = PASS_PATHS[path_name](type(source), shape.list_name, entry)
    del child, entry
    gc.collect()
    assert await FIRST_READS[read_name](parent, shape.list_name) == []


def one_to_one_linked() -> tuple[ormar.Model, ormar.Model]:
    person = Person(id=1)
    passport = Passport(id=1)
    passport.holder = person
    return person, passport


def one_to_one_passed() -> tuple[ormar.Model, ormar.Model]:
    person, passport = one_to_one_linked()
    other = Person(id=2)
    other.passport = person.passport
    return other, passport


ONE_TO_ONE_SOURCES = {"linked": one_to_one_linked, "passed": one_to_one_passed}


@pytest.mark.asyncio
@pytest.mark.parametrize("read_name", FIRST_READS)
@pytest.mark.parametrize("source_name", ONE_TO_ONE_SOURCES)
async def test_one_to_one_parent_serializes_none_after_its_child_is_freed(
    source_name: str, read_name: str
) -> None:
    person, passport = ONE_TO_ONE_SOURCES[source_name]()
    del passport
    gc.collect()
    assert await FIRST_READS[read_name](person, "passport") is None


@pytest.mark.asyncio
@pytest.mark.parametrize("dead_name", DEAD_POSITIONS)
@pytest.mark.parametrize("shape_name", SHAPES)
async def test_save_related_saves_live_children(
    shape_name: str, dead_name: str
) -> None:
    shape = SHAPES[shape_name]
    linked = linked_with_dead(shape=shape, dead=DEAD_POSITIONS[dead_name])
    async with zoo_config.database:
        async with zoo_config.database.transaction(force_rollback=True):
            await linked.parent.save()
            await linked.parent.save_related(follow=True, save_all=True)
            listed = await getattr(linked.parent, shape.list_name).all()
            assert sorted(pks(listed)) == pks(linked.alive)
