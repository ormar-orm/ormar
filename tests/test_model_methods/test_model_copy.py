import copy
import gc
import pickle
from typing import Any, Callable, Optional, Protocol

import pydantic
import pytest
import pytest_asyncio

import ormar
from ormar.relations.relation_proxy import RelationProxy
from ormar.relations.utils import referent
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_notes")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Tree(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_trees")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    code: str = ormar.String(max_length=10, unique=True)


class Branch(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_branches")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    tree: Optional[Tree] = ormar.ForeignKey(
        Tree, related_name="branches", ondelete="CASCADE"
    )


class Leaf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_leaves")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    tree: Optional[Tree] = ormar.ForeignKey(
        Tree, to_field="code", related_name="leaves"
    )


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_tags")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class PostTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_posts_tags")

    id: int = ormar.Integer(primary_key=True)
    sort_order: Optional[int] = ormar.Integer(nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_posts")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    tags = ormar.ManyToMany(Tag, through=PostTag)


class Owner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_owners")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Passport(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_passports")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    owner: Optional[Owner] = ormar.OneToOne(Owner, related_name="passport")


class Cached(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="copy_cached")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    _cache: dict = pydantic.PrivateAttr(default_factory=dict)


create_test_database = init_tests(base_ormar_config)

MODELS = (Branch, Leaf, PostTag, Post, Tag, Passport, Owner, Tree, Note, Cached)


@pytest_asyncio.fixture(autouse=True)
async def clean():
    async with base_ormar_config.database:
        for model in MODELS:
            await model.objects.delete(each=True)
        yield


class Copier(Protocol):
    """Makes a copy of a model."""

    def __call__(self, model: ormar.Model) -> ormar.Model: ...


def copy_with_update(model: ormar.Model) -> ormar.Model:
    """Returns a shallow copy of a model with a new name given in ``update``."""
    return model.model_copy(update={"name": "copied"})


COPIES: dict[str, Copier] = {
    "shallow": lambda model: model.model_copy(),
    "deep": lambda model: model.model_copy(deep=True),
    "update": copy_with_update,
}
SHALLOW_COPIES = ("shallow", "update")


async def no_relations() -> tuple[ormar.Model, str]:
    """A loaded model without relations."""
    note = await Note.objects.create(name="note")
    return await Note.objects.get(id=note.id), ""


async def fk_set() -> tuple[ormar.Model, str]:
    """A loaded child with its parent key set, parent not loaded."""
    tree = await Tree.objects.create(name="oak", code="oak")
    branch = await Branch.objects.create(name="branch", tree=tree)
    return await Branch.objects.get(id=branch.id), "tree"


async def fk_unset() -> tuple[ormar.Model, str]:
    """A loaded child without a parent."""
    branch = await Branch.objects.create(name="branch")
    return await Branch.objects.get(id=branch.id), "tree"


async def reverse_relation() -> tuple[ormar.Model, str]:
    """A parent loaded with its children."""
    tree = await Tree.objects.create(name="oak", code="oak")
    await Branch.objects.create(name="first", tree=tree)
    await Branch.objects.create(name="second", tree=tree)
    return await Tree.objects.select_related("branches").get(id=tree.id), "branches"


async def many_to_many() -> tuple[ormar.Model, str]:
    """A model loaded with its many to many related models."""
    post = await Post.objects.create(name="post")
    for name in ("news", "tech"):
        await post.tags.add(await Tag.objects.create(name=name), sort_order=1)
    return await Post.objects.select_related("tags").get(id=post.id), "tags"


async def select_related() -> tuple[ormar.Model, str]:
    """A child loaded with its parent."""
    tree = await Tree.objects.create(name="oak", code="oak")
    branch = await Branch.objects.create(name="branch", tree=tree)
    return await Branch.objects.select_related("tree").get(id=branch.id), "tree"


async def to_field() -> tuple[ormar.Model, str]:
    """A child loaded with a parent related by a non-pk field."""
    tree = await Tree.objects.create(name="oak", code="oak")
    leaf = await Leaf.objects.create(name="leaf", tree=tree)
    return await Leaf.objects.select_related("tree").get(id=leaf.id), "tree"


# each shape returns its model and the name of the relation it holds
SHAPES: dict[str, Callable[[], Any]] = {
    "no_relations": no_relations,
    "fk_set": fk_set,
    "fk_unset": fk_unset,
    "reverse_relation": reverse_relation,
    "many_to_many": many_to_many,
    "select_related": select_related,
    "to_field": to_field,
}


def related_models(model: ormar.Model) -> list[ormar.Model]:
    """Returns the models held by the relations of a model, without proxies."""
    held: list[ormar.Model] = []
    for name in model.extract_related_names() | model.extract_through_names():
        value = getattr(model, name)
        values = value if isinstance(value, list) else [value]
        held.extend(referent(value=item) for item in values if item is not None)
    return held


def reachable_models(model: ormar.Model) -> dict[int, ormar.Model]:
    """Returns every model reachable through relations, by id."""
    found = {id(model): model}
    pending = [model]
    while pending:
        for related in related_models(model=pending.pop()):
            if id(related) not in found:
                found[id(related)] = related
                pending.append(related)
    return found


def relation_state(model: ormar.Model) -> dict[int, tuple[Any, list[int]]]:
    """
    Returns the dump and the ids of the held related models of every model
    reachable from a model.
    """
    return {
        model_id: (
            reached.model_dump(),
            [id(related) for related in related_models(model=reached)],
        )
        for model_id, reached in reachable_models(model=model).items()
    }


def expected_dump(original: ormar.Model, copy_name: str) -> dict[str, Any]:
    """Returns the dump a copy made with ``copy_name`` is expected to have."""
    dump = original.model_dump()
    if copy_name == "update":
        dump["name"] = "copied"
    return dump


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("copy_name", COPIES)
async def test_copy_dumps_like_original(copy_name: str, shape: str) -> None:
    async with base_ormar_config.database:
        original, relation = await SHAPES[shape]()
        copied = COPIES[copy_name](model=original)
        assert copied.model_dump() == expected_dump(
            original=original, copy_name=copy_name
        )
        if relation:
            copied_related = getattr(copied, relation)
            original_related = getattr(original, relation)
            assert copied_related == original_related


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("copy_name", COPIES)
async def test_copy_leaves_original_unchanged(copy_name: str, shape: str) -> None:
    async with base_ormar_config.database:
        original, _ = await SHAPES[shape]()
        before = relation_state(model=original)
        copied = COPIES[copy_name](model=original)
        copied.model_dump()
        assert relation_state(model=original) == before
        assert id(copied) not in reachable_models(model=original)


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
async def test_deep_copy_shares_no_models(shape: str) -> None:
    async with base_ormar_config.database:
        original, _ = await SHAPES[shape]()
        copied = original.model_copy(deep=True)
        copied_models = reachable_models(model=copied)
        original_models = reachable_models(model=original)
        assert not copied_models.keys() & original_models.keys()
        assert len(copied_models) == len(original_models)


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("copy_name", SHALLOW_COPIES)
async def test_shallow_copy_shares_related_models(copy_name: str, shape: str) -> None:
    async with base_ormar_config.database:
        original, _ = await SHAPES[shape]()
        copied = COPIES[copy_name](model=original)
        assert [id(model) for model in related_models(model=copied)] == [
            id(model) for model in related_models(model=original)
        ]


async def save_copy(copied: ormar.Model) -> None:
    """Saves a copy as a new row."""
    copied.id = None
    if isinstance(copied, Tree):
        copied.code = "new"
    await copied.save()
    assert await type(copied).objects.count() == 2


async def update_copy(copied: ormar.Model) -> None:
    """Updates the row of a copy."""
    copied.name = "updated"
    await copied.update()
    assert (await type(copied).objects.get()).name == "updated"


async def load_copy(copied: ormar.Model) -> None:
    """Reloads a copy from its row."""
    await type(copied).objects.update(each=True, name="changed")
    await copied.load()
    assert copied.name == "changed"


async def delete_copy(copied: ormar.Model) -> None:
    """Deletes the row of a copy."""
    await copied.delete()
    assert await type(copied).objects.count() == 0


OPERATIONS = {
    "save": save_copy,
    "update": update_copy,
    "load": load_copy,
    "delete": delete_copy,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", OPERATIONS)
@pytest.mark.parametrize("shape", SHAPES)
@pytest.mark.parametrize("copy_name", COPIES)
async def test_copy_writes_to_database(
    copy_name: str, shape: str, operation: str
) -> None:
    async with base_ormar_config.database:
        original, _ = await SHAPES[shape]()
        before = relation_state(model=original)
        copied = COPIES[copy_name](model=original)
        assert copied.persisted
        await OPERATIONS[operation](copied=copied)
        assert relation_state(model=original) == before


def test_copy_copy_is_a_shallow_copy() -> None:
    tree = Tree(id=1, name="oak", code="oak")
    branch = Branch(id=1, name="b", tree=tree)
    copied = copy.copy(branch)
    assert copied.tree is tree
    assert copied.model_dump() == branch.model_dump()


def test_copy_deepcopy_relates_copies_to_each_other() -> None:
    tree = Tree(id=1, name="oak", code="oak", branches=[{"id": 1, "name": "a"}])
    copied = copy.deepcopy(tree)
    assert copied.branches[0].tree is copied
    assert copied.branches[0] is not tree.branches[0]
    assert copied.model_dump() == tree.model_dump()


def test_deep_copy_keeps_models_held_weakly_by_original() -> None:
    tree = Tree(id=1, name="oak", code="oak")
    branches = [Branch(id=index, name="b", tree=tree) for index in (1, 2)]
    copied = branches[0].model_copy(deep=True)
    gc.collect()
    assert copied.tree is not None
    assert [branch.id for branch in copied.tree.branches] == [1, 2]
    assert copied.tree.branches[0] is copied


@pytest.mark.parametrize("copy_name", COPIES)
def test_copy_skips_related_models_that_no_longer_exist(copy_name: str) -> None:
    tree = Tree(id=1, name="oak", code="oak")
    owner = Owner(id=1, name="owner")
    Branch(id=1, name="b", tree=tree)
    Passport(id=1, name="p", owner=owner)
    gc.collect()
    assert COPIES[copy_name](model=tree).branches == []
    assert COPIES[copy_name](model=owner).passport is None


def test_copy_update_assigns_relation() -> None:
    tree = Tree(id=1, name="oak", code="oak")
    other = Tree(id=2, name="elm", code="elm")
    branch = Branch(id=1, name="b", tree=tree)
    copied = branch.model_copy(update={"tree": other})
    assert copied.tree is other
    assert [referent(value=item) for item in other.branches] == [copied]
    assert branch.tree is tree
    assert referent(value=tree.branches[0]) is branch


def test_copy_update_validates_values() -> None:
    with pytest.raises(pydantic.ValidationError):
        Note(id=1, name="note").model_copy(update={"name": 1})


def test_deep_copy_update_assigns_to_copy() -> None:
    tree = Tree(id=1, name="oak", code="oak")
    branch = Branch(id=1, name="b", tree=tree)
    copied = branch.model_copy(update={"id": 5}, deep=True)
    assert copied.id == 5
    assert copied.tree is not None
    assert copied.tree is not tree
    assert copied.tree.branches[0] is copied


def test_key_change_on_copy_keeps_original_in_relation() -> None:
    tree = Tree(id=1, name="oak", code="oak")
    branch = Branch(id=1, name="b", tree=tree)
    branch.model_copy().id = 7
    assert tree.branches.index(branch) == 0


async def listed_branches(count: int, loaded: str) -> tuple[Tree, list[Branch]]:
    """
    Returns a tree and its ``count`` branches, listed in ``tree.branches``:
    built in memory, loaded from the tree (``select_related("branches")``)
    or loaded from the branches (``select_related("tree")``).
    """
    if loaded == "in_memory":
        tree = Tree(id=1, name="oak", code="oak")
        branches = [
            Branch(id=index, name="b", tree=tree) for index in range(1, count + 1)
        ]
        return tree, branches
    tree = await Tree.objects.create(name="oak", code="oak")
    for index in range(count):
        await Branch.objects.create(id=index + 1, name="b", tree=tree)
    if loaded == "from_parent":
        tree = await Tree.objects.select_related("branches").get(id=tree.id)
        return tree, list(tree.branches)
    branches = await Branch.objects.select_related("tree").order_by("id").all()
    parent = branches[0].tree
    assert parent is not None
    return parent, branches


@pytest.mark.asyncio
@pytest.mark.parametrize("loaded", ["in_memory", "from_parent", "from_children"])
@pytest.mark.parametrize(
    ("count", "deleted"), [(2, 0), (2, 1), (3, 0), (3, 1)], ids=str
)
async def test_key_change_after_del_keeps_model_in_relation(
    count: int, deleted: int, loaded: str
) -> None:
    async with base_ormar_config.database:
        tree, branches = await listed_branches(count=count, loaded=loaded)
        del tree.branches[deleted]
        listed = [branch for index, branch in enumerate(branches) if index != deleted]
        old_keys = [branch.id for branch in listed]
        for branch in listed:
            branch.id += 100
        assert all(branch in tree.branches for branch in listed)
        assert [tree.branches.index(branch) for branch in listed] == list(
            range(len(listed))
        )
        assert not any(Branch(id=key, name="b") in tree.branches for key in old_keys)


def test_key_change_skips_relations_not_listing_the_model(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scans: list[RelationProxy] = []
    find_by_identity = RelationProxy._find_by_identity

    def counting_find(self: RelationProxy, item: Any) -> Optional[int]:
        scans.append(self)
        return find_by_identity(self, item=item)

    monkeypatch.setattr(RelationProxy, "_find_by_identity", counting_find)
    tree = Tree(id=1, name="oak", code="oak")
    leaves = [Leaf(id=index, name="l", tree=tree) for index in range(1, 51)]
    branch = Branch(id=1, name="b", tree=tree)
    unsaved = Branch(name="new", tree=tree)
    branch.id = 2
    unsaved.name = "renamed"
    assert scans == []
    assert branch in tree.branches
    assert unsaved in tree.branches
    assert len(tree.leaves) == len(leaves)
    del tree.branches[0]
    unsaved.name = "again"
    assert scans == []
    assert tree.branches.index(unsaved) == 0
    copied = unsaved.model_copy()
    copied.name = "copied"
    assert scans == [tree.branches]
    assert tree.branches.index(unsaved) == 0


async def tree_with_branch() -> tuple[Tree, Branch]:
    """Returns a tree loaded with its two branches, and its first branch."""
    tree = await Tree.objects.create(name="oak", code="oak")
    await Branch.objects.create(name="first", tree=tree)
    await Branch.objects.create(name="second", tree=tree)
    loaded = await Tree.objects.select_related("branches").get(id=tree.id)
    return loaded, loaded.branches[0]


@pytest.mark.asyncio
async def test_remove_through_deep_copy_keeps_original() -> None:
    async with base_ormar_config.database:
        tree, branch = await tree_with_branch()
        copied = tree.model_copy(deep=True)
        copied_branch = copied.branches[0]
        await copied.branches.remove(copied_branch, keep_reversed=True)
        assert copied_branch.tree is None
        assert [item.name for item in tree.branches] == ["first", "second"]
        assert referent(value=branch.tree) is tree


@pytest.mark.parametrize("deep", [False, True], ids=["shallow", "deep"])
def test_copy_keeps_private_attributes(deep: bool) -> None:
    cached = Cached(id=1, name="cached")
    cached._cache["key"] = [1]
    copied = cached.model_copy(deep=deep)
    assert copied._cache == {"key": [1]}
    assert (copied._cache["key"] is cached._cache["key"]) is not deep


@pytest.mark.parametrize(
    "copier",
    [pytest.param(copy.copy, id="copy"), pytest.param(copy.deepcopy, id="deepcopy")],
)
def test_relation_proxy_copies_to_list(copier: Callable) -> None:
    tree = Tree(id=1, name="oak", code="oak", branches=[{"id": 1, "name": "a"}])
    Branch(id=2, name="gone", tree=tree)
    gc.collect()
    copied = copier(tree.branches)
    assert type(copied) is list
    assert [branch.id for branch in copied] == [1]


def test_relation_proxy_does_not_delegate_private_names() -> None:
    proxy = RelationProxy.__new__(RelationProxy)
    assert not hasattr(proxy, "_queryset_proxy")
    assert not hasattr(proxy, "__setstate__")


BUILT_WITHOUT_INIT: dict[str, Callable[[], ormar.Model]] = {
    "unpickled": lambda: pickle.loads(
        pickle.dumps(Branch(id=1, name="b", tree=Tree(id=1, name="oak", code="oak")))
    ),
    "constructed": lambda: Branch.model_construct(id=1, name="b"),
}
ALL_COPIES: dict[str, Copier] = {
    **COPIES,
    "copy.copy": lambda model: copy.copy(model),
    "copy.deepcopy": lambda model: copy.deepcopy(model),
}


@pytest.mark.parametrize("built", BUILT_WITHOUT_INIT)
@pytest.mark.parametrize("copy_name", ALL_COPIES)
def test_copy_of_model_built_without_init(copy_name: str, built: str) -> None:
    original = BUILT_WITHOUT_INIT[built]()
    copied = ALL_COPIES[copy_name](model=original)
    expected = original.model_dump()
    if copy_name == "update":
        expected["name"] = "copied"
    assert copied.model_dump() == expected
