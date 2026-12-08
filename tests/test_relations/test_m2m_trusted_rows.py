import pickle
from typing import ForwardRef, Optional

import pytest
import pytest_asyncio

import ormar
from tests import cross_check
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="trusted_m2m_tags")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class PostTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="trusted_m2m_posts_tags")

    id: int = ormar.Integer(primary_key=True)
    sort: Optional[int] = ormar.Integer(nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="trusted_m2m_posts")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    tags: Optional[list[Tag]] = ormar.ManyToMany(Tag, through=PostTag)


NodeRef = ForwardRef("Node")


class Node(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="trusted_m2m_nodes")

    id: int = ormar.Integer(primary_key=True)
    level: int = ormar.Integer()
    parent: Optional[NodeRef] = ormar.ForeignKey(  # type: ignore
        NodeRef, related_name="children", nullable=True
    )
    links: Optional[list[NodeRef]] = ormar.ManyToMany(  # type: ignore
        NodeRef, related_name="linked_from"
    )


Node.update_forward_refs()


class EarlyTarget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tm2m_early")

    id: int = ormar.Integer(primary_key=True)


EARLY_THROUGH_NAMES = set(EarlyTarget.extract_through_names())
EARLY_TRUSTED = EarlyTarget.trusted_row_construction()


class LateOwner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tm2m_late")

    id: int = ormar.Integer(primary_key=True)
    targets: Optional[list[EarlyTarget]] = ormar.ManyToMany(EarlyTarget)


FwdTargetRef = ForwardRef("FwdTarget")


class FwdOwner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tm2m_fwd_owners")

    id: int = ormar.Integer(primary_key=True)
    targets: Optional[list[FwdTargetRef]] = ormar.ManyToMany(  # type: ignore
        FwdTargetRef, related_name="owners"
    )


FWD_OWNER_THROUGH_NAMES = set(FwdOwner.extract_through_names())
FWD_OWNER_TRUSTED = FwdOwner.trusted_row_construction()


class FwdTarget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tm2m_fwd_targets")

    id: int = ormar.Integer(primary_key=True)


FwdOwner.update_forward_refs()

LinkRef = ForwardRef("Linked")


class Linked(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tm2m_linked")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    links: Optional[list[LinkRef]] = ormar.ManyToMany(  # type: ignore
        LinkRef,
        related_name="linked_from",
        through_relation_name="source_id",
        through_reverse_relation_name="target_id",
    )


Linked.update_forward_refs()


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tm2m_labels")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class LabeledBase(ormar.Model):
    ormar_config = base_ormar_config.copy(abstract=True)

    id: int = ormar.Integer(primary_key=True)
    labels: Optional[list[Label]] = ormar.ManyToMany(Label, related_name="labeled")


class Article(LabeledBase):
    ormar_config = base_ormar_config.copy(tablename="tm2m_articles")

    name: str = ormar.String(max_length=100)


class Bundle(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="tm2m_bundles")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    tags: Optional[list[Tag]] = ormar.ManyToMany(Tag, related_name="bundles")
    labels: Optional[list[Label]] = ormar.ManyToMany(Label, related_name="bundles")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def connected():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


class ConstructCounter:
    def __init__(self, original):
        self.original = original
        self.calls = 0

    def __call__(self, *args, **kwargs):
        self.calls += 1
        return self.original(*args, **kwargs)


def count_validated_builds(monkeypatch, *models):
    monkeypatch.setattr(cross_check, "ENABLED", False)
    counters = []
    for model in models:
        counter = ConstructCounter(model._construct_with_excluded)
        monkeypatch.setattr(model, "_construct_with_excluded", counter)
        counters.append(counter)
    return counters


def test_models_with_many_to_many_are_trusted():
    assert Post.extract_through_names() == {"posttag"}
    assert Tag.extract_through_names() == {"posttag", "bundletag"}
    assert Bundle.extract_through_names() == {"bundletag", "bundlelabel"}
    for model in (Post, Tag, Node, PostTag, Linked, Label, Article, Bundle):
        assert model.trusted_row_construction() is True, model.__name__
        assert model.flat_row_model() is False, model.__name__


def test_many_to_many_defined_later_refreshes_through_names():
    assert EARLY_THROUGH_NAMES == set() and EARLY_TRUSTED is True
    assert EarlyTarget.extract_through_names() == {"lateownerearlytarget"}
    assert EarlyTarget.trusted_row_construction() is True
    built = EarlyTarget(id=1, lateownerearlytarget={"id": 2})
    assert built.lateownerearlytarget.id == 2


def test_through_names_are_not_excluded_row_fields():
    excludable = Post.objects.fields(["id", "title"])._excludable
    assert Post.get_names_to_exclude(excludable=excludable, alias="") == set()


def test_trusted_build_with_through_value_equals_init_build():
    # rows are built this way only after the model passed this check
    assert Tag.trusted_row_construction() is True
    post = Post(id=1, title="p")
    values = {"id": 2, "name": "t", "posttag": PostTag(id=3, sort=4)}
    trusted = Tag._construct_from_row(excluded=frozenset(), values=dict(values))
    built = Tag._construct_with_excluded(excluded=frozenset(), **dict(values))
    for tag in (trusted, built):
        assert tag.posttag.sort == 4
        assert tag.__pydantic_fields_set__ == {"id", "name"}
        tag.posts.append(post)
    assert trusted.__dict__ == built.__dict__
    assert trusted.model_dump() == built.model_dump()
    without_through = Tag._construct_from_row(
        excluded=frozenset(), values={"id": 5, "name": "n"}
    )
    assert without_through.posttag is None


@pytest.mark.asyncio
async def test_rows_with_unloaded_many_to_many_skip_init(connected, monkeypatch):
    first = await Post.objects.create(title="first")
    await Post.objects.create(title="second")
    tag = await Tag.objects.create(name="tag")
    await first.tags.add(tag, sort=7)

    (post_counter,) = count_validated_builds(monkeypatch, Post)
    posts = await Post.objects.order_by("id").all()
    assert post_counter.calls == 0
    assert [post.title for post in posts] == ["first", "second"]
    assert all(post.saved for post in posts)
    assert posts[0].tags == [] and posts[0].posttag is None
    Post._construct_with_excluded(frozenset(), id=9, title="counted")
    assert post_counter.calls == 1

    loaded = await posts[0].tags.all()
    assert [t.name for t in loaded] == ["tag"]
    assert loaded[0].posttag.sort == 7
    assert posts[0].tags[0] == loaded[0]

    await posts[1].tags.add(loaded[0], sort=8)
    reloaded = await Post.objects.select_related("tags").order_by("id").all()
    assert [[t.name for t in p.tags] for p in reloaded] == [["tag"], ["tag"]]
    assert [p.tags[0].posttag.sort for p in reloaded] == [7, 8]

    prefetched = await Post.objects.prefetch_related("tags").order_by("id").all()
    assert [[t.name for t in p.tags] for p in prefetched] == [["tag"], ["tag"]]

    from_tag = await Tag.objects.select_related("posts").get()
    assert sorted(p.title for p in from_tag.posts) == ["first", "second"]


@pytest.mark.asyncio
async def test_queryset_proxy_rows_register_through_model(connected, monkeypatch):
    post = await Post.objects.create(title="post")
    for sort, name in enumerate(("a", "b")):
        await post.tags.add(await Tag.objects.create(name=name), sort=sort)
    post = await Post.objects.get()

    (tag_counter,) = count_validated_builds(monkeypatch, Tag)
    tags = await post.tags.order_by("name").all()
    assert tag_counter.calls == 0
    assert [(t.name, t.posttag.sort) for t in tags] == [("a", 0), ("b", 1)]
    assert [t.posts[0] for t in tags] == [post, post]

    await post.tags.remove(tags[0])
    assert [t.name for t in await post.tags.all()] == ["b"]


@pytest.mark.asyncio
async def test_loaded_rows_dump_pickle_and_compare(connected):
    post = await Post.objects.create(title="post")
    await post.tags.add(await Tag.objects.create(name="t"))

    loaded = await Post.objects.get()
    assert loaded == post and hash(loaded) == hash(post)
    assert loaded.model_dump() == {"id": post.id, "title": "post", "tags": []}
    restored = pickle.loads(pickle.dumps(loaded))
    assert restored.model_dump() == loaded.model_dump()
    assert [t.name for t in await restored.tags.all()] == ["t"]

    await loaded.load_all()
    assert loaded.model_dump(exclude_through_models=True) == {
        "id": post.id,
        "title": "post",
        "tags": [{"id": post.tags[0].id, "name": "t", "bundles": []}],
    }

    partial = await Post.objects.fields(["id", "title"]).get()
    assert partial.title == "post" and "posttag" not in partial.__dict__


@pytest.mark.asyncio
async def test_self_referencing_many_to_many_rows(connected, monkeypatch):
    root = await Node.objects.create(level=0)
    child = await Node.objects.create(level=1, parent=root)
    await root.links.add(child)

    (node_counter,) = count_validated_builds(monkeypatch, Node)
    nodes = await Node.objects.order_by("id").all()
    assert node_counter.calls == 0
    loaded_root, loaded_child = nodes
    assert loaded_child.parent.id == root.id and loaded_root.parent is None
    assert loaded_root.links == [] and loaded_child.linked_from == []

    assert [n.id for n in await loaded_root.links.all()] == [child.id]
    assert [n.id for n in await loaded_child.linked_from.all()] == [root.id]

    with_links = await Node.objects.select_related(["links", "children"]).get(
        id=root.id
    )
    assert [n.id for n in with_links.links] == [child.id]
    assert [n.id for n in with_links.children] == [child.id]


def validated_rows(monkeypatch, *models):
    """Make loaded rows of the models go through ``__init__`` and validation."""
    for model in models:
        model.trusted_row_construction()
        monkeypatch.setattr(model, "_trusted_rows", False)


def snapshot(models):
    """State of loaded models, with their through models, to compare paths."""
    return [
        (
            model.__dict__.copy(),
            set(model.__pydantic_fields_set__),
            {
                name: getattr(model, name) and getattr(model, name).model_dump()
                for name in type(model).extract_through_names()
            },
        )
        for model in models
    ]


async def load_both_ways(monkeypatch, models, query):
    """Run ``query`` on the fast path, then with validated rows."""
    fast = snapshot(await query())
    with monkeypatch.context() as patch:
        validated_rows(patch, *models)
        validated = snapshot(await query())
    assert fast == validated
    return fast


def test_forward_ref_owner_refreshes_through_names():
    assert FWD_OWNER_THROUGH_NAMES == set() and FWD_OWNER_TRUSTED is True
    assert FwdOwner.extract_through_names() == {"fwdownerfwdtarget"}
    assert FwdOwner.trusted_row_construction() is True
    assert FwdOwner._row_through_names == ("fwdownerfwdtarget",)


@pytest.mark.asyncio
async def test_forward_ref_owner_rows_get_through_model(connected):
    owner = await FwdOwner.objects.create()
    await owner.targets.add(await FwdTarget.objects.create())
    target = await FwdTarget.objects.get()
    (loaded,) = await target.owners.all()
    assert loaded.fwdownerfwdtarget is not None
    assert "fwdownerfwdtarget" not in loaded.__pydantic_fields_set__


@pytest.mark.asyncio
async def test_custom_through_relation_names_on_self_reference(connected, monkeypatch):
    first = await Linked.objects.create(name="first")
    second = await Linked.objects.create(name="second")
    await first.links.add(second)
    through = Linked.ormar_config.model_fields["links"].through
    assert {"source_id", "target_id"} <= set(through.ormar_config.model_fields)

    (counter,) = count_validated_builds(monkeypatch, Linked)
    first, second = await Linked.objects.order_by("id").all()
    assert counter.calls == 0
    assert [n.name for n in await first.links.all()] == ["second"]
    assert [n.name for n in await second.linked_from.all()] == ["first"]
    assert first.links[0].linkedlinked is not None


@pytest.mark.asyncio
async def test_inherited_and_several_many_to_many_relations(connected, monkeypatch):
    label = await Label.objects.create(name="label")
    tag = await Tag.objects.create(name="tag")
    article = await Article.objects.create(name="article")
    bundle = await Bundle.objects.create(name="bundle")
    await article.labels.add(label)
    await bundle.labels.add(label)
    await bundle.tags.add(tag)

    counters = count_validated_builds(monkeypatch, Article, Bundle, Label)
    article = await Article.objects.get()
    bundle = await Bundle.objects.get()
    assert [c.calls for c in counters] == [0, 0, 0]
    assert [x.name for x in await article.labels.all()] == ["label"]
    assert [x.name for x in await bundle.labels.all()] == ["label"]
    assert [x.name for x in await bundle.tags.all()] == ["tag"]
    assert [c.calls for c in counters] == [0, 0, 0]
    label = await Label.objects.select_related(
        ["labeled_tm2m_articles", "bundles"]
    ).get()
    assert [a.name for a in label.labeled_tm2m_articles] == ["article"]
    assert [b.name for b in label.bundles] == ["bundle"]


@pytest.mark.parametrize(
    "query",
    [
        lambda post: post.tags.order_by("name").all(),
        lambda post: post.tags.fields(["id", "name"]).order_by("name").all(),
        lambda post: post.tags.exclude_fields("posttag").order_by("name").all(),
        lambda post: post.tags.exclude_fields("posttag__sort").order_by("name").all(),
    ],
    ids=["all", "fields", "exclude-through", "exclude-through-field"],
)
@pytest.mark.asyncio
async def test_proxy_queries_match_validated_rows(connected, monkeypatch, query):
    monkeypatch.setattr(cross_check, "ENABLED", False)
    post = await Post.objects.create(title="post")
    for sort, name in enumerate(("a", "b")):
        await post.tags.add(await Tag.objects.create(name=name), sort=sort)

    async def run():
        loaded = await Post.objects.get()
        return await query(loaded)

    tags = await load_both_ways(monkeypatch, (Post, Tag, PostTag), run)
    assert [t[0]["name"] for t in tags] == ["a", "b"]


@pytest.mark.asyncio
async def test_prefetch_with_fields_matches_validated_rows(connected, monkeypatch):
    monkeypatch.setattr(cross_check, "ENABLED", False)
    post = await Post.objects.create(title="post")
    await post.tags.add(await Tag.objects.create(name="t"), sort=3)

    async def run():
        return await (
            Post.objects.prefetch_related("tags")
            .fields(["id", "title", "tags__id", "tags__name"])
            .all()
        )

    (loaded,) = await load_both_ways(monkeypatch, (Post, Tag, PostTag), run)
    assert [t.name for t in loaded[0]["tags"]] == ["t"]


@pytest.mark.parametrize("partial", [True, False])
@pytest.mark.asyncio
async def test_update_after_load_matches_validated_rows(
    connected, monkeypatch, partial
):
    await Post.objects.create(title="post")
    calls = []

    async def record(sender, instance, passed_args, **kwargs):
        calls.append(dict(passed_args))

    original = Post._fields_to_update

    def fields_to_update(self, **kwargs):
        result = original(self, **kwargs)
        calls.append(dict(result))
        return result

    monkeypatch.setattr(Post, "_fields_to_update", fields_to_update)
    Post.ormar_config.signals.pre_update.connect(record)
    try:
        for validated in (False, True):
            with monkeypatch.context() as patch:
                if validated:
                    validated_rows(patch, Post, Tag, PostTag)
                post = await Post.objects.get()
                post.title = "assigned"
                await post.update(_partial=partial, title="passed")
    finally:
        Post.ormar_config.signals.pre_update.disconnect(record)
    assert len(calls) == 4
    assert calls[:2] == calls[2:]
    assert calls[0] == {"title": "passed"}
    assert (await Post.objects.get()).title == "passed"
