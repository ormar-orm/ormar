"""
Assigning a many to many relation (``post.tags = [tag]``) puts the tags into
the list as put there by hand, so ``save_related()`` writes their through rows,
as after ``post.tags.append(tag)``: without relation signals, and without
saving a saved tag again. The assignment adds: the tags listed before stay.
"""

import pickle
from typing import Callable, Optional

import pytest
import pytest_asyncio

import ormar
from ormar import pre_update
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="assign_m2m_tags")

    id: int = ormar.Integer(primary_key=True)


class PostTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="assign_m2m_post_tags")

    id: int = ormar.Integer(primary_key=True)
    weight: Optional[int] = ormar.Integer(nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="assign_m2m_posts")

    id: int = ormar.Integer(primary_key=True)
    tags = ormar.ManyToMany(Tag, through=PostTag, related_name="posts")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def database():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


async def loaded_post() -> Post:
    """
    :return: post 1 loaded with tag 1; tag 9 is saved without posts
    :rtype: Post
    """
    post = await Post(id=1).save()
    await post.tags.add(await Tag(id=1).save())
    await Tag(id=9).save()
    return await Post.objects.select_related("tags").get(id=1)


async def stored_links() -> list[tuple[int, int, Optional[int]]]:
    """
    :return: ``(post id, tag id, weight)`` of every through row
    :rtype: list[tuple[int, int, Optional[int]]]
    """
    rows = await PostTag.objects.select_related(["post", "tag"]).all()
    return sorted((row.post.id, row.tag.id, row.weight) for row in rows)


async def tag_9() -> Tag:
    return await Tag.objects.get(id=9)


async def dict_of_tag_9() -> dict:
    return {"id": 9}


async def key_of_tag_9() -> int:
    return 9


def assign_list(post, tag):
    post.tags = [tag]


def assign_single(post, tag):
    post.tags = tag


def assign_by_update_from_dict(post, tag):
    post.update_from_dict({"tags": [tag]})


ASSIGNMENTS: dict[str, tuple[Callable, Callable]] = {
    "list": (assign_list, tag_9),
    "single": (assign_single, tag_9),
    "update_from_dict": (assign_by_update_from_dict, tag_9),
    "dict": (assign_list, dict_of_tag_9),
    "key": (assign_single, key_of_tag_9),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("name", ASSIGNMENTS)
async def test_assigned_tag_gets_its_through_row(database, name):
    assign, tag_of = ASSIGNMENTS[name]
    post = await loaded_post()

    assign(post, await tag_of())

    assert [tag.id for tag in post.tags] == [1, 9]
    assert await post.save_related() == 1
    assert await stored_links() == [(1, 1, None), (1, 9, None)]
    assert await post.save_related() == 0


@pytest.mark.asyncio
async def test_assigned_saved_tag_is_not_saved_again(database):
    post = await loaded_post()
    tag = await Tag.objects.get(id=9)
    updates = []

    @pre_update(Tag)
    async def count_updates(sender, instance, **kwargs):
        updates.append(instance.id)

    try:
        post.tags = [tag]
        assert tag.saved
        await post.save_related()
        assert updates == []
        # an update of the tag sends the signal
        await tag.update()
    finally:
        Tag.ormar_config.signals.pre_update.disconnect(count_updates)

    assert updates == [9]


@pytest.mark.asyncio
async def test_copy_with_assigned_tags_gets_their_through_rows(database):
    await loaded_post()
    tag = await Tag.objects.get(id=9)
    post = await Post.objects.get(id=1)

    copied = post.model_copy(update={"tags": [tag]})

    assert await copied.save_related() == 1
    assert await stored_links() == [(1, 1, None), (1, 9, None)]


@pytest.mark.asyncio
async def test_post_assigned_on_the_tag_side_gets_its_through_row(database):
    post = await loaded_post()
    tag = await Tag.objects.select_related("posts").get(id=9)

    tag.posts = [post]

    assert await tag.save_related() == 1
    assert await stored_links() == [(1, 1, None), (1, 9, None)]


@pytest.mark.asyncio
async def test_assignment_keeps_the_tags_listed_before(database):
    post = await loaded_post()

    post.tags = [await Tag.objects.get(id=9)]
    await post.save_related()

    stored = await Post.objects.select_related("tags").get(id=1)
    assert [tag.id for tag in stored.tags] == [1, 9]


@pytest.mark.asyncio
async def test_assigning_a_listed_tag_records_nothing(database):
    post = await loaded_post()

    post.tags = [post.tags[0]]

    assert post._orm.hand_edited_list(name="tags") is None
    assert await post.save_related() == 0


@pytest.mark.asyncio
async def test_assigned_linked_tag_of_a_list_not_loaded_is_not_linked_twice(database):
    await loaded_post()
    post = await Post.objects.get(id=1)

    post.tags = [await Tag.objects.get(id=1)]

    # the stored link holds its values already: nothing is written or counted
    assert await post.save_related() == 0
    assert await stored_links() == [(1, 1, None)]


@pytest.mark.asyncio
@pytest.mark.parametrize("save_all", [False, True])
async def test_assigned_new_tag_is_saved_with_its_through_row(database, save_all):
    post = await loaded_post()

    post.tags = [Tag(id=20)]

    await post.save_related(save_all=save_all)
    assert await stored_links() == [(1, 1, None), (1, 20, None)]


@pytest.mark.asyncio
@pytest.mark.parametrize("save_all, count", [(False, 1), (True, 3)])
async def test_through_fields_of_assigned_tag_are_saved(database, save_all, count):
    post = await loaded_post()
    tag = await Tag.objects.get(id=9)
    tag.posttag = {"weight": 5}

    post.tags = [tag]

    assert await post.save_related(save_all=save_all) == count
    assert await stored_links() == [(1, 1, None), (1, 9, 5)]


@pytest.mark.asyncio
async def test_tag_assigned_to_an_unsaved_post_is_linked_once_it_is_saved(database):
    await Tag(id=9).save()
    post = Post(id=5)

    post.tags = [await Tag.objects.get(id=9)]
    await post.save()

    assert await post.save_related() == 1
    assert await stored_links() == [(5, 9, None)]


RELATION_SIGNALS = ("pre_relation_add", "post_relation_add")


@pytest.mark.asyncio
async def test_assignment_sends_no_relation_signals(database):
    post = await loaded_post()
    signals = Post.ormar_config.signals
    sent = []

    async def receiver(sender, instance, child, relation_name, **kwargs):
        sent.append(child.id)

    for name in RELATION_SIGNALS:
        getattr(signals, name).connect(receiver)
    try:
        post.tags = [await Tag.objects.get(id=9)]
        assert await post.save_related() == 1
        assert sent == []
        # the relation API sends them
        await post.tags.add(await Tag(id=30).save())
    finally:
        for name in RELATION_SIGNALS:
            getattr(signals, name).disconnect(receiver)

    assert sent == [30, 30]


async def selected(post: Post) -> Post:
    return await Post.objects.select_related("tags").get(id=1)


async def prefetched(post: Post) -> Post:
    return await Post.objects.prefetch_related("tags").get(id=1)


async def loaded_through_the_relation(post: Post) -> Post:
    loaded = await Post.objects.get(id=1)
    await loaded.tags.all()
    return loaded


async def added(post: Post) -> Post:
    await post.tags.add(await Tag.objects.get(id=9))
    return post


async def loaded_all(post: Post) -> Post:
    loaded = await Post.objects.get(id=1)
    return await loaded.load_all()


async def unpickled(post: Post) -> Post:
    return pickle.loads(pickle.dumps(post))


LOADS = {
    "select_related": selected,
    "prefetch_related": prefetched,
    "queryset_proxy": loaded_through_the_relation,
    "add": added,
    "load_all": loaded_all,
    "pickle": unpickled,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("name", LOADS)
async def test_loaded_tags_are_not_recorded_as_assigned(database, name):
    post = await LOADS[name](await loaded_post())

    assert post._orm.hand_edited_list(name="tags") is None


@pytest.mark.asyncio
async def test_values_written_by_add_are_kept(database):
    tag = await Tag(id=1).save()
    first = await Post(id=1).save()
    await first.tags.add(tag, weight=1)
    # loaded with the through model of post 1
    carried = (await Post.objects.select_related("tags").get(id=1)).tags[0]
    post = await Post(id=2).save()
    post.tags = [carried]
    await post.tags.add(carried, weight=5)

    assert await post.save_related() == 0
    assert await stored_links() == [(1, 1, 1), (2, 1, 5)]


@pytest.mark.asyncio
async def test_link_written_by_add_and_deleted_since_stays_deleted(database):
    post = await Post(id=1).save()
    tag = await Tag(id=1).save()
    post.tags = [tag, await Tag(id=2).save()]
    await post.tags.add(tag)
    await PostTag.objects.delete(each=True)

    # tag 2 was not given to add(), so it is linked here
    assert await post.save_related() == 1
    assert await stored_links() == [(1, 2, None)]
