from typing import Any, Optional

import pydantic
import pytest
import pytest_asyncio
import sqlalchemy

import ormar
from ormar.exceptions import NoMatch, RelationshipInstanceError
from ormar.relations.relation_proxy import RelationProxy
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="abk_categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class PostCategory(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="abk_posts_categories")

    id: int = ormar.Integer(primary_key=True)
    sort: Optional[int] = ormar.Integer(nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="abk_posts")

    id: int = ormar.Integer(primary_key=True)
    categories: RelationProxy[Category] = ormar.ManyToMany(
        Category, through=PostCategory
    )


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="abk_albums")

    id: int = ormar.Integer(primary_key=True)


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="abk_tracks")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    title: str = ormar.String(max_length=50)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


class Tenant(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="abk_tenants")

    tid: int = ormar.Integer(primary_key=True, autoincrement=False)
    code: str = ormar.String(max_length=10, primary_key=True)


class Plan(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="abk_plans")

    id: int = ormar.Integer(primary_key=True)
    tenants: RelationProxy[Tenant] = ormar.ManyToMany(Tenant)


create_test_database = init_tests(base_ormar_config)

RELATION_SIGNALS = ("pre_relation_add", "post_relation_add", "pre_relation_remove")


@pytest.fixture()
def received():
    """Children the relation signals of ``Post`` get while the test runs."""
    children: list[Any] = []

    async def receiver(sender, instance, child, relation_name, **kwargs):
        children.append(child)

    signals = Post.ormar_config.signals
    for name in RELATION_SIGNALS:
        getattr(signals, name).connect(receiver)
    yield children
    for name in RELATION_SIGNALS:
        getattr(signals, name).disconnect(receiver)


@pytest_asyncio.fixture()
async def database():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


async def post_with_categories() -> Post:
    await Category(id=1, name="one").save()
    await Category(id=2, name="two").save()
    return await Post(id=1).save()


async def linked_categories() -> list[int]:
    links = await PostCategory.objects.order_by("category").all()
    return [link.category.id for link in links]


CATEGORY_FORMS = {
    "model": lambda: Category(id=2, name="two"),
    "key_dict": lambda: {"id": 2},
    "key": lambda: 2,
    "pydantic_key_only": lambda: Post.ormar_config.model_fields[
        "categories"
    ].to_key_only(id=2),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("form", CATEGORY_FORMS, ids=list(CATEGORY_FORMS))
async def test_many_to_many_add_takes_model_dict_or_key(database, form):
    post = await post_with_categories()

    await post.categories.add(CATEGORY_FORMS[form]())

    assert await linked_categories() == [2]
    assert [category.id for category in post.categories] == [2]
    assert [linked.id for linked in post.categories[0].posts] == [1]
    assert (await Category.objects.get(id=2)).name == "two"


@pytest.mark.asyncio
async def test_many_to_many_add_dict_with_more_fields_builds_full_model(database):
    post = await post_with_categories()

    await post.categories.add({"id": 2, "name": "renamed"})

    assert post.categories[0].name == "renamed"
    assert await linked_categories() == [2]
    # as for a model, only the through row is written
    assert (await Category.objects.get(id=2)).name == "two"


@pytest.mark.asyncio
async def test_many_to_many_add_dict_with_through_kwargs(database):
    post = await post_with_categories()

    await post.categories.add({"id": 1}, sort=4)

    assert [link.sort for link in await PostCategory.objects.all()] == [4]


@pytest.mark.asyncio
async def test_many_to_many_add_key_of_missing_row_fails_like_model(database):
    post = await post_with_categories()

    with pytest.raises(sqlalchemy.exc.IntegrityError):
        await post.categories.add({"id": 99})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "form",
    [{"tid": 1, "code": "a"}, (1, "a"), Tenant(tid=1, code="a")],
    ids=["key_dict", "key_tuple", "model"],
)
async def test_composite_key_add_and_remove(database, form):
    await Tenant(tid=1, code="a").save()
    plan = await Plan(id=1).save()

    await plan.tenants.add(form)
    assert [tenant.pk for tenant in await plan.tenants.all()] == [(1, "a")]

    await plan.tenants.remove(form)
    assert await plan.tenants.count() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "form", [{"id": 1}, 1, Category(id=1, name="one")], ids=["key_dict", "key", "model"]
)
async def test_many_to_many_remove_takes_model_dict_or_key(database, form):
    post = await post_with_categories()
    await post.categories.add(await Category.objects.get(id=1))

    await post.categories.remove(form)

    assert await linked_categories() == []
    assert len(post.categories) == 0


@pytest.mark.asyncio
async def test_remove_of_unlisted_key_raises_no_match(database):
    post = await post_with_categories()

    with pytest.raises(NoMatch):
        await post.categories.remove({"id": 2})


TRACK_FORMS = {
    "model": lambda: Track(id=5, title="kept"),
    "key_dict": lambda: {"id": 5},
    "key": lambda: 5,
}


@pytest.mark.asyncio
@pytest.mark.parametrize("form", TRACK_FORMS, ids=list(TRACK_FORMS))
async def test_reverse_add_and_remove_take_model_dict_or_key(database, form):
    album = await Album(id=1).save()
    await Track(id=5, title="kept").save()

    await album.tracks.add(TRACK_FORMS[form]())
    stored = await Track.objects.get(id=5)
    assert (stored.album.id, stored.title) == (1, "kept")
    assert [track.id for track in album.tracks] == [5]

    await album.tracks.remove(TRACK_FORMS[form]())
    stored = await Track.objects.get(id=5)
    assert (stored.album, stored.title) == (None, "kept")
    assert len(album.tracks) == 0


async def listed_track_edited_by_hand_and_by_another_writer() -> tuple[Album, Track]:
    album = await Album(id=1).save()
    track = await Track(id=5, title="five").save()
    await album.tracks.add(track)
    track.title = "local-unsaved"
    await Track.objects.filter(id=5).update(title="by-other")
    return album, track


@pytest.mark.asyncio
@pytest.mark.parametrize("form", [{"id": 5}, 5], ids=["key_dict", "key"])
@pytest.mark.parametrize("method", ["add", "remove"])
async def test_key_of_a_listed_child_writes_only_the_foreign_key(
    database, form, method
):
    album, track = await listed_track_edited_by_hand_and_by_another_writer()

    await getattr(album.tracks, method)(form)

    stored = await Track.objects.get(id=5)
    assert stored.title == "by-other"
    assert track.title == "local-unsaved"
    assert (stored.album is None) == (method == "remove")


@pytest.mark.asyncio
async def test_key_with_two_listed_copies_writes_only_the_foreign_key(database):
    album = await Album(id=1).save()
    await Track(id=5, title="five", album=album).save()
    loaded = await Album.objects.select_related("tracks").get(id=1)
    loaded.tracks.append(await Track.objects.get(id=5))
    loaded.tracks[0].title = "dirty"

    await loaded.tracks.add(5)

    assert (await Track.objects.get(id=5)).title == "five"


@pytest.mark.asyncio
async def test_remove_dict_with_more_fields_writes_none_of_them(database):
    album, track = await listed_track_edited_by_hand_and_by_another_writer()

    await album.tracks.remove({"id": 5, "title": "zz"})

    stored = await Track.objects.get(id=5)
    assert (stored.title, stored.album) == ("by-other", None)
    assert track.album is None
    assert len(album.tracks) == 0


@pytest.mark.asyncio
async def test_remove_dict_without_the_key_raises(database):
    album, _ = await listed_track_edited_by_hand_and_by_another_writer()

    with pytest.raises(RelationshipInstanceError):
        await album.tracks.remove({"title": "five"})


@pytest.mark.asyncio
@pytest.mark.parametrize("form", [{"id": 5}, 5], ids=["key_dict", "key"])
async def test_key_of_a_listed_child_takes_the_listed_instance(database, form):
    album = await Album(id=1).save()
    track = await Track(id=5, title="kept").save()
    await album.tracks.add(track)

    await album.tracks.add(form)
    assert len(album.tracks) == 1
    assert album.tracks[0] is track

    await album.tracks.remove(form)
    assert track.album is None
    assert len(album.tracks) == 0


@pytest.mark.asyncio
async def test_reverse_add_dict_with_more_fields_writes_them(database):
    album = await Album(id=1).save()
    await Track(id=5, title="old").save()

    await album.tracks.add({"id": 5, "title": "new"})

    stored = await Track.objects.get(id=5)
    assert (stored.album.id, stored.title) == (1, "new")


@pytest.mark.asyncio
async def test_reverse_add_key_of_missing_row_inserts_like_key_only_model(database):
    album = await Album(id=1).save()

    # NOT NULL failure: IntegrityError, OperationalError on MySQL
    with pytest.raises(sqlalchemy.exc.DBAPIError):
        await album.tracks.add({"id": 6})  # title is required


@pytest.mark.asyncio
async def test_reverse_add_full_dict_of_missing_row_inserts_it(database):
    album = await Album(id=1).save()

    await album.tracks.add({"id": 6, "title": "new"})

    assert (await Track.objects.get(id=6)).album.id == 1


@pytest.mark.asyncio
async def test_reverse_remove_by_key_deletes_with_keep_reversed_false(database):
    album = await Album(id=1).save()
    await Track(id=5, title="kept").save()
    await album.tracks.add(5)

    await album.tracks.remove({"id": 5}, keep_reversed=False)

    assert await Track.objects.get_or_none(id=5) is None


@pytest.mark.asyncio
async def test_relation_signals_get_the_built_model(database, received):
    post = await post_with_categories()

    await post.categories.add({"id": 1})
    await post.categories.remove(1)

    assert [(child.__class__, child.id) for child in received] == [(Category, 1)] * 3


WRONG_VALUES = {
    "other_model": lambda: Album(id=1),
    "key_of_other_type": lambda: "one",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("value", WRONG_VALUES, ids=list(WRONG_VALUES))
@pytest.mark.parametrize("method", ["add", "remove"])
async def test_wrong_value_raises_before_anything_is_written(database, value, method):
    post = await post_with_categories()
    await post.categories.add(1)
    album = await Album(id=1).save()

    with pytest.raises(RelationshipInstanceError):
        await getattr(post.categories, method)(WRONG_VALUES[value]())
    with pytest.raises(RelationshipInstanceError):
        await getattr(album.tracks, method)(Category(id=1, name="one"))

    assert await linked_categories() == [1]


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["add", "remove"])
async def test_wrong_value_sends_no_signal(database, received, method):
    post = await post_with_categories()

    with pytest.raises(RelationshipInstanceError):
        await getattr(post.categories, method)(Album(id=1))

    assert received == []


def test_related_model_of_does_not_register_the_model():
    post = Post(id=1)
    field = Post.ormar_config.model_fields["categories"]

    key_only = field.related_model_of(value={"id": 3}, parent=post)
    full = field.related_model_of(value={"id": 4, "name": "x"}, parent=post)

    assert (key_only.__class__, key_only.pk, key_only.__pk_only__) == (
        Category,
        3,
        True,
    )
    assert (full.name, full.__pk_only__) == ("x", False)
    assert len(post.categories) == 0
    with pytest.raises(pydantic.ValidationError):
        field.related_model_of(value={"id": 4, "name": None}, parent=post)
