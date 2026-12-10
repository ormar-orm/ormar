import gc
from typing import Any, NamedTuple, Optional

import pytest

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clear_albums")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clear_tracks")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    album: Optional[Album] = ormar.ForeignKey(Album)


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clear_labels")

    id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=10, unique=True)


class Sticker(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clear_stickers")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    label: Optional[Label] = ormar.ForeignKey(
        Label, to_field="code", name="label_code", related_name="stickers"
    )


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clear_tags")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clear_posts")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)
    tags = ormar.ManyToMany(Tag)


create_test_database = init_tests(base_ormar_config)


class ChildState(NamedTuple):
    """What a cleared or removed child and its former owner hold in memory."""

    owner_lists: bool
    child_links: bool
    saved: bool


async def album_with_tracks() -> tuple[Album, list[Track]]:
    album = await Album.objects.create(name="a")
    tracks = [
        await Track.objects.create(title=title, album=album) for title in ("1", "2")
    ]
    return album, tracks


async def post_with_tags() -> tuple[Post, list[Tag]]:
    post = await Post.objects.create(title="p")
    tags = [await Tag.objects.create(name=name) for name in ("1", "2")]
    for tag in tags:
        await post.tags.add(tag)
    return post, tags


def track_state(owner: Album, child: Track) -> ChildState:
    return ChildState(
        owner_lists=child in owner.tracks,
        child_links=child.album is not None and child.album.pk == owner.pk,
        saved=child.saved,
    )


def tag_state(owner: Post, child: Tag) -> ChildState:
    return ChildState(
        owner_lists=child in owner.tags,
        child_links=owner in child.posts,
        saved=child.saved,
    )


async def removed_one_by_one(
    owner: ormar.Model, relation: str, keep_reversed: bool
) -> None:
    items = getattr(owner, relation)
    for item in list(items):
        await items.remove(item, keep_reversed=keep_reversed)


async def cleared(owner: ormar.Model, relation: str, keep_reversed: bool) -> None:
    await getattr(owner, relation).clear(keep_reversed=keep_reversed)


async def post_with_loaded_tags() -> tuple[Post, list[Tag]]:
    post, _ = await post_with_tags()
    post = await Post.objects.select_related(related="tags").get(pk=post.pk)
    return post, list(post.tags)


UNLINKED = ChildState(owner_lists=False, child_links=False, saved=True)
"""A child kept in the database, no longer linked to its former owner."""
DELETED = ChildState(owner_lists=False, child_links=False, saved=False)
"""A deleted child: out of the list, no longer linked, marked not saved."""


class Reverse(NamedTuple):
    """A reverse foreign key relation: the parent, the child and their names."""

    parent: type[ormar.Model]
    child: type[ormar.Model]
    relation: str
    back_name: str
    parent_values: dict[str, Any]


TRACKS = Reverse(
    parent=Album,
    child=Track,
    relation="tracks",
    back_name="album",
    parent_values={"name": "a"},
)
STICKERS = Reverse(
    parent=Label,
    child=Sticker,
    relation="stickers",
    back_name="label",
    parent_values={"code": "a"},
)


async def parent_with_children(
    reverse: Reverse, loaded: bool
) -> tuple[ormar.Model, list[Any]]:
    parent = await reverse.parent.objects.create(**reverse.parent_values)
    children = [
        await reverse.child.objects.create(title=title, **{reverse.back_name: parent})
        for title in ("1", "2")
    ]
    if loaded:
        parent = await reverse.parent.objects.select_related(
            related=reverse.relation
        ).get(pk=parent.pk)
        children = list(getattr(parent, reverse.relation))
    return parent, children


def child_state(
    reverse: Reverse, parent: ormar.Model, child: ormar.Model
) -> ChildState:
    held = getattr(child, reverse.back_name)
    return ChildState(
        owner_lists=child in getattr(parent, reverse.relation),
        child_links=held is not None and held.pk == parent.pk,
        saved=child.saved,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames="reverse",
    argvalues=[
        pytest.param(TRACKS, id="fk"),
        pytest.param(STICKERS, id="to_field"),
    ],
)
@pytest.mark.parametrize(
    argnames="loaded",
    argvalues=[pytest.param(False, id="created"), pytest.param(True, id="loaded")],
)
@pytest.mark.parametrize(
    argnames="change",
    argvalues=[
        pytest.param(removed_one_by_one, id="remove"),
        pytest.param(cleared, id="clear"),
    ],
)
@pytest.mark.parametrize(
    argnames=("keep_reversed", "expected"),
    argvalues=[
        pytest.param(True, UNLINKED, id="keep"),
        pytest.param(False, DELETED, id="delete"),
    ],
)
async def test_removed_children_are_unlinked_in_memory(
    reverse: Reverse,
    loaded: bool,
    change: Any,
    keep_reversed: bool,
    expected: ChildState,
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            parent, children = await parent_with_children(
                reverse=reverse, loaded=loaded
            )
            await change(
                owner=parent, relation=reverse.relation, keep_reversed=keep_reversed
            )
            assert [
                child_state(reverse=reverse, parent=parent, child=child)
                for child in children
            ] == [expected] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames="change",
    argvalues=[
        pytest.param(removed_one_by_one, id="remove"),
        pytest.param(cleared, id="clear"),
    ],
)
async def test_deleted_child_saved_again_has_no_parent(change: Any) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            album, tracks = await album_with_tracks()
            await change(owner=album, relation="tracks", keep_reversed=False)
            await tracks[0].save()
            row = await Track.objects.get(pk=tracks[0].pk)
            assert (row.title, row.album) == ("1", None)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames="build",
    argvalues=[
        pytest.param(post_with_tags, id="created"),
        pytest.param(post_with_loaded_tags, id="loaded"),
    ],
)
async def test_clear_unlinks_many_to_many_items_in_memory(build: Any) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            post, tags = await build()
            await cleared(owner=post, relation="tags", keep_reversed=True)
            assert [tag_state(owner=post, child=tag) for tag in tags] == [UNLINKED] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames=("build", "relation", "state"),
    argvalues=[
        pytest.param(album_with_tracks, "tracks", track_state, id="reverse_fk"),
        pytest.param(post_with_tags, "tags", tag_state, id="many_to_many"),
    ],
)
async def test_clear_leaves_kept_children_as_remove_does(
    build: Any, relation: str, state: Any
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            owner, children = await build()
            await removed_one_by_one(owner=owner, relation=relation, keep_reversed=True)
            removed = [state(owner=owner, child=child) for child in children]
            owner, children = await build()
            await cleared(owner=owner, relation=relation, keep_reversed=True)
            assert [state(owner=owner, child=child) for child in children] == removed


@pytest.mark.asyncio
async def test_remove_of_item_listed_by_hand_with_unread_back_list() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            post = await Post.objects.create(title="p")
            await Tag.objects.create(name="t")
            tag = await Tag.objects.get(name="t")
            post.tags.append(tag)
            await post.tags.remove(tag)
            assert tag not in post.tags


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames="keep_reversed",
    argvalues=[pytest.param(True, id="keep"), pytest.param(False, id="delete")],
)
async def test_clear_leaves_hand_listed_child_of_another_row(
    keep_reversed: bool,
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            album = await Album.objects.create(name="a")
            other = await Album.objects.create(name="b")
            track = await Track.objects.create(title="t", album=other)
            album.tracks.append(track)
            await album.tracks.clear(keep_reversed=keep_reversed)
            assert (track in album.tracks, track.album, track.saved) == (
                False,
                other,
                True,
            )


@pytest.mark.asyncio
async def test_clear_skips_hand_listed_item_not_listing_the_owner() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            post = await Post.objects.create(title="p")
            tag = await Tag.objects.create(name="t")
            post.tags.append(tag)
            await post.tags.clear()
            assert (tag in post.tags, post in tag.posts) == (False, False)


async def album_with_dropped_track() -> tuple[Album, list[Track]]:
    album = await Album.objects.create(name="a")
    tracks = [
        await Track.objects.create(title=title, album=album)
        for title in ("1", "2", "3", "4", "5")
    ]
    del tracks[2]
    gc.collect()
    return album, tracks


async def tag_with_dropped_post() -> tuple[Tag, list[Post]]:
    tag = await Tag.objects.create(name="t")
    posts = [await Post.objects.create(title=title) for title in ("1", "2", "3")]
    for post in posts:
        await post.tags.add(tag)
    del post, posts[1]
    gc.collect()
    return tag, posts


def post_state(owner: Tag, child: Post) -> ChildState:
    return ChildState(
        owner_lists=child in owner.posts,
        child_links=owner in child.tags,
        saved=child.saved,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames=("build", "relation", "state"),
    argvalues=[
        pytest.param(album_with_dropped_track, "tracks", track_state, id="fk"),
        pytest.param(tag_with_dropped_post, "posts", post_state, id="m2m"),
    ],
)
async def test_clear_skips_children_no_longer_in_memory(
    build: Any, relation: str, state: Any
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            owner, children = await build()
            await cleared(owner=owner, relation=relation, keep_reversed=True)
            assert [state(owner=owner, child=child) for child in children] == [
                UNLINKED
            ] * len(children)


@pytest.mark.asyncio
async def test_reload_after_dropped_child_keeps_row_order() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            album, _ = await album_with_dropped_track()
            loaded = await album.tracks.all()
            assert [track.title for track in loaded] == ["1", "2", "3", "4", "5"]
            assert [track.title for track in album.tracks] == ["1", "2", "3", "4", "5"]


async def track_held_by_a_twin_of_the_album() -> tuple[Album, Album, Track]:
    album = await Album.objects.create(name="a")
    twin = await Album.objects.get(pk=album.pk)
    track = await Track.objects.create(title="t", album=twin)
    album.tracks.append(track)
    return album, twin, track


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames="change",
    argvalues=[
        pytest.param(removed_one_by_one, id="remove"),
        pytest.param(cleared, id="clear"),
    ],
)
@pytest.mark.parametrize(
    argnames=("keep_reversed", "saved"),
    argvalues=[
        pytest.param(True, True, id="keep"),
        pytest.param(False, False, id="delete"),
    ],
)
async def test_child_holding_a_twin_of_the_owner_leaves_the_twin_too(
    change: Any, keep_reversed: bool, saved: bool
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            album, twin, track = await track_held_by_a_twin_of_the_album()
            await change(owner=album, relation="tracks", keep_reversed=keep_reversed)
            assert (track in album.tracks, track in twin.tracks, track.album) == (
                False,
                False,
                None,
            )
            assert track.saved is saved
