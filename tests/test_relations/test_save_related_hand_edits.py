"""
``save_related()`` saves the edits made by hand to reverse foreign key and many
to many lists: a child removed from a list is unlinked, a child put into a list
is linked, and the order of the list is not saved.
"""

import gc
import weakref
from typing import Any, Callable, Optional

import pytest
import pytest_asyncio

import ormar
from ormar import post_relation_add, post_relation_remove, pre_relation_add, pre_update
from ormar.exceptions import ModelPersistenceError, NoMatch
from ormar.relations.hand_edits import HandAddition, HandEdits, HandRemoval
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_albums")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, default="album")


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_tracks")

    id: int = ormar.Integer(primary_key=True)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_shelves")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, default="shelf")


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_books")

    id: int = ormar.Integer(primary_key=True)
    shelf: Shelf = ormar.ForeignKey(Shelf, related_name="books", nullable=False)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_tags")

    id: int = ormar.Integer(primary_key=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_posts")

    id: int = ormar.Integer(primary_key=True)
    tags = ormar.ManyToMany(Tag, related_name="posts")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def database():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


async def loaded_album() -> Album:
    """
    :return: album 1 loaded with tracks 1, 2 and 3; album 2 is empty and
        track 9 is saved without an album
    :rtype: Album
    """
    album = await Album(id=1).save()
    await Album(id=2).save()
    for track_id in (1, 2, 3):
        await Track(id=track_id, album=album).save()
    await Track(id=9).save()
    return await Album.objects.select_related("tracks").get(id=1)


async def loaded_shelf() -> Shelf:
    """
    :return: shelf 1 loaded with books 1 and 2; shelf 2 is empty
    :rtype: Shelf
    """
    shelf = await Shelf(id=1).save()
    await Shelf(id=2).save()
    for book_id in (1, 2):
        await Book(id=book_id, shelf=shelf).save()
    return await Shelf.objects.select_related("books").get(id=1)


async def loaded_post() -> Post:
    """
    :return: post 1 loaded with tags 1, 2 and 3; tag 9 is saved without posts
    :rtype: Post
    """
    post = await Post(id=1).save()
    for tag_id in (1, 2, 3):
        await post.tags.add(await Tag(id=tag_id).save())
    await Tag(id=9).save()
    return await Post.objects.select_related("tags").get(id=1)


async def stored_tracks() -> dict[int, Optional[int]]:
    """
    :return: the album id stored for every track, by track id
    :rtype: dict[int, Optional[int]]
    """
    return {
        track.id: track.album.id if track.album else None
        for track in await Track.objects.all()
    }


async def stored_books() -> dict[int, int]:
    """
    :return: the shelf id stored for every book, by book id
    :rtype: dict[int, int]
    """
    return {book.id: book.shelf.id for book in await Book.objects.all()}


async def stored_tags() -> list[int]:
    """
    :return: ids of the tags post 1 is linked to in the database
    :rtype: list[int]
    """
    post = await Post.objects.select_related("tags").get(id=1)
    return sorted(tag.id for tag in post.tags)


def track_9() -> Any:
    """
    :return: awaitable loading track 9
    :rtype: Any
    """
    return Track.objects.get(id=9)


async def delete_first(album: Album) -> None:
    del album.tracks[0]


async def pop_default(album: Album) -> None:
    album.tracks.pop()


async def pop_last(album: Album) -> None:
    album.tracks.pop(-1)


async def delete_slice(album: Album) -> None:
    del album.tracks[0:2]


async def repeat_zero_times(album: Album) -> None:
    album.tracks *= 0


async def replace_first(album: Album) -> None:
    album.tracks[0] = await track_9()


async def append_saved(album: Album) -> None:
    album.tracks.append(await track_9())


async def append_new(album: Album) -> None:
    album.tracks.append(Track(id=20))


async def insert_new(album: Album) -> None:
    album.tracks.insert(0, Track(id=21))


async def extend_saved(album: Album) -> None:
    album.tracks.extend([await track_9()])


async def add_in_place(album: Album) -> None:
    album.tracks += [await track_9()]


async def append_child_of_other_album(album: Album) -> None:
    track = await track_9()
    await track.update(album=await Album.objects.get(id=2))
    album.tracks.append(track)


async def delete_and_put_back(album: Album) -> None:
    track = album.tracks[2]
    del album.tracks[2]
    album.tracks.append(track)


async def append_and_delete(album: Album) -> None:
    album.tracks.append(await track_9())
    album.tracks.pop(-1)


async def sort_descending(album: Album) -> None:
    album.tracks.sort(key=lambda track: -track.id)


async def append_listed_again(album: Album) -> None:
    album.tracks.append(album.tracks[0])


ALL_LINKED = {1: 1, 2: 1, 3: 1, 9: None}

REVERSE_EDITS = {
    "del_first": (delete_first, {**ALL_LINKED, 1: None}, 1),
    "pop_default_first": (pop_default, {**ALL_LINKED, 1: None}, 1),
    "pop_last": (pop_last, {**ALL_LINKED, 3: None}, 1),
    "del_slice": (delete_slice, {**ALL_LINKED, 1: None, 2: None}, 2),
    "imul_zero": (repeat_zero_times, {1: None, 2: None, 3: None, 9: None}, 3),
    "setitem": (replace_first, {**ALL_LINKED, 1: None, 9: 1}, 2),
    "append_saved": (append_saved, {**ALL_LINKED, 9: 1}, 1),
    "append_new": (append_new, {**ALL_LINKED, 20: 1}, 1),
    "insert_new": (insert_new, {**ALL_LINKED, 21: 1}, 1),
    "extend": (extend_saved, {**ALL_LINKED, 9: 1}, 1),
    "iadd": (add_in_place, {**ALL_LINKED, 9: 1}, 1),
    "append_child_of_other_album": (
        append_child_of_other_album,
        {**ALL_LINKED, 9: 1},
        1,
    ),
    "del_and_put_back": (delete_and_put_back, ALL_LINKED, 0),
    "append_and_pop": (append_and_delete, ALL_LINKED, 0),
    "sort": (sort_descending, ALL_LINKED, 0),
    "append_listed": (append_listed_again, ALL_LINKED, 0),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("edit_name", REVERSE_EDITS)
async def test_save_related_saves_hand_edits_of_reverse_list(database, edit_name):
    edit, expected, count = REVERSE_EDITS[edit_name]
    album = await loaded_album()
    await edit(album)

    assert await album.save_related() == count

    assert await stored_tracks() == expected
    assert album._orm._relations["tracks"].hand_edits is None
    for track in album.tracks:
        assert track.album is not None and track.album.id == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("follow, save_all", [(True, False), (True, True)])
async def test_save_related_saves_hand_edits_with_follow(database, follow, save_all):
    album = await loaded_album()
    del album.tracks[0]
    album.tracks.append(await track_9())

    await album.save_related(follow=follow, save_all=save_all)

    assert await stored_tracks() == {1: None, 2: 1, 3: 1, 9: 1}


@pytest.mark.asyncio
async def test_removed_child_reads_no_album_after_save(database):
    album = await loaded_album()
    track = album.tracks[0]
    del album.tracks[0]

    await album.save_related()

    assert track.album is None
    assert track.saved


async def tag_9() -> Tag:
    return await Tag.objects.get(id=9)


async def delete_first_tag(post: Post) -> None:
    del post.tags[0]


async def append_saved_tag(post: Post) -> None:
    post.tags.append(await tag_9())


async def append_new_tag(post: Post) -> None:
    post.tags.append(Tag(id=20))


async def replace_first_tag(post: Post) -> None:
    post.tags[0] = await tag_9()


async def sort_tags(post: Post) -> None:
    post.tags.sort(key=lambda tag: -tag.id)


MANY_TO_MANY_EDITS = {
    "del_first": (delete_first_tag, [2, 3], 1),
    "append_saved": (append_saved_tag, [1, 2, 3, 9], 1),
    "append_new": (append_new_tag, [1, 2, 3, 20], 1),
    "setitem": (replace_first_tag, [2, 3, 9], 2),
    "sort": (sort_tags, [1, 2, 3], 0),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("edit_name", MANY_TO_MANY_EDITS)
async def test_save_related_saves_hand_edits_of_many_to_many_list(database, edit_name):
    edit, expected, count = MANY_TO_MANY_EDITS[edit_name]
    post = await loaded_post()
    await edit(post)

    assert await post.save_related() == count

    assert await stored_tags() == expected
    for tag in post.tags:
        assert [linked.id for linked in tag.posts] == [1]


@pytest.mark.asyncio
async def test_removed_many_to_many_item_no_longer_lists_the_post(database):
    post = await loaded_post()
    tag = post.tags[0]
    del post.tags[0]

    await post.save_related()

    assert tag.posts == []


async def move_after_delete(album: Album) -> None:
    track = album.tracks[0]
    del album.tracks[0]
    track.album = await Album.objects.get(id=2)
    await track.update()


async def unlink_in_memory_after_delete(album: Album) -> Track:
    track = album.tracks[0]
    del album.tracks[0]
    track.album = None
    return track


async def relink_after_delete(album: Album) -> Track:
    track = album.tracks[0]
    del album.tracks[0]
    track.album = album
    return track


async def move_after_append(album: Album) -> None:
    track = await track_9()
    album.tracks.append(track)
    track.album = await Album.objects.get(id=2)
    await track.update()


async def unlink_after_append(album: Album) -> None:
    track = await track_9()
    await track.update(album=await Album.objects.get(id=2))
    album.tracks.append(track)
    track.album = None


async def append_twin_and_delete_listed(album: Album) -> None:
    album.tracks.append(await Track.objects.get(id=3))
    del album.tracks[2]


async def append_then_bypass_the_list(album: Album) -> None:
    track = await track_9()
    album.tracks.append(track)
    list.remove(album.tracks, track)


async def delete_then_load(album: Album) -> None:
    del album.tracks[0]
    await album.tracks.all()


async def pop_twin_listed_first(album: Album) -> None:
    album.tracks.insert(0, await Track.objects.get(id=3))
    album.tracks.append(album.tracks[3])
    album.tracks.pop(3)


SKIPPED_EDITS = {
    "moved_after_delete": (move_after_delete, {**ALL_LINKED, 1: 2}),
    "relinked_after_delete": (relink_after_delete, ALL_LINKED),
    "moved_after_append": (move_after_append, {**ALL_LINKED, 9: 2}),
    "row_listed_by_twin": (append_twin_and_delete_listed, ALL_LINKED),
    "taken_out_bypassing_the_list": (append_then_bypass_the_list, ALL_LINKED),
    "loaded_again": (delete_then_load, ALL_LINKED),
    "popped_with_twin_listed_first": (pop_twin_listed_first, ALL_LINKED),
}


@pytest.mark.asyncio
@pytest.mark.parametrize("edit_name", SKIPPED_EDITS)
async def test_save_related_skips_hand_edits_overtaken_since(database, edit_name):
    edit, expected = SKIPPED_EDITS[edit_name]
    album = await loaded_album()
    # the edits returning a model keep it alive: a dropped one is unlinked
    edited = await edit(album)

    await album.save_related()

    assert await stored_tracks() == expected
    assert edited is None or edited.id == 1


@pytest.mark.asyncio
async def test_child_deleted_and_unlinked_in_memory_is_stored_unlinked(database):
    album = await loaded_album()
    track = await unlink_in_memory_after_delete(album)

    assert await album.save_related() == 1

    assert await stored_tracks() == {**ALL_LINKED, 1: None}
    assert track.saved


@pytest.mark.asyncio
async def test_failed_save_unlinks_the_rest_on_retry(database):
    @pre_update(Track)
    async def fail_once(sender, instance, **kwargs):
        if instance.id == 2 and not failed:
            failed.append(instance.id)
            raise RuntimeError("update fails")

    failed: list = []
    try:
        album = await loaded_album()
        kept = album.tracks[0:2]
        del album.tracks[0:2]
        with pytest.raises(RuntimeError):
            await album.save_related()
        assert await album.save_related() == 1
    finally:
        Track.ormar_config.signals.pre_update.disconnect(fail_once)

    assert await stored_tracks() == {**ALL_LINKED, 1: None, 2: None}
    assert [track.album for track in kept] == [None, None]


@pytest.mark.asyncio
async def test_child_appended_and_unlinked_since_is_linked(database):
    album = await loaded_album()
    await unlink_after_append(album)

    await album.save_related()

    assert (await stored_tracks())[9] == 1


@pytest.mark.asyncio
async def test_partly_loaded_list_unlinks_only_the_removed_child(database):
    await loaded_album()
    album = await Album.objects.get(id=1)
    await album.tracks.filter(id=1).all()
    del album.tracks[0]

    await album.save_related()

    assert await stored_tracks() == {**ALL_LINKED, 1: None}


@pytest.mark.asyncio
async def test_excluded_relation_keeps_its_hand_edits(database):
    album = await loaded_album()
    del album.tracks[0]

    await album.save_related(exclude={"tracks"})
    assert await stored_tracks() == ALL_LINKED

    assert await album.save_related() == 1
    assert await stored_tracks() == {**ALL_LINKED, 1: None}
    assert await album.save_related() == 0


@pytest.mark.asyncio
async def test_detached_list_does_not_record_edits(database):
    album = await loaded_album()
    tracks = album.tracks
    album.tracks[0].album = await Album.objects.get(id=2)
    assert album.tracks is not tracks
    tracks.append(await track_9())

    await album.save_related()

    assert (await stored_tracks())[9] is None


@pytest.mark.asyncio
async def test_list_of_dropped_owner_does_not_record_edits(database):
    album = await loaded_album()
    tracks = album.tracks
    del album
    gc.collect()

    tracks.append(await track_9())

    assert len(tracks) == 4


@pytest.mark.asyncio
async def test_dropped_child_is_unlinked_by_its_key(database):
    album = await loaded_album()
    track = await Track(id=30).save()
    track.album = album
    await track.update()
    del album.tracks[-1]
    del track
    gc.collect()

    assert await album.save_related() == 1

    assert (await stored_tracks())[30] is None


@pytest.mark.asyncio
async def test_dropped_child_moved_in_the_database_is_left_alone(database):
    album = await loaded_album()
    track = await Track(id=30).save()
    track.album = album
    await track.update()
    del album.tracks[-1]
    del track
    gc.collect()
    await Track.objects.filter(id=30).update(album=2)

    assert await album.save_related() == 0

    assert (await stored_tracks())[30] == 2


@pytest.mark.asyncio
async def test_dropped_child_that_was_never_saved_is_skipped(database):
    album = await loaded_album()
    track = Track(id=30)
    album.tracks.append(weakref.proxy(track))
    album.tracks.pop(-1)
    del track
    gc.collect()

    assert await album.save_related() == 0


@pytest.mark.asyncio
async def test_dropped_child_appended_by_hand_is_skipped(database):
    album = await loaded_album()
    track = await track_9()
    album.tracks.append(weakref.proxy(track))
    del track
    gc.collect()

    assert await album.save_related() == 0
    assert await stored_tracks() == ALL_LINKED


@pytest.mark.asyncio
async def test_dropped_many_to_many_item_is_unlinked_by_its_key(database):
    post = await loaded_post()
    tag = post.tags[0]
    del post.tags[0]
    post.tags.append(weakref.proxy(tag))
    post.tags.pop(-1)
    del tag
    gc.collect()

    assert await post.save_related() == 1

    assert await stored_tags() == [2, 3]


@pytest.mark.asyncio
async def test_unsaved_removed_child_is_unlinked_in_memory_only(database):
    track = Track(id=40)
    album = Album(id=5, tracks=[track, Track(id=41)])
    del album.tracks[0]

    await album.save_related()

    assert track.album is None
    assert await stored_tracks() == {41: 5}


@pytest.mark.asyncio
async def test_unsaved_removed_many_to_many_item_is_unlinked_in_memory_only(
    database,
):
    tag = Tag(id=40)
    post = Post(id=5, tags=[tag])
    del post.tags[0]

    await post.save_related()

    assert tag.posts == []
    assert await Tag.objects.count() == 0


@pytest.mark.asyncio
async def test_required_key_raises_before_anything_is_written(database):
    shelf = await loaded_shelf()
    book = shelf.books[0]
    del shelf.books[0]
    shelf.name = "renamed"

    with pytest.raises(ModelPersistenceError, match="book 1"):
        await shelf.save_related()

    assert book.shelf is not None
    assert (await Shelf.objects.get(id=1)).name == "shelf"
    assert await stored_books() == {1: 1, 2: 1}
    assert shelf._orm._relations["books"].hand_edits is not None


@pytest.mark.asyncio
async def test_required_key_of_dropped_stored_child_raises(database):
    shelf = await loaded_shelf()
    book = Book(id=3, shelf=shelf)
    await book.save()
    del shelf.books[-1]
    del book
    gc.collect()

    with pytest.raises(ModelPersistenceError, match="book 3"):
        await shelf.save_related()


@pytest.mark.asyncio
async def test_required_key_of_dropped_child_moved_away_does_not_raise(database):
    shelf = await loaded_shelf()
    book = Book(id=3, shelf=shelf)
    await book.save()
    del shelf.books[-1]
    del book
    gc.collect()
    await Book.objects.filter(id=3).update(shelf=2)

    assert await shelf.save_related() == 0


@pytest.mark.asyncio
async def test_required_key_of_moved_child_does_not_raise(database):
    shelf = await loaded_shelf()
    book = shelf.books[0]
    del shelf.books[0]
    await book.update(shelf=await Shelf.objects.get(id=2))

    assert await shelf.save_related() == 0
    assert await stored_books() == {1: 2, 2: 1}


@pytest.mark.asyncio
async def test_required_key_of_unsaved_child_does_not_raise(database):
    shelf = Shelf(id=5)
    book = Book(id=9, shelf=shelf)
    del shelf.books[0]

    await shelf.save_related()

    assert book.shelf is None


@pytest.mark.asyncio
async def test_required_key_of_child_moved_to_unsaved_shelf_does_not_raise(
    database,
):
    shelf = Shelf(name="new")
    book = Book(id=9, shelf=shelf)
    del shelf.books[0]
    book.shelf = Shelf(name="other")

    assert await shelf.save_related() == 1


@pytest.mark.asyncio
async def test_child_given_another_shelf_moves_when_appended(database):
    shelf = await loaded_shelf()
    shelf.books.append(Book(id=9, shelf=await Shelf.objects.get(id=2)))

    await shelf.save_related()

    assert await stored_books() == {1: 1, 2: 1, 9: 1}


@pytest.mark.asyncio
async def test_remove_of_required_key_raises_before_anything_changes(database):
    shelf = await loaded_shelf()
    book = shelf.books[0]

    with pytest.raises(ModelPersistenceError, match="book 1"):
        await shelf.books.remove(book)

    assert [listed.id for listed in shelf.books] == [1, 2]
    assert book.shelf is not None
    assert book.saved


@pytest.mark.asyncio
async def test_remove_of_required_key_can_delete(database):
    shelf = await loaded_shelf()

    await shelf.books.remove(shelf.books[0], keep_reversed=False)

    assert await stored_books() == {2: 1}


@pytest.mark.asyncio
async def test_clear_of_required_key_raises_before_anything_changes(database):
    shelf = await loaded_shelf()

    with pytest.raises(ModelPersistenceError, match="book rows"):
        await shelf.books.clear()

    assert await stored_books() == {1: 1, 2: 1}
    assert [listed.id for listed in shelf.books] == [1, 2]


@pytest.mark.asyncio
async def test_remove_with_delete_of_child_removed_by_hand(database):
    album = await loaded_album()
    track = album.tracks[0]
    del album.tracks[0]

    await album.tracks.remove(track, keep_reversed=False)

    assert await stored_tracks() == {2: 1, 3: 1, 9: None}
    assert album._orm._relations["tracks"].hand_edits is None


@pytest.mark.asyncio
async def test_remove_of_child_moved_after_removal_by_hand_raises(database):
    album = await loaded_album()
    track = album.tracks[0]
    del album.tracks[0]
    del album.tracks[0]
    track.album = await Album.objects.get(id=2)

    with pytest.raises(NoMatch):
        await album.tracks.remove(track)
    assert album._orm._relations["tracks"].hand_edits is not None


@pytest.mark.asyncio
async def test_hand_edits_send_relation_signals(database):
    sent = []

    @pre_relation_add(Album)
    async def before_add(sender, instance, child, relation_name, **kwargs):
        sent.append(("add", child.id))

    @post_relation_remove(Album)
    async def after_remove(sender, instance, child, relation_name, **kwargs):
        sent.append(("remove", child.id))

    try:
        album = await loaded_album()
        first = album.tracks[0]
        album.tracks[0] = await track_9()
        await album.save_related()
    finally:
        Album.ormar_config.signals.pre_relation_add.disconnect(before_add)
        Album.ormar_config.signals.post_relation_remove.disconnect(after_remove)

    assert sent == [("remove", 1), ("add", 9)]
    assert first.album is None


@pytest.mark.asyncio
async def test_list_loaded_again_while_owner_saves_drops_its_edits(database):
    @pre_update(Album)
    async def load_tracks(sender, instance, **kwargs):
        await instance.tracks.all()

    try:
        album = await loaded_album()
        del album.tracks[0]
        album.name = "renamed"
        await album.save_related()
    finally:
        Album.ormar_config.signals.pre_update.disconnect(load_tracks)

    assert await stored_tracks() == ALL_LINKED


@pytest.mark.asyncio
async def test_edit_made_while_saving_is_kept_for_next_save(database):
    appended = []

    @pre_relation_add(Album)
    async def append_track(sender, instance, child, relation_name, **kwargs):
        if not appended:
            appended.append(Track(id=22))
            instance.tracks.append(appended[0])

    try:
        album = await loaded_album()
        album.tracks.append(await track_9())
        await album.save_related()
    finally:
        Album.ormar_config.signals.pre_relation_add.disconnect(append_track)

    # the new track is saved as it is listed, its edit is written by the next save
    assert await stored_tracks() == {**ALL_LINKED, 9: 1, 22: None}
    await album.save_related()
    assert await stored_tracks() == {**ALL_LINKED, 9: 1, 22: 1}


@pytest.mark.asyncio
async def test_child_holding_another_instance_of_the_album_is_unlinked(database):
    album = await loaded_album()
    track = album.tracks[0]
    track.album = await Album.objects.get(id=1)
    del album.tracks[0]

    await album.save_related()

    assert (await stored_tracks())[1] is None


class FakeModel:
    """A stand-in for a model with no database state, for ``HandEdits``."""

    persisted = False
    persisted_key = None


RecordEdit = Callable[[HandEdits, FakeModel], None]


def stale_removal(record: HandEdits, model: FakeModel) -> None:
    record.removed[id(model)] = HandRemoval(
        entry=weakref.proxy(FakeModel()), linked=True, row_key=0, pk=None
    )
    record.note_added(model=model, entry=model, parent_values=None)


def stale_addition(record: HandEdits, model: FakeModel) -> None:
    record.added[id(model)] = HandAddition(
        entry=weakref.proxy(FakeModel()), parent_values=None
    )
    record.note_removed(model=model, entry=model, linked=True)


@pytest.mark.parametrize(
    "record_edit, kept", [(stale_removal, "removed"), (stale_addition, "added")]
)
def test_record_of_a_reused_id_is_not_taken_for_the_model(
    record_edit: RecordEdit, kept: str
):
    record = HandEdits()
    model = FakeModel()

    record_edit(record, model)

    assert id(model) in getattr(record, kept)
    assert bool(record)


def test_hand_edits_keep_no_model_alive():
    gc.disable()
    try:
        album = Album(id=1, tracks=[Track(id=1), Track(id=2)])
        attached = Track(id=3)
        attached.album = album
        removed = weakref.ref(album.tracks[0])
        del album.tracks[0]
        album.tracks.append(Track(id=4))
        album.tracks.pop(1)
        owner = weakref.ref(album)
        added = weakref.ref(album.tracks[-1])
        attached_ref = weakref.ref(attached)

        del album, attached
        assert removed() is None
        assert owner() is None
        assert added() is None
        assert attached_ref() is None
    finally:
        gc.enable()


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_labels")

    id: int = ormar.Integer(primary_key=True)


class Song(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_songs")

    id: int = ormar.Integer(primary_key=True)
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="songs")
    label: Optional[Label] = ormar.ForeignKey(Label, related_name="songs")


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_notes")

    id: int = ormar.Integer(primary_key=True)
    sort: Optional[int] = ormar.Integer(nullable=True)


class Page(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_pages")

    id: int = ormar.Integer(primary_key=True)


class Book2(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hand_books2")

    id: int = ormar.Integer(primary_key=True)
    pages = ormar.ManyToMany(Page, related_name="books", through=Note)


@pytest.mark.asyncio
@pytest.mark.parametrize("save_all", [False, True])
async def test_new_child_with_new_parent_is_saved_with_follow(database, save_all):
    album = await Album(id=1).save()
    album = await Album.objects.select_related("songs").get(id=1)
    album.songs.append(Song(id=20, label=Label(id=7)))

    await album.save_related(follow=True, save_all=save_all)

    song = await Song.objects.select_related("label").get(id=20)
    assert (song.album.id, song.label.id) == (1, 7)


@pytest.mark.asyncio
async def test_saved_child_appended_is_written_once_with_save_all(database):
    album = await loaded_album()
    updates = []

    @pre_update(Track)
    async def count_updates(sender, instance, **kwargs):
        updates.append(instance.id)

    try:
        album.tracks.append(await track_9())
        assert await album.save_related(save_all=True) == 5
    finally:
        Track.ormar_config.signals.pre_update.disconnect(count_updates)

    assert sorted(updates) == [1, 2, 3, 9]
    assert (await stored_tracks())[9] == 1


async def loaded_book() -> Book2:
    """
    :return: book 1 loaded with page 1; page 9 is saved without books
    :rtype: Book2
    """
    book = await Book2(id=1).save()
    await book.pages.add(await Page(id=1).save())
    await Page(id=9).save()
    return await Book2.objects.select_related("pages").get(id=1)


async def new_page() -> Page:
    return Page(id=20)


@pytest.mark.asyncio
@pytest.mark.parametrize("load_page", [new_page, lambda: Page.objects.get(id=9)])
@pytest.mark.parametrize(
    "follow, save_all", [(False, False), (False, True), (True, False)]
)
async def test_through_fields_of_appended_item_are_saved(
    database, load_page, follow, save_all
):
    book = await loaded_book()
    page = await load_page()
    page.note = {"sort": 5}
    book.pages.append(page)

    await book.save_related(follow=follow, save_all=save_all)

    sorts = sorted((note.sort or 0) for note in await Note.objects.all())
    assert sorts == [0, 5]
    assert [listed.id for listed in page.books] == [1]


@pytest.mark.asyncio
async def test_through_fields_of_listed_item_are_saved_with_save_all(database):
    book = await loaded_book()
    book.pages[0].note = {"sort": 5}

    await book.save_related(save_all=True)

    assert [note.sort for note in await Note.objects.all()] == [5]


@pytest.mark.asyncio
async def test_clear_of_required_key_with_no_rows_does_nothing(database):
    await loaded_shelf()
    shelf = await Shelf.objects.select_related("books").get(id=2)

    assert await shelf.books.clear() == 0


@pytest.mark.asyncio
async def test_child_moved_by_hand_between_required_lists_saves_destination_first(
    database,
):
    shelf = await loaded_shelf()
    other = await Shelf.objects.select_related("books").get(id=2)
    book = shelf.books[0]
    del shelf.books[0]
    other.books.append(book)

    await other.save_related()
    await shelf.save_related()

    assert await stored_books() == {1: 2, 2: 1}


@pytest.mark.asyncio
async def test_loaded_child_removed_by_hand_gets_signals(database):
    sent = []

    @post_relation_remove(Album)
    async def after_remove(sender, instance, child, relation_name, **kwargs):
        sent.append(child.id)

    try:
        album = await loaded_album()
        del album.tracks[0]
        gc.collect()
        await album.save_related()
    finally:
        Album.ormar_config.signals.post_relation_remove.disconnect(after_remove)

    assert sent == [1]


def test_child_linked_again_is_held_by_the_list():
    gc.disable()
    try:
        album = Album(id=1, tracks=[Track(id=1)])
        track = album.tracks[0]
        del album.tracks[0]
        track.album = album

        assert list.__getitem__(album.tracks, 0) is track
        assert type(track.__dict__["album"]) is weakref.ProxyType
        assert album._orm._relations["tracks"].hand_edits.removed == {}
        owner = weakref.ref(album)
        del album
        assert owner() is None
    finally:
        gc.enable()


@pytest.mark.asyncio
async def test_key_only_child_appended_gets_its_key_written(database):
    album = await loaded_album()
    field = Album.ormar_config.model_fields["tracks"]
    album.tracks.append(field.construct_key_only_model(value=9))

    assert await album.save_related() == 1

    assert (await stored_tracks())[9] == 1


@pytest.mark.parametrize(
    "edit",
    [
        lambda tracks: tracks.__delitem__(10),
        lambda tracks: tracks.__setitem__(10, Track(id=10)),
        lambda tracks: tracks.__delitem__("first"),
    ],
)
def test_edit_out_of_the_list_raises_and_records_nothing(edit):
    album = Album(id=1, tracks=[Track(id=1)])

    with pytest.raises((IndexError, TypeError)):
        edit(album.tracks)

    assert album._orm._relations["tracks"].hand_edits is None


@pytest.mark.asyncio
async def test_dropped_child_never_linked_is_not_unlinked(database):
    album = await loaded_album()
    track = await Track(id=30, album=await Album.objects.get(id=2)).save()
    album.tracks.append(weakref.proxy(track))
    album.tracks.pop(-1)
    del track
    gc.collect()

    assert await album.save_related() == 0
    assert (await stored_tracks())[30] == 2


def relink_weak_entry(album: Album) -> Track:
    track = Track(id=2)
    track.album = album
    del album.tracks[-1]
    track.album = album
    return track


def link_other_child(album: Album) -> Track:
    del album.tracks[0]
    track = Track(id=2)
    track.album = album
    return track


@pytest.mark.parametrize("edit", [relink_weak_entry, link_other_child])
def test_child_linked_by_key_while_a_removal_is_recorded_is_listed_weakly(edit):
    album = Album(id=1, tracks=[Track(id=1)])

    track = edit(album)

    assert type(list.__getitem__(album.tracks, -1)) is weakref.ProxyType
    assert track.__dict__["album"] is album


@pytest.mark.asyncio
async def test_child_of_a_dropped_album_appended_by_hand_moves(database):
    await loaded_album()
    track = (await Album.objects.select_related("tracks").get(id=1)).tracks[0]
    gc.collect()
    other = await Album.objects.select_related("tracks").get(id=2)
    other.tracks.append(track)

    await other.save_related()

    assert (await stored_tracks())[1] == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("relink", ["add", "assign"])
async def test_item_linked_again_from_the_other_side_holds_no_cycle(database, relink):
    post = await loaded_post()
    tag = post.tags[0]
    del post.tags[0]
    if relink == "add":
        await tag.posts.add(post)
    else:
        tag.posts = [post]
    gc.collect()
    gc.disable()
    try:
        refs = [weakref.ref(post), weakref.ref(tag)]
        del post, tag
        assert [ref() for ref in refs] == [None, None]
    finally:
        gc.enable()


@pytest.mark.asyncio
@pytest.mark.parametrize("owner_name", ["album", "post"])
async def test_post_add_signal_of_hand_edit_sees_the_stored_row(database, owner_name):
    seen = []
    if owner_name == "album":
        owner: Any = await loaded_album()
        owner.tracks.append(Track(id=20))
    else:
        owner = await loaded_post()
        owner.tags.append(Tag(id=20))

    @post_relation_add([Album, Post])
    async def check_row(sender, instance, child, relation_name, **kwargs):
        seen.append(await type(child).objects.filter(pk=child.pk).exists())

    try:
        await owner.save_related()
    finally:
        Album.ormar_config.signals.post_relation_add.disconnect(check_row)
        Post.ormar_config.signals.post_relation_add.disconnect(check_row)

    assert seen == [True]


@pytest.mark.asyncio
@pytest.mark.parametrize("unlink", ["remove", "del"])
async def test_key_only_child_unlinked_keeps_its_other_columns(database, unlink):
    owner = await Album(id=1).save()
    await Label(id=1).save()
    await Song(id=2, album=owner, label=1).save()
    album = await Album.objects.get(id=1)
    album.songs = [{"id": 2}]
    child = album.songs[0]
    assert child.__pk_only__
    if unlink == "remove":
        await album.songs.remove(child)
    else:
        del album.songs[0]
        assert await album.save_related() == 1

    song = await Song.objects.get(id=2)
    assert (song.album, song.label.id) == (None, 1)


@pytest.mark.asyncio
@pytest.mark.parametrize("save_all, count", [(False, 1), (True, 3)])
async def test_saved_item_with_through_fields_is_written_once(
    database, save_all, count
):
    book = await loaded_book()
    page = await Page.objects.get(id=9)
    page.note = {"sort": 5}
    book.pages.append(page)

    assert await book.save_related(save_all=save_all) == count

    assert sorted((note.sort or 0) for note in await Note.objects.all()) == [0, 5]


@pytest.mark.asyncio
@pytest.mark.parametrize("save_all", [False, True])
async def test_key_only_item_appended_gets_its_through_row(database, save_all):
    book = await loaded_book()
    field = Book2.ormar_config.model_fields["pages"]
    book.pages.append(field.construct_key_only_model(value=9))
    sent = []

    @post_relation_add(Book2)
    async def after_add(sender, instance, child, relation_name, **kwargs):
        sent.append(child.id)

    try:
        await book.save_related(save_all=save_all)
    finally:
        Book2.ormar_config.signals.post_relation_add.disconnect(after_add)

    stored = await Book2.objects.select_related("pages").get(id=1)
    assert [page.id for page in stored.pages] == [1, 9]
    assert sent == [9]


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["through", "save_all"])
async def test_signals_of_appended_item_carry_its_through_fields(database, change):
    book = await loaded_book()
    page = await Page.objects.get(id=9)
    page.note = {"sort": 7}
    book.pages.append(page)
    sent = []

    @pre_relation_add(Book2)
    async def before_add(
        sender, instance, child, relation_name, passed_kwargs, **kwargs
    ):
        sent.append(("pre", passed_kwargs))

    @post_relation_add(Book2)
    async def after_add(
        sender, instance, child, relation_name, passed_kwargs, **kwargs
    ):
        sent.append(("post", passed_kwargs))

    try:
        await book.save_related(save_all=change == "save_all")
    finally:
        Book2.ormar_config.signals.pre_relation_add.disconnect(before_add)
        Book2.ormar_config.signals.post_relation_add.disconnect(after_add)

    assert sent == [("pre", {"sort": 7}), ("post", {"sort": 7})]
