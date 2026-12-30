import pickle
from typing import Any, Optional

import pydantic
import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mgi_tags")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mgi_posts")

    id: int = ormar.Integer(primary_key=True)
    title: Optional[str] = ormar.String(max_length=20, nullable=True)
    tags = ormar.ManyToMany(Tag, related_name="posts")


class CheckedPostTag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mgi_checked_posts_tags")

    id: int = ormar.Integer(primary_key=True)


class CheckedPost(ormar.Model):
    """Loaded and unpickled through ``__init__()``: a validator and a serializer."""

    ormar_config = base_ormar_config.copy(tablename="mgi_checked_posts")

    id: int = ormar.Integer(primary_key=True)
    title: Optional[str] = ormar.String(max_length=20, nullable=True)
    tags = ormar.ManyToMany(Tag, through=CheckedPostTag, related_name="checked_posts")

    @pydantic.field_validator("title")
    @classmethod
    def keep(cls, value: Any) -> Any:
        return value

    @pydantic.field_serializer("title")
    def show(self, value: Any) -> Any:
        return value


class Comment(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mgi_comments")

    id: int = ormar.Integer(primary_key=True)
    post: Optional[CheckedPost] = ormar.ForeignKey(CheckedPost)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True)
async def connected():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


async def stored_tags(model: type[ormar.Model]) -> list[str]:
    post: Any = await model.objects.select_related("tags").get()
    return sorted(tag.name for tag in post.tags)


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [Post, CheckedPost])
async def test_saved_models_given_at_init_are_linked(model):
    news = await Tag.objects.create(name="news")
    await Tag.objects.create(id=77, name="key")
    post = await model(tags=[news, news, Tag(name="new"), 77]).save()

    assert await post.save_related() == 3
    assert await stored_tags(model=model) == ["key", "new", "news"]
    assert await post.save_related() == 0


@pytest.mark.asyncio
async def test_saved_models_given_to_create_are_linked():
    news = await Tag.objects.create(name="news")
    post = await Post.objects.create(tags=[news])
    assert await stored_tags(model=Post) == []

    assert await post.save_related() == 1
    assert await stored_tags(model=Post) == ["news"]


@pytest.mark.asyncio
async def test_model_taken_out_of_the_list_is_not_linked():
    news = await Tag.objects.create(name="news")
    post = Post(tags=[news])
    post.tags.pop()
    await post.save()
    await post.save_related()

    assert await stored_tags(model=Post) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [Post, CheckedPost])
@pytest.mark.parametrize("load", ["select_related", "prefetch_related"])
async def test_loaded_models_have_nothing_to_link(model, load):
    post = await model.objects.create(title="a")
    await post.tags.add(await Tag.objects.create(name="news"))

    loaded = await getattr(model.objects, load)("tags").get()

    assert [tag.name for tag in loaded.tags] == ["news"]
    assert loaded._orm.hand_edited_list(name="tags") is None


@pytest.mark.asyncio
async def test_unpickled_related_model_has_nothing_to_link():
    post = await CheckedPost.objects.create(title="a")
    await post.tags.add(await Tag.objects.create(name="news"))
    await Comment.objects.create(post=post)
    comment = await Comment.objects.select_related("post__tags").get()

    unpickled = pickle.loads(pickle.dumps(comment)).post

    assert [tag.name for tag in unpickled.tags] == ["news"]
    assert unpickled._orm.hand_edited_list(name="tags") is None
