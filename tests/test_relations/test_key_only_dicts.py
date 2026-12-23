import pickle
from typing import Any, Callable, Optional

import pydantic
import pytest
import sqlalchemy

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_members")

    tenant_id: int = ormar.Integer(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_profiles")

    member: Member = ormar.ForeignKey(Member, primary_key=True, related_name="profiles")
    bio: Optional[str] = ormar.String(max_length=20, nullable=True)


class Settings(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_settings")

    profile: Profile = ormar.ForeignKey(
        Profile, primary_key=True, related_name="settings"
    )
    theme: str = ormar.String(max_length=10, default="dark")


class Widget(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_widgets")

    id: int = ormar.Integer(primary_key=True)
    settings: Optional[Settings] = ormar.ForeignKey(Settings, related_name="widgets")


class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_categories")

    id: int = ormar.Integer(primary_key=True)
    name: Optional[str] = ormar.String(max_length=20, nullable=True)
    hits: int = ormar.Integer(default=0)


class PostCategory(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_posts_categories")

    id: int = ormar.Integer(primary_key=True)
    sort_order: Optional[int] = ormar.Integer(nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_posts")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=20)
    categories = ormar.ManyToMany(Category, through=PostCategory)


class Link(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_links")

    code: str = ormar.String(max_length=10, primary_key=True)
    weight: Optional[int] = ormar.Integer(nullable=True)


class Doc(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_docs")

    id: int = ormar.Integer(primary_key=True)
    cats = ormar.ManyToMany(Category, through=Link, related_name="docs")


class Tie(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_ties")

    a: int = ormar.Integer(primary_key=True)
    b: str = ormar.String(max_length=10, primary_key=True)
    weight: Optional[int] = ormar.Integer(nullable=True)


class Sheet(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="kod_sheets")

    id: int = ormar.Integer(primary_key=True)
    cats = ormar.ManyToMany(Category, through=Tie, related_name="sheets")


create_test_database = init_tests(base_ormar_config)

MEMBER = {"tenant_id": 1, "login": "alice"}

SETTINGS_KEYS = [
    pytest.param({"profile": {"member": MEMBER}}, id="nested_dicts"),
    pytest.param({"profile": {"member": (1, "alice")}}, id="nested_key"),
    pytest.param({"profile": (1, "alice")}, id="key"),
    pytest.param({"profile": Profile(member=Member(**MEMBER))}, id="model"),
    pytest.param({"profile": {"member": MEMBER}, "widgets": []}, id="empty_relation"),
]

CATEGORY_KEYS = [
    pytest.param({"id": 1, "postcategory": {"sort_order": 7}}, id="through"),
    pytest.param({"id": 1, "postcategory": None}, id="through_none"),
]


def through_of(category: Category) -> Optional[PostCategory]:
    """The through model a related category holds."""
    return category.postcategory  # type: ignore[attr-defined]


WAYS_TO_SET = [
    pytest.param(lambda key: Widget(id=1, settings=key), id="init"),
    pytest.param(
        lambda key: Widget.model_validate({"id": 1, "settings": key}),
        id="model_validate",
    ),
    pytest.param(lambda key: setattr_settings(key=key), id="setattr"),
    pytest.param(
        lambda key: Widget(id=1).update_from_dict({"settings": key}),
        id="update_from_dict",
    ),
]


def setattr_settings(key: Any) -> Widget:
    """Sets the settings of a new widget by assignment."""
    widget = Widget(id=1)
    widget.settings = key
    return widget


@pytest.mark.parametrize("set_settings", WAYS_TO_SET)
@pytest.mark.parametrize("key", SETTINGS_KEYS)
def test_dict_of_a_key_holding_a_foreign_key_builds_a_key_only_model(
    key: dict, set_settings: Callable[[Any], Widget]
) -> None:
    widget = set_settings(key)

    assert widget.settings is not None
    assert widget.settings.__pk_only__
    assert widget.settings.pk == (1, "alice")


def test_json_dict_of_a_key_holding_a_foreign_key_builds_a_key_only_model() -> None:
    widget = Widget.model_validate_json(
        '{"id": 1, "settings": {"profile": {"member": [1, "alice"]}}}'
    )

    assert widget.settings is not None
    assert widget.settings.__pk_only__


@pytest.mark.parametrize(
    "value",
    [
        pytest.param(
            {"profile": {"member": MEMBER, "bio": "hi"}}, id="key_part_full_dict"
        ),
        pytest.param({"profile": {"member": MEMBER}, "theme": "x"}, id="other_field"),
    ],
)
def test_dict_with_other_values_builds_a_full_model(value: dict) -> None:
    widget = Widget(id=1, settings=value)

    assert widget.settings is not None
    assert not widget.settings.__pk_only__


@pytest.mark.parametrize("value", CATEGORY_KEYS)
def test_many_to_many_dict_with_the_through_field_builds_a_key_only_model(
    value: dict,
) -> None:
    category = Post(title="a", categories=[value]).categories[0]

    assert category.__pk_only__
    assert category.name is None


def test_key_only_model_keeps_the_through_values() -> None:
    category = Post(
        title="a", categories=[{"id": 1, "postcategory": {"sort_order": 7}}]
    ).categories[0]

    through = through_of(category=category)
    assert through is not None
    assert through.sort_order == 7


def test_many_to_many_dict_with_other_fields_builds_a_full_model() -> None:
    category = Post(
        title="a",
        categories=[{"id": 1, "name": "x", "postcategory": {"sort_order": 7}}],
    ).categories[0]

    assert not category.__pk_only__


@pytest.mark.asyncio
@pytest.mark.parametrize("save_all", [False, True])
@pytest.mark.parametrize("key", SETTINGS_KEYS[:3])
async def test_save_related_keeps_the_columns_of_a_model_given_by_its_key(
    key: dict, save_all: bool
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            member = await Member.objects.create(tenant_id=1, login="alice")
            profile = await Profile.objects.create(member=member, bio="hi")
            await Settings.objects.create(profile=profile, theme="light")

            widget = await Widget(id=1, settings=key).save()
            await widget.save_related(follow=True, save_all=save_all)

            settings = await Settings.objects.select_related("profile").get()
            assert (settings.theme, settings.profile.bio) == ("light", "hi")
            assert await Widget.objects.filter(settings=(1, "alice")).count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("save_all", [False, True])
async def test_save_related_links_a_model_given_with_through_values(
    save_all: bool,
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Category.objects.create(id=1, name="news", hits=5)

            post = await Post(
                title="a", categories=[{"id": 1, "postcategory": {"sort_order": 7}}]
            ).save()
            await post.save_related(follow=True, save_all=save_all)

            category = await Category.objects.get(id=1)
            links = await PostCategory.objects.all()
            assert (category.name, category.hits) == ("news", 5)
            assert [link.sort_order for link in links] == [7]


KEY_ONLY_CATEGORIES = [
    pytest.param({"id": 1}, None, id="dict"),
    pytest.param({"id": 1, "postcategory": None}, None, id="dict_through_none"),
    pytest.param({"id": 1, "postcategory": {}}, None, id="dict_through_empty"),
    pytest.param(1, None, id="key"),
    pytest.param({"id": 1, "postcategory": {"sort_order": 7}}, 7, id="through"),
]

BUILD_POSTS = [
    pytest.param(lambda value: Post(title="a", categories=[value]), id="init"),
    pytest.param(
        lambda value: Post.model_validate({"title": "a", "categories": [value]}),
        id="model_validate",
    ),
    pytest.param(
        lambda value: Post.model_validate_json(
            Post(title="a", categories=[value]).model_dump_json()
        ),
        id="model_validate_json",
    ),
    pytest.param(
        lambda value: Post(**Post(title="a", categories=[value]).model_dump()),
        id="dump_init",
    ),
    pytest.param(
        lambda value: pickle.loads(pickle.dumps(Post(title="a", categories=[value]))),
        id="pickle",
    ),
]


async def stored_links() -> list[tuple]:
    """The through rows of posts and categories, as (post, category, sort)."""
    links = await PostCategory.objects.order_by("id").all()
    return [
        (link.post.id, link.category.id, link.sort_order)  # type: ignore[attr-defined]
        for link in links
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("follow", [False, True])
@pytest.mark.parametrize("save_all", [False, True])
@pytest.mark.parametrize("build", BUILD_POSTS)
@pytest.mark.parametrize("value, sort_order", KEY_ONLY_CATEGORIES)
async def test_save_related_links_a_model_given_by_its_key(
    value: Any,
    sort_order: Optional[int],
    build: Callable[[Any], Post],
    save_all: bool,
    follow: bool,
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Category.objects.create(id=1, name="news", hits=5)
            post = await build(value).save()

            await post.save_related(follow=follow, save_all=save_all)

            category = await Category.objects.get(id=1)
            assert (category.name, category.hits) == ("news", 5)
            assert await stored_links() == [(post.id, 1, sort_order)]


async def built_post(value: Any, assign: bool) -> Post:
    """
    A saved post holding ``value`` in its categories: given at init, or
    assigned by hand to the saved post.
    """
    if not assign:
        return await Post(title="a", categories=[value]).save()
    post = await Post(title="a").save()
    post.categories = [value]  # type: ignore[assignment]
    return post


@pytest.mark.asyncio
@pytest.mark.parametrize("assign", [False, True], ids=["init", "assign"])
@pytest.mark.parametrize(
    "value",
    [
        pytest.param({"id": 1}, id="defaults"),
        pytest.param({"id": 1, "postcategory": {"sort_order": 3}}, id="values"),
    ],
)
async def test_save_related_counts_a_written_link_once(
    value: dict, assign: bool
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Category.objects.create(id=1, name="news", hits=5)
            post = await built_post(value=value, assign=assign)

            first = await post.save_related()
            again = await post.save_related()

            assert (first, again) == (1, 0)
            assert len(await stored_links()) == 1


@pytest.mark.asyncio
async def test_save_related_counts_a_link_whose_through_values_change() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Category.objects.create(id=1, name="news", hits=5)
            post = await Post(
                title="a", categories=[{"id": 1, "postcategory": {"sort_order": 3}}]
            ).save()
            await post.save_related()

            post.categories[0].postcategory = {"sort_order": 4}  # type: ignore

            assert await post.save_related() == 1
            assert await stored_links() == [(post.id, 1, 4)]


@pytest.mark.asyncio
async def test_save_related_counts_no_link_stored_before() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            category = await Category.objects.create(id=1, name="news", hits=5)
            post = await Post.objects.create(title="a")
            await post.categories.add(category, sort_order=3)

            again = await Post.objects.get(id=post.id)
            again.categories = [{"id": 1, "postcategory": {"sort_order": 3}}]  # type: ignore[assignment]

            assert await again.save_related() == 0
            assert await stored_links() == [(post.id, 1, 3)]


@pytest.mark.asyncio
async def test_save_related_inserts_the_owner_and_links_a_key_only_model() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Category.objects.create(id=1, name="news", hits=5)
            post = Post(title="a", categories=[{"id": 1}])

            assert await post.save_related() == 2

            assert await stored_links() == [(post.id, 1, None)]


@pytest.mark.asyncio
async def test_save_related_links_a_key_only_model_on_the_reverse_side() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            post = await Post.objects.create(title="a")
            category = await Category(id=1, name="news", posts=[{"id": post.id}]).save()

            await category.save_related()

            assert await stored_links() == [(post.id, 1, None)]
            assert (await Post.objects.get(id=post.id)).title == "a"


@pytest.mark.asyncio
async def test_save_related_keeps_one_link_of_an_owner_linked_before() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            category = await Category.objects.create(id=1, name="news", hits=5)
            post = await Post.objects.create(title="a")
            await post.categories.add(category, sort_order=3)

            again = Post(id=post.id, title="a", categories=[{"id": 1}])
            await again.save_related()

            assert await stored_links() == [(post.id, 1, 3)]


@pytest.mark.asyncio
async def test_save_related_of_a_key_with_no_row_raises() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            post = await Post(title="a", categories=[99]).save()

            with pytest.raises(sqlalchemy.exc.IntegrityError):
                await post.save_related()


@pytest.mark.asyncio
async def test_save_related_of_a_through_model_with_a_required_field_raises() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Category.objects.create(id=1, name="news", hits=5)
            doc = await Doc(id=10, cats=[{"id": 1}]).save()

            with pytest.raises(pydantic.ValidationError, match="code"):
                await doc.save_related()


@pytest.mark.asyncio
async def test_full_dump_links_a_new_owner_without_the_old_link_key() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            category = await Category.objects.create(id=1, name="news", hits=5)
            post = await Post.objects.create(title="a")
            await post.categories.add(category, sort_order=3)
            loaded = await Post.objects.select_related("categories").get()
            dump = loaded.model_dump(exclude={"id"})

            copy = await Post(**{**dump, "title": "b"}).save()
            await copy.save_related(follow=True)

            links = await PostCategory.objects.order_by("id").all()
            assert [link.sort_order for link in links] == [3, 3]
            assert links[0].id != links[1].id
            assert (await Category.objects.get(id=1)).name == "news"


@pytest.mark.asyncio
async def test_through_model_with_its_own_key_is_linked_with_the_key() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Category.objects.create(id=1, name="news", hits=5)

            doc = await Doc(
                id=10, cats=[{"id": 1, "link": {"code": "k1", "weight": 3}}]
            ).save()
            await doc.save_related(follow=True)

            links = await Link.objects.all()
            assert [(link.code, link.weight) for link in links] == [("k1", 3)]
            assert (await Category.objects.get(id=1)).name == "news"


@pytest.mark.asyncio
async def test_through_model_with_a_composite_key_is_linked_with_the_key() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Category.objects.create(id=1, name="news", hits=5)

            sheet = await Sheet(
                id=10, cats=[{"id": 1, "tie": {"a": 1, "b": "x", "weight": 3}}]
            ).save()
            await sheet.save_related(follow=True)

            ties = await Tie.objects.all()
            assert [(tie.a, tie.b, tie.weight) for tie in ties] == [(1, "x", 3)]


THROUGH_KEYS = [
    pytest.param(
        Doc, Link, "link", {"code": "k1", "weight": 3}, ("code", "weight"), id="natural"
    ),
    pytest.param(
        Sheet,
        Tie,
        "tie",
        {"a": 1, "b": "x", "weight": 3},
        ("a", "b", "weight"),
        id="composite",
    ),
]


def append_with_through_model(owner, category, name, through, values) -> None:
    setattr(category, name, through(**values))
    owner.cats.append(category)


def append_with_through_dict(owner, category, name, through, values) -> None:
    setattr(category, name, values)
    owner.cats.append(category)


def assign_dicts(owner, category, name, through, values) -> None:
    owner.cats = [{"id": category.id, name: values}]


def assign_with_through_model(owner, category, name, through, values) -> None:
    setattr(category, name, through(**values))
    owner.cats = [category]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "edit",
    [
        append_with_through_model,
        append_with_through_dict,
        assign_dicts,
        assign_with_through_model,
    ],
)
@pytest.mark.parametrize("owner_cls, through, name, values, columns", THROUGH_KEYS)
async def test_through_model_key_is_kept_for_a_list_edited_by_hand(
    edit: Callable[..., None],
    owner_cls: type[ormar.Model],
    through: type[ormar.Model],
    name: str,
    values: dict,
    columns: tuple,
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            category = await Category.objects.create(id=1, name="news", hits=5)
            owner = await owner_cls(id=10).save()
            edit(owner, category, name, through, values)

            await owner.save_related()

            rows = await through.objects.all()
            stored = [tuple(getattr(row, column) for column in columns) for row in rows]
            assert stored == [tuple(values[column] for column in columns)]
            assert (await Category.objects.get(id=1)).name == "news"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "load",
    [
        pytest.param(lambda: Widget.objects.get(id=1), id="get"),
        pytest.param(
            lambda: Widget.objects.select_related("settings").get(id=1),
            id="settings",
        ),
        pytest.param(
            lambda: Widget.objects.select_related("settings__profile").get(id=1),
            id="profile",
        ),
        pytest.param(
            lambda: Widget.objects.select_related("settings__profile__member").get(
                id=1
            ),
            id="member",
        ),
        pytest.param(
            lambda: Settings.objects.select_related("widgets").get(),
            id="reverse",
        ),
    ],
)
async def test_loads_a_chain_of_foreign_keys_in_the_key(load: Callable) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            member = await Member.objects.create(tenant_id=1, login="alice")
            profile = await Profile.objects.create(member=member)
            settings = await Settings.objects.create(profile=profile)
            await Widget.objects.create(id=1, settings=settings)

            loaded = await load()

            widget = loaded if isinstance(loaded, Widget) else loaded.widgets[0]
            assert widget.settings is not None
            assert widget.settings.profile.member.pk == (1, "alice")
