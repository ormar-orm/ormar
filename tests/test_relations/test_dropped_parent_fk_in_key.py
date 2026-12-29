"""
A parent whose primary key holds a foreign key: its children keep the key once
the parent is freed, and the parent itself stays usable once the model its key
refers to is freed.

Models register their relations in the order of a set of names, so without the
``registered`` fixture the hash seed of the interpreter would decide whether the
children are registered before the parent has its key.
"""

import copy
import gc
import pickle
from typing import Any, Awaitable, Callable, Iterator, NamedTuple, Optional

import pydantic
import pytest
import sqlalchemy

import ormar
from ormar.exceptions import RelationshipInstanceError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class User(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_users")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)


class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_members")

    tenant_id: int = ormar.Integer(primary_key=True, autoincrement=False)
    login: str = ormar.String(primary_key=True, max_length=20)


class Profile(ormar.Model):
    """The key is a foreign key."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_profiles")

    owner: User = ormar.ForeignKey(User, primary_key=True, related_name="profiles")
    note: Optional[str] = ormar.String(max_length=20, nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_posts")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    parent: Optional[Profile] = ormar.ForeignKey(Profile, related_name="kids")


class Ledger(ormar.Model):
    """The key is a foreign key and a plain column."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_ledgers")

    owner: User = ormar.ForeignKey(
        User, primary_key=True, name="user_id", related_name="ledgers"
    )
    year: int = ormar.Integer(primary_key=True, autoincrement=False)
    note: Optional[str] = ormar.String(max_length=20, nullable=True)


class Entry(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_entries")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    parent: Optional[Ledger] = ormar.ForeignKey(
        Ledger,
        columns={"user_id": "ledger_user", "year": "ledger_year"},
        related_name="kids",
    )


class Badge(ormar.Model):
    """The key is a foreign key of two columns."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_badges")

    owner: Member = ormar.ForeignKey(
        Member,
        primary_key=True,
        columns={"tenant_id": "tenant_id", "login": "login"},
        related_name="badges",
    )
    note: Optional[str] = ormar.String(max_length=20, nullable=True)


class Scan(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_scans")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    parent: Optional[Badge] = ormar.ForeignKey(
        Badge,
        columns={"tenant_id": "badge_tenant", "login": "badge_login"},
        related_name="kids",
    )


class Checked(ormar.Model):
    """As ``Profile``, with a validator, so rows are built by ``__init__``."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_checked")

    owner: User = ormar.ForeignKey(User, primary_key=True, related_name="checked")
    note: Optional[str] = ormar.String(max_length=20, nullable=True)

    @pydantic.field_validator("note")
    @classmethod
    def keep_note(cls, value: Optional[str]) -> Optional[str]:
        return value


class CheckedPost(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_checked_posts")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    parent: Optional[Checked] = ormar.ForeignKey(Checked, related_name="kids")


class Enrollment(ormar.Model):
    """The key is two foreign keys."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_enrollments")

    owner: User = ormar.ForeignKey(
        User, primary_key=True, name="user_id", related_name="enrollments"
    )
    member: Member = ormar.ForeignKey(
        Member,
        primary_key=True,
        columns={"tenant_id": "tenant_id", "login": "login"},
        related_name="enrollments",
    )
    note: Optional[str] = ormar.String(max_length=20, nullable=True)


class Mark(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_marks")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    parent: Optional[Enrollment] = ormar.ForeignKey(
        Enrollment,
        columns={
            "user_id": "mark_user",
            "tenant_id": "mark_tenant",
            "login": "mark_login",
        },
        related_name="kids",
    )


class Avatar(ormar.Model):
    """One to one child of a model whose key is a foreign key."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_avatars")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    profile: Optional[Profile] = ormar.OneToOne(Profile, related_name="avatar")


class Settings(ormar.Model):
    """The key is a foreign key to a model whose key is a foreign key."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_settings")

    profile: Profile = ormar.OneToOne(
        Profile, primary_key=True, related_name="settings"
    )


class Option(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_options")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    settings: Optional[Settings] = ormar.ForeignKey(Settings, related_name="options")


class RequiredPost(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_required_posts")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    parent: Profile = ormar.ForeignKey(
        Profile, related_name="required_kids", nullable=False
    )


class PartialPost(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="keyfk_partial_posts", partial_updates=True
    )

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    title: Optional[str] = ormar.String(max_length=20, nullable=True)
    parent: Optional[Profile] = ormar.ForeignKey(Profile, related_name="partial_kids")


class Product(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="keyfk_products",
        constraints=[ormar.UniqueColumns("tenant_id", "sku")],
    )

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    tenant_id: int = ormar.Integer(nullable=False)
    sku: Optional[str] = ormar.String(max_length=20, nullable=True)


class Stock(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_stocks")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    product: Optional[Product] = ormar.ForeignKey(
        Product,
        to_field=["tenant_id", "sku"],
        columns={"tenant_id": "product_tenant", "sku": "product_sku"},
        related_name="stocks",
    )


class Team(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_teams")

    tenant_id: int = ormar.Integer(primary_key=True, autoincrement=False)
    id: int = ormar.Integer(primary_key=True, autoincrement=False)


class Player(ormar.Model):
    """The key column ``tenant_id`` is shared with a foreign key outside the key."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_players")

    tenant_id: int = ormar.Integer(primary_key=True, autoincrement=False)
    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    team: Optional[Team] = ormar.ForeignKey(
        Team, columns={"tenant_id": "tenant_id", "id": "team_id"}, nullable=True
    )


class Goal(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_goals")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    player: Optional[Player] = ormar.ForeignKey(
        Player,
        columns={"tenant_id": "player_tenant", "id": "player_id"},
        related_name="goals",
    )


class Owner(ormar.Model):
    """The whole key is a column shared with a one to one relation."""

    ormar_config = base_ormar_config.copy(tablename="keyfk_owners")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    user: Optional[User] = ormar.OneToOne(User, name="id", related_name="owner")


class Car(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="keyfk_cars")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    owner: Optional[Owner] = ormar.ForeignKey(Owner, related_name="cars")


class Keyed(ormar.Model):
    """The key is inherited from an abstract model."""

    ormar_config = base_ormar_config.copy(abstract=True)

    owner: User = ormar.ForeignKey(User, primary_key=True)
    day: int = ormar.Integer(primary_key=True, autoincrement=False)


class Dated(Keyed):
    ormar_config = base_ormar_config.copy(tablename="keyfk_dated")


create_test_database = init_tests(base_ormar_config)


class Shape(NamedTuple):
    """
    A parent whose key holds a foreign key, and its child.

    :ivar parent: model whose key holds the foreign key ``owner``
    :ivar child: model with the foreign key ``parent``
    :ivar owner: model the key of the parent refers to
    :ivar back_name: name of the owner's list of parents
    :ivar owners: values of two owners
    :ivar owner_key: key of the first owner
    :ivar values: other values of the parent
    :ivar keys: keys of the parent, one per owner
    """

    parent: Any
    child: Any
    owner: Any
    back_name: str
    owners: tuple[dict, dict]
    owner_key: Any
    values: dict
    keys: tuple[Any, Any]

    def build(self, owner: Any, build: Optional[Callable] = None, **values: Any) -> Any:
        """
        :param owner: value given for the owner
        :type owner: Any
        :param build: builds the parent, the model class by default
        :type build: Optional[Callable]
        :param values: more values of the parent
        :type values: Any
        :return: the parent
        :rtype: Any
        """
        return (build or self.parent)(owner=owner, **self.values, **values)

    def first_owner(self, **values: Any) -> Any:
        """
        :param values: more values of the owner
        :type values: Any
        :return: the first owner
        :rtype: Any
        """
        return self.owner(**self.owners[0], **values)

    def linked(self) -> Any:
        """
        :return: a parent holding its owner and a list of one child
        :rtype: Any
        """
        return self.build(owner=self.first_owner(), kids=[self.child(id=1)])


SHAPES = {
    "single": Shape(
        parent=Profile,
        child=Post,
        owner=User,
        back_name="profiles",
        owners=({"id": 1}, {"id": 2}),
        owner_key=1,
        values={},
        keys=(1, 2),
    ),
    "composite": Shape(
        parent=Ledger,
        child=Entry,
        owner=User,
        back_name="ledgers",
        owners=({"id": 1}, {"id": 2}),
        owner_key=1,
        values={"year": 7},
        keys=((1, 7), (2, 7)),
    ),
    "to-composite": Shape(
        parent=Badge,
        child=Scan,
        owner=Member,
        back_name="badges",
        owners=({"tenant_id": 1, "login": "a"}, {"tenant_id": 2, "login": "b"}),
        owner_key=(1, "a"),
        values={},
        keys=((1, "a"), (2, "b")),
    ),
    "with-validator": Shape(
        parent=Checked,
        child=CheckedPost,
        owner=User,
        back_name="checked",
        owners=({"id": 1}, {"id": 2}),
        owner_key=1,
        values={},
        keys=(1, 2),
    ),
    "two-foreign-keys": Shape(
        parent=Enrollment,
        child=Mark,
        owner=User,
        back_name="enrollments",
        owners=({"id": 1}, {"id": 2}),
        owner_key=1,
        values={"member": (1, "a")},
        keys=((1, 1, "a"), (2, 1, "a")),
    ),
}


class OrderedNames(set):
    """Set of relation names iterated in a chosen order."""

    def __init__(self, names: list[str]) -> None:
        """
        :param names: the names in the order to iterate
        :type names: list[str]
        """
        super().__init__(names)
        self.names = names

    def __iter__(self) -> Iterator[str]:
        """
        :return: the names in the chosen order
        :rtype: Iterator[str]
        """
        return iter(self.names)


def register_in_order(
    monkeypatch: pytest.MonkeyPatch, model: Any, children_first: bool
) -> None:
    """
    Makes the model register its relations in a fixed order in every way it is
    built: ``__init__``, database rows and ``model_construct()``.

    :param monkeypatch: undoes the change after the test
    :type monkeypatch: pytest.MonkeyPatch
    :param model: model class
    :type model: Any
    :param children_first: register the reverse relations before the foreign
        keys, or after them
    :type children_first: bool
    """
    model.trusted_row_construction()
    fields = sorted(
        model.extract_related_fields(),
        key=lambda field: field.virtual is not children_first,
    )
    names = [field.name for field in fields]
    monkeypatch.setattr(model, "_related_fields", fields)
    monkeypatch.setattr(model, "_related_names", OrderedNames(names=names))
    monkeypatch.setattr(model, "_row_relation_names", tuple(names))


@pytest.fixture(params=[True, False], ids=["children-first", "key-first"])
def registered(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    for model in (*(shape.parent for shape in SHAPES.values()), Settings):
        register_in_order(
            monkeypatch=monkeypatch, model=model, children_first=request.param
        )


@pytest.fixture(params=list(SHAPES.values()), ids=list(SHAPES))
def shape(request: pytest.FixtureRequest) -> Shape:
    return request.param


def freed(build: Callable[[], Any], keep: Callable[[Any], Any]) -> Any:
    """
    :param build: builds a graph
    :type build: Callable[[], Any]
    :param keep: picks the model to keep
    :type keep: Callable[[Any], Any]
    :return: the kept model, alone after the rest of the graph is dropped
    :rtype: Any
    """
    kept = keep(build())
    gc.collect()
    return kept


def first_kid(parent: Any) -> Any:
    return parent.kids[0]


async def seed(shape: Shape) -> None:
    """
    Saves two owners, the parent of the first one and its child.

    :param shape: models to save
    :type shape: Shape
    """
    await Member(tenant_id=1, login="a").save()
    await Member(tenant_id=2, login="b").save()
    await User(id=1).save()
    await User(id=2).save()
    parent = await shape.build(owner=shape.owner_key).save()
    await shape.child(id=1, parent=parent).save()


async def stored_parent_key(model: Any, name: str = "parent") -> Any:
    """
    :param model: model with one row
    :type model: Any
    :param name: name of its foreign key
    :type name: str
    :return: key of the parent in the row, None without a parent
    :rtype: Any
    """
    parent = getattr(await model.objects.get(id=1), name)
    return parent and parent.pk


def owner_dict(shape: Shape) -> dict:
    return {"owner": dict(shape.owners[0]), "kids": [{"id": 1}], **shape.values}


def json_dict(shape: Shape) -> str:
    return pydantic.TypeAdapter(dict).dump_json(owner_dict(shape=shape)).decode()


IN_MEMORY_BUILDS: dict[str, Callable[[Shape], Any]] = {
    "init-model": lambda shape: shape.linked(),
    "init-key": lambda shape: shape.build(
        owner=shape.owner_key, kids=[shape.child(id=1)]
    ),
    "init-dicts": lambda shape: shape.parent(**owner_dict(shape=shape)),
    "model-validate": lambda shape: shape.parent.model_validate(
        owner_dict(shape=shape)
    ),
    "model-validate-json": lambda shape: shape.parent.model_validate_json(
        json_dict(shape=shape)
    ),
    "construct-model": lambda shape: shape.build(
        owner=shape.first_owner(),
        build=shape.parent.model_construct,
        kids=[shape.child(id=1)],
    ),
    "construct-key": lambda shape: shape.build(
        owner=shape.owner_key,
        build=shape.parent.model_construct,
        kids=[shape.child(id=1)],
    ),
    "pickle": lambda shape: pickle.loads(pickle.dumps(shape.linked())),
    "deepcopy": lambda shape: copy.deepcopy(shape.linked()),
}


@pytest.mark.parametrize("build", IN_MEMORY_BUILDS.values(), ids=IN_MEMORY_BUILDS)
def test_child_of_a_built_parent_keeps_its_key(
    registered: None, shape: Shape, build: Callable[[Shape], Any]
) -> None:
    child = freed(build=lambda: build(shape), keep=first_kid)
    assert child.parent.pk == shape.keys[0]


async def select_children(shape: Shape) -> Any:
    return await shape.parent.objects.select_related("kids").get()


async def select_owner_and_children(shape: Shape) -> Any:
    return await shape.parent.objects.select_related(["owner", "kids"]).get()


async def select_from_owner(shape: Shape) -> Any:
    owner = await shape.owner.objects.select_related(f"{shape.back_name}__kids").get(
        **shape.owners[0]
    )
    return getattr(owner, shape.back_name)[0]


async def pickle_from_owner(shape: Shape) -> Any:
    owner = await shape.owner.objects.select_related(f"{shape.back_name}__kids").get(
        **shape.owners[0]
    )
    return getattr(pickle.loads(pickle.dumps(owner)), shape.back_name)[0]


async def prefetch_children(shape: Shape) -> Any:
    return await shape.parent.objects.prefetch_related("kids").get()


LOADS = [
    pytest.param(select_children, id="select-children"),
    pytest.param(select_owner_and_children, id="select-owner-and-children"),
    pytest.param(select_from_owner, id="select-from-owner"),
    pytest.param(pickle_from_owner, id="pickle-from-owner"),
    pytest.param(prefetch_children, id="prefetch-children"),
]


async def loaded_child(
    shape: Shape, load: Callable[[Shape], Awaitable[Any]] = select_children
) -> Any:
    """
    :param shape: models with saved rows
    :type shape: Shape
    :param load: loads the parent
    :type load: Callable[[Shape], Awaitable[Any]]
    :return: a loaded child whose parent was freed
    :rtype: Any
    """
    child = first_kid(await load(shape))
    gc.collect()
    return child


@pytest.mark.asyncio
@pytest.mark.parametrize("load", LOADS)
async def test_update_keeps_the_key_of_a_loaded_parent(
    registered: None, shape: Shape, load: Callable[[Shape], Awaitable[Any]]
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed(shape=shape)
            child = await loaded_child(shape=shape, load=load)
            await child.update()
            assert child.parent.pk == shape.keys[0]
            assert await stored_parent_key(model=shape.child) == shape.keys[0]


async def bulk_update(child: Any) -> None:
    await type(child).objects.bulk_update(objects=[child])


async def pickle_and_update(child: Any) -> None:
    await pickle.loads(pickle.dumps(child)).update()


async def recreate(child: Any) -> None:
    await type(child).objects.delete(each=True)
    await type(child).objects.bulk_create(objects=[child])


WRITES = [
    pytest.param(lambda child: child.update(id=1), id="update-keyword"),
    pytest.param(lambda child: child.upsert(), id="upsert"),
    pytest.param(lambda child: child.save_related(save_all=True), id="save-related"),
    pytest.param(bulk_update, id="bulk-update"),
    pytest.param(pickle_and_update, id="pickle-update"),
    pytest.param(recreate, id="bulk-create"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("write", WRITES)
async def test_writes_keep_the_key_of_a_freed_parent(
    registered: None, shape: Shape, write: Callable[[Any], Awaitable[Any]]
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed(shape=shape)
            await write(await loaded_child(shape=shape))
            assert await stored_parent_key(model=shape.child) == shape.keys[0]


@pytest.mark.asyncio
async def test_partial_update_keeps_the_key_of_a_freed_parent(registered: None) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed(shape=SHAPES["single"])
            await PartialPost(id=1, parent=1).save()
            profile = await Profile.objects.select_related("partial_kids").get()
            post = profile.partial_kids[0]
            del profile
            gc.collect()
            await post.update(title="new")
            row = await PartialPost.objects.get(id=1)
    assert (post.parent, row.title, row.parent) == (
        Profile(owner=1),
        "new",
        post.parent,
    )


@pytest.mark.asyncio
async def test_required_foreign_key_to_a_freed_parent_is_kept(registered: None) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed(shape=SHAPES["single"])
            await RequiredPost(id=1, parent=1).save()
            profile = await Profile.objects.select_related("required_kids").get()
            post = profile.required_kids[0]
            del profile
            gc.collect()
            await post.update()
            assert await stored_parent_key(model=RequiredPost) == 1


@pytest.mark.asyncio
async def test_one_to_one_child_keeps_the_key_of_a_freed_parent(
    registered: None,
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed(shape=SHAPES["single"])
            await Avatar(id=1, profile=1).save()
            profile = await Profile.objects.select_related("avatar").get()
            avatar = profile.avatar
            del profile
            gc.collect()
            await avatar.update()
            assert await stored_parent_key(model=Avatar, name="profile") == 1


@pytest.mark.asyncio
async def test_child_three_levels_below_keeps_the_key(registered: None) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed(shape=SHAPES["single"])
            await Settings(profile=1).save()
            await Option(id=1, settings=1).save()
            user = await User.objects.select_related("profiles__settings__options").get(
                id=1
            )
            option = user.profiles[0].settings.options[0]
            del user
            gc.collect()
            await option.update()
            assert await stored_parent_key(model=Option, name="settings") == 1


def test_key_change_reaches_a_child_three_levels_below() -> None:
    user = User(id=1)
    profile = Profile(owner=user)
    settings = Settings(profile=profile, options=[Option(id=1)])
    user.id = 5
    option = settings.options[0]
    del user, profile, settings
    gc.collect()
    assert option.settings.pk == 5


def assign_owner(shape: Shape, parent: Any) -> Any:
    parent.owner = shape.owner(**shape.owners[1])
    return parent.owner


def assign_owner_key(shape: Shape, parent: Any) -> Any:
    parent.owner = dict(shape.owners[1])
    return parent.owner


def assign_to_list(shape: Shape, parent: Any) -> Any:
    owner = shape.owner(**shape.owners[1])
    setattr(owner, shape.back_name, [parent])
    return owner


def change_owner_key(shape: Shape, parent: Any) -> Any:
    parent.owner.update_from_dict(shape.owners[1])
    return parent.owner


KEY_CHANGES = [
    pytest.param(assign_owner, id="assign-owner"),
    pytest.param(assign_owner_key, id="assign-owner-key"),
    pytest.param(assign_to_list, id="assign-to-list"),
    pytest.param(change_owner_key, id="change-owner-key"),
]


@pytest.mark.parametrize("change", KEY_CHANGES)
def test_child_gets_the_new_key_of_its_freed_parent(
    shape: Shape, change: Callable[[Shape, Any], Any]
) -> None:
    parent = shape.linked()
    child = first_kid(parent)
    owner = change(shape, parent)
    del parent, owner
    gc.collect()
    assert child.parent.pk == shape.keys[1]


@pytest.mark.parametrize("change", KEY_CHANGES)
def test_changed_key_changes_the_hash_and_the_lists(
    shape: Shape, change: Callable[[Shape, Any], Any]
) -> None:
    parent = shape.linked()
    hash(parent)
    owner = change(shape, parent)
    same = shape.build(owner=dict(shape.owners[1]))
    assert parent.pk == shape.keys[1]
    assert hash(parent) == hash(same)
    assert same in getattr(owner, shape.back_name)


def test_child_removed_by_hand_gets_the_new_key_of_the_owner() -> None:
    user = User(id=1)
    ledger = Ledger(owner=user, year=7, kids=[Entry(id=1)])
    user.ledgers.pop(0)
    user.id = 2
    entry = ledger.kids[0]
    del user, ledger
    gc.collect()
    assert entry.parent.pk == (2, 7)


@pytest.mark.asyncio
@pytest.mark.parametrize("freed_parent", [False, True], ids=["live", "freed"])
@pytest.mark.parametrize("parent_saved", [False, True], ids=["unsaved", "saved"])
async def test_write_after_the_parent_moved_uses_its_new_key(
    freed_parent: bool, parent_saved: bool
) -> None:
    """A freed parent and a live one give the same write."""
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed(shape=SHAPES["composite"])
            ledger = await select_children(shape=SHAPES["composite"])
            entry = first_kid(ledger)
            if parent_saved:
                await Ledger(owner=2, year=7).save()
            user = User(id=2)
            user.ledgers = [ledger]
            if freed_parent:
                del ledger, user
                gc.collect()
            if parent_saved:
                await entry.update()
                assert await stored_parent_key(model=Entry) == (2, 7)
            else:
                with pytest.raises(sqlalchemy.exc.IntegrityError):
                    await entry.update()


def move_by_assignment(ledger: Any, owner: Any) -> None:
    ledger.owner = owner


def move_by_list(ledger: Any, owner: Any) -> None:
    owner.ledgers = [ledger]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "move",
    [
        pytest.param(move_by_assignment, id="assignment"),
        pytest.param(move_by_list, id="list"),
    ],
)
async def test_moved_parent_updates_its_own_row(
    move: Callable[[Any, Any], None],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            for owner_id in (1, 2):
                await User(id=owner_id).save()
            await Ledger(owner=1, year=7).save()
            ledger = await Ledger.objects.get()
            move(ledger, await User.objects.get(id=2))
            await ledger.update(note="moved")
            rows = await Ledger.objects.all()
    assert [(row.pk, row.note) for row in rows] == [((2, 7), "moved")]


async def bulk_update_note(ledger: Any) -> None:
    ledger.note = "moved"
    await Ledger.objects.bulk_update(objects=[ledger])


async def upsert_moved(ledger: Any) -> None:
    ledger.note = "moved"
    await ledger.upsert()


MOVED_WRITES = [
    pytest.param(lambda ledger: ledger.update(note="moved"), id="update"),
    pytest.param(upsert_moved, id="upsert"),
    pytest.param(bulk_update_note, id="bulk-update"),
]


async def moved_ledger(taken: bool) -> Any:
    """
    :param taken: save another ledger under the key the ledger moves to
    :type taken: bool
    :return: a loaded ledger of the first user, moved by the list of the second
    :rtype: Any
    """
    owners = [await User(id=owner_id).save() for owner_id in (1, 2)]
    await Ledger(owner=1, year=7, note="own").save()
    if taken:
        await Ledger(owner=2, year=7, note="other").save()
    ledger = await Ledger.objects.get(owner=1)
    owners[1].ledgers = [ledger]
    return ledger


async def stored_ledgers() -> list[tuple]:
    """
    :return: key and note of every ledger row
    :rtype: list[tuple]
    """
    rows = await Ledger.objects.all()
    return sorted((row.pk, row.note) for row in rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("write", MOVED_WRITES)
async def test_moved_parent_is_written_under_its_new_key(
    write: Callable[[Any], Awaitable[Any]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await write(await moved_ledger(taken=False))
            assert await stored_ledgers() == [((2, 7), "moved")]


@pytest.mark.asyncio
@pytest.mark.parametrize("write", MOVED_WRITES)
async def test_moved_parent_does_not_overwrite_the_row_of_its_new_key(
    write: Callable[[Any], Awaitable[Any]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            ledger = await moved_ledger(taken=True)
            with pytest.raises(sqlalchemy.exc.IntegrityError):
                async with base_ormar_config.database.transaction():
                    await write(ledger)
            assert await stored_ledgers() == [((1, 7), "own"), ((2, 7), "other")]


@pytest.mark.asyncio
async def test_deleting_a_moved_parent_leaves_the_row_of_its_new_key() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await (await moved_ledger(taken=True)).delete()
            assert await stored_ledgers() == [((2, 7), "other")]


@pytest.mark.asyncio
@pytest.mark.parametrize("load", ["load", "load_all"])
async def test_loading_a_moved_parent_reads_its_own_row(load: str) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            ledger = await moved_ledger(taken=True)
            await getattr(ledger, load)()
    assert (ledger.pk, ledger.note) == ((1, 7), "own")


@pytest.mark.parametrize(
    "build",
    [IN_MEMORY_BUILDS["construct-model"], IN_MEMORY_BUILDS["construct-key"]],
    ids=["model", "key"],
)
def test_constructed_parent_is_found_by_its_key(
    registered: None, shape: Shape, build: Callable[[Shape], Any]
) -> None:
    parent = build(shape)
    same = shape.build(owner=shape.owner_key)
    assert same in {parent}
    assert same in getattr(parent.owner, shape.back_name)


def orphan(shape: Shape) -> Any:
    """
    :param shape: models to build
    :type shape: Shape
    :return: a parent listed by its owner, which was freed
    :rtype: Any
    """
    return freed(
        build=lambda: shape.first_owner(
            **{shape.back_name: [{"kids": [{"id": 1}], **shape.values}]}
        ),
        keep=lambda owner: getattr(owner, shape.back_name)[0],
    )


KEY_READS: dict[str, Callable[[Any], Any]] = {
    "pk": lambda parent: parent.pk,
    "copy": lambda parent: copy.copy(parent).pk,
    "deepcopy": lambda parent: copy.deepcopy(parent).pk,
    "pickle": lambda parent: pickle.loads(pickle.dumps(parent)).pk,
    "child": lambda parent: parent.kids[0].parent.pk,
}


@pytest.mark.parametrize("read", KEY_READS.values(), ids=KEY_READS)
def test_parent_keeps_its_key_once_its_owner_is_freed(
    shape: Shape, read: Callable[[Any], Any]
) -> None:
    assert read(orphan(shape=shape)) == shape.keys[0]


def test_reading_the_key_does_not_build_the_freed_owner(shape: Shape) -> None:
    parent = orphan(shape=shape)
    dropped = parent.__dict__["owner"]
    assert parent.pk == shape.keys[0]
    assert parent.__dict__["owner"] is dropped


def test_restoring_the_freed_owner_leaves_the_key_of_the_row(shape: Shape) -> None:
    parent = orphan(shape=shape)
    parent.set_persisted(persisted=True)
    assert parent.owner is not None
    assert parent._orm_persisted_key is None


def test_parent_of_a_freed_owner_equals_another_one(shape: Shape) -> None:
    assert orphan(shape=shape) == shape.build(owner=shape.owner_key)


def test_parent_of_a_freed_owner_takes_children(shape: Shape) -> None:
    parent = orphan(shape=shape)
    parent.kids = [shape.child(id=5)]
    child = first_kid(parent)
    del parent
    gc.collect()
    assert child.parent.pk == shape.keys[0]


def test_key_part_without_a_value_stays_none_once_the_other_is_freed() -> None:
    user = User(id=1)
    enrollment = Enrollment.model_construct(owner=user)
    user.enrollments = [enrollment]
    enrollment.owner = user
    del user
    gc.collect()
    assert enrollment.pk is None


@pytest.mark.parametrize("sku, kept", [("a", True), (None, False)])
def test_key_of_unique_columns_is_kept_only_when_whole(
    sku: Optional[str], kept: bool
) -> None:
    product = Product(id=1, tenant_id=2, sku=sku, stocks=[Stock(id=1)])
    stock = product.stocks[0]
    del product
    gc.collect()
    assert (stock.product is not None) is kept


def constructed_player() -> Any:
    return Player.model_construct(id=3, team=Team(tenant_id=1, id=2))


def constructed_player_given_goals() -> Any:
    return Player.model_construct(
        id=3, team=Team(tenant_id=1, id=2), goals=[Goal(id=1)]
    )


def player_given_the_team_later() -> Any:
    player = Player.model_construct(id=3)
    player.team = Team(tenant_id=1, id=2)
    return player


def player_given_the_id_last() -> Any:
    player = Player.model_construct(team=Team(tenant_id=1, id=2), goals=[Goal(id=1)])
    player.id = 3
    return player


@pytest.mark.parametrize(
    "model",
    [
        *(shape.parent for shape in SHAPES.values()),
        Settings,
        Player,
        Owner,
        Dated,
        Post,
        User,
        Member,
    ],
    ids=lambda model: model.__name__,
)
def test_both_sides_know_if_the_foreign_key_is_in_the_primary_key(model: Any) -> None:
    for name in model.extract_related_names():
        field = model.ormar_config.model_fields[name]
        source, foreign_key = (
            (field.to, field.get_related_name()) if field.virtual else (model, name)
        )
        in_key = foreign_key in source.ormar_config.pk.relation_parts
        assert field.links_primary_key is in_key


@pytest.mark.parametrize("children_first", [True, False])
@pytest.mark.parametrize(
    "build",
    [
        constructed_player,
        constructed_player_given_goals,
        player_given_the_team_later,
        player_given_the_id_last,
    ],
)
def test_child_keeps_a_key_column_set_by_a_foreign_key_outside_the_key(
    build: Callable[[], Any], children_first: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    register_in_order(
        monkeypatch=monkeypatch, model=Player, children_first=children_first
    )
    player = build()
    if not player.goals:
        player.goals = [Goal(id=1)]
    goal = player.goals[0]
    del player
    gc.collect()
    assert goal.player.pk == (1, 3)


def test_constructed_model_refuses_a_value_that_is_no_key() -> None:
    with pytest.raises(RelationshipInstanceError):
        Player.model_construct(id=3, team="x")


def test_child_reads_none_while_a_part_of_the_shared_key_is_missing() -> None:
    player = Player.model_construct(team=Team(tenant_id=1, id=2))
    player.goals = [Goal(id=1)]
    goal = player.goals[0]
    del player
    gc.collect()
    assert goal.player is None


def test_child_keeps_a_key_stored_by_a_one_to_one_outside_the_key() -> None:
    owner = Owner.model_construct(user=User(id=4))
    owner.cars = [Car(id=1)]
    car = owner.cars[0]
    del owner
    gc.collect()
    assert car.owner.pk == 4


@pytest.mark.asyncio
async def test_write_keeps_a_key_column_set_by_a_foreign_key_outside_the_key() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Team(tenant_id=1, id=2).save()
            await Player(tenant_id=1, id=3, team=(1, 2)).save()
            player = constructed_player()
            player.goals = [Goal(id=1)]
            goal = player.goals[0]
            del player
            gc.collect()
            await goal.save()
            assert await stored_parent_key(model=Goal, name="player") == (1, 3)


def test_key_part_of_a_freed_owner_can_be_set_to_none(shape: Shape) -> None:
    parent = orphan(shape=shape)
    child = first_kid(parent)
    parent.owner = None
    assert (parent.owner, parent.pk) == (None, None)
    del parent
    gc.collect()
    assert child.parent is None


async def set_note(shape: Shape, parent: Any) -> None:
    await parent.update(note="new")
    assert (await shape.parent.objects.get(owner=shape.owner_key)).note == "new"


async def upsert_note(shape: Shape, parent: Any) -> None:
    parent.note = "new"
    await parent.upsert()
    assert (await shape.parent.objects.get(owner=shape.owner_key)).note == "new"


async def load_parent(shape: Shape, parent: Any) -> None:
    await parent.load()
    assert parent.pk == shape.keys[0]


async def load_all_of_parent(shape: Shape, parent: Any) -> None:
    await parent.load_all()
    assert [child.id for child in parent.kids] == [1]


async def add_child(shape: Shape, parent: Any) -> None:
    await parent.kids.add(shape.child(id=2))
    assert await parent.kids.count() == 2


async def delete_parent(shape: Shape, parent: Any) -> None:
    await shape.child.objects.delete(each=True)
    await parent.delete()
    assert await shape.parent.objects.count() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "use",
    [
        pytest.param(set_note, id="update"),
        pytest.param(upsert_note, id="upsert"),
        pytest.param(load_parent, id="load"),
        pytest.param(load_all_of_parent, id="load-all"),
        pytest.param(add_child, id="add-child"),
        pytest.param(delete_parent, id="delete"),
    ],
)
async def test_loaded_parent_is_usable_once_its_owner_is_freed(
    shape: Shape, use: Callable[[Shape, Any], Awaitable[None]]
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await seed(shape=shape)
            parent = await select_from_owner(shape=shape)
            gc.collect()
            await use(shape, parent)
