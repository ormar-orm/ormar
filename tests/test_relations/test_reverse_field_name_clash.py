from datetime import date
from decimal import Decimal
from enum import Enum
from typing import (
    Annotated,
    Any,
    Callable,
    ForwardRef,
    List,
    Literal,
    Optional,
    TypeVar,
    Union,
)
from uuid import UUID

import pydantic
import pytest

import ormar
from ormar.exceptions import ModelDefinitionError
from ormar.models.helpers.related_names_validation import is_plain_data
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Side(Enum):
    LEFT = "left"


class Player(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clash_players")

    id: int = ormar.Integer(primary_key=True)
    coach = ormar.ForeignKey(ForwardRef("Coach"), related_name="players")


class Coach(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clash_coaches")

    id: int = ormar.Integer(primary_key=True)
    fans = ormar.ManyToMany(ForwardRef("Player"), related_name="idols")


Player.update_forward_refs()
Coach.update_forward_refs()


class User(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clash_users")

    id: int = ormar.Integer(primary_key=True)
    profile = ormar.OneToOne(
        ForwardRef("Profile"), related_name="user", db_constraint=False
    )
    spouse = ormar.ForeignKey(ForwardRef("User"), related_name="spouse")
    posts = ormar.ManyToMany(ForwardRef("Post"), related_name="fans")


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clash_profiles")

    id: int = ormar.Integer(primary_key=True)
    user = ormar.OneToOne(User, related_name="profile")


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clash_posts")

    id: int = ormar.Integer(primary_key=True)
    user = ormar.ForeignKey(User)


User.update_forward_refs(Profile=Profile, Post=Post)


class Writer(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clash_writers")

    id: int = ormar.Integer(primary_key=True)
    novels: Optional[List["Novel"]] = None
    _poems: str = pydantic.PrivateAttr(default="private")

    @property
    def essays(self) -> str:
        return f"essays of {self.id}"

    @pydantic.computed_field  # type: ignore[prop-decorator]
    @property
    def letters(self) -> int:
        return 7


class Novel(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="clash_novels")

    id: int = ormar.Integer(primary_key=True)
    writer = ormar.ForeignKey(Writer, related_name="novels")
    essayist = ormar.ForeignKey(Writer, related_name="essays", skip_reverse=True)
    poet = ormar.ForeignKey(Writer, related_name="_poems", skip_reverse=True)
    sender = ormar.ForeignKey(Writer, related_name="letters", skip_reverse=True)
    editor = ormar.ForeignKey(Writer, related_name="save", skip_reverse=True)


create_test_database = init_tests(base_ormar_config)


def test_reverse_m2m_registered_next_to_fk_named_like_owner() -> None:
    assert "idols" in Player.ormar_config.model_fields
    assert "players" in Coach.ormar_config.model_fields
    coach = Coach(id=1)
    player = Player(id=1, idols=[coach])
    assert player.idols[0] == coach


@pytest.mark.asyncio
async def test_reverse_m2m_next_to_fk_named_like_owner_saves() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            coach = await Coach.objects.create(id=1)
            player = await Player.objects.create(id=1, coach=coach)
            await coach.fans.add(player)

            loaded = await Player.objects.select_related("idols").get(id=1)
            assert loaded.idols[0].id == 1
            loaded_coach = await Coach.objects.select_related(["fans", "players"]).get(
                id=1
            )
            assert loaded_coach.fans[0].id == 1
            assert loaded_coach.players[0].id == 1


@pytest.mark.asyncio
async def test_forward_relations_naming_each_other_load() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            first = await User.objects.create(id=1)
            user = await User.objects.create(id=2, spouse=first)
            profile = await Profile.objects.create(id=3, user=user)
            await user.update(profile=profile)
            post = await Post.objects.create(id=4, user=user)
            await user.posts.add(post)

            loaded = await User.objects.select_related(
                ["profile", "spouse", "posts"]
            ).get(id=2)
            assert (loaded.profile.id, loaded.spouse.id) == (3, 1)
            assert [entry.id for entry in loaded.posts] == [4]
            loaded_profile = await Profile.objects.select_related("user").get()
            assert loaded_profile.user.id == 2
            loaded_post = await Post.objects.prefetch_related(["user", "fans"]).get()
            assert loaded_post.user.id == 2
            assert [fan.id for fan in loaded_post.fans] == [2]


@pytest.mark.asyncio
async def test_annotated_reverse_side_is_the_relation() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            writer = await Writer.objects.create(id=1)
            await Novel.objects.create(id=2, writer=writer)

            loaded = await Writer.objects.select_related("novels").get()
            assert loaded.novels is not None
            assert [novel.id for novel in loaded.novels] == [2]
            assert await Writer.objects.filter(novels__id=2).count() == 1


@pytest.mark.asyncio
async def test_skip_reverse_keeps_attributes_of_target() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            writer = await Writer(id=1).save()
            await Novel.objects.create(
                id=2, essayist=writer, poet=writer, sender=writer, editor=writer
            )

            novel = await Novel.objects.select_related(
                ["essayist", "poet", "sender", "editor"]
            ).get()
            assert novel.essayist.essays == "essays of 1"
            assert novel.poet._poems == "private"
            assert novel.sender.letters == 7
            assert novel.editor.id == 1
            assert await Writer.objects.filter(essays__id=2).count() == 1


@pytest.mark.parametrize("coach_first", [True, False])
def test_fk_and_m2m_forward_refs_in_any_order(coach_first: bool) -> None:
    config = create_config()

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        coach = ormar.ForeignKey(ForwardRef("Coach"), related_name="players")

    class Coach(ormar.Model):
        ormar_config = config.copy(tablename="coaches")

        id: int = ormar.Integer(primary_key=True)
        fans = ormar.ManyToMany(ForwardRef("Player"), related_name="idols")

    models = [Coach, Player] if coach_first else [Player, Coach]
    for model in models:
        model.update_forward_refs(Coach=Coach, Player=Player)

    assert "idols" in Player.ormar_config.model_fields
    assert "players" in Coach.ormar_config.model_fields
    assert Player(id=1, idols=[Coach(id=1)]).idols[0].id == 1


def test_concrete_m2m_to_model_with_unresolved_fk_named_like_owner() -> None:
    config = create_config()

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        coach = ormar.ForeignKey(ForwardRef("Coach"), related_name="players")

    class Coach(ormar.Model):
        ormar_config = config.copy(tablename="coaches")

        id: int = ormar.Integer(primary_key=True)
        fans = ormar.ManyToMany(Player, related_name="idols")

    Player.update_forward_refs(Coach=Coach)

    assert "idols" in Player.ormar_config.model_fields
    assert "players" in Coach.ormar_config.model_fields


def test_concrete_fk_named_like_owner_of_m2m_forward_ref() -> None:
    config = create_config()

    class Coach(ormar.Model):
        ormar_config = config.copy(tablename="coaches")

        id: int = ormar.Integer(primary_key=True)
        fans = ormar.ManyToMany(ForwardRef("Player"), related_name="idols")

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        coach = ormar.ForeignKey(Coach, related_name="players")

    Coach.update_forward_refs(Player=Player)

    assert "idols" in Player.ormar_config.model_fields
    assert Player(id=1, idols=[Coach(id=1)]).idols[0].id == 1


def test_concrete_field_named_like_owner_pointing_elsewhere() -> None:
    config = create_config()

    class Trainer(ormar.Model):
        ormar_config = config.copy(tablename="trainers")

        id: int = ormar.Integer(primary_key=True)

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        coach = ormar.ForeignKey(Trainer, related_name="trainees")

    class Coach(ormar.Model):
        ormar_config = config.copy(tablename="coaches")

        id: int = ormar.Integer(primary_key=True)
        fans = ormar.ManyToMany(Player, related_name="idols")

    assert "idols" in Player.ormar_config.model_fields
    assert "trainees" in Trainer.ormar_config.model_fields


@pytest.mark.parametrize("coach_first", [True, False])
def test_fk_pair_named_like_the_other_model(coach_first: bool) -> None:
    config = create_config()

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        coach = ormar.ForeignKey(ForwardRef("Coach"), related_name="players")

    class Coach(ormar.Model):
        ormar_config = config.copy(tablename="coaches")

        id: int = ormar.Integer(primary_key=True)
        player = ormar.ForeignKey(ForwardRef("Player"), related_name="coaches")

    models = [Coach, Player] if coach_first else [Player, Coach]
    for model in models:
        model.update_forward_refs(Coach=Coach, Player=Player)

    assert "players" in Coach.ormar_config.model_fields
    assert "coaches" in Player.ormar_config.model_fields
    coach = Coach(id=1)
    player = Player(id=1, coach=coach, coaches=[Coach(id=2)])
    assert player.coaches[0].id == 2
    assert coach.players[0] == player


def test_self_reference_named_like_model() -> None:
    config = create_config()

    class Node(ormar.Model):
        ormar_config = config.copy(tablename="nodes")

        id: int = ormar.Integer(primary_key=True)
        node = ormar.ForeignKey(ForwardRef("Node"), related_name="children")

    Node.update_forward_refs()

    assert "children" in Node.ormar_config.model_fields
    parent = Node(id=1)
    child = Node(id=2, node=parent)
    assert parent.children[0] == child


@pytest.mark.parametrize("team_ref", ["concrete", "forward_ref"])
def test_related_name_taken_by_forward_relation_raises(team_ref: str) -> None:
    config = create_config()

    class Team(ormar.Model):
        ormar_config = config.copy(tablename="teams")

        id: int = ormar.Integer(primary_key=True)

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        idols = ormar.ForeignKey(
            Team if team_ref == "concrete" else ForwardRef("Team"),
            related_name="members",
        )

    with pytest.raises(
        ModelDefinitionError,
        match="related_name 'idols' of relation Coach.fans collides with the "
        "relation 'idols' on model Player",
    ):

        class Coach(ormar.Model):
            ormar_config = config.copy(tablename="coaches")

            id: int = ormar.Integer(primary_key=True)
            fans = ormar.ManyToMany(Player, related_name="idols")


def test_related_name_taken_by_forward_relation_to_owner_raises() -> None:
    config = create_config()

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        idols = ormar.ForeignKey(ForwardRef("Coach"), related_name="members")

    with pytest.raises(
        ModelDefinitionError, match="the relation 'idols' on model Player"
    ):

        class Coach(ormar.Model):
            ormar_config = config.copy(tablename="coaches")

            id: int = ormar.Integer(primary_key=True)
            fans = ormar.ManyToMany(Player, related_name="idols")


def test_related_name_taken_by_reverse_relation_of_other_model_raises() -> None:
    config = create_config()

    class Team(ormar.Model):
        ormar_config = config.copy(tablename="teams")

        id: int = ormar.Integer(primary_key=True)

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        team = ormar.ForeignKey(Team, related_name="members")

    with pytest.raises(
        ModelDefinitionError,
        match="collides with the reverse relation 'members' to model Player "
        "on model Team",
    ):

        class Coach(ormar.Model):
            ormar_config = config.copy(tablename="coaches")

            id: int = ormar.Integer(primary_key=True)
            team = ormar.ForeignKey(Team, related_name="members")


def author_model(config: ormar.OrmarConfig) -> type[ormar.Model]:
    class Author(ormar.Model):
        ormar_config = config.copy(tablename="authors")

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        rating: int = ormar.Integer(default=0)

        def shout(self) -> str:
            return self.name.upper()

        @property
        def initials(self) -> str:
            return self.name[:1]

    return Author


RELATION_FACTORIES: dict[str, Callable[..., Any]] = {
    "foreign_key": ormar.ForeignKey,
    "one_to_one": ormar.OneToOne,
    "many_to_many": ormar.ManyToMany,
}


@pytest.mark.parametrize("relation", list(RELATION_FACTORIES))
@pytest.mark.parametrize(
    "related_name, taken_by",
    [
        ("id", "field 'id'"),
        ("name", "field 'name'"),
        ("rating", "field 'rating'"),
        ("shout", "attribute 'shout'"),
        ("initials", "attribute 'initials'"),
        ("save", "attribute 'save'"),
        ("pk", "attribute 'pk'"),
        ("model_dump", "attribute 'model_dump'"),
    ],
)
def test_related_name_taken_on_target_raises(
    relation: str, related_name: str, taken_by: str
) -> None:
    config = create_config()
    author_cls = author_model(config=config)
    with pytest.raises(
        ModelDefinitionError,
        match=f"related_name '{related_name}' of relation Book.author collides "
        f"with the {taken_by} on model Author, set another related_name.",
    ):

        class Book(ormar.Model):
            ormar_config = config.copy(tablename="books")

            id: int = ormar.Integer(primary_key=True)
            author = RELATION_FACTORIES[relation](author_cls, related_name=related_name)

    instance = author_cls(name="ab")
    assert (instance.shout(), instance.initials, instance.pk) == ("AB", "a", None)
    fields = author_cls.ormar_config.model_fields.values()
    assert not any(field.is_relation for field in fields)


def test_related_name_taken_on_forward_ref_target_raises_on_resolution() -> None:
    config = create_config()

    class Book(ormar.Model):
        ormar_config = config.copy(tablename="books")

        id: int = ormar.Integer(primary_key=True)
        writer = ormar.ForeignKey(ForwardRef("Writer"), related_name="title")

    class Writer(ormar.Model):
        ormar_config = config.copy(tablename="writers")

        id: int = ormar.Integer(primary_key=True)
        title: str = ormar.String(max_length=100)

    for _ in range(2):
        with pytest.raises(
            ModelDefinitionError, match="the field 'title' on model Writer"
        ):
            Book.update_forward_refs(Writer=Writer)
    assert Book.ormar_config.requires_ref_update


def test_self_reference_related_name_taken_raises() -> None:
    config = create_config()

    class Node(ormar.Model):
        ormar_config = config.copy(tablename="nodes")

        id: int = ormar.Integer(primary_key=True)
        label: str = ormar.String(max_length=100)
        parent = ormar.ForeignKey(ForwardRef("Node"), related_name="label")

    with pytest.raises(ModelDefinitionError, match="the field 'label' on model Node"):
        Node.update_forward_refs()


@pytest.mark.parametrize(
    "related_name, taken_by",
    [
        ("nick", "field"),
        ("_secret", "attribute"),
        ("label", "attribute"),
    ],
)
def test_related_name_taken_by_pydantic_member_raises(
    related_name: str, taken_by: str
) -> None:
    config = create_config()

    class Author(ormar.Model):
        ormar_config = config.copy(tablename="authors")

        id: int = ormar.Integer(primary_key=True)
        nick: Optional[str] = None
        _secret: str = pydantic.PrivateAttr(default="s")

        @pydantic.computed_field  # type: ignore[prop-decorator]
        @property
        def label(self) -> str:
            return f"author {self.id}"

    with pytest.raises(
        ModelDefinitionError,
        match=f"the {taken_by} '{related_name}' on model Author",
    ):

        class Book(ormar.Model):
            ormar_config = config.copy(tablename="books")

            id: int = ormar.Integer(primary_key=True)
            author = ormar.ForeignKey(Author, related_name=related_name)

    author = Author(id=1)
    assert (author._secret, author.label) == ("s", "author 1")


def book_with_related_name(
    config: ormar.OrmarConfig, author: type[ormar.Model], **relation: Any
) -> type[ormar.Model]:
    class Book(ormar.Model):
        ormar_config = config.copy(tablename="books")

        id: int = ormar.Integer(primary_key=True)
        author_id = ormar.ForeignKey(author, **relation)

    return Book


@pytest.mark.parametrize(
    "related_name",
    ["helper", "json", "copy", "schema", "validate", "from_orm", "register", "mro"],
)
def test_related_name_of_unused_attribute_is_free(related_name: str) -> None:
    config = create_config()
    author = author_model(config=config)
    author.helper = None  # type: ignore[attr-defined]

    book = book_with_related_name(
        config=config, author=author, related_name=related_name
    )

    assert author.ormar_config.model_fields[related_name].to is book
    instance = author(id=1, name="a", **{related_name: [book(id=2)]})
    assert [entry.id for entry in getattr(instance, related_name)] == [2]


@pytest.mark.parametrize("related_name", ["signals", "_related_names", "objects"])
def test_related_name_of_attribute_used_by_ormar_raises(related_name: str) -> None:
    config = create_config()
    author = author_model(config=config)

    with pytest.raises(
        ModelDefinitionError, match=f"the attribute '{related_name}' on model Author"
    ):
        book_with_related_name(config=config, author=author, related_name=related_name)


def test_related_name_of_own_method_named_like_pydantic_one_raises() -> None:
    config = create_config()

    class Author(ormar.Model):
        ormar_config = config.copy(tablename="authors")

        id: int = ormar.Integer(primary_key=True)

        def schema(self) -> str:  # type: ignore[override]
            return f"schema {self.id}"

    with pytest.raises(
        ModelDefinitionError, match="the attribute 'schema' on model Author"
    ):
        book_with_related_name(config=config, author=Author, related_name="schema")
    assert Author(id=1).schema() == "schema 1"


@pytest.mark.parametrize(
    "related_name, taken_by",
    [("name", "field"), ("nick", "field"), ("pk", "attribute")],
)
def test_skip_reverse_related_name_taken_raises(
    related_name: str, taken_by: str
) -> None:
    config = create_config()

    class Author(ormar.Model):
        ormar_config = config.copy(tablename="authors")

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=100)
        nick: Optional[str] = None

    with pytest.raises(
        ModelDefinitionError, match=f"the {taken_by} '{related_name}' on model Author"
    ):
        book_with_related_name(
            config=config, author=Author, related_name=related_name, skip_reverse=True
        )


@pytest.mark.parametrize(
    "annotation, expected",
    [
        (str, True),
        (Decimal, True),
        (Optional[int], True),
        (int | None, True),
        (list[str], True),
        (Optional[List[Union[date, UUID]]], True),
        (Literal["new", 1, None], True),
        (Coach, False),
        ("Coach", False),
        (list["Coach"], False),
        (Optional[List["AliasOfCoach"]], False),  # type: ignore[name-defined] # noqa: F821
        (Optional[List[Union[Coach, str]]], False),
        (list[ormar.Model], False),
        (List[pydantic.BaseModel], False),
        (List[TypeVar("T")], False),  # type: ignore[misc]
        (Annotated[list[Any], ["unhashable"]], False),
        (Any, False),
        (object, False),
        (list, False),
        (List, False),
        (dict[str, Any], False),
        (Literal[Side.LEFT], True),
        (Optional[Side], True),
        (Optional[pydantic.PositiveInt], True),
        (Optional[Annotated[list[int], "note"]], True),
        (Union[int, Coach, None], False),
        (None, False),
    ],
)
def test_annotation_of_plain_data(annotation: Any, expected: bool) -> None:
    assert is_plain_data(annotation=annotation) is expected


@pytest.mark.parametrize(
    "placeholder", [None, ..., ormar.Undefined, [], (), {}, set(), frozenset()]
)
def test_related_name_of_empty_placeholder_is_free(placeholder: Any) -> None:
    config = create_config()
    author = author_model(config=config)
    author.books = placeholder  # type: ignore[attr-defined]

    book = book_with_related_name(config=config, author=author, related_name="books")

    assert author.ormar_config.model_fields["books"].to is book


def test_related_name_of_filled_class_attribute_raises() -> None:
    config = create_config()
    author = author_model(config=config)
    author.books = ["a"]  # type: ignore[attr-defined]

    with pytest.raises(
        ModelDefinitionError, match="the attribute 'books' on model Author"
    ):
        book_with_related_name(config=config, author=author, related_name="books")


def test_fk_named_like_unresolved_relation_is_checked_on_resolution() -> None:
    config = create_config()

    class Team(ormar.Model):
        ormar_config = config.copy(tablename="teams")

        id: int = ormar.Integer(primary_key=True)

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        idol = ormar.ForeignKey(ForwardRef("Idol"), related_name="fans")

    class Coach(ormar.Model):
        ormar_config = config.copy(tablename="coaches")

        id: int = ormar.Integer(primary_key=True)
        player = ormar.ForeignKey(Player, related_name="idol")

    for _ in range(2):
        with pytest.raises(
            ModelDefinitionError,
            match="related_name 'idol' of relation Coach.player collides with the "
            "relation 'idol' on model Player",
        ):
            Player.update_forward_refs(Idol=Team)

    Player.update_forward_refs(Idol=Coach)
    assert Coach.ormar_config.model_fields["fans"].to is Player


@pytest.mark.parametrize("second_ref", ["concrete", "forward_ref"])
def test_relations_skipping_reverse_share_related_name(second_ref: str) -> None:
    config = create_config()
    author_cls = author_model(config=config)

    class Book(ormar.Model):
        ormar_config = config.copy(tablename="books")

        id: int = ormar.Integer(primary_key=True)
        author = ormar.ForeignKey(author_cls, skip_reverse=True)
        editor = ormar.ForeignKey(
            author_cls if second_ref == "concrete" else ForwardRef("Author"),
            related_name="books",
            skip_reverse=True,
        )

    Book.update_forward_refs(Author=author_cls)
    assert author_cls.ormar_config.model_fields["books"].related_name == "author"
    assert Book(id=1, editor={"id": 2, "name": "a"}).editor.id == 2


@pytest.mark.parametrize(
    "second_ref, taken_by",
    [
        ("concrete", "reverse relation of 'author'"),
        ("forward_ref", "reverse relation 'books' to model Book"),
    ],
)
def test_two_relations_of_one_model_claiming_one_name_raise(
    second_ref: str, taken_by: str
) -> None:
    config = create_config()
    author_cls = author_model(config=config)

    with pytest.raises(
        ModelDefinitionError,
        match="related_name 'books' of relation Book.editor collides with the "
        f"{taken_by} on model Author",
    ):

        class Book(ormar.Model):
            ormar_config = config.copy(tablename="books")

            id: int = ormar.Integer(primary_key=True)
            author = ormar.ForeignKey(author_cls)
            editor = ormar.ForeignKey(
                author_cls if second_ref == "concrete" else ForwardRef("Author"),
                related_name="books",
            )

        Book.update_forward_refs(Author=author_cls)


def test_refused_model_can_be_corrected() -> None:
    config = create_config()
    author_cls = author_model(config=config)

    class Publisher(ormar.Model):
        ormar_config = config.copy(tablename="publishers")

        id: int = ormar.Integer(primary_key=True)

    def define_book(related_name: str) -> type[ormar.Model]:
        class Book(ormar.Model):
            ormar_config = config.copy(tablename="books")

            id: int = ormar.Integer(primary_key=True)
            publishers = ormar.ManyToMany(Publisher)
            author = ormar.ForeignKey(author_cls, related_name=related_name)

        return Book

    tables = set(config.metadata.tables)
    with pytest.raises(ModelDefinitionError, match="the field 'name' on model Author"):
        define_book(related_name="name")
    assert set(config.metadata.tables) == tables
    assert list(Publisher.ormar_config.model_fields) == ["id"]

    book = define_book(related_name="books")
    assert author_cls.ormar_config.model_fields["books"].to is book
    assert Publisher.ormar_config.model_fields["books"].to is book


def test_refused_model_removes_inherited_link_table() -> None:
    config = create_config()
    author_cls = author_model(config=config)

    class Tag(ormar.Model):
        ormar_config = config.copy(tablename="tags")

        id: int = ormar.Integer(primary_key=True)

    class Item(ormar.Model):
        ormar_config = config.copy(abstract=True)

        id: int = ormar.Integer(primary_key=True)
        tags = ormar.ManyToMany(Tag, related_name="items")

    def define_book(related_name: str) -> type[ormar.Model]:
        class Book(Item):
            ormar_config = config.copy(tablename="books")

            author = ormar.ForeignKey(author_cls, related_name=related_name)

        return Book

    with pytest.raises(ModelDefinitionError, match="the field 'name' on model Author"):
        define_book(related_name="name")
    assert not [name for name in config.metadata.tables if "books" in name]

    book = define_book(related_name="books")
    assert Tag.ormar_config.model_fields["items_books"].to is book


def test_generated_related_name_taken_raises() -> None:
    config = create_config()

    class Author(ormar.Model):
        ormar_config = config.copy(tablename="authors")

        id: int = ormar.Integer(primary_key=True)

    with pytest.raises(
        ModelDefinitionError,
        match=r"related_name 'signals' \(generated from the model name\) of "
        "relation Signal.author collides with the attribute 'signals' on model "
        "Author",
    ):

        class Signal(ormar.Model):
            ormar_config = config.copy(tablename="signals")

            id: int = ormar.Integer(primary_key=True)
            author = ormar.ForeignKey(Author)


def test_related_name_taken_by_through_shortcut_raises() -> None:
    config = create_config()

    class Category(ormar.Model):
        ormar_config = config.copy(tablename="categories")

        id: int = ormar.Integer(primary_key=True)

    class Post(ormar.Model):
        ormar_config = config.copy(tablename="posts")

        id: int = ormar.Integer(primary_key=True)
        categories = ormar.ManyToMany(Category)

    shortcut = Post.ormar_config.model_fields["categories"].through.get_name()
    with pytest.raises(
        ModelDefinitionError,
        match=f"the through model shortcut '{shortcut}' on model Post",
    ):

        class Comment(ormar.Model):
            ormar_config = config.copy(tablename="comments")

            id: int = ormar.Integer(primary_key=True)
            post = ormar.ForeignKey(Post, related_name=shortcut)


def test_relation_inherited_from_parent_of_target_is_free() -> None:
    config = create_config()

    class Author(ormar.Model):
        ormar_config = config.copy(tablename="authors")

        id: int = ormar.Integer(primary_key=True)

    class SpecialAuthor(Author):
        ormar_config = config.copy(tablename="special_authors")

    class Book(ormar.Model):
        ormar_config = config.copy(tablename="books")

        id: int = ormar.Integer(primary_key=True)
        author = ormar.ForeignKey(Author)

    class Novel(ormar.Model):
        ormar_config = config.copy(tablename="novels")

        id: int = ormar.Integer(primary_key=True)
        author = ormar.ForeignKey(SpecialAuthor, related_name="books")

    assert SpecialAuthor.ormar_config.model_fields["books"].to is Novel
    assert Author.ormar_config.model_fields["books"].to is Book


def test_relation_inherited_by_target_defined_after_it_raises() -> None:
    config = create_config()

    class Author(ormar.Model):
        ormar_config = config.copy(tablename="authors")

        id: int = ormar.Integer(primary_key=True)

    class Book(ormar.Model):
        ormar_config = config.copy(tablename="books")

        id: int = ormar.Integer(primary_key=True)
        author = ormar.ForeignKey(Author)

    class SpecialAuthor(Author):
        ormar_config = config.copy(tablename="special_authors")

    with pytest.raises(
        ModelDefinitionError,
        match="the reverse relation 'books' to model Book on model SpecialAuthor",
    ):

        class Novel(ormar.Model):
            ormar_config = config.copy(tablename="novels")

            id: int = ormar.Integer(primary_key=True)
            author = ormar.ForeignKey(SpecialAuthor, related_name="books")


def test_two_relations_without_names_leave_no_copied_link_table() -> None:
    config = create_config()

    class Tag(ormar.Model):
        ormar_config = config.copy(tablename="tags")

        id: int = ormar.Integer(primary_key=True)

    class Tagged(ormar.Model):
        ormar_config = config.copy(abstract=True)

        id: int = ormar.Integer(primary_key=True)
        tags = ormar.ManyToMany(Tag, related_name="tagged")

    with pytest.raises(ModelDefinitionError, match="Multiple fields declared"):

        class Broken(Tagged):
            ormar_config = config.copy(tablename="items")

            first = ormar.ForeignKey(Tag)
            second = ormar.ForeignKey(Tag)

    class Item(Tagged):
        ormar_config = config.copy(tablename="items")

        first = ormar.ForeignKey(Tag)

    assert Item.ormar_config.model_fields["tags"].through.ormar_config.table is not None


def test_checks_after_a_refused_reference_are_repeated() -> None:
    config = create_config()

    class Player(ormar.Model):
        ormar_config = config.copy(tablename="players")

        id: int = ormar.Integer(primary_key=True)
        idol = ormar.ForeignKey(ForwardRef("Coach"), related_name="fans")

    class Team(ormar.Model):
        ormar_config = config.copy(tablename="teams")

        id: int = ormar.Integer(primary_key=True)
        player = ormar.ForeignKey(Player, related_name="idol")

    class Coach(ormar.Model):
        ormar_config = config.copy(tablename="coaches")

        id: int = ormar.Integer(primary_key=True)
        player = ormar.ForeignKey(Player, related_name="idol")

    for target in (Coach, Team, Coach):
        with pytest.raises(ModelDefinitionError, match="'idol'"):
            Player.update_forward_refs(Coach=target)
