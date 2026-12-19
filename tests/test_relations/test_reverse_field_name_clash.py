from typing import Any, Callable, ForwardRef, Optional

import pydantic
import pytest

import ormar
from ormar.exceptions import ModelDefinitionError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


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

    with pytest.raises(ModelDefinitionError, match="the field 'title' on model Writer"):
        Book.update_forward_refs(Writer=Writer)


@pytest.mark.parametrize(
    "related_name, taken_by", [("label", "field"), ("parent", "relation")]
)
def test_self_reference_related_name_taken_raises(
    related_name: str, taken_by: str
) -> None:
    config = create_config()

    class Node(ormar.Model):
        ormar_config = config.copy(tablename="nodes")

        id: int = ormar.Integer(primary_key=True)
        label: str = ormar.String(max_length=100)
        parent = ormar.ForeignKey(ForwardRef("Node"), related_name=related_name)

    with pytest.raises(
        ModelDefinitionError, match=f"the {taken_by} '{related_name}' on model Node"
    ):
        Node.update_forward_refs()


@pytest.mark.parametrize(
    "related_name, taken_by",
    [
        ("nick", "field"),
        ("_secret", "private attribute"),
        ("label", "computed field"),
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


@pytest.mark.parametrize("related_name", ["helper", "_related_names"])
def test_related_name_taken_by_attribute_set_to_none_raises(
    related_name: str,
) -> None:
    config = create_config()

    class Author(ormar.Model):
        ormar_config = config.copy(tablename="authors")

        id: int = ormar.Integer(primary_key=True)

    Author.helper = None  # type: ignore[attr-defined]
    with pytest.raises(
        ModelDefinitionError, match=f"the attribute '{related_name}' on model Author"
    ):

        class Book(ormar.Model):
            ormar_config = config.copy(tablename="books")

            id: int = ormar.Integer(primary_key=True)
            author = ormar.ForeignKey(Author, related_name=related_name)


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
