from typing import Awaitable, Callable, ForwardRef, Optional

import pydantic
import pytest

import ormar
from ormar.exceptions import ModelDefinitionError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Branch(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="srk_branches")

    id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=10, unique=True)
    parent = ormar.ForeignKey(
        ForwardRef("Branch"), to_field="code", related_name="children"
    )


Branch.update_forward_refs()


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="srk_shelves", constraints=[ormar.UniqueColumns("room", "code")]
    )

    id: int = ormar.Integer(primary_key=True)
    room: str = ormar.String(max_length=10)
    code: str = ormar.String(max_length=10)
    parent = ormar.ForeignKey(
        ForwardRef("Shelf"), to_field=["room", "code"], related_name="children"
    )


Shelf.update_forward_refs()


class Folder(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="srk_folders")

    parent = ormar.ForeignKey(
        ForwardRef("Folder"), primary_key=True, to_field="code", related_name="kids"
    )
    name: str = ormar.String(max_length=10, primary_key=True)
    code: str = ormar.String(max_length=10, unique=True)


Folder.update_forward_refs()


class Drawer(ormar.Model):
    """``Folder`` without the database constraint, so its root row can be stored
    on MySQL too, which refuses a row referencing itself."""

    ormar_config = base_ormar_config.copy(tablename="srk_drawers")

    parent = ormar.ForeignKey(
        ForwardRef("Drawer"),
        primary_key=True,
        to_field="code",
        related_name="kids",
        db_constraint=False,
    )
    name: str = ormar.String(max_length=10, primary_key=True)
    code: str = ormar.String(max_length=10, unique=True)


Drawer.update_forward_refs()


class Leaf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="srk_leaves")

    id: int = ormar.Integer(primary_key=True)


class Left(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="srk_lefts")

    leaf: Leaf = ormar.ForeignKey(Leaf, primary_key=True, related_name="lefts")


class Right(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="srk_rights")

    leaf: Leaf = ormar.ForeignKey(Leaf, primary_key=True, related_name="rights")


class Pair(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="srk_pairs")

    left: Left = ormar.ForeignKey(Left, primary_key=True, related_name="pairs")
    right: Right = ormar.ForeignKey(Right, primary_key=True, related_name="pairs")


class PairNote(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="srk_pair_notes")

    id: int = ormar.Integer(primary_key=True)
    pair: Optional[Pair] = ormar.ForeignKey(Pair, related_name="notes")


create_test_database = init_tests(base_ormar_config)


def self_key_alone() -> None:
    """A foreign key to the model itself as its only primary key."""
    config = create_config()

    class Node(ormar.Model):
        ormar_config = config.copy(tablename="srk_nodes")

        parent = ormar.ForeignKey(ForwardRef("Node"), primary_key=True)

    Node.update_forward_refs()


def self_key_first_in_composite() -> None:
    """A foreign key to the model itself as the first part of its key."""
    config = create_config()

    class Node(ormar.Model):
        ormar_config = config.copy(tablename="srk_nodes")

        parent = ormar.ForeignKey(ForwardRef("Node"), primary_key=True)
        name: str = ormar.String(max_length=10, primary_key=True)

    Node.update_forward_refs()


def self_key_last_in_composite() -> None:
    """A foreign key to the model itself as the last part of its key."""
    config = create_config()

    class Node(ormar.Model):
        ormar_config = config.copy(tablename="srk_nodes")

        name: str = ormar.String(max_length=10, primary_key=True)
        parent = ormar.ForeignKey(ForwardRef("Node"), primary_key=True)

    Node.update_forward_refs()


@pytest.mark.parametrize(
    "declare",
    [self_key_alone, self_key_first_in_composite, self_key_last_in_composite],
)
def test_primary_key_holding_a_foreign_key_to_its_model_is_rejected(
    declare: Callable[[], None],
) -> None:
    with pytest.raises(
        ModelDefinitionError,
        match="The primary key of Node holds itself through Node.parent -> Node",
    ):
        declare()


def test_primary_keys_referencing_each_other_are_rejected() -> None:
    config = create_config()

    class First(ormar.Model):
        ormar_config = config.copy(tablename="srk_firsts")

        second = ormar.ForeignKey(
            ForwardRef("Second"), primary_key=True, related_name="firsts"
        )

    with pytest.raises(
        ModelDefinitionError,
        match="The foreign key second of First leads to Second, which is not "
        "resolved yet, so the key of First is not known. Declare Second and call "
        r"First.update_forward_refs\(\) before a foreign key references First; "
        "primary keys referencing each other can't be resolved.",
    ):

        class Second(ormar.Model):
            ormar_config = config.copy(tablename="srk_seconds")

            first: First = ormar.ForeignKey(
                First, primary_key=True, related_name="seconds"
            )


@pytest.mark.parametrize(
    "resolved, chain",
    [
        pytest.param("First", "First.second -> Second.first -> First", id="first"),
        pytest.param("Second", "Second.first -> First.second -> Second", id="second"),
    ],
)
def test_forward_primary_keys_referencing_each_other_are_rejected(
    resolved: str, chain: str
) -> None:
    config = create_config()

    class First(ormar.Model):
        ormar_config = config.copy(tablename="srk_firsts")

        second = ormar.ForeignKey(
            ForwardRef("Second"), primary_key=True, related_name="firsts"
        )

    class Second(ormar.Model):
        ormar_config = config.copy(tablename="srk_seconds")

        first = ormar.ForeignKey(
            ForwardRef("First"), primary_key=True, related_name="seconds"
        )

    models = {"First": First, "Second": Second}
    with pytest.raises(
        ModelDefinitionError,
        match=f"The primary key of {resolved} holds itself through {chain}",
    ):
        models[resolved].update_forward_refs(**models)


def test_foreign_key_to_a_key_not_resolved_yet_is_rejected() -> None:
    config = create_config()

    class Badge(ormar.Model):
        ormar_config = config.copy(tablename="srk_badges")

        holder = ormar.ForeignKey(
            ForwardRef("Holder"), primary_key=True, related_name="badges"
        )

    with pytest.raises(
        ModelDefinitionError,
        match=r"Declare Holder and call Badge.update_forward_refs\(\) before a "
        "foreign key references Badge",
    ):

        class Award(ormar.Model):
            ormar_config = config.copy(tablename="srk_awards")

            id: int = ormar.Integer(primary_key=True)
            badge: Optional[Badge] = ormar.ForeignKey(Badge)


def test_foreign_key_to_a_resolved_key_chain_is_defined() -> None:
    config = create_config()

    class Badge(ormar.Model):
        ormar_config = config.copy(tablename="srk_badges")

        holder = ormar.ForeignKey(
            ForwardRef("Holder"), primary_key=True, related_name="badges"
        )

    class Holder(ormar.Model):
        ormar_config = config.copy(tablename="srk_holders")

        id: int = ormar.Integer(primary_key=True)

    Badge.update_forward_refs(Holder=Holder)

    class Award(ormar.Model):
        ormar_config = config.copy(tablename="srk_awards")

        id: int = ormar.Integer(primary_key=True)
        badge: Optional[Badge] = ormar.ForeignKey(Badge)

    assert Award.ormar_config.model_fields["badge"].target_value_type() is int


def test_two_key_chains_meeting_in_one_model_are_no_loop() -> None:
    assert Pair.ormar_config.pk.fields == ("left", "right")
    assert {
        fk.target_fullname
        for fk in PairNote.ormar_config.table.c.pair_left.foreign_keys
    } == {"srk_pairs.left"}


@pytest.mark.parametrize(
    "model, column, targets",
    [
        pytest.param(Branch, "parent", {"srk_branches.code"}, id="unique_field"),
        pytest.param(
            Shelf,
            "parent_code",
            {"srk_shelves.code"},
            id="unique_columns",
        ),
        pytest.param(Folder, "parent", {"srk_folders.code"}, id="in_primary_key"),
    ],
)
def test_foreign_key_to_its_model_with_to_field_is_defined(
    model: type[ormar.Model], column: str, targets: set
) -> None:
    table = model.ormar_config.table
    assert {fk.target_fullname for fk in table.c[column].foreign_keys} == targets


@pytest.mark.asyncio
async def test_foreign_key_to_its_model_with_to_field_saves_and_loads() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Branch(code="root").save()
            await Branch(code="kid", parent=root).save()

            kid = await Branch.objects.select_related("parent").get(code="kid")

            assert kid.parent.code == "root"
            assert Branch(**kid.model_dump()).parent.code == "root"
            assert Branch.model_validate_json(kid.model_dump_json()).parent.code == (
                "root"
            )


@pytest.mark.asyncio
async def test_foreign_key_to_its_model_with_unique_columns_saves() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            top = await Shelf(room="a", code="top").save()
            await Shelf(room="a", code="low", parent=top).save()

            low = await Shelf.objects.select_related("parent").get(code="low")

            assert low.parent is not None
            assert low.parent.code == "top"


@pytest.mark.asyncio
async def test_foreign_key_to_its_model_in_the_key_saves_and_loads() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Drawer(parent="r", name="root", code="r").save()
            await Drawer(parent=root, name="docs", code="d").save()
            await Drawer(parent=root, name="pics", code="p").save()

            kids = await Drawer.objects.filter(parent="r").order_by("name").all()
            docs = await Drawer.objects.select_related("parent").get(code="d")

            assert [(kid.pk, kid.code) for kid in kids] == [
                (("r", "docs"), "d"),
                (("r", "pics"), "p"),
                (("r", "root"), "r"),
            ]
            assert docs.parent is not None
            assert (docs.parent.pk, docs.parent.code) == (("r", "root"), "r")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rebuild",
    [
        pytest.param(lambda dump, _: Drawer(**dump), id="init"),
        pytest.param(
            lambda _, kid: Drawer.model_validate_json(kid.model_dump_json()),
            id="model_validate_json",
        ),
    ],
)
async def test_parent_in_the_key_selected_with_its_child_does_not_dump_its_parent(
    rebuild: Callable[..., Drawer],
) -> None:
    # a self relation is dumped once: the selected parent leaves out its own
    # parent, a part of its key, as documented in foreign-key.md
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Drawer(parent="r", name="root", code="r").save()
            await Drawer(parent=root, name="docs", code="d").save()
            docs = await Drawer.objects.select_related("parent").get(code="d")

            assert docs.model_dump()["parent"] == {"name": "root", "code": "r"}
            with pytest.raises(pydantic.ValidationError, match="parent"):
                rebuild(docs.model_dump(), docs)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "load",
    [
        pytest.param(lambda: Drawer.objects.get(code="d"), id="not_selected"),
        pytest.param(
            lambda: (
                Drawer.objects.select_related("parent")
                .exclude_fields("parent__name")
                .get(code="d")
            ),
            id="parent_key_only",
        ),
    ],
)
async def test_parent_in_the_key_dumped_as_its_key_round_trips(
    load: Callable[[], Awaitable[Drawer]],
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Drawer(parent="r", name="root", code="r").save()
            await Drawer(parent=root, name="docs", code="d").save()
            docs = await load()

            dump = docs.model_dump(exclude={"parent": {"name"}})
            again = Drawer(**dump)
            from_json = Drawer.model_validate_json(
                docs.model_dump_json(exclude={"parent": {"name"}})
            )

            assert dump["parent"] == {"code": "r"}
            assert again.pk == from_json.pk == ("r", "docs")
            assert again.parent is not None
            assert again.parent.code == "r"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "rebuild",
    [
        pytest.param(
            lambda kid: Drawer(**kid.model_dump(exclude={"parent": {"name"}})),
            id="init",
        ),
        pytest.param(
            lambda kid: Drawer.model_validate_json(
                kid.model_dump_json(exclude={"parent": {"name"}})
            ),
            id="model_validate_json",
        ),
    ],
)
async def test_documented_dump_of_a_selected_parent_in_the_key_round_trips(
    rebuild: Callable[[Drawer], Drawer],
) -> None:
    # the workaround foreign-key.md gives for a parent loaded with select_related
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Drawer(parent="r", name="root", code="r").save()
            await Drawer(parent=root, name="docs", code="d").save()
            docs = await Drawer.objects.select_related("parent").get(code="d")

            rebuilt = rebuild(docs)
            await rebuilt.update(code="d2")
            stored = await Drawer.objects.select_related("parent").get(code="d2")

            assert rebuilt.parent is not None
            assert rebuilt.parent.__pk_only__
            assert rebuilt.parent.code == "r"
            assert stored.pk == ("r", "docs")
            assert stored.parent is not None
            assert stored.parent.pk == ("r", "root")
