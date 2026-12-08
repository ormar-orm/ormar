import base64
from typing import ForwardRef, Optional

import pytest
import sqlalchemy
from sqlalchemy import text

import ormar
from ormar.exceptions import ModelPersistenceError
from ormar.queryset.templates.slots import value_binds, value_params, value_slots
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Plain(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_plain")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    score: int = ormar.Integer(default=3)


class Blob(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_blobs", partial_updates=True)

    id: int = ormar.Integer(primary_key=True)
    raw: bytes = ormar.LargeBinary(max_length=100)
    encoded: str = ormar.LargeBinary(max_length=100, represent_as_base64_str=True)
    label: Optional[str] = ormar.String(max_length=20, nullable=True)


class Renamed(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_renamed", partial_updates=True)

    id: int = ormar.Integer(primary_key=True, name="renamed_id")
    title: str = ormar.String(max_length=50, name="book_title")
    pages: int = ormar.Integer(default=10, name="page_count")


class Defaults(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_defaults")

    id: int = ormar.Integer(primary_key=True)
    name: Optional[str] = ormar.String(
        max_length=50, server_default=text("'server name'"), nullable=True
    )
    points: int = ormar.Integer(default=7, server_default=text("1"), nullable=False)
    level: int = ormar.Integer(default=2)
    note: Optional[str] = ormar.String(max_length=50, nullable=True)


class Badge(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_badges")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Owner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_owners")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    badges: Optional[list[Badge]] = ormar.ManyToMany(Badge, related_name="owners")


class Pet(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_pets")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    owner: Optional[Owner] = ormar.ForeignKey(Owner, name="owner_ref")


class Passport(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_passports")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    holder: Optional[Owner] = ormar.OneToOne(
        Owner, related_name="passport", nullable=True
    )


class Keyed(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_keyed")

    code: Optional[int] = ormar.Integer(
        primary_key=True, autoincrement=False, nullable=True
    )
    name: str = ormar.String(max_length=50)


class Tally(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_tallies")

    id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=20, unique=True)
    count: int = ormar.Integer(default=0)
    revision: int = ormar.Integer(default=0, on_update=7)


class Node(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rp_nodes")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50, name="node_name", default="node")
    parent: Optional[ForwardRef("Node")] = ormar.ForeignKey(  # type: ignore
        ForwardRef("Node"), name="parent_ref", related_name="children", nullable=True
    )


Node.update_forward_refs()


create_test_database = init_tests(base_ormar_config)


def isolated_config() -> ormar.OrmarConfig:
    """Config with its own metadata for models defined inside a test."""
    return ormar.OrmarConfig(
        metadata=sqlalchemy.MetaData(), database=base_ormar_config.database
    )


def test_plain_model_rows_pass_through_unchanged() -> None:
    layout = Plain.save_layout()
    assert [name for name, _ in layout.default_fields] == ["score"]
    assert layout.server_default_fields == ()
    assert layout.base64_fields == frozenset()
    assert not Plain.renames_columns()
    assert Plain.save_layout() is layout
    values = {"id": None, "name": "a"}
    assert Plain.prepare_model_to_save(new_kwargs=dict(values)) == {
        "name": "a",
        "score": 3,
    }
    assert Plain.substitute_models_with_pks(values) is values
    assert Plain.reconvert_str_to_bytes(values) is values
    assert Plain.translate_columns_to_aliases(values) is values


def test_bytes_given_as_str_are_converted_back() -> None:
    assert Blob.save_layout().base64_fields == frozenset({"encoded"})
    row = Blob.reconvert_str_to_bytes(
        {
            "raw": "abc",
            "encoded": base64.b64encode(b"xyz").decode(),
            "label": "abc",
        }
    )
    assert row == {"raw": b"abc", "encoded": b"xyz", "label": "abc"}
    assert Blob.reconvert_str_to_bytes({"raw": b"abc", "label": None}) == {
        "raw": b"abc",
        "label": None,
    }


@pytest.mark.asyncio
async def test_bytes_fields_are_written_by_all_writes() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            encoded = base64.b64encode(b"first").decode()
            await Blob.objects.bulk_create(
                [Blob(raw=b"one", encoded=encoded), Blob(raw=b"two", encoded=encoded)]
            )
            saved = await Blob(raw=b"three", encoded=encoded).save()
            await saved.update(raw=b"four", encoded=base64.b64encode(b"x").decode())
            await Blob.objects.filter(raw=b"one").update(
                encoded=base64.b64encode(b"second").decode()
            )
            blobs = await Blob.objects.order_by("id").all()
            assert [blob.raw for blob in blobs] == [b"one", b"two", b"four"]
            assert [base64.b64decode(blob.encoded) for blob in blobs] == [
                b"second",
                b"first",
                b"x",
            ]


@pytest.mark.asyncio
async def test_renamed_columns_are_written_by_all_writes() -> None:
    assert Renamed.renames_columns()
    assert Renamed.translate_columns_to_aliases({"title": "t", "pages": 1}) == {
        "book_title": "t",
        "page_count": 1,
    }
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Renamed.objects.bulk_create(
                [Renamed(title="a"), Renamed(title="b", pages=5)]
            )
            saved = await Renamed(title="c").save()
            await saved.update(pages=20)
            await Renamed.objects.filter(title="a").update(pages=30)
            books = await Renamed.objects.order_by("title").all()
            assert [(book.title, book.pages) for book in books] == [
                ("a", 30),
                ("b", 5),
                ("c", 20),
            ]


@pytest.mark.asyncio
async def test_python_and_server_defaults_are_populated() -> None:
    layout = Defaults.save_layout()
    assert [name for name, _ in layout.default_fields] == ["points", "level"]
    assert layout.server_default_fields == ("name", "points")
    assert Defaults.populate_default_values({"name": None, "note": None}) == {
        "points": 7,
        "level": 2,
        "note": None,
    }
    assert Defaults.populate_default_values(
        {"name": "given", "points": None, "level": 4}
    ) == {"name": "given", "level": 4}
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Defaults.objects.bulk_create(
                [Defaults(), Defaults(name="own", points=3, level=9)]
            )
            await Defaults().save()
            rows = await Defaults.objects.order_by("id").all()
            assert [(row.name, row.points, row.level) for row in rows] == [
                ("server name", 7, 2),
                ("own", 3, 9),
                ("server name", 7, 2),
            ]


@pytest.mark.asyncio
async def test_relations_are_replaced_by_their_keys() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            owner = await Owner(name="o").save()
            assert Pet.prepare_model_to_save(
                new_kwargs={"id": None, "name": "p", "owner": {"id": owner.id}}
            ) == {"name": "p", "owner_ref": owner.id}
            await Pet.objects.bulk_create(
                [Pet(name="a", owner=owner), Pet(name="b", owner=None)]
            )
            await Pet(name="c", owner=owner).save()
            pets = await Pet.objects.select_related("owner").order_by("name").all()
            assert [(pet.name, pet.owner and pet.owner.name) for pet in pets] == [
                ("a", "o"),
                ("b", None),
                ("c", "o"),
            ]


@pytest.mark.parametrize(
    argnames=("model", "values", "expected"),
    argvalues=[
        pytest.param(
            Owner,
            {"name": "o", "pets": [{"id": 1}], "badges": [{"id": 2}]},
            {"name": "o"},
            id="reverse_and_many_to_many_lists",
        ),
        pytest.param(
            Owner, {"name": "o", "passport": {"id": 3}}, {"name": "o"}, id="reverse_one"
        ),
        pytest.param(Pet, {"name": "p", "owner": {}}, {"name": "p"}, id="empty_key"),
    ],
)
def test_relations_without_columns_are_left_out_of_the_row(
    model: type[ormar.Model], values: dict, expected: dict
) -> None:
    assert model.substitute_models_with_pks(model_dict=values) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    argnames=("relation", "related_model", "many"),
    argvalues=[
        pytest.param("pets", Pet, True, id="reverse_foreign_key"),
        pytest.param("badges", Badge, True, id="many_to_many"),
        pytest.param("passport", Passport, False, id="reverse_one_to_one"),
    ],
)
async def test_bulk_create_skips_relations_without_columns_like_save(
    relation: str, related_model: type[ormar.Model], many: bool
) -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            related = await related_model(name="related").save()
            await Owner.objects.bulk_create(
                objects=[Owner(name="o", **{relation: [related] if many else related})]
            )
            owner = await Owner.objects.prefetch_related(related=relation).get(name="o")
            assert getattr(owner, relation) == ([] if many else None)


@pytest.mark.asyncio
async def test_bulk_create_keeps_explicit_key_of_model_with_reverse_one_to_one() -> (
    None
):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            passport = await Passport(name="p").save()
            await Owner.objects.bulk_create(
                objects=[Owner(id=50, name="o", passport=passport)]
            )
            assert [owner.id for owner in await Owner.objects.all()] == [50]


@pytest.mark.asyncio
async def test_bulk_update_of_model_loaded_with_reverse_one_to_one() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            owner = await Owner(name="o").save()
            await Passport(name="p", holder=owner).save()
            loaded = await Owner.objects.select_related(related="passport").get(
                id=owner.id
            )
            loaded.name = "changed"
            await Owner.objects.bulk_update(objects=[loaded])
            assert (await Owner.objects.get(id=owner.id)).name == "changed"


@pytest.mark.asyncio
async def test_forward_ref_model_rows_are_prepared() -> None:
    assert Node.renames_columns()
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            root = await Node(name="root").save()
            await Node.objects.bulk_create([Node(parent=root), Node(name="leaf")])
            nodes = await Node.objects.select_related("parent").order_by("id").all()
            assert [
                (node.name, node.parent and node.parent.name) for node in nodes
            ] == [("root", None), ("node", "root"), ("leaf", None)]


@pytest.mark.asyncio
async def test_missing_key_parts_are_checked_once_per_bulk_create() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Keyed.objects.bulk_create([Keyed(code=1, name="a")])
            with pytest.raises(ModelPersistenceError, match="code"):
                await Keyed.objects.bulk_create(
                    [Keyed(code=2, name="b"), Keyed(name="c")]
                )
            assert [keyed.code for keyed in await Keyed.objects.all()] == [1]


@pytest.mark.asyncio
async def test_bound_update_values_are_added_to_each_row() -> None:
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Tally.objects.bulk_create([Tally(code="a", count=1)])
            for count in (2, 3):
                await Tally.objects.bulk_create(
                    [Tally(code="a", count=count)],
                    on_conflict="update",
                    conflict_target=["code"],
                    update_fields=["count"],
                )
            tally = await Tally.objects.get(code="a")
            assert (tally.count, tally.revision) == (3, 7)


def test_caches_are_rebuilt_when_forward_refs_are_resolved() -> None:
    config = isolated_config()

    class Lead(ormar.Model):
        ormar_config = config.copy(tablename="rp_leads")

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=50, default="lead")
        team: Optional[ForwardRef("Team")] = ormar.ForeignKey(  # type: ignore
            ForwardRef("Team"), name="team_ref", nullable=True
        )

    layout = Lead.save_layout()
    assert Lead.renames_columns()

    class Team(ormar.Model):
        ormar_config = config.copy(tablename="rp_teams")

        id: int = ormar.Integer(primary_key=True)
        name: str = ormar.String(max_length=50)

    assert Team.save_layout().default_fields == ()
    assert not Team.renames_columns()

    Lead.update_forward_refs(Team=Team)

    assert "_save_layout" not in Lead.__dict__ or Lead._save_layout is None
    assert Lead.save_layout() is not layout
    assert Lead.save_layout() == layout
    # the reverse relation registered on Team drops its caches too
    assert Team.__dict__["_save_layout"] is None
    assert Team.__dict__["_renames_columns"] is None
    assert not Team.renames_columns()
    team = Team(id=4, name="t")
    assert Lead.prepare_model_to_save(new_kwargs={"id": None, "team": team}) == {
        "name": "lead",
        "team_ref": 4,
    }


def test_inheriting_models_build_their_own_caches() -> None:
    config = isolated_config()

    class Base(ormar.Model):
        ormar_config = config.copy(abstract=True)

        id: int = ormar.Integer(primary_key=True)
        level: int = ormar.Integer(default=1)

    base_layout = Base.save_layout()
    assert not Base.renames_columns()

    class Child(Base):
        ormar_config = config.copy(tablename="rp_inherit_children")

        code: str = ormar.String(max_length=20, name="child_code")
        data: str = ormar.LargeBinary(max_length=50, represent_as_base64_str=True)
        created: Optional[str] = ormar.String(
            max_length=20, server_default=text("'now'"), nullable=True
        )

    class Sibling(Base):
        ormar_config = config.copy(tablename="rp_inherit_siblings")

        name: str = ormar.String(max_length=20)

    assert Child.renames_columns()
    assert not Sibling.renames_columns()
    assert not Base.renames_columns()
    child_layout = Child.save_layout()
    assert child_layout is not base_layout
    assert [name for name, _ in child_layout.default_fields] == ["level"]
    assert child_layout.server_default_fields == ("created",)
    assert child_layout.base64_fields == frozenset({"data"})
    assert Sibling.save_layout().base64_fields == frozenset()
    assert Base.save_layout() is base_layout
    assert Child.prepare_model_to_save(
        new_kwargs={
            "id": None,
            "code": "c",
            "data": base64.b64encode(b"d").decode(),
            "created": None,
        }
    ) == {"level": 1, "child_code": "c", "data": b"d"}


def test_value_params_follow_value_slots() -> None:
    assert value_slots(count=3) == ("ormar_v0", "ormar_v1", "ormar_v2")
    assert value_slots(count=3) is value_slots(count=3)
    assert value_params(names=("name", "score"), values={"score": 1, "name": "a"}) == {
        "ormar_v0": "a",
        "ormar_v1": 1,
    }
    table = Plain.ormar_config.table
    binds = value_binds(table=table, names=("name", "score"))
    assert [bind.key for bind in binds.values()] == ["ormar_v0", "ormar_v1"]
