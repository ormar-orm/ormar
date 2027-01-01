from typing import Optional

import pydantic
import pytest

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="authors")
    id: int = ormar.Integer(primary_key=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="books")
    id: int = ormar.Integer(primary_key=True)
    author: Optional[Author] = ormar.ForeignKey(Author, name="author_id")
    my_data: dict | None = ormar.JSON(nullable=True)


class Owner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="json_owners")
    id: int = ormar.Integer(primary_key=True)
    data: Optional[dict] = ormar.JSON(nullable=True)


class Pet(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="json_pets")
    id: int = ormar.Integer(primary_key=True)
    owner: Optional[Owner] = ormar.ForeignKey(Owner)


class Vet(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="json_vets")
    id: int = ormar.Integer(primary_key=True)
    owner: Optional[Owner] = ormar.ForeignKey(Owner, related_name="vets")
    name: str = ormar.String(max_length=10, default="vet")

    @pydantic.field_validator("name")
    @classmethod
    def strip_name(cls, value: str) -> str:
        return value.strip()


class Loan(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="json_loans")
    id: int = ormar.Integer(primary_key=True)
    lender: Optional[Owner] = ormar.ForeignKey(Owner, related_name="lent")
    borrower: Optional[Owner] = ormar.ForeignKey(Owner, related_name="borrowed")


class Secret(ormar.Model):
    model_config = pydantic.ConfigDict(revalidate_instances="always")
    ormar_config = base_ormar_config.copy(tablename="json_secrets")
    id: int = ormar.Integer(primary_key=True)
    data: Optional[dict] = ormar.JSON(
        nullable=True,
        encrypt_secret="secret" * 6,
        encrypt_backend=ormar.EncryptBackends.FERNET,
    )


class Vault(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="json_vaults")
    id: int = ormar.Integer(primary_key=True)
    first: Optional[Secret] = ormar.ForeignKey(Secret, related_name="firsts")
    second: Optional[Secret] = ormar.ForeignKey(Secret, related_name="seconds")


class ClubOwner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="json_clubs_owners")
    id: int = ormar.Integer(primary_key=True)
    notes: Optional[dict] = ormar.JSON(nullable=True)


class Club(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="json_clubs")
    id: int = ormar.Integer(primary_key=True)
    members = ormar.ManyToMany(Owner, through=ClubOwner, related_name="clubs")
    founder: Optional[Owner] = ormar.ForeignKey(Owner, related_name="founded")
    chair: Optional[Owner] = ormar.ForeignKey(Owner, related_name="chaired")


create_test_database = init_tests(base_ormar_config)


@pytest.mark.asyncio
async def test_construct_with_empty_relation():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            author = await Author.objects.create()
            await Book.objects.create(author=author, my_data={"aa": 1})
            # this should not error out
            await Author.objects.select_related(Author.books).all()
            # this should also not error out
            await Author.objects.select_all().all()


@pytest.mark.asyncio
@pytest.mark.parametrize("model", [Pet, Vet])
async def test_forward_select_related_keeps_json_decoded(model):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            owner = await Owner.objects.create(data={"a": 1})
            await model.objects.create(owner=owner)
            assert owner.data == {"a": 1}

            loaded = await model.objects.select_related("owner").get()

            assert loaded.owner.data == {"a": 1}
            assert loaded.model_dump()["owner"]["data"] == {"a": 1}


def test_related_instance_keeps_json_decoded():
    owner = Owner(id=1, data={"b": 2})
    pet = Pet(id=1, owner=owner)

    assert pet.owner is owner
    assert owner.data == {"b": 2}


def test_related_instance_keeps_json_decoded_when_validation_fails():
    owner = Owner(id=1, data={"b": 2})

    with pytest.raises(pydantic.ValidationError):
        Pet(id="not an id", owner=owner)

    assert owner.data == {"b": 2}


JSON_VALUES = [{"b": 2}, [1, 2], [], None, "text", '{"b": 2}', 1, 1.5, True]


@pytest.mark.parametrize("value", JSON_VALUES, ids=repr)
@pytest.mark.parametrize(
    "build",
    [
        lambda owner: Loan(id=1, lender=owner, borrower=owner),
        lambda owner: Loan.model_validate(
            {"id": 1, "lender": owner, "borrower": owner}
        ),
        lambda owner: Loan._construct_with_excluded(
            excluded=frozenset({"id"}), id=1, lender=owner, borrower=owner
        ),
        lambda owner: Club(id=1, founder=owner, chair=owner, members=[owner, owner]),
        lambda owner: Club(
            id=1, members=[Owner(id=2, lent=[Loan(id=1, lender=owner, borrower=owner)])]
        ),
    ],
    ids=["init", "model_validate", "excluded", "many_to_many", "nested"],
)
def test_instance_shared_by_relations_keeps_json_decoded(build, value):
    owner = Owner.model_construct(id=1, data=value)

    build(owner)

    assert owner.data == value
    assert type(owner.data) is type(value)


def test_shared_instance_keeps_json_decoded_when_validation_fails():
    owner = Owner(id=1, data={"b": 2})

    with pytest.raises(pydantic.ValidationError):
        Loan(id="not an id", lender=owner, borrower=owner)

    assert owner.data == {"b": 2}


def test_shared_instance_revalidated_by_pydantic_keeps_json_decoded():
    secret = Secret(id=1, data={"b": 2})

    vault = Vault(id=1, first=secret, second=secret)

    assert secret.data == {"b": 2}
    assert vault.first.data == vault.second.data == {"b": 2}


def test_shared_through_model_keeps_json_decoded():
    link = ClubOwner(id=1, notes={"c": 3})
    owner = Owner(id=1, data={"b": 2}, clubowner=link)

    Club(id=1, founder=owner, chair=owner, members=[owner])

    assert link.notes == {"c": 3}
    assert owner.data == {"b": 2}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "parent, related, relations",
    [
        (Loan, Owner, ("lender", "borrower")),
        (Vault, Secret, ("first", "second")),
    ],
    ids=["plain", "encrypted"],
)
async def test_writing_a_shared_instance_keeps_the_stored_json(
    parent, related, relations
):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await related.objects.create(id=1, data={"b": 2})
            shared = await related.objects.get(id=1)

            await parent.objects.create(id=1, **dict.fromkeys(relations, shared))
            await shared.update()

            assert (await related.objects.get(id=1)).data == {"b": 2}
            loaded = await parent.objects.select_related(list(relations)).get()
            assert [getattr(loaded, name).data for name in relations] == [{"b": 2}] * 2
