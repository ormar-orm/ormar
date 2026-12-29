import pytest
import sqlalchemy

import ormar
from ormar.exceptions import ModelError
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Actor(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="utm_actors")

    id: int = ormar.Integer(primary_key=True)


class Role(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="utm_roles")

    id: int = ormar.Integer(primary_key=True)
    fee: int = ormar.Integer(default=1, name="role_fee")


# used before the relation gives the through model its foreign keys
unlinked_role = Role(id=1, fee=2)
unlinked_role.model_dump()
unlinked_role.extract_related_names()
Role.trusted_row_construction()
Role.translate_columns_to_aliases({"fee": 1})
Role.extract_db_own_fields()


class Movie(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="utm_movies")

    id: int = ormar.Integer(primary_key=True)
    actors = ormar.ManyToMany(Actor, through=Role)


create_test_database = init_tests(base_ormar_config)


def test_through_model_used_early_knows_its_foreign_keys():
    assert Role.extract_related_names() == {"actor", "movie"}
    assert Role.extract_db_own_fields() == {"id", "fee"}
    assert Role(actor=1, movie=2).model_dump() == {
        "id": None,
        "fee": 1,
        "actor": {"id": 1},
        "movie": {"id": 2},
    }
    with pytest.raises(ModelError, match="Unknown field 'director'"):
        Role(director=1)


@pytest.mark.asyncio
async def test_through_model_used_early_is_saved_with_its_foreign_keys():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            actor = await Actor.objects.create(id=1)
            movie = await Movie.objects.create(id=2)
            await movie.actors.add(actor, fee=5)
            await movie.actors.create(id=3)
            listed = await Movie(id=4, actors=[{"id": 1}]).save()
            await listed.save_related()
            await Role.objects.create(actor=3, movie=4, fee=9)
            await Role.objects.filter(fee=9).update(actor=1)
            rows = await Role.objects.order_by(["movie", "id"]).values(
                ["fee", "actor", "movie"]
            )
            assert [(row["movie"], row["actor"], row["fee"]) for row in rows] == [
                (2, 1, 5),
                (2, 3, 1),
                (4, 1, 1),
                (4, 1, 9),
            ]
            loaded = await Movie.objects.select_related("actors").get(id=2)
            assert [actor.role.fee for actor in loaded.actors] == [5, 1]


def test_columns_of_a_through_model_used_early():
    assert isinstance(Role.ormar_config.table.c.movie.type, sqlalchemy.Integer)
    assert Role.get_column_aliases(field_name="movie") == ("movie",)
