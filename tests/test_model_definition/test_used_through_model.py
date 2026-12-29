from collections.abc import AsyncIterator
from typing import Any, Optional

import pytest
import pytest_asyncio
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


stored_metadata = sqlalchemy.MetaData()
stored_actors = sqlalchemy.Table(
    "utm_early_actors", stored_metadata, sqlalchemy.Column("id", sqlalchemy.Integer)
)
stored_roles = sqlalchemy.Table(
    "utm_early_roles",
    stored_metadata,
    sqlalchemy.Column("id", sqlalchemy.Integer, primary_key=True),
    sqlalchemy.Column("role_fee", sqlalchemy.Integer),
    sqlalchemy.Column("early_actor", sqlalchemy.Integer),
    sqlalchemy.Column("early_movie", sqlalchemy.Integer),
)
stored_movies = sqlalchemy.Table(
    "utm_early_movies", stored_metadata, sqlalchemy.Column("id", sqlalchemy.Integer)
)


@pytest_asyncio.fixture
async def stored_tables() -> AsyncIterator[None]:
    """Tables that hold the foreign keys before the models know them."""
    async with base_ormar_config.engine.begin() as connection:
        await connection.run_sync(stored_metadata.drop_all)
        await connection.run_sync(stored_metadata.create_all)
        await connection.execute(stored_actors.insert().values(id=1))
        await connection.execute(stored_movies.insert().values(id=2))
        await connection.execute(
            stored_roles.insert(),
            [dict(role_fee=4, early_actor=1, early_movie=2)] * 2,
        )
    yield
    async with base_ormar_config.engine.begin() as connection:
        await connection.run_sync(stored_metadata.drop_all)


async def run_each_query(role: type[ormar.Model], actor: type[ormar.Model]) -> None:
    """Fills the caches of statements and rows with every kind of query."""
    loaded = await role.objects.get(id=1)
    await loaded.load()
    await loaded.load_all()
    await loaded.update(fee=4)
    await loaded.upsert(fee=4)
    await role.objects.all()
    await role.objects.fields(["id", "fee"]).all()
    await role.objects.exclude_fields("fee").all()
    await role.objects.order_by("-fee").limit(1).first()
    await role.objects.filter(fee=4).values()
    await role.objects.filter(fee=4).values_list("fee", flatten=True)
    await role.objects.filter(fee__gt=1).count()
    await role.objects.filter(fee=4).exists()
    await role.objects.sum("fee")
    assert [row async for row in role.objects.iterate()]
    await role.objects.bulk_update(await role.objects.all())
    await role.objects.filter(fee=4).update(fee=4)
    created = await role.objects.create(fee=1)
    await created.delete()
    await role.objects.bulk_create([role(fee=1)])
    await role.objects.get_or_create(fee=1)
    await role.objects.update_or_create(id=1, fee=4)
    await role.objects.delete(fee=1)
    await actor.objects.all()
    if "roles" in actor.extract_related_names():
        await actor.objects.select_related("roles").filter(roles__fee=4).all()
        await actor.objects.prefetch_related("roles").all()


async def update_loaded(role: Any) -> None:
    for loaded in await role.objects.all():
        await loaded.update(fee=5)


async def update_reloaded(role: Any) -> None:
    for loaded in await role.objects.all():
        await (await loaded.load()).update(fee=5)


async def update_reloaded_all(role: Any) -> None:
    for loaded in await role.objects.all():
        await (await loaded.load_all()).update(fee=5)


async def update_iterated(role: Any) -> None:
    for loaded in [row async for row in role.objects.iterate()]:
        await loaded.update(fee=5)


async def upsert(role: Any) -> None:
    for loaded in await role.objects.all():
        loaded.fee = 5
        await loaded.upsert()


async def bulk_update(role: Any) -> None:
    loaded = await role.objects.all()
    for row in loaded:
        row.fee = 5
    await role.objects.bulk_update(loaded)


async def update_or_create(role: Any) -> None:
    for number in (1, 2):
        await role.objects.update_or_create(id=number, fee=5)


async def update_partly_loaded(role: Any) -> None:
    for loaded in await role.objects.fields(["id", "fee"]).all():
        await loaded.update(fee=5)


WRITES = [
    update_loaded,
    update_reloaded,
    update_reloaded_all,
    update_iterated,
    upsert,
    bulk_update,
    update_or_create,
    update_partly_loaded,
]


@pytest.mark.asyncio
@pytest.mark.parametrize("declares_actor", [False, True], ids=["added", "declared"])
@pytest.mark.parametrize("write", WRITES)
async def test_through_model_queried_early_keeps_its_foreign_keys(
    stored_tables, write, declares_actor
):
    config = base_ormar_config.copy(metadata=sqlalchemy.MetaData())

    class EarlyActor(ormar.Model):
        ormar_config = config.copy(tablename="utm_early_actors")

        id: int = ormar.Integer(primary_key=True)

    class EarlyRole(ormar.Model):
        ormar_config = config.copy(tablename="utm_early_roles")

        id: int = ormar.Integer(primary_key=True)
        fee: int = ormar.Integer(default=1, name="role_fee")
        if declares_actor:
            earlyactor: Optional[EarlyActor] = ormar.ForeignKey(
                EarlyActor, name="early_actor", related_name="roles"
            )

    async with config.database:
        await run_each_query(role=EarlyRole, actor=EarlyActor)
        kept_queries = [EarlyRole.objects.filter(fee=4)]
        if declares_actor:
            kept_queries.append(EarlyRole.objects.filter(earlyactor__id=1))
            kept_queries.append(
                EarlyRole.objects.select_related("earlyactor").order_by(
                    "earlyactor__id"
                )
            )
            with_roles = EarlyActor.objects.select_related("roles").filter(roles__fee=4)
            assert len((await with_roles.get()).roles) == 2
        for query in kept_queries:
            assert len(await query.all()) == 2

        class EarlyMovie(ormar.Model):
            ormar_config = config.copy(tablename="utm_early_movies")

            id: int = ormar.Integer(primary_key=True)
            actors = ormar.ManyToMany(
                EarlyActor,
                through=EarlyRole,
                through_relation_name="early_movie",
                through_reverse_relation_name=(
                    "earlyactor" if declares_actor else "early_actor"
                ),
            )

        actor_name = "earlyactor" if declares_actor else "early_actor"
        for loaded in await EarlyRole.objects.all():
            assert (getattr(loaded, actor_name).id, loaded.early_movie.id) == (1, 2)
        for query in kept_queries:
            assert [row.early_movie.id for row in await query.all()] == [2, 2]
        if declares_actor:
            roles = (await with_roles.get()).roles
            assert [role.early_movie.id for role in roles] == [2, 2]
        await write(role=EarlyRole)
        movie = await EarlyMovie.objects.select_related("actors").get()
        assert [actor.id for actor in movie.actors] == [1]
        assert await EarlyRole.objects.filter(early_movie=2).count() == 2
        assert await EarlyRole.objects.filter(early_movie__id=2).count() == 2
        if declares_actor:
            for actors in (
                EarlyActor.objects.select_related("roles").filter(roles__early_movie=2),
                EarlyActor.objects.prefetch_related("roles"),
            ):
                actor = await actors.get()
                assert [role.early_movie.id for role in actor.roles] == [2, 2]
        await EarlyRole.objects.create(fee=6, early_movie=2, **{actor_name: 1})
    async with base_ormar_config.engine.begin() as connection:
        rows = await connection.execute(
            sqlalchemy.select(
                stored_roles.c.role_fee,
                stored_roles.c.early_actor,
                stored_roles.c.early_movie,
            ).order_by(stored_roles.c.id)
        )
        assert [tuple(row) for row in rows] == [(5, 1, 2), (5, 1, 2), (6, 1, 2)]
