from typing import Optional

import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class League(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_leagues")

    id: int = ormar.Integer(primary_key=True)
    level: int = ormar.Integer(name="league_level")


class Player(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_players")

    id: int = ormar.Integer(primary_key=True)
    score: int = ormar.Integer(name="user_score")
    league: Optional[League] = ormar.ForeignKey(League, name="league_ref")


class Badge(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_badges")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100)


class TeamBadge(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_teams_x_badges")

    id: int = ormar.Integer(primary_key=True)
    sort_order: int = ormar.Integer(name="sort_col")


class Team(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_teams")

    id: int = ormar.Integer(primary_key=True)
    badges = ormar.ManyToMany(Badge, through=TeamBadge)


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True, scope="function")
async def cleanup():
    yield
    async with base_ormar_config.database:
        await TeamBadge.objects.delete(each=True)
        await Team.objects.delete(each=True)
        await Badge.objects.delete(each=True)
        await Player.objects.delete(each=True)
        await League.objects.delete(each=True)


async def sample_data():
    first_league = await League(level=2).save()
    second_league = await League(level=8).save()
    await Player(score=3, league=first_league).save()
    await Player(score=9, league=first_league).save()
    await Player(score=6, league=second_league).save()


FUNC_NAMES = ["max", "min", "sum", "avg"]


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", FUNC_NAMES)
@pytest.mark.parametrize(
    "queryset_factory, column, expected",
    [
        pytest.param(
            lambda: Player.objects,
            "score",
            {"max": 9, "min": 3, "sum": 18, "avg": 6},
            id="own",
        ),
        pytest.param(
            lambda: Player.objects.select_related("league"),
            "league__level",
            {"max": 8, "min": 2, "sum": 12, "avg": 4},
            id="forward",
        ),
        pytest.param(
            lambda: League.objects.select_related("players"),
            "players__score",
            {"max": 9, "min": 3, "sum": 18, "avg": 6},
            id="reverse",
        ),
        pytest.param(
            lambda: Player.objects.select_related("league").filter(league__level__gt=4),
            "score",
            {"max": 6, "min": 6, "sum": 6, "avg": 6},
            id="filtered-by-related",
        ),
    ],
)
async def test_aggregate_field_with_custom_column_name(
    func_name, queryset_factory, column, expected
):
    async with base_ormar_config.database:
        await sample_data()
        aggregate = getattr(queryset_factory(), func_name)
        assert float(await aggregate(column)) == expected[func_name]


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", FUNC_NAMES)
async def test_aggregate_several_columns_with_custom_column_name(func_name):
    async with base_ormar_config.database:
        await sample_data()
        result = await getattr(Player.objects, func_name)(["score", "id"])
        assert (
            float(result["score"])
            == {"max": 9, "min": 3, "sum": 18, "avg": 6}[func_name]
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", FUNC_NAMES)
@pytest.mark.parametrize(
    "queryset_factory, column",
    [
        pytest.param(
            lambda team: team.badges, "teambadge__sort_order", id="queryset-proxy"
        ),
        pytest.param(
            lambda team: Team.objects.select_related("badges"),
            "badges__teambadge__sort_order",
            id="select-related",
        ),
    ],
)
async def test_aggregate_through_field_with_custom_column_name(
    func_name, queryset_factory, column
):
    async with base_ormar_config.database:
        team = await Team().save()
        for title, sort_order in [("first", 3), ("second", 7)]:
            await team.badges.create(title=title, teambadge={"sort_order": sort_order})
        result = await getattr(queryset_factory(team), func_name)(column)
        assert float(result) == {"max": 7, "min": 3, "sum": 10, "avg": 5}[func_name]
