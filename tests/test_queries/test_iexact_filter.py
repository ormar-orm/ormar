import enum
from typing import Optional

import pytest
import pytest_asyncio

import ormar
from ormar import F
from ormar.queryset.templates import template_cache_for
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Album(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="iex_albums")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Track(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="iex_tracks")

    id: int = ormar.Integer(primary_key=True)
    album: Optional[Album] = ormar.ForeignKey(Album)
    name: str = ormar.String(max_length=100)


class Mood(enum.Enum):
    CALM = "quiet"
    WILD = "loud"


class Genre(str, enum.Enum):
    ROCK = "r"
    JAZZ = "j"


class Sample(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="iex_samples")

    id: int = ormar.Integer(primary_key=True)
    path: Optional[str] = ormar.String(max_length=100, nullable=True)
    plays: int = ormar.Integer(default=0)
    public: bool = ormar.Boolean(default=True)
    genre: Genre = ormar.Enum(enum_class=Genre, enum_name="iexgenre")
    mood: Mood = ormar.Enum(enum_class=Mood, enum_name="iexmood")
    label: Mood = ormar.Enum(enum_class=Mood, store_values=True, enum_name="iexlabel")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture()
async def tracks():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            first = await Album.objects.create(name="A_C")
            second = await Album.objects.create(name="abc")
            for album, name in [
                (first, "a_c"),
                (first, "A_C"),
                (second, "abc"),
                (second, "100%"),
                (second, "1000"),
            ]:
                await Track.objects.create(album=album, name=name)
            yield


async def names(queryset):
    return sorted(track.name for track in await queryset.all())


@pytest.mark.asyncio
async def test_iexact_does_not_treat_like_wildcards_as_wildcards(tracks):
    expected = [
        (Track.objects.filter(name__iexact="a_c"), ["A_C", "a_c"]),
        (Track.objects.filter(Track.name.iexact("A_C")), ["A_C", "a_c"]),
        (Track.objects.filter(name__iexact="100%"), ["100%"]),
        (Track.objects.filter(name__iexact="%"), []),
        (Track.objects.filter(name__iexact="ABC"), ["abc"]),
        (Track.objects.filter(album__name__iexact="a_c"), ["A_C", "a_c"]),
        (Track.objects.exclude(name__iexact="a_c"), ["100%", "1000", "abc"]),
        (
            Track.objects.filter(ormar.or_(name__iexact="a_c", name="1000")),
            ["1000", "A_C", "a_c"],
        ),
    ]
    for queryset, result in expected:
        assert await names(queryset=queryset) == result
    assert await Track.objects.get(name__iexact="100%") is not None
    assert await Track.objects.filter(name__iexact="_bc").count() == 0


@pytest.mark.asyncio
async def test_iexact_values_with_and_without_wildcards_share_one_statement(tracks):
    template_cache_for(model_cls=Track).clear()

    def template(**kwargs):
        return Track.objects.filter(**kwargs).build_select_template()

    plain = template(name__iexact="abc")
    assert template(name__iexact="a_c").statement is plain.statement
    assert template(name__iexact="b%").statement is plain.statement
    assert await names(queryset=Track.objects.filter(name__iexact="abc")) == ["abc"]
    assert await names(queryset=Track.objects.filter(name__iexact="a_c")) == [
        "A_C",
        "a_c",
    ]


@pytest.mark.asyncio
async def test_iexact_compares_lower_of_both_sides(tracks):
    sql = str(
        Track.objects.filter(name__iexact="Ab")
        .build_select_expression()
        .compile(compile_kwargs={"literal_binds": True})
    )
    assert "lower(iex_tracks.name) = lower('Ab')" in sql
    assert "LIKE" not in sql.upper()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "condition, found",
    [
        ({"path__iexact": "c:\\TMP"}, [1]),
        ({"path__iexact": None}, [2]),
        ({"plays__iexact": 12}, [1]),
        ({"plays__iexact": "1_"}, []),
        ({"public__iexact": True}, [1]),
        ({"public__iexact": False}, [2]),
        ({"genre__iexact": "r"}, []),
        ({"genre__iexact": "jazz"}, [2]),
        ({"genre__iexact": Genre.JAZZ}, [2]),
        ({"mood__iexact": "Calm"}, [1]),
        ({"mood__iexact": Mood.WILD}, [2]),
        ({"mood__iexact": "quiet"}, []),
        ({"label__iexact": "LOUD"}, [2]),
        ({"label__iexact": Mood.CALM}, [1]),
    ],
    ids=str,
)
async def test_iexact_compares_the_stored_text(condition, found):
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            await Sample.objects.create(
                genre=Genre.ROCK,
                id=1,
                path="C:\\tmp",
                plays=12,
                mood=Mood.CALM,
                label=Mood.CALM,
            )
            await Sample.objects.create(
                genre=Genre.JAZZ, id=2, public=False, mood=Mood.WILD, label=Mood.WILD
            )
            queryset = Sample.objects.filter(**condition)
            assert await queryset.values_list("id", flatten=True) == found
            # the same rows from the statement kept in the template cache
            assert await queryset.values_list("id", flatten=True) == found


@pytest.mark.asyncio
async def test_iexact_of_expressions_compares_lower_of_both_sides(tracks):
    queryset = Track.objects.filter(F("name").iexact("ABC"))
    assert await names(queryset=queryset) == ["abc"]
    queryset = Track.objects.filter(name__iexact=F("album__name"))
    assert await names(queryset=queryset) == ["A_C", "a_c", "abc"]


@pytest.mark.asyncio
async def test_a_set_filters_the_queryset_of_a_prefetch(tracks):
    queryset = Track.objects.filter(name__in={"100%", "1000"})
    albums = await Album.objects.prefetch_related(
        ormar.Prefetch("tracks", queryset=queryset)
    ).all()
    found = sorted(track.name for album in albums for track in album.tracks)
    assert found == ["100%", "1000"]


@pytest.mark.asyncio
async def test_iexact_filters_the_queryset_of_a_prefetch(tracks):
    queryset = Track.objects.filter(name__iexact="A_c")
    albums = await Album.objects.prefetch_related(
        ormar.Prefetch("tracks", queryset=queryset)
    ).all()
    found = sorted(track.name for album in albums for track in album.tracks)
    assert found == ["A_C", "a_c"]
