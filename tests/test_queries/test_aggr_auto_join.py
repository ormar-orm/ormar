from typing import Optional

import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Writer(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_join_writers")

    id: int = ormar.Integer(primary_key=True)
    rating: int = ormar.Integer()


class Topic(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_join_topics")

    id: int = ormar.Integer(primary_key=True)
    priority: int = ormar.Integer()


class ArticleTopic(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_join_articles_x_topics")

    id: int = ormar.Integer(primary_key=True)
    sort_order: int = ormar.Integer(name="sort_col")


class Article(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggr_join_articles")

    id: int = ormar.Integer(primary_key=True)
    score: int = ormar.Integer()
    writer: Optional[Writer] = ormar.ForeignKey(Writer, related_name="articles")
    writer_alt: Optional[Writer] = ormar.ForeignKey(Writer, related_name="alt_articles")
    topics = ormar.ManyToMany(Topic, through=ArticleTopic, related_name="articles")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True, scope="function")
async def cleanup():
    yield
    async with base_ormar_config.database:
        await ArticleTopic.objects.delete(each=True)
        await Article.objects.delete(each=True)
        await Topic.objects.delete(each=True)
        await Writer.objects.delete(each=True)


async def sample_data() -> Writer:
    """
    Two writers (ratings 5 and 8) with articles scored 3 and 9 (first writer)
    and 6 (second writer). The first article has topics of priority 1 and 4
    (sort orders 10 and 20), the second one the topic of priority 4 (sort
    order 30), the third one no topics.
    """
    first_writer = await Writer(rating=5).save()
    second_writer = await Writer(rating=8).save()
    first_topic = await Topic(priority=1).save()
    second_topic = await Topic(priority=4).save()
    first_article = await Article(score=3, writer=first_writer).save()
    second_article = await Article(score=9, writer=first_writer).save()
    await Article(score=6, writer=second_writer).save()
    await first_article.topics.add(first_topic, sort_order=10)
    await first_article.topics.add(second_topic, sort_order=20)
    await second_article.topics.add(second_topic, sort_order=30)
    return first_writer


FUNC_NAMES = ["max", "min", "sum", "avg"]


async def aggregate(queryset_factory, func_name, columns):
    """
    Save the sample data and run the aggregate function ``func_name`` on
    ``columns`` of the queryset ``queryset_factory`` builds from the first
    writer, with the values as floats.
    """
    writer = await sample_data()
    result = await getattr(queryset_factory(writer), func_name)(columns)
    if isinstance(result, dict):
        return {column: float(value) for column, value in result.items()}
    return float(result)


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", FUNC_NAMES)
@pytest.mark.parametrize(
    "queryset_factory, column, expected",
    [
        pytest.param(
            lambda writer: Article.objects,
            "writer__rating",
            {"max": 8, "min": 5, "sum": 18, "avg": 6},
            id="forward",
        ),
        pytest.param(
            lambda writer: Article.objects.select_related("writer_alt"),
            "writer__rating",
            {"max": 8, "min": 5, "sum": 18, "avg": 6},
            id="forward-other-relation-name-starts-with-it",
        ),
        pytest.param(
            lambda writer: Writer.objects,
            "articles__score",
            {"max": 9, "min": 3, "sum": 18, "avg": 6},
            id="reverse",
        ),
        pytest.param(
            lambda writer: Writer.objects.select_related("articles"),
            "articles__score",
            {"max": 9, "min": 3, "sum": 18, "avg": 6},
            id="reverse-joined-by-select-related",
        ),
        pytest.param(
            lambda writer: Writer.objects.filter(articles__score__lt=9),
            "articles__score",
            {"max": 6, "min": 3, "sum": 9, "avg": 4.5},
            id="reverse-joined-by-filter",
        ),
        pytest.param(
            lambda writer: Article.objects,
            "topics__priority",
            {"max": 4, "min": 1, "sum": 9, "avg": 3},
            id="many-to-many",
        ),
        pytest.param(
            lambda writer: Article.objects,
            "topics__articletopic__sort_order",
            {"max": 30, "min": 10, "sum": 60, "avg": 20},
            id="through",
        ),
        pytest.param(
            lambda writer: Article.objects.select_related("topics").filter(
                topics__priority__gt=1
            ),
            "topics__articletopic__sort_order",
            {"max": 30, "min": 20, "sum": 50, "avg": 25},
            id="through-joined-by-select-related-and-filter",
        ),
        pytest.param(
            lambda writer: Writer.objects,
            "articles__topics__priority",
            {"max": 4, "min": 1, "sum": 9, "avg": 3},
            id="multi-hop",
        ),
        pytest.param(
            lambda writer: Writer.objects,
            "articles__topics__articletopic__sort_order",
            {"max": 30, "min": 10, "sum": 60, "avg": 20},
            id="multi-hop-through",
        ),
        pytest.param(
            lambda writer: writer.articles,
            "score",
            {"max": 9, "min": 3, "sum": 12, "avg": 6},
            id="queryset-proxy",
        ),
        pytest.param(
            lambda writer: writer.articles,
            "topics__priority",
            {"max": 4, "min": 1, "sum": 9, "avg": 3},
            id="queryset-proxy-relation",
        ),
    ],
)
async def test_aggregate_joins_relation_of_column(
    func_name, queryset_factory, column, expected
):
    async with base_ormar_config.database:
        result = await aggregate(queryset_factory, func_name, column)
        assert result == expected[func_name]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "func_name, expected",
    [
        ("max", {"articles__score": 9, "articles__writer__rating": 8}),
        ("min", {"articles__score": 3, "articles__writer__rating": 5}),
        ("sum", {"articles__score": 18, "articles__writer__rating": 18}),
        ("avg", {"articles__score": 6, "articles__writer__rating": 6}),
    ],
)
async def test_aggregate_joins_relations_of_multiple_columns(func_name, expected):
    async with base_ormar_config.database:
        result = await aggregate(
            lambda writer: Writer.objects, func_name, list(expected)
        )
        assert result == expected


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", ["max", "min"])
@pytest.mark.parametrize(
    "queryset_factory, expected",
    [
        pytest.param(
            lambda writer: Article.objects,
            {
                "max": {"writer__rating": 8, "topics__priority": 4},
                "min": {"writer__rating": 5, "topics__priority": 1},
            },
            id="forward-and-many-to-many",
        ),
        pytest.param(
            lambda writer: Writer.objects,
            {
                "max": {"rating": 8, "articles__score": 9},
                "min": {"rating": 5, "articles__score": 3},
            },
            id="own-and-reverse",
        ),
        pytest.param(
            lambda writer: writer.articles,
            {
                "max": {"score": 9, "topics__priority": 4},
                "min": {"score": 3, "topics__priority": 1},
            },
            id="queryset-proxy",
        ),
    ],
)
async def test_max_and_min_join_to_many_relation_of_other_columns(
    func_name, queryset_factory, expected
):
    async with base_ormar_config.database:
        columns = list(expected[func_name])
        result = await aggregate(queryset_factory, func_name, columns)
        assert result == expected[func_name]


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", ["sum", "avg"])
@pytest.mark.parametrize(
    "queryset_factory, expected",
    [
        pytest.param(
            lambda writer: Article.objects,
            {
                "sum": {"writer__rating": 18, "topics__priority": 9},
                "avg": {"writer__rating": 6, "topics__priority": 3},
            },
            id="forward-and-many-to-many",
        ),
        pytest.param(
            lambda writer: Writer.objects,
            {
                "sum": {"rating": 13, "articles__score": 18},
                "avg": {"rating": 6.5, "articles__score": 6},
            },
            id="own-and-reverse",
        ),
        pytest.param(
            lambda writer: Writer.objects,
            {
                "sum": {"articles__score": 18, "articles__topics__priority": 9},
                "avg": {"articles__score": 6, "articles__topics__priority": 3},
            },
            id="reverse-and-nested-many-to-many",
        ),
        pytest.param(
            lambda writer: writer.articles,
            {
                "sum": {"score": 12, "topics__priority": 9},
                "avg": {"score": 6, "topics__priority": 3},
            },
            id="queryset-proxy",
        ),
    ],
)
async def test_sum_and_avg_join_to_many_relation_of_other_columns(
    func_name, queryset_factory, expected
):
    async with base_ormar_config.database:
        columns = list(expected[func_name])
        result = await aggregate(queryset_factory, func_name, columns)
        assert result == expected[func_name]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "queryset_factory, columns, expected",
    [
        pytest.param(lambda writer: Writer.objects, "rating", 13, id="no-join"),
        pytest.param(
            lambda writer: Writer.objects.select_related("articles"),
            "rating",
            13,
            id="own-field-select-related",
        ),
        pytest.param(
            lambda writer: Writer.objects.select_related("articles"),
            ["rating", "articles__score"],
            {"rating": 13, "articles__score": 18},
            id="own-and-reverse-select-related",
        ),
        pytest.param(
            lambda writer: Writer.objects,
            ["rating", "articles__score"],
            {"rating": 13, "articles__score": 18},
            id="own-and-reverse-auto-joined",
        ),
        pytest.param(
            lambda writer: Article.objects.select_related(["writer", "topics"]),
            ["writer__rating", "topics__priority"],
            {"writer__rating": 18, "topics__priority": 9},
            id="forward-and-many-to-many-select-related",
        ),
        pytest.param(
            lambda writer: Writer.objects.filter(articles__score__gt=0),
            "rating",
            13,
            id="own-field-filter",
        ),
        pytest.param(
            lambda writer: Writer.objects.filter(articles__score__gt=6),
            "rating",
            5,
            id="own-field-filter-dropping-rows",
        ),
        pytest.param(
            lambda writer: Writer.objects.select_related("articles__topics"),
            "articles__score",
            18,
            id="reverse-nested-select-related",
        ),
        pytest.param(
            lambda writer: Writer.objects,
            "articles__topics__priority",
            9,
            id="multi-hop",
        ),
    ],
)
async def test_sum_counts_each_row_once_with_joined_reverse_relations(
    queryset_factory, columns, expected
):
    """
    A reverse or many to many join of ``select_related()`` or a filter returns
    one row per related model, ``sum()`` still counts each row of the model a
    column is read from once.
    """
    async with base_ormar_config.database:
        assert await aggregate(queryset_factory, "sum", columns) == expected
