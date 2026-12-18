from typing import ForwardRef, Optional

import pytest
import pytest_asyncio

import ormar
from ormar.queryset import queryset as queryset_module
from ormar.queryset.templates import template_cache_for
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Writer(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggd_writers")

    id: int = ormar.Integer(primary_key=True)
    rating: int = ormar.Integer()
    bonus: Optional[int] = ormar.Integer(nullable=True)


class Topic(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggd_topics")

    id: int = ormar.Integer(primary_key=True)
    priority: int = ormar.Integer()


class ArticleTopic(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggd_articles_x_topics")

    id: int = ormar.Integer(primary_key=True)
    sort_order: int = ormar.Integer(name="sort_col")


class Article(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggd_articles")

    id: int = ormar.Integer(primary_key=True)
    score: int = ormar.Integer()
    writer: Optional[Writer] = ormar.ForeignKey(Writer, related_name="articles")
    topics = ormar.ManyToMany(Topic, through=ArticleTopic, related_name="articles")


class Warehouse(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggd_warehouses")

    region: int = ormar.Integer(primary_key=True)
    code: int = ormar.Integer(primary_key=True, name="code_no")
    capacity: int = ormar.Integer()


class Crate(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggd_crates")

    aisle: int = ormar.Integer(primary_key=True)
    slot: int = ormar.Integer(primary_key=True)
    weight: int = ormar.Integer()
    warehouse: Optional[Warehouse] = ormar.ForeignKey(Warehouse, related_name="crates")


class Person(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="aggd_people")

    id: int = ormar.Integer(primary_key=True, name="person_id")
    age: int = ormar.Integer()
    parent = ormar.ForeignKey(ForwardRef("Person"), related_name="children")


Person.update_forward_refs()


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True, scope="function")
async def cleanup():
    yield
    async with base_ormar_config.database:
        for model in (ArticleTopic, Article, Topic, Writer, Crate, Warehouse):
            await model.objects.delete(each=True)
        await Person.objects.update(each=True, parent=None)
        await Person.objects.delete(each=True)


async def sample_data() -> dict:
    """
    Writers rated 5 (bonus NULL), 5 (bonus 4) and 8 (bonus 2). The first writer
    has articles scored 3 and 9, the second one an article scored 6, the third
    one none. The first article has topics of priority 1 and 4 (sort orders 10
    and 20), the second one the topic of priority 4 (sort order 30).
    """
    first_writer = await Writer(rating=5).save()
    second_writer = await Writer(rating=5, bonus=4).save()
    await Writer(rating=8, bonus=2).save()
    first_topic = await Topic(priority=1).save()
    second_topic = await Topic(priority=4).save()
    first_article = await Article(score=3, writer=first_writer).save()
    second_article = await Article(score=9, writer=first_writer).save()
    await Article(score=6, writer=second_writer).save()
    await first_article.topics.add(first_topic, sort_order=10)
    await first_article.topics.add(second_topic, sort_order=20)
    await second_article.topics.add(second_topic, sort_order=30)
    return {
        "writer": first_writer,
        "article": first_article,
        "topic": second_topic,
    }


async def aggregate(queryset, func_name, columns):
    """Run the aggregate function ``func_name`` of ``queryset`` on ``columns``."""
    result = await getattr(queryset, func_name)(columns)
    if isinstance(result, dict):
        return {
            column: None if value is None else float(value)
            for column, value in result.items()
        }
    return None if result is None else float(result)


def case(queryset_factory, columns, expected, case_id):
    """One aggregate case: queryset, columns and results by function name."""
    return pytest.param(queryset_factory, columns, expected, id=case_id)


SUM_AND_AVG_CASES = [
    case(
        lambda instances: Writer.objects,
        "rating",
        {"sum": 18, "avg": 6},
        "own-no-join",
    ),
    case(
        lambda instances: Writer.objects.select_related("articles"),
        "rating",
        {"sum": 18, "avg": 6},
        "own-equal-values-reverse-join",
    ),
    case(
        lambda instances: Writer.objects.select_related("articles__topics"),
        "rating",
        {"sum": 18, "avg": 6},
        "own-nested-join",
    ),
    case(
        lambda instances: Writer.objects.filter(articles__score__gt=0),
        "rating",
        {"sum": 10, "avg": 5},
        "own-reverse-filter-join",
    ),
    case(
        lambda instances: Writer.objects.filter(articles__topics__priority__gt=0),
        "rating",
        {"sum": 5, "avg": 5},
        "own-nested-filter-join",
    ),
    case(
        lambda instances: Article.objects,
        "writer__rating",
        {"sum": 15, "avg": 5},
        "forward",
    ),
    case(
        lambda instances: Article.objects.select_related("topics"),
        "writer__rating",
        {"sum": 15, "avg": 5},
        "forward-many-to-many-join",
    ),
    case(
        lambda instances: Writer.objects.select_related("articles__topics"),
        "articles__score",
        {"sum": 18, "avg": 6},
        "reverse-nested-join",
    ),
    case(
        lambda instances: Writer.objects,
        "articles__topics__priority",
        {"sum": 9, "avg": 3},
        "reverse-many-to-many",
    ),
    case(
        lambda instances: Topic.objects,
        "articles__writer__rating",
        {"sum": 15, "avg": 5},
        "many-to-many-forward",
    ),
    *(
        case(
            queryset_factory,
            column,
            expected,
            f"{queryset_id}-{column}",
        )
        for queryset_id, queryset_factory in [
            ("articles", lambda instances: Article.objects),
            (
                "articles-joined",
                lambda instances: Article.objects.select_related(["writer", "topics"]),
            ),
            (
                "articles-nested-joined",
                lambda instances: Article.objects.select_related(
                    ["writer__articles", "topics"]
                ),
            ),
        ]
        for column, expected in [
            ("topics__articletopic__sort_order", {"sum": 60, "avg": 20}),
            ("topics__priority", {"sum": 9, "avg": 3}),
        ]
    ),
    case(
        lambda instances: Writer.objects.select_related("articles"),
        "articles__topics__articletopic__sort_order",
        {"sum": 60, "avg": 20},
        "reverse-through",
    ),
    case(
        lambda instances: Article.objects.filter(topics__priority__gt=1),
        "topics__articletopic__sort_order",
        {"sum": 50, "avg": 25},
        "through-filter-join",
    ),
    case(
        lambda instances: Writer.objects,
        ["rating", "articles__score"],
        {
            "sum": {"rating": 18, "articles__score": 18},
            "avg": {"rating": 6, "articles__score": 6},
        },
        "own-and-reverse",
    ),
    case(
        lambda instances: Topic.objects,
        ["priority", "articles__score"],
        {
            "sum": {"priority": 5, "articles__score": 15},
            "avg": {"priority": 2.5, "articles__score": 5},
        },
        "own-and-many-to-many",
    ),
    case(
        lambda instances: Article.objects,
        ["score", "writer__rating", "topics__priority"],
        {
            "sum": {"score": 18, "writer__rating": 15, "topics__priority": 9},
            "avg": {"score": 6, "writer__rating": 5, "topics__priority": 3},
        },
        "own-forward-and-many-to-many",
    ),
    case(
        lambda instances: Writer.objects,
        ["rating", "articles__score", "articles__topics__priority"],
        {
            "sum": {
                "rating": 18,
                "articles__score": 18,
                "articles__topics__priority": 9,
            },
            "avg": {"rating": 6, "articles__score": 6, "articles__topics__priority": 3},
        },
        "own-reverse-and-nested-many-to-many",
    ),
    case(
        lambda instances: instances["writer"].articles,
        ["score", "topics__priority"],
        {
            "sum": {"score": 12, "topics__priority": 9},
            "avg": {"score": 6, "topics__priority": 3},
        },
        "reverse-queryset-proxy",
    ),
    case(
        lambda instances: instances["topic"].articles,
        ["score", "writer__rating"],
        {
            "sum": {"score": 12, "writer__rating": 10},
            "avg": {"score": 6, "writer__rating": 5},
        },
        "many-to-many-queryset-proxy",
    ),
    case(
        lambda instances: instances["article"].topics,
        "priority",
        {"sum": 5, "avg": 2.5},
        "many-to-many-queryset-proxy-own",
    ),
    case(
        lambda instances: Writer.objects.select_related("articles"),
        ["bonus", "articles__score"],
        {
            "sum": {"bonus": 6, "articles__score": 18},
            "avg": {"bonus": 3, "articles__score": 6},
        },
        "null-values-skipped",
    ),
    case(
        lambda instances: Writer.objects.select_related("articles").filter(
            bonus__isnull=True
        ),
        "bonus",
        {"sum": 0, "avg": None},
        "only-null-values",
    ),
    case(
        lambda instances: (
            Writer.objects.select_related("articles").order_by("id").limit(2)
        ),
        "rating",
        {"sum": 10, "avg": 5},
        "limit",
    ),
    case(
        lambda instances: (
            Writer.objects.select_related("articles").order_by("id").limit(2)
        ),
        ["rating", "articles__score"],
        {
            "sum": {"rating": 10, "articles__score": 18},
            "avg": {"rating": 5, "articles__score": 6},
        },
        "limit-own-and-reverse",
    ),
    case(
        lambda instances: (
            Writer.objects.select_related("articles").order_by("id").offset(1).limit(2)
        ),
        "rating",
        {"sum": 13, "avg": 6.5},
        "offset-and-limit",
    ),
]


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", ["sum", "avg"])
@pytest.mark.parametrize("queryset_factory, columns, expected", SUM_AND_AVG_CASES)
async def test_sum_and_avg_count_each_row_once(
    func_name, queryset_factory, columns, expected
):
    async with base_ormar_config.database:
        instances = await sample_data()
        queryset = queryset_factory(instances)
        assert await aggregate(queryset, func_name, columns) == expected[func_name]


async def composite_key_data() -> None:
    """
    Warehouses of capacity 10 keyed by (region, code), the first one with
    crates weighing 2 and 2, the second one with a crate weighing 5.
    """
    first_warehouse = await Warehouse(region=1, code=7, capacity=10).save()
    second_warehouse = await Warehouse(region=2, code=7, capacity=10).save()
    await Crate(aisle=1, slot=1, weight=2, warehouse=first_warehouse).save()
    await Crate(aisle=1, slot=2, weight=2, warehouse=first_warehouse).save()
    await Crate(aisle=2, slot=1, weight=5, warehouse=second_warehouse).save()


async def self_reference_data() -> None:
    """
    A person aged 10 with children aged 10 and 20, the first child with
    children aged 30 and 40.
    """
    root = await Person(age=10).save()
    first_child = await Person(age=10, parent=root).save()
    await Person(age=20, parent=root).save()
    await Person(age=30, parent=first_child).save()
    await Person(age=40, parent=first_child).save()


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", ["sum", "avg"])
@pytest.mark.parametrize(
    "data_factory, queryset_factory, columns, expected",
    [
        pytest.param(
            composite_key_data,
            lambda: Warehouse.objects.select_related("crates"),
            "capacity",
            {"sum": 20, "avg": 10},
            id="composite-key-own",
        ),
        pytest.param(
            composite_key_data,
            lambda: Warehouse.objects,
            ["capacity", "crates__weight"],
            {
                "sum": {"capacity": 20, "crates__weight": 9},
                "avg": {"capacity": 10, "crates__weight": 3},
            },
            id="composite-key-own-and-reverse",
        ),
        pytest.param(
            composite_key_data,
            lambda: Crate.objects,
            "warehouse__capacity",
            {"sum": 30, "avg": 10},
            id="composite-key-forward",
        ),
        pytest.param(
            self_reference_data,
            lambda: Person.objects.select_related("children"),
            "age",
            {"sum": 110, "avg": 22},
            id="self-reference-own",
        ),
        pytest.param(
            self_reference_data,
            lambda: Person.objects,
            ["age", "children__age"],
            {
                "sum": {"age": 110, "children__age": 100},
                "avg": {"age": 22, "children__age": 25},
            },
            id="self-reference-own-and-reverse",
        ),
        pytest.param(
            self_reference_data,
            lambda: Person.objects.select_related("children__children"),
            ["children__age", "children__children__age"],
            {
                "sum": {"children__age": 100, "children__children__age": 70},
                "avg": {"children__age": 25, "children__children__age": 35},
            },
            id="self-reference-nested",
        ),
        pytest.param(
            self_reference_data,
            lambda: Person.objects,
            "parent__age",
            {"sum": 40, "avg": 10},
            id="self-reference-forward",
        ),
    ],
)
async def test_sum_and_avg_count_each_row_once_with_other_keys(
    func_name, data_factory, queryset_factory, columns, expected
):
    async with base_ormar_config.database:
        await data_factory()
        queryset = queryset_factory()
        assert await aggregate(queryset, func_name, columns) == expected[func_name]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "func_name, empty", [("sum", 0), ("avg", None), ("max", None), ("min", None)]
)
@pytest.mark.parametrize(
    "several", [False, True], ids=["one-column", "several-columns"]
)
async def test_empty_results_are_none_or_zero_sum(func_name, empty, several):
    async with base_ormar_config.database:
        await sample_data()
        queryset = Writer.objects.select_related("articles").filter(rating__gt=100)
        columns = ["rating", "articles__score"] if several else "rating"
        expected = {"rating": empty, "articles__score": empty} if several else empty
        assert await aggregate(queryset, func_name, columns) == expected


@pytest.fixture()
def recorded_statements(monkeypatch):
    """
    Records the SQL of every aggregate statement built, with the template
    caches of the models cleared so that each call builds one.
    """
    statements = []
    original_statement = queryset_module.aggregate_statement

    def record_statement(**statement_kwargs):
        statement = original_statement(**statement_kwargs)
        statements.append(str(statement))
        return statement

    monkeypatch.setattr(queryset_module, "aggregate_statement", record_statement)
    for model in (Writer, Article, Topic):
        template_cache_for(model_cls=model).clear()
    return statements


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "func_name, expected",
    [
        ("max", {"rating": 8, "articles__score": 9, "articles__topics__priority": 4}),
        ("min", {"rating": 5, "articles__score": 3, "articles__topics__priority": 1}),
    ],
)
@pytest.mark.parametrize(
    "queryset_factory",
    [
        lambda: Writer.objects,
        lambda: Writer.objects.select_related("articles__topics"),
    ],
    ids=["auto-joined", "select-related"],
)
async def test_max_and_min_read_joined_rows_directly(
    func_name, expected, queryset_factory, recorded_statements
):
    async with base_ormar_config.database:
        await sample_data()
        result = await aggregate(queryset_factory(), func_name, list(expected))
        assert result == expected
    assert recorded_statements
    assert all("DISTINCT" not in sql for sql in recorded_statements)


@pytest.mark.asyncio
@pytest.mark.parametrize("func_name", ["sum", "avg"])
@pytest.mark.parametrize(
    "queryset_factory, columns, distinct_count",
    [
        pytest.param(
            lambda instances: Article.objects.select_related("writer"),
            ["score", "writer__rating"],
            0,
            id="forward-join",
        ),
        pytest.param(
            lambda instances: instances["writer"].articles,
            "score",
            0,
            id="queryset-proxy",
        ),
        pytest.param(
            lambda instances: Writer.objects,
            "articles__score",
            0,
            id="reverse-own-path",
        ),
        pytest.param(
            lambda instances: Writer.objects,
            "articles__topics__priority",
            0,
            id="nested-own-path",
        ),
        pytest.param(
            lambda instances: Writer.objects,
            ["rating", "articles__score"],
            1,
            id="own-repeated-by-reverse-join",
        ),
    ],
)
async def test_only_columns_repeated_by_joins_read_distinct_rows(
    func_name, queryset_factory, columns, distinct_count, recorded_statements
):
    """
    Forward joins and to-many joins on the aggregated column's own path do not
    repeat its rows, so the joined select is aggregated directly.
    """
    async with base_ormar_config.database:
        instances = await sample_data()
        await aggregate(queryset_factory(instances), func_name, columns)
    assert recorded_statements
    assert all(sql.count("DISTINCT") == distinct_count for sql in recorded_statements)
