from typing import Any, Optional

import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Garden(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unlink_gardens")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Plant(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unlink_plants")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    garden: Optional[Garden] = ormar.ForeignKey(Garden, related_name="plants")


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unlink_labels")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class ArticleLabel(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unlink_articles_labels")

    id: int = ormar.Integer(primary_key=True)


class Article(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="unlink_articles")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)
    labels = ormar.ManyToMany(Label, through=ArticleLabel)


create_test_database = init_tests(base_ormar_config)

SIGNALS: list[str] = []


@ormar.pre_relation_remove(Article)
async def before_remove(sender: Any, **kwargs: Any) -> None:
    SIGNALS.append("pre")


@ormar.post_relation_remove(Article)
async def after_remove(sender: Any, **kwargs: Any) -> None:
    SIGNALS.append("post")


@pytest_asyncio.fixture(autouse=True)
async def clean():
    SIGNALS.clear()
    async with base_ormar_config.database:
        for model in (Plant, Garden, ArticleLabel, Article, Label):
            await model.objects.delete(each=True)
        yield


async def article_with_labels() -> Article:
    article = await Article.objects.create(name="article")
    for name in ("news", "tech"):
        await article.labels.add(await Label.objects.create(name=name))
    return await Article.objects.select_related("labels").get(id=article.id)


async def garden_with_plants() -> Garden:
    garden = await Garden.objects.create(name="garden")
    for name in ("rose", "tulip"):
        await Plant.objects.create(name=name, garden=garden)
    return await Garden.objects.select_related("plants").get(id=garden.id)


@pytest.mark.asyncio
async def test_many_to_many_remove_of_label_loaded_without_articles() -> None:
    async with base_ormar_config.database:
        article = await article_with_labels()
        listed = article.labels[0]
        plain = await Label.objects.get(id=listed.id)
        await article.labels.remove(plain)
        assert [label.name for label in article.labels] == ["tech"]
        assert listed.articles == []
        assert SIGNALS == ["pre", "post"]
        assert await ArticleLabel.objects.count() == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("keep_reversed", [True, False])
async def test_reverse_clear_unlinks_children(keep_reversed: bool) -> None:
    async with base_ormar_config.database:
        garden = await garden_with_plants()
        plants = list(garden.plants)
        await garden.plants.clear(keep_reversed=keep_reversed)
        assert garden.plants == []
        assert [plant.garden for plant in plants] == [None, None]
        assert await Plant.objects.filter(garden__id=garden.id).count() == 0


@pytest.mark.asyncio
async def test_reverse_clear_is_not_undone_by_child_update() -> None:
    async with base_ormar_config.database:
        garden = await garden_with_plants()
        plants = list(garden.plants)
        await garden.plants.clear()
        for plant in plants:
            await plant.update()
        assert await Plant.objects.filter(garden__id=garden.id).count() == 0
        assert await Plant.objects.count() == 2


@pytest.mark.asyncio
async def test_many_to_many_clear_unlinks_labels() -> None:
    async with base_ormar_config.database:
        article = await article_with_labels()
        labels = list(article.labels)
        await article.labels.clear()
        assert article.labels == []
        assert [label.articles for label in labels] == [[], []]
        assert await ArticleLabel.objects.count() == 0
