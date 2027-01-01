"""
A through model with fields of its own, used by a many to many field of an
abstract model: each child gets a link table with the same fields.
"""

import datetime
import warnings
from enum import Enum
from typing import Any, Optional

import pydantic
import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Kind(Enum):
    main = "main"
    extra = "extra"


class Label(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="through_labels")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20)


class LabelLink(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="through_links", not_null_defaults=True
    )

    id: int = ormar.Integer(primary_key=True)
    position: int = ormar.Integer(default=1)
    note: Optional[str] = ormar.String(max_length=20, nullable=True, name="db_note")
    meta: Optional[pydantic.Json] = ormar.JSON(nullable=True)
    raw: Optional[bytes] = ormar.LargeBinary(max_length=20, nullable=True)
    kind: Optional[Kind] = ormar.Enum(
        enum_class=Kind, default=Kind.main, enum_name="through_kind"
    )
    changed: Optional[datetime.date] = ormar.Date(
        nullable=True, on_update=lambda: datetime.date(2026, 12, 29)
    )


class Labelled(ormar.Model):
    ormar_config = base_ormar_config.copy(abstract=True)

    id: int = ormar.Integer(primary_key=True)
    labels = ormar.ManyToMany(Label, through=LabelLink, related_name="labelled")


class Shelved(Labelled):
    ormar_config = base_ormar_config.copy(abstract=True, tablename="shelved")


class Box(Labelled):
    ormar_config = base_ormar_config.copy(tablename="through_boxes")


class Jar(Shelved):
    ormar_config = base_ormar_config.copy(tablename="through_jars")


create_test_database = init_tests(base_ormar_config)

each_child = pytest.mark.parametrize("model", [Box, Jar])
EXTRA: dict[str, Any] = {
    "position": 2,
    "note": "n",
    "meta": {"a": 1},
    "raw": b"\x01",
    "kind": Kind.extra,
}


def link_model(model: type[ormar.Model]) -> type[ormar.Model]:
    return model.ormar_config.model_fields["labels"].through


@pytest_asyncio.fixture(autouse=True)
async def rolled_back():
    async with base_ormar_config.database:
        async with base_ormar_config.database.transaction(force_rollback=True):
            yield


async def loaded_link(model: type[ormar.Model], pk: int) -> Any:
    item: Any = await model.objects.select_related("labels").get(id=pk)
    return getattr(item.labels[0], link_model(model).get_name())


@each_child
@pytest.mark.asyncio
async def test_link_of_a_child_keeps_the_extra_fields(model: Any) -> None:
    item = await model.objects.create()
    await item.labels.add(await Label.objects.create(name="a"), **EXTRA)
    link = await loaded_link(model=model, pk=item.id)
    assert {name: getattr(link, name) for name in EXTRA} == EXTRA

    await link.update(position=3, meta={"b": 2})
    link = await loaded_link(model=model, pk=item.id)
    assert (link.position, link.meta) == (3, {"b": 2})
    assert link.changed == datetime.date(2026, 12, 29)


@each_child
@pytest.mark.asyncio
async def test_link_of_a_child_gets_the_defaults(model: Any) -> None:
    item = await model.objects.create()
    await item.labels.add(await Label.objects.create(name="a"))
    link = await loaded_link(model=model, pk=item.id)
    assert (link.position, link.note, link.kind) == (1, None, Kind.main)


@each_child
@pytest.mark.asyncio
async def test_save_related_takes_link_fields_as_a_dict(model: Any) -> None:
    label = await Label.objects.create(name="a")
    link_name = link_model(model).get_name()
    item = model(labels=[{"id": label.id, "name": "a", link_name: {"position": 5}}])
    await item.save_related(save_all=True)
    assert (await loaded_link(model=model, pk=item.id)).position == 5


@each_child
@pytest.mark.asyncio
async def test_link_fields_filter_and_order(model: Any) -> None:
    item = await model.objects.create()
    for position in (1, 3, 2):
        label = await Label.objects.create(name=str(position))
        await item.labels.add(label, position=position)
    path = f"labels__{link_model(model).get_name()}__position"
    query = model.objects.select_related("labels")
    ordered = await query.order_by(f"-{path}").get(id=item.id)
    assert [label.name for label in ordered.labels] == ["3", "2", "1"]
    filtered = await query.filter(**{path: 2}).get(id=item.id)
    assert [label.name for label in filtered.labels] == ["2"]


@each_child
def test_link_of_a_child_validates_like_the_through_model(model: Any) -> None:
    link = link_model(model)
    fields = LabelLink.model_json_schema()["properties"]
    assert fields.items() <= link.model_json_schema()["properties"].items()
    with pytest.raises(pydantic.ValidationError):
        link(position=None)


@each_child
def test_link_table_of_a_child_has_the_columns_of_the_through_model(
    model: Any,
) -> None:
    own_columns = {
        column.name: (str(column.type), column.nullable)
        for column in LabelLink.ormar_config.table.columns
    }
    columns = {
        column.name: (str(column.type), column.nullable)
        for column in link_model(model).ormar_config.table.columns
    }
    assert own_columns.items() <= columns.items()


@pytest.mark.parametrize("not_null_defaults", [None, False, True])
def test_link_of_a_child_keeps_the_nullability(
    not_null_defaults: Optional[bool],
) -> None:
    config = create_config()

    class Tag(ormar.Model):
        ormar_config = config.copy(tablename="tags")

        id: int = ormar.Integer(primary_key=True)

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")

        class Link(ormar.Model):
            ormar_config = config.copy(
                tablename="links", not_null_defaults=not_null_defaults
            )

            id: int = ormar.Integer(primary_key=True)
            position: int = ormar.Integer(default=1)

    class Tagged(ormar.Model):
        ormar_config = config.copy(abstract=True)

        id: int = ormar.Integer(primary_key=True)
        tags = ormar.ManyToMany(Tag, through=Link, related_name="tagged")

    # only the through model itself warns about its defaults
    with warnings.catch_warnings():
        warnings.simplefilter("error")

        class Post(Tagged):
            ormar_config = config.copy(tablename="posts")

    link = Post.ormar_config.model_fields["tags"].through
    assert (
        link.model_fields["position"].annotation
        == Link.model_fields["position"].annotation
    )
    assert (
        link.ormar_config.table.columns["position"].nullable
        == Link.ormar_config.table.columns["position"].nullable
    )
