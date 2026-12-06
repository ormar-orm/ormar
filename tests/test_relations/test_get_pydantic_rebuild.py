from typing import ForwardRef, Optional

import pytest

import ormar
from ormar.models.relation_graph import RelationGraph
from tests.model_zoo import Album, Course, Label, Node, OrderLine, Post
from tests.schema_helpers import core_schema_models, core_schema_nodes
from tests.settings import create_config

base_ormar_config = create_config()


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rebuild_countries")

    id: int = ormar.Integer(primary_key=True)
    capital = ormar.ForeignKey(ForwardRef("Street"), related_name="capital_of")


class City(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rebuild_cities")

    id: int = ormar.Integer(primary_key=True)
    country: Optional[Country] = ormar.ForeignKey(Country)


class Street(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rebuild_streets")

    id: int = ormar.Integer(primary_key=True)
    city: Optional[City] = ormar.ForeignKey(City)


# a cycle of relations Country -> Street -> City -> Country stays a cycle
# with omit_back_relations=True too
Country.update_forward_refs()


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rebuild_shelves")

    id: int = ormar.Integer(primary_key=True)


class Volume(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="rebuild_volumes")

    id: int = ormar.Integer(primary_key=True)
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf)


@pytest.mark.parametrize("model", [Country, City, Street])
@pytest.mark.parametrize("omit_back_relations", [False, True])
def test_rebuilt_schema_does_not_reuse_previous_models(
    model: type[ormar.Model], omit_back_relations: bool
) -> None:
    first = core_schema_models(
        schema=model.get_pydantic(omit_back_relations=omit_back_relations)
    )
    previous = first
    for _ in range(2):
        RelationGraph.changed()
        rebuilt = core_schema_models(
            schema=model.get_pydantic(omit_back_relations=omit_back_relations)
        )
        assert len(rebuilt) == len(first)
        assert previous.isdisjoint(rebuilt)
        previous = previous | rebuilt


def rebuilt_schema_size(model: type[ormar.Model], omit_back_relations: bool) -> int:
    """
    :return: number of core schema nodes of the model rebuilt after a change of
        the relation graph
    :rtype: int
    """
    RelationGraph.changed()
    return len(
        core_schema_nodes(
            schema=model.get_pydantic(omit_back_relations=omit_back_relations)
        )
    )


@pytest.mark.parametrize(
    "model",
    [Country, Album, Post, Course, Node, Label, OrderLine],
    ids=lambda model: model.__name__,
)
@pytest.mark.parametrize("omit_back_relations", [False, True])
def test_rebuilt_schema_keeps_its_size(
    model: type[ormar.Model], omit_back_relations: bool
) -> None:
    """
    One model per relation kind of the zoo and the cycle, each size checked
    right after its rebuild: models nesting their previous versions (#2062)
    grow with every rebuild, so the first growth fails before memory does.
    """
    first = rebuilt_schema_size(model=model, omit_back_relations=omit_back_relations)
    assert (
        rebuilt_schema_size(model=model, omit_back_relations=omit_back_relations)
        == first
    )


def test_rebuilt_nested_models_have_relation_registered_later() -> None:
    Shelf.get_pydantic()

    class Bookmark(ormar.Model):
        ormar_config = base_ormar_config.copy(tablename="rebuild_bookmarks")

        id: int = ormar.Integer(primary_key=True)
        volume: Optional[Volume] = ormar.ForeignKey(Volume)

    volumes = [
        nested
        for nested in core_schema_models(schema=Shelf.get_pydantic())
        if nested.__name__.startswith("Volume")
    ]
    assert volumes
    assert all("bookmarks" in nested.model_fields for nested in volumes)
