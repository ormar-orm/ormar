from typing import Any, ForwardRef, Optional

import pydantic
import pytest

import ormar
from ormar.models.relation_graph import RelationGraph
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


def schema_models(schema: type[pydantic.BaseModel]) -> set[type[pydantic.BaseModel]]:
    """
    Returns the pydantic models used in the core schema of a generated model.
    """
    found: set[type[pydantic.BaseModel]] = set()
    pending: list[Any] = [schema.__pydantic_core_schema__]
    while pending:
        current = pending.pop()
        if isinstance(current, dict):
            if current.get("type") == "model":
                found.add(current["cls"])
            pending.extend(current.values())
        elif isinstance(current, list):
            pending.extend(current)
    return found


@pytest.mark.parametrize("model", [Country, City, Street])
@pytest.mark.parametrize("omit_back_relations", [False, True])
def test_rebuilt_schema_does_not_reuse_previous_models(
    model: type[ormar.Model], omit_back_relations: bool
) -> None:
    first = schema_models(model.get_pydantic(omit_back_relations=omit_back_relations))
    previous = first
    for _ in range(2):
        RelationGraph.changed()
        rebuilt = schema_models(
            model.get_pydantic(omit_back_relations=omit_back_relations)
        )
        assert len(rebuilt) == len(first)
        assert previous.isdisjoint(rebuilt)
        previous = previous | rebuilt


def test_rebuilt_nested_models_have_relation_registered_later() -> None:
    Shelf.get_pydantic()

    class Bookmark(ormar.Model):
        ormar_config = base_ormar_config.copy(tablename="rebuild_bookmarks")

        id: int = ormar.Integer(primary_key=True)
        volume: Optional[Volume] = ormar.ForeignKey(Volume)

    volumes = [
        nested
        for nested in schema_models(Shelf.get_pydantic())
        if nested.__name__.startswith("Volume")
    ]
    assert volumes
    assert all("bookmarks" in nested.model_fields for nested in volumes)
