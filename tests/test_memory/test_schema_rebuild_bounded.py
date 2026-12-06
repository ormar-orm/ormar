"""
``get_pydantic()`` rebuilt after the relation graph changes builds a core schema
of the same size each time, instead of nesting the previous models (#2062).
"""

from typing import ForwardRef, Optional

import pytest

import ormar
from ormar.models.relation_graph import RelationGraph
from tests.model_zoo import ZOO_MODELS
from tests.schema_helpers import core_schema_nodes
from tests.settings import create_config

base_ormar_config = create_config()


class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_countries")

    id: int = ormar.Integer(primary_key=True)
    capital = ormar.ForeignKey(ForwardRef("Street"), related_name="capital_of")


class City(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_cities")

    id: int = ormar.Integer(primary_key=True)
    country: Optional[Country] = ormar.ForeignKey(Country)


class Street(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="mem_streets")

    id: int = ormar.Integer(primary_key=True)
    city: Optional[City] = ormar.ForeignKey(City)


# Country -> Street -> City -> Country stays a cycle with omit_back_relations too
Country.update_forward_refs()

REBUILDS = 3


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
    [*ZOO_MODELS, Country, City, Street],
    ids=lambda model: model.__name__,
)
@pytest.mark.parametrize("omit_back_relations", [False, True])
def test_rebuilt_schema_keeps_its_size(
    model: type[ormar.Model], omit_back_relations: bool
) -> None:
    sizes = [
        rebuilt_schema_size(model=model, omit_back_relations=omit_back_relations)
        for _ in range(REBUILDS)
    ]
    assert sizes == [sizes[0]] * REBUILDS
