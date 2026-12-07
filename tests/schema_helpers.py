import typing
from typing import Any

import pydantic
import sqlalchemy
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.schema import ExecutableDDLElement
from sqlalchemy.sql.compiler import DDLCompiler


def relation_schema(schema: type[pydantic.BaseModel], field: str) -> Any:
    """
    Returns the nested pydantic model of a relation field of a generated
    model, unwrapping ``Optional`` and ``list``.

    :param schema: generated pydantic model
    :type schema: type[pydantic.BaseModel]
    :param field: relation field name
    :type field: str
    :return: nested pydantic model
    :rtype: Any
    """
    pending = [schema.model_fields[field].annotation]
    while pending:
        current = pending.pop()
        if isinstance(current, type) and issubclass(current, pydantic.BaseModel):
            return current
        pending.extend(typing.get_args(current))
    raise AssertionError(f"{field} is not a nested model")  # pragma: no cover


def core_schema_nodes(schema: type[pydantic.BaseModel]) -> list[dict]:
    """
    Returns every dict node of the core schema of a generated model, each
    node once.

    :param schema: generated pydantic model
    :type schema: type[pydantic.BaseModel]
    :return: dict nodes of the core schema
    :rtype: list[dict]
    """
    found: dict[int, dict] = {}
    pending: list[Any] = [schema.__pydantic_core_schema__]
    while pending:
        current = pending.pop()
        if isinstance(current, dict) and id(current) not in found:
            found[id(current)] = current
            pending.extend(current.values())
        elif isinstance(current, list):
            pending.extend(current)
    return list(found.values())


def core_schema_models(
    schema: type[pydantic.BaseModel],
) -> set[type[pydantic.BaseModel]]:
    """
    Returns the pydantic models used in the core schema of a generated model.

    :param schema: generated pydantic model
    :type schema: type[pydantic.BaseModel]
    :return: models of the core schema
    :rtype: set[type[pydantic.BaseModel]]
    """
    return {
        node["cls"]
        for node in core_schema_nodes(schema=schema)
        if node.get("type") == "model"
    }


class AddColumn(ExecutableDDLElement):
    """``ALTER TABLE ... ADD COLUMN`` of a column, as a migration tool emits it."""

    def __init__(self, table_name: str, column: sqlalchemy.Column) -> None:
        self.table_name = table_name
        self.column = column


@compiles(AddColumn)
def compile_add_column(
    element: AddColumn, compiler: DDLCompiler, **kwargs: object
) -> str:
    """Render the column specification with the dialect's DDL compiler."""
    column_spec = compiler.get_column_specification(element.column)
    return f"ALTER TABLE {element.table_name} ADD COLUMN {column_spec}"
