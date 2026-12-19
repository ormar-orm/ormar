"""
Shape of a queryset's select beyond its columns, filters and orders: which
rows it keeps (``distinct()``, ``distinct(on=...)``) and, for ``values()``,
which columns it returns. ``Query.build_select_expression`` is the one place
turning a shape into SQL.
"""

from dataclasses import dataclass, replace
from typing import Iterable, Optional, Union

import ormar
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.order_action import (
    RANDOM_ORDER,
    OrderAction,
    order_actions_for,
)
from ormar.queryset.actions.select_action import check_condition_path


@dataclass(frozen=True)
class ValuesRequest:
    """
    What ``values()`` returns, for a select projected to the returned columns
    (see ``Query.project_values``).

    :ivar exclude_through: through models of many to many relations are not
        returned
    :ivar annotation_names: returned annotations, in order
    :ivar model_columns: fields of the models are returned, not only
        annotations
    """

    exclude_through: bool
    annotation_names: tuple[str, ...]
    model_columns: bool


@dataclass(frozen=True)
class SelectShape:
    """
    Rows and columns a select keeps::

        Book.objects.distinct(on=["author"]).order_by("-year")
        # -> SelectShape(distinct_on=(OrderAction("author"),))

    :ivar distinct: ``values()`` returns each combination of values once
    :ivar distinct_on: fields whose combination keeps one row, the first in
        the order of ``order_by()``
    :ivar values: what ``values()`` returns, set by it on a distinct
        queryset only
    :ivar values_joins: relations ``values()`` of a ``distinct(on=...)``
        queryset joins, the ones its fields and orders read; None to join
        all of them
    """

    distinct: bool = False
    distinct_on: tuple[OrderAction, ...] = ()
    values: Optional[ValuesRequest] = None
    values_joins: Optional[tuple[str, ...]] = None

    def __bool__(self) -> bool:
        """
        :return: the shape changes the select
        :rtype: bool
        """
        return self.distinct or bool(self.distinct_on)

    @property
    def projects_values(self) -> bool:
        """
        :return: the select returns only the columns ``values()`` returns
        :rtype: bool
        """
        return self.values is not None

    def cache_key(self) -> tuple:
        """
        :return: what changes the SQL of the select, empty for a plain one
        :rtype: tuple
        """
        if not self:
            return ()
        return (
            self.distinct,
            tuple(action.query_str for action in self.distinct_on),
            self.values,
            self.values_joins,
        )

    def with_distinct(
        self, model_cls: type["ormar.Model"], on: Union[str, Iterable[str], None]
    ) -> "SelectShape":
        """
        :param model_cls: queried model
        :type model_cls: type[Model]
        :param on: fields keeping one row per combination of their values,
            None or empty for distinct values
        :type on: Union[str, Iterable[str], None]
        :raises QueryDefinitionError: if a field is not a field of the model
            or of a model reached through foreign keys, or the queryset keeps
            distinct rows another way already
        :return: the shape keeping distinct rows
        :rtype: SelectShape
        """
        names = [on] if isinstance(on, str) else list(on or ())
        actions = tuple(
            action
            for name in names
            for action in distinct_on_actions(model_cls=model_cls, name=name)
        )
        shape = replace(self, distinct=not actions, distinct_on=actions)
        if self and shape.cache_key() != self.cache_key():
            raise QueryDefinitionError(
                "distinct() and distinct(on=...) can be called once per queryset, "
                "with the same fields when repeated"
            )
        return shape

    def with_values(self, request: ValuesRequest) -> "SelectShape":
        """
        :param request: what ``values()`` returns
        :type request: ValuesRequest
        :return: the shape projecting the select to the returned columns,
            this shape if it keeps all columns
        :rtype: SelectShape
        """
        return replace(self, values=request) if self.distinct else self

    def with_values_joins(
        self, select_related: list[str], read_paths: Iterable[str]
    ) -> "SelectShape":
        """
        :param select_related: joined relations of the queryset
        :type select_related: list[str]
        :param read_paths: relations the returned fields and orders read
        :type read_paths: Iterable[str]
        :return: for ``distinct(on=...)`` the shape joining in ``values()``
            only the relations read, else this shape
        :rtype: SelectShape
        """
        if not self.distinct_on:
            return self
        read = set(read_paths)
        return replace(
            self,
            values_joins=tuple(
                path
                for path in select_related
                if any(name == path or name.startswith(f"{path}__") for name in read)
            ),
        )


def distinct_on_actions(model_cls: type["ormar.Model"], name: str) -> list[OrderAction]:
    """
    Resolve a field of ``distinct(on=...)``: ``author``, ``author__country``,
    ``pk`` (expanded into the key fields).

    :param model_cls: queried model
    :type model_cls: type[Model]
    :param name: field path
    :type name: str
    :raises QueryDefinitionError: if the name is not a field path, is
        prefixed with ``-`` or ``?``, or follows a reverse or many to many
        relation
    :return: order actions of its columns, ascending
    :rtype: list[OrderAction]
    """
    if not isinstance(name, str) or not name or name[0] in ("-", RANDOM_ORDER):
        raise QueryDefinitionError(
            f"distinct(on=...) takes field names, not {name!r}; "
            f"the order of the kept row comes from order_by()"
        )
    try:
        actions = order_actions_for(order_str=name, model_cls=model_cls)
    except KeyError as error:
        raise QueryDefinitionError(
            f"distinct(on=...): '{name}' follows no relation of "
            f"{model_cls.get_name(lower=False)} ({error})"
        ) from error
    for action in actions:
        if action.field_name not in action.target_model.ormar_config.model_fields:
            raise QueryDefinitionError(
                f"distinct(on=...): {action.target_model.get_name(lower=False)} "
                f"has no field '{action.field_name}'"
            )
        check_condition_path(
            model=model_cls,
            path=[*action.related_parts, action.field_name],
            upsert=False,
            owner="distinct(on=...) fields",
        )
    return actions


#: shape of a queryset without ``distinct()``
PLAIN_SHAPE = SelectShape()
