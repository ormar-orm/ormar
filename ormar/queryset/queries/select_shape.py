"""
Shape of a queryset's select beyond its columns, filters and orders: which
rows it keeps (``distinct()``, ``distinct(on=...)``) and, for ``values()``,
which columns it returns. ``Query.build_select_expression`` is the one place
turning a shape into SQL.
"""

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Iterable, Optional, Union

from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.order_action import RANDOM_ORDER, order_actions_for
from ormar.queryset.actions.select_action import check_condition_path

if TYPE_CHECKING:  # pragma: no cover
    from ormar import Model
    from ormar.queryset.actions.order_action import OrderAction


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
    """

    distinct: bool = False
    distinct_on: tuple["OrderAction", ...] = ()
    values: Optional[ValuesRequest] = None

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
        )

    def with_distinct(
        self, model_cls: type["Model"], on: Union[str, Iterable[str], None]
    ) -> "SelectShape":
        """
        :param model_cls: queried model
        :type model_cls: type[Model]
        :param on: fields keeping one row per combination of their values,
            None or empty for distinct values
        :type on: Union[str, Iterable[str], None]
        :raises QueryDefinitionError: if a field is not a field of the model
            or of a model reached through foreign keys
        :return: the shape keeping distinct rows
        :rtype: SelectShape
        """
        names = [on] if isinstance(on, str) else list(on or ())
        actions = tuple(
            action
            for name in names
            for action in distinct_on_actions(model_cls=model_cls, name=name)
        )
        return replace(self, distinct=not actions, distinct_on=actions)

    def with_values(self, request: ValuesRequest) -> "SelectShape":
        """
        :param request: what ``values()`` returns
        :type request: ValuesRequest
        :return: the shape projecting the select to the returned columns,
            this shape if it keeps all columns
        :rtype: SelectShape
        """
        return replace(self, values=request) if self.distinct else self


def distinct_on_actions(model_cls: type["Model"], name: str) -> list["OrderAction"]:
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
