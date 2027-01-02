"""
Conditions of ``having()`` on the groups of a grouped queryset. They compare the
columns of the derived table holding the groups (see ``Query._project_values``).
"""

import decimal
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Container, Iterable, Mapping

import sqlalchemy
from pydantic import BaseModel

from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.filter_action import (
    FilterAction,
    comparison_bind,
    comparison_clause,
    split_filter_key,
)
from ormar.queryset.expressions import Expression, wide_number_type
from ormar.queryset.utils import pk_field_names

if TYPE_CHECKING:  # pragma: no cover
    from ormar import Model
    from ormar.queryset.actions.order_action import OrderAction

#: operators ``having()`` takes, after ``__``
HAVING_OPERATORS = ("exact", "ne", "gt", "gte", "lt", "lte", "in", "isnull")


@dataclass(frozen=True)
class HavingCondition:
    """
    Condition of ``having()`` on a column of the groups, named by its label.

    Example::

        Book.objects.group_by("author").annotate(books=Count("id")).having(books__gt=1)
        # -> HavingCondition(label="books", operator="gt", value=1, slot="ormar_h0")

    :ivar label: label of the column in the grouped select
    :ivar operator: one of ``HAVING_OPERATORS``
    :ivar value: compared value
    :ivar slot: name of the bound value
    """

    label: str
    operator: str
    value: Any
    slot: str

    @property
    def binds(self) -> bool:
        """
        :return: the value is bound as a parameter; ``isnull`` and ``None`` are
            written as ``IS [NOT] NULL``
        :rtype: bool
        """
        return self.operator != "isnull" and self.value is not None

    def clause(self, column: Any) -> Any:
        """
        Return the condition on the column like ``filter()`` builds it. The
        value is bound in the widest type of its kind of number, as it can be
        larger or finer than the values of the field.

        Example::

            condition.clause(column=derived.c.books)
            # -> ormar_values.books > :ormar_h0

        :param column: the column of the grouped select
        :type column: Any
        :return: the condition on the column
        :rtype: Any
        """
        value = self.value
        if self.binds:
            value = comparison_bind(
                key=self.slot,
                value=value,
                operator=self.operator,
                compared_type=column.type,
            )
            value.type = wide_number_type(column_type=value.type)
        return comparison_clause(
            left=column, operator=self.operator, value=value, escape=None
        )

    def cache_key(self) -> tuple:
        """
        Return what changes the SQL of the condition: the label, the operator
        and the type of the bound value, or an unbound value itself.

        Example::

            # having(books__gt=1, author__isnull=False)
            books.cache_key()  # -> ("books", "gt", int)
            author.cache_key()  # -> ("author", "isnull", False)

        :return: what changes the SQL of the condition
        :rtype: tuple
        """
        if not self.binds:
            return self.label, self.operator, bool(self.value)
        sample = next(iter(self.value), None) if self.operator == "in" else self.value
        return self.label, self.operator, type(sample)


def having_condition(
    model_cls: type["Model"],
    argument: str,
    value: Any,
    fields: Mapping[str, "OrderAction"],
    annotation_names: Container[str],
    slot: str,
) -> HavingCondition:
    """
    Resolve one argument of ``having()``: a ``group_by()`` field of one column,
    its value converted like in ``filter()``, or an annotation.

    Example::

        # Book.objects.group_by("author__name").annotate(books=Count("id"))
        having_condition(argument="author__name", value="Ann", slot="ormar_h0", ...)
        # -> HavingCondition(label="t1feedee6f3_name", operator="exact",
        #        value="Ann", slot="ormar_h0")

    :param model_cls: queried model
    :type model_cls: type[Model]
    :param argument: ``<name>__<operator>``
    :type argument: str
    :param value: compared value
    :type value: Any
    :param fields: actions of ``group_by()`` by name
    :type fields: Mapping[str, OrderAction]
    :param annotation_names: annotations of the queryset
    :type annotation_names: Container[str]
    :param slot: name of the bound value
    :type slot: str
    :raises QueryDefinitionError: if the name is neither, the operator is
        unknown or the value cannot be compared
    :return: the condition
    :rtype: HavingCondition
    """
    operator, parts = split_filter_key(key=argument)
    name = "__".join(parts)
    if operator not in HAVING_OPERATORS:
        raise QueryDefinitionError(
            f"having({argument}=...): '{operator}' is not one of "
            f"{', '.join(HAVING_OPERATORS)}"
        )
    if isinstance(value, Expression):
        raise QueryDefinitionError(
            f"having({argument}=...) compares with a value, not with an expression"
        )
    if operator == "in" and is_single_value(value=value):
        raise QueryDefinitionError(
            f"having({argument}=...) takes a list of values, not {value!r}"
        )
    values = compared_values(values=value) if operator == "in" else [value]
    label = name
    if name not in annotation_names:
        paths = pk_field_names(model_cls=model_cls, path=name)
        action = fields.get(paths[0]) if len(paths) == 1 else None
        if action is None or len(action.result_labels()) != 1:
            raise QueryDefinitionError(
                f"having({argument}=...): '{name}' is neither a group_by() field "
                f"of one column nor an annotation"
            )
        tests_null = operator == "isnull" or value is None
        if isinstance(action.column.type, sqlalchemy.JSON) and not tests_null:
            raise QueryDefinitionError(
                f"having({argument}=...): '{name}' is a JSON field, its groups can "
                f"only be tested with {name}__isnull"
            )
        label = action.result_labels()[0]
        values = [
            FilterAction(
                filter_str=f"{action.query_str}__exact", value=item, model_cls=model_cls
            ).bound_value()
            for item in values
        ]
    return HavingCondition(
        label=label,
        operator=operator,
        value=values if operator == "in" else values[0],
        slot=slot,
    )


def is_single_value(value: Any) -> bool:
    """
    Tell if a value given to ``in`` is one value and no collection of values. A
    text and a model can be iterated too, by characters and by fields.

    Example::

        is_single_value(value=range(3))  # -> False
        is_single_value(value="ab")  # -> True
        is_single_value(value=author)  # -> True, also a weak proxy to a model

    :param value: value of an ``in`` condition
    :type value: Any
    :return: whether it is a single value
    :rtype: bool
    """
    is_read_as_one = isinstance(value, (str, bytes, BaseModel))
    return is_read_as_one or not isinstance(value, Iterable)


def compared_values(values: Iterable[Any]) -> list[Any]:
    """
    Return the values of ``in`` in one type, as the first one types them all:
    numbers of several types become ``Decimal``. ``None`` is left out, as
    nothing equals ``NULL`` in SQL.

    Example::

        compared_values(values=[5, 5.5, None])  # -> [Decimal("5"), Decimal("5.5")]
        compared_values(values=("a", "b"))  # -> ["a", "b"]

    :param values: values as given
    :type values: Iterable[Any]
    :return: values to bind
    :rtype: list[Any]
    """
    items = [value for value in values if value is not None]
    types = {type(item) for item in items}
    if len(types) > 1 and types <= {int, float, decimal.Decimal}:
        return [decimal.Decimal(str(item)) for item in items]
    return items
