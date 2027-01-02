"""
Shape of a queryset's select beyond its columns, filters and orders: which
rows it keeps (``distinct()``, ``distinct(on=...)``), and what one
``values()`` call on it returns. ``Query.build_select_expression`` is the one place
turning a shape into SQL.
"""

from dataclasses import dataclass, replace
from typing import Any, Iterable, Optional

import ormar
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.order_action import (
    RANDOM_ORDER,
    OrderAction,
    order_actions_for,
)
from ormar.queryset.actions.select_action import check_condition_path
from ormar.queryset.templates.cache_keys import order_cache_key


@dataclass(frozen=True)
class ValuesProjection:
    """
    What one ``values()`` call on a queryset with a ``SelectShape`` returns and
    joins. It is a part of the key of the cached statement.

    Example::

        await (
            Author.objects.annotate(book_count=Count("books"))
            .distinct()
            .values(["name", "book_count"])
        )
        # -> ValuesProjection(
        #        exclude_through=False,
        #        annotation_names=("book_count",),
        #        model_columns=True,
        #    )

    :ivar exclude_through: through models of many to many relations are not
        returned
    :ivar annotation_names: returned annotations, in order
    :ivar model_columns: fields of the models are returned, not only
        annotations
    :ivar joins: relations joined after the filters picked the rows, so the
        ones only filters read do not repeat them; None to join all
    """

    exclude_through: bool
    annotation_names: tuple[str, ...]
    model_columns: bool
    joins: Optional[tuple[str, ...]] = None


@dataclass(frozen=True)
class SelectShape:
    """
    Rows a select keeps, beyond its filters: ``distinct()`` and
    ``distinct(on=...)``. A queryset keeps it immutable and replaces it on each
    call.

    Example::

        Book.objects.distinct(on=["author"]).order_by("-year")._shape
        # -> SelectShape(distinct=False, distinct_on=(OrderAction("author"),))
        Author.objects.distinct()._shape
        # -> SelectShape(distinct=True, distinct_on=())

    :ivar distinct: ``values()`` returns each combination of values once
    :ivar distinct_on: fields whose combination keeps one row, the first in
        the order of ``order_by()``
    """

    distinct: bool = False
    distinct_on: tuple[OrderAction, ...] = ()

    def __bool__(self) -> bool:
        """
        Tell whether the shape changes the select, so a plain queryset skips
        all distinct handling.

        Example::

            bool(SelectShape())  # -> False
            bool(SelectShape(distinct=True))  # -> True

        :return: the shape changes the select
        :rtype: bool
        """
        return self.distinct or bool(self.distinct_on)

    def cache_key(self, order_bys: Iterable[OrderAction] = ()) -> tuple:
        """
        Return the part of the select's cache key (see
        ``QuerySet.select_cache_key``) that the shape changes.

        Example::

            shape = SelectShape().with_distinct(model_cls=Book, on="author")
            shape.cache_key(order_bys=Book.objects.order_by("-year").order_bys)
            # -> (False, ("author",), (("-year", "desc", "", None),))

        :param order_bys: orders ``distinct(on=...)`` picks the kept rows by
        :type order_bys: Iterable[OrderAction]
        :return: what changes the SQL of the select
        :rtype: tuple
        """
        return (
            self.distinct,
            tuple(action.query_str for action in self.distinct_on),
            order_cache_key(order_bys=order_bys) if self.distinct_on else (),
        )

    def with_distinct(self, model_cls: type["ormar.Model"], on: Any) -> "SelectShape":
        """
        Return the shape of ``distinct()`` (no ``on``) or of
        ``distinct(on=...)``. Calling it again is allowed only with the same
        fields.

        Example::

            SelectShape().with_distinct(model_cls=Book, on=None)
            # -> SelectShape(distinct=True, distinct_on=())
            shape = SelectShape().with_distinct(model_cls=Book, on=["author"])
            # -> SelectShape(distinct=False, distinct_on=(OrderAction("author"),))
            shape.with_distinct(model_cls=Book, on="author") == shape  # -> True
            shape.with_distinct(model_cls=Book, on="title")
            # raises QueryDefinitionError

        :param model_cls: queried model
        :type model_cls: type[Model]
        :param on: fields keeping one row per combination of their values,
            None for distinct values
        :type on: Union[str, list[str], None]
        :raises QueryDefinitionError: if a field is not a field of the model
            or of a model reached through foreign keys, there are none, or the
            queryset keeps distinct rows another way already
        :return: the shape keeping distinct rows
        :rtype: SelectShape
        """
        names = [] if on is None else as_names(names=on)
        if on is not None and not names:
            raise QueryDefinitionError(
                "distinct(on=...) takes at least one field, call distinct() "
                "without on for distinct values"
            )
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


def as_names(names: Any) -> list[Any]:
    """
    Return the names given to a queryset method as a list. Anything else than
    a list, tuple or set is one name, rejected later if it is not a string.

    Example::

        as_names(names="author")  # -> ["author"]
        as_names(names=("author", "year"))  # -> ["author", "year"]
        as_names(names=5)  # -> [5]

    :param names: one name or several
    :type names: Any
    :return: list of them
    :rtype: list[Any]
    """
    return list(names) if isinstance(names, (list, tuple, set)) else [names]


def distinct_on_actions(model_cls: type["ormar.Model"], name: str) -> list[OrderAction]:
    """
    Resolve a field of ``distinct(on=...)``: ``author``, ``author__country``,
    ``pk`` (expanded into the key fields). The fields become ascending order
    actions, which give the partition of the window keeping one row.

    Example::

        [a.query_str for a in distinct_on_actions(model_cls=Book, name="author")]
        # -> ["author"]
        distinct_on_actions(model_cls=Book, name="author__country")[0].related_str
        # -> "author"
        [a.query_str for a in distinct_on_actions(model_cls=Shelf, name="pk")]
        # -> ["code", "number"]  (composite primary key)
        distinct_on_actions(model_cls=Book, name="-year")
        # raises QueryDefinitionError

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
    except KeyError:
        actions = []
    if not actions or actions[0].target_model is None:
        raise QueryDefinitionError(
            f"distinct(on=...): '{name}' follows no relation of "
            f"{model_cls.get_name(lower=False)}"
        )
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
