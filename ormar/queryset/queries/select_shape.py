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
from ormar.queryset.templates.cache_keys import order_cache_key


@dataclass(frozen=True)
class ValuesRequest:
    """
    What ``values()`` returns, for a select projected to the returned columns
    (see ``Query._project_values``). ``values()`` of a ``distinct()``
    queryset stores it in the ``SelectShape``.

    Example::

        await (
            Author.objects.annotate(book_count=Count("books"))
            .distinct()
            .values(["name", "book_count"])
        )
        # -> ValuesRequest(
        #        exclude_through=False,
        #        annotation_names=("book_count",),
        #        model_columns=True,
        #    )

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
    Rows and columns a select keeps, beyond its filters: ``distinct()``,
    ``distinct(on=...)`` and the columns ``values()`` of a distinct queryset
    returns. A queryset keeps it immutable and replaces it on each call.

    Example::

        Book.objects.distinct(on=["author"]).order_by("-year")._shape
        # -> SelectShape(distinct=False, distinct_on=(OrderAction("author"),))
        Author.objects.distinct()._shape
        # -> SelectShape(distinct=True, distinct_on=())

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
        Tell whether the shape changes the select, so a plain queryset skips
        all distinct handling.

        Example::

            bool(SelectShape())  # -> False
            bool(SelectShape(distinct=True))  # -> True

        :return: the shape changes the select
        :rtype: bool
        """
        return self.distinct or bool(self.distinct_on)

    @property
    def projects_values(self) -> bool:
        """
        Tell whether the select returns only the columns ``values()``
        returns, which is the case for ``values()`` of a ``distinct()``
        queryset.

        Example::

            shape = SelectShape(distinct=True)
            shape.projects_values  # -> False
            shape.with_values(request=request).projects_values  # -> True

        :return: the select returns only the columns ``values()`` returns
        :rtype: bool
        """
        return self.values is not None

    def cache_key(self, order_bys: Iterable[OrderAction] = ()) -> tuple:
        """
        Return the part of the select's cache key (see
        ``QuerySet.select_cache_key``) that the shape changes.

        Example::

            shape = SelectShape().with_distinct(model_cls=Book, on="author")
            shape.cache_key(order_bys=Book.objects.order_by("-year").order_bys)
            # -> (False, ("author",), None, None, (("-year", "desc", "", None),))

        :param order_bys: orders ``distinct(on=...)`` picks the kept rows by
        :type order_bys: Iterable[OrderAction]
        :return: what changes the SQL of the select
        :rtype: tuple
        """
        return (
            self.distinct,
            tuple(action.query_str for action in self.distinct_on),
            self.values,
            self.values_joins,
            order_cache_key(order_bys=order_bys) if self.distinct_on else (),
        )

    def with_distinct(
        self, model_cls: type["ormar.Model"], on: Union[str, Iterable[str], None]
    ) -> "SelectShape":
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
        :type on: Union[str, Iterable[str], None]
        :raises QueryDefinitionError: if a field is not a field of the model
            or of a model reached through foreign keys, there are none, or the
            queryset keeps distinct rows another way already
        :return: the shape keeping distinct rows
        :rtype: SelectShape
        """
        names = [on] if isinstance(on, str) else list(on or ())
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

    def with_values(self, request: ValuesRequest) -> "SelectShape":
        """
        Return the shape projecting the select to the columns ``values()``
        returns, so ``DISTINCT`` compares only them. Only ``distinct()``
        needs it; other shapes return whole rows and stay as they are.

        Example::

            request = ValuesRequest(
                exclude_through=False, annotation_names=(), model_columns=True
            )
            SelectShape(distinct=True).with_values(request=request)
            # -> SelectShape(distinct=True, values=request)
            plain = SelectShape()
            plain.with_values(request=request) is plain  # -> True

        :param request: what ``values()`` returns
        :type request: ValuesRequest
        :return: the shape projecting the select to the returned columns,
            this shape if it keeps all columns
        :rtype: SelectShape
        """
        return replace(self, values=request) if self.distinct else self

    def with_values_joins(self, read_paths: Iterable[str]) -> "SelectShape":
        """
        Return the shape with the relations ``values()`` of a
        ``distinct(on=...)`` queryset joins: only the ones the returned
        fields and orders read, so relations joined only by filters do not
        repeat the kept rows.

        Example::

            shape = SelectShape().with_distinct(model_cls=Book, on="author")
            shape.with_values_joins(read_paths={"author"})
            # -> SelectShape(distinct_on=(...), values_joins=("author",))

        :param read_paths: relations the returned fields and orders read
        :type read_paths: Iterable[str]
        :return: for ``distinct(on=...)`` the shape joining in ``values()``
            only the relations read, else this shape
        :rtype: SelectShape
        """
        if not self.distinct_on:
            return self
        return replace(self, values_joins=tuple(sorted(read_paths)))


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
