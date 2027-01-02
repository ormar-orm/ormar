"""
Shape of a queryset's select beyond its columns, filters and orders: which
rows it keeps (``distinct()``, ``distinct(on=...)``), how it groups them
(``group_by()``, ``having()``), and what one ``values()`` call on it returns.
``Query.build_select_expression`` is the one place turning a shape into SQL.
"""

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Iterable, Mapping, Optional

import ormar
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.order_action import (
    RANDOM_ORDER,
    AnnotationOrderAction,
    OrderAction,
    order_actions_for,
)
from ormar.queryset.actions.select_action import check_condition_path
from ormar.queryset.having import HavingCondition, having_condition
from ormar.queryset.templates.cache_keys import order_cache_key

if TYPE_CHECKING:  # pragma: no cover
    from ormar.queryset.annotations import Annotation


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
    :ivar annotation_names: returned annotations, in order; of a grouped
        queryset the returned ``group_by()`` fields too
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
    Rows a select keeps, beyond its filters: ``distinct()``,
    ``distinct(on=...)`` and the groups of ``group_by()`` and ``having()``. A
    queryset keeps it immutable and replaces it on each call.

    Example::

        Book.objects.distinct(on=["author"]).order_by("-year")._shape
        # -> SelectShape(distinct=False, distinct_on=(OrderAction("author"),))
        Author.objects.distinct()._shape
        # -> SelectShape(distinct=True, distinct_on=())

    :ivar distinct: ``values()`` returns each combination of values once
    :ivar distinct_on: fields whose combination keeps one row, the first in
        the order of ``order_by()``
    :ivar group_by: fields and annotations grouping the rows
    :ivar having: conditions on the groups
    """

    distinct: bool = False
    distinct_on: tuple[OrderAction, ...] = ()
    group_by: tuple[OrderAction, ...] = ()
    having: tuple[HavingCondition, ...] = ()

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
        return self.distinct or bool(self.distinct_on or self.group_by)

    @property
    def group_paths(self) -> list[str]:
        """
        Return the names given to ``group_by()``, ``pk`` expanded into the
        fields of the primary key.

        Example::

            Book.objects.group_by(["author__name", "pk"])._shape.group_paths
            # -> ["author__name", "id"]

        :return: grouping fields by path and grouping annotations by name
        :rtype: list[str]
        """
        return [action.query_str for action in self.group_by]

    def cache_key(self, order_bys: Iterable[OrderAction] = ()) -> tuple:
        """
        Return the part of the select's cache key (see
        ``QuerySet.select_cache_key``) that the shape changes.

        Example::

            shape = SelectShape().with_distinct(model_cls=Book, on="author")
            shape.cache_key(order_bys=Book.objects.order_by("-year").order_bys)
            # -> (False, ("author",), (), (), (("-year", "desc", "", None),))

        :param order_bys: orders ``distinct(on=...)`` picks the kept rows by
        :type order_bys: Iterable[OrderAction]
        :return: what changes the SQL of the select
        :rtype: tuple
        """
        return (
            self.distinct,
            tuple(action.query_str for action in self.distinct_on),
            tuple(self.group_paths),
            tuple(condition.cache_key() for condition in self.having),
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
        if self.group_by:
            raise QueryDefinitionError(GROUPED_DISTINCT_ERROR)
        names = [] if on is None else as_names(names=on)
        if on is not None and not names:
            raise QueryDefinitionError(
                "distinct(on=...) takes at least one field, call distinct() "
                "without on for distinct values"
            )
        actions = tuple(
            action
            for name in names
            for action in field_path_actions(
                model_cls=model_cls, name=name, owner="distinct(on=...)"
            )
        )
        shape = replace(self, distinct=not actions, distinct_on=actions)
        if self and shape.cache_key() != self.cache_key():
            raise QueryDefinitionError(
                "distinct() and distinct(on=...) can be called once per queryset, "
                "with the same fields when repeated"
            )
        return shape

    def with_group_by(
        self,
        model_cls: type["ormar.Model"],
        names: list[str],
        annotations: Mapping[str, "Annotation"],
    ) -> "SelectShape":
        """
        Return the shape grouping the rows by the fields and annotations of
        ``group_by()``. It can be called once per queryset.

        Example::

            shape = SelectShape().with_group_by(
                model_cls=Book, names=["author__name"], annotations={}
            )
            shape.group_paths  # -> ["author__name"]
            shape.with_group_by(model_cls=Book, names=["year"], annotations={})
            # raises QueryDefinitionError, the rows are grouped already

        :param model_cls: queried model
        :type model_cls: type[Model]
        :param names: grouping fields and annotations
        :type names: list[str]
        :param annotations: annotations of the queryset
        :type annotations: Mapping[str, Annotation]
        :raises QueryDefinitionError: if there are no names, a field is not a
            field of the model or of a model reached through foreign keys, an
            annotation is not named, or the rows are distinct or grouped
            already
        :return: the shape grouping the rows by the fields and annotations
        :rtype: SelectShape
        """
        if self.group_by:
            raise QueryDefinitionError(
                "group_by() can be called once per queryset, name all the "
                "grouping fields in one call"
            )
        if self:
            raise QueryDefinitionError(GROUPED_DISTINCT_ERROR)
        if not names:
            raise QueryDefinitionError("group_by() takes at least one field")
        ungrouped = [name for name in annotations if name not in names]
        if ungrouped:
            raise QueryDefinitionError(
                f"group_by(): the annotations {ungrouped} are not grouped, "
                f"name them in group_by() or annotate() them after it"
            )
        actions: list[OrderAction] = []
        for name in names:
            annotation = annotations.get(name) if isinstance(name, str) else None
            if annotation is None:
                actions += field_path_actions(
                    model_cls=model_cls, name=name, owner="group_by()"
                )
            else:
                actions.append(
                    AnnotationOrderAction(
                        annotation=annotation, order_str=name, model_cls=model_cls
                    )
                )
        return replace(self, group_by=tuple(actions))

    def with_having(
        self,
        model_cls: type["ormar.Model"],
        conditions: dict[str, Any],
        annotations: Mapping[str, "Annotation"],
    ) -> "SelectShape":
        """
        Return the shape with the ``having()`` conditions added after the
        earlier ones (see ``having_condition``).

        :param model_cls: queried model
        :type model_cls: type[Model]
        :param conditions: ``having()`` arguments, ``<name>__<operator>``
        :type conditions: dict[str, Any]
        :param annotations: annotations of the queryset
        :type annotations: Mapping[str, Annotation]
        :raises QueryDefinitionError: if the queryset is not grouped or a
            condition is not allowed
        :return: the shape with the conditions
        :rtype: SelectShape
        """
        if not self.group_by:
            raise QueryDefinitionError("having() filters the groups of group_by()")
        fields = {action.query_str: action for action in self.group_by}
        added = (
            having_condition(
                model_cls=model_cls,
                argument=argument,
                value=value,
                fields=fields,
                annotation_names=annotations,
                slot=f"ormar_h{index}",
            )
            for index, (argument, value) in enumerate(
                conditions.items(), start=len(self.having)
            )
        )
        return replace(self, having=(*self.having, *added))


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


def field_path_actions(
    model_cls: type["ormar.Model"], name: str, owner: str
) -> list[OrderAction]:
    """
    Resolve a field of ``distinct(on=...)`` or ``group_by()``: ``author``,
    ``author__country``, ``pk`` (expanded into the key fields). It reads related
    models only through foreign keys, so each row keeps one value. The ascending
    order actions give the columns rows are numbered or grouped by.

    Example::

        [
            (a.related_str, a.field_name)
            for a in field_path_actions(
                model_cls=Book, name="author__country", owner="group_by()"
            )
        ]
        # -> [("author", "country")]
        field_path_actions(model_cls=Book, name="-year", owner="group_by()")
        # raises QueryDefinitionError: group_by() takes field names, not '-year'
        field_path_actions(model_cls=Book, name="author__books", owner="group_by()")
        # raises QueryDefinitionError, books is a reverse relation

    :param model_cls: queried model
    :type model_cls: type[Model]
    :param name: field path
    :type name: str
    :param owner: the call taking the field, for error messages
    :type owner: str
    :raises QueryDefinitionError: if the name is not a field path, is prefixed
        with ``-`` or ``?``, or follows a reverse or many to many relation
    :return: order actions of the columns of the field, ascending
    :rtype: list[OrderAction]
    """
    if not isinstance(name, str) or not name or name[0] in ("-", RANDOM_ORDER):
        raise QueryDefinitionError(
            f"{owner} takes field names, not {name!r}; "
            f"the order of the rows comes from order_by()"
        )
    try:
        actions = order_actions_for(order_str=name, model_cls=model_cls)
    except KeyError:
        actions = []
    if not actions or actions[0].target_model is None:
        raise QueryDefinitionError(
            f"{owner}: '{name}' follows no relation of "
            f"{model_cls.get_name(lower=False)}"
        )
    for action in actions:
        if action.field_name not in action.target_model.ormar_config.model_fields:
            raise QueryDefinitionError(
                f"{owner}: {action.target_model.get_name(lower=False)} "
                f"has no field '{action.field_name}'"
            )
        check_condition_path(
            model=model_cls,
            path=[*action.related_parts, action.field_name],
            upsert=False,
            owner=f"{owner} fields",
        )
    return actions


#: error of ``distinct()`` and ``group_by()`` on one queryset
GROUPED_DISTINCT_ERROR = (
    "distinct() cannot be combined with group_by(), which returns each group once"
)

#: shape of a queryset without ``distinct()`` and ``group_by()``
PLAIN_SHAPE = SelectShape()
