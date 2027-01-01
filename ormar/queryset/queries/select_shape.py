"""
Shape of a queryset's select beyond its columns, filters and orders: which
rows it keeps (``distinct()``, ``distinct(on=...)``), how it groups them
(``group_by()``, ``having()``) and, for ``values()``, which columns it
returns. ``Query.build_select_expression`` is the one place turning a shape
into SQL.
"""

from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Iterable, Mapping, Optional, Union

import sqlalchemy
from sqlalchemy.types import NullType

import ormar
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.filter_action import (
    FilterAction,
    comparison_clause,
    split_filter_key,
)
from ormar.queryset.actions.order_action import (
    RANDOM_ORDER,
    AnnotationOrderAction,
    OrderAction,
    order_actions_for,
)
from ormar.queryset.actions.select_action import check_condition_path
from ormar.queryset.expressions import Expression
from ormar.queryset.templates.cache_keys import order_cache_key

if TYPE_CHECKING:  # pragma: no cover
    from ormar.queryset.annotations import Annotation


@dataclass(frozen=True)
class ValuesRequest:
    """
    What ``values()`` returns, for a select projected to the returned columns
    (see ``Query._project_values``). ``values()`` of a ``distinct()`` or
    grouped queryset stores it in the ``SelectShape``.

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
    :ivar group_paths: names a grouped queryset returns
    """

    exclude_through: bool
    annotation_names: tuple[str, ...]
    model_columns: bool
    group_paths: tuple[str, ...] = ()


#: operators ``having()`` takes, after ``__``
HAVING_OPERATORS = ("exact", "ne", "gt", "gte", "lt", "lte", "in", "isnull")

#: prefix of the slot names of ``having()`` values, ``ormar_h{i}``
HAVING_SLOT_PREFIX = "ormar_h"


@dataclass(frozen=True)
class HavingCondition:
    """
    Condition of ``having()`` on a column of a grouped select. It compares
    the column of the derived table holding the groups (see
    ``Query._project_values``), named by its label.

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
        Tell whether the value is bound as a parameter. ``isnull`` and
        ``None`` are not, they compile to ``IS [NOT] NULL``.

        Example::

            # having(books__gt=1, author__isnull=False)
            books.binds  # -> True
            author.binds  # -> False

        :return: the value is bound as a parameter
        :rtype: bool
        """
        return self.operator != "isnull" and self.value is not None

    def clause(self, column: Any) -> Any:
        """
        Return the condition on the column like ``filter()`` builds it, its
        value bound under the condition's slot name.

        Example::

            condition = HavingCondition(
                label="books", operator="gt", value=1, slot="ormar_h0"
            )
            condition.clause(column=derived.c.books)
            # -> ormar_values.books > :ormar_h0

        :param column: the column of the grouped select
        :type column: Any
        :return: the condition on the column
        :rtype: Any
        """
        value = (
            sqlalchemy.bindparam(
                key=self.slot,
                value=self.value,
                type_=None if isinstance(column.type, NullType) else column.type,
                expanding=self.operator == "in",
            )
            if self.binds
            else self.value
        )
        return comparison_clause(
            left=column, operator=self.operator, value=value, escape=None
        )

    def cache_key(self) -> tuple:
        """
        Return what changes the SQL of the condition: the label, the
        operator and the type of the bound value, or an unbound value itself
        (``IS NULL`` or ``IS NOT NULL``).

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


@dataclass(frozen=True)
class SelectShape:
    """
    Rows and columns a select keeps, beyond its filters: ``distinct()``,
    ``distinct(on=...)``, the groups of ``group_by()`` and ``having()`` and
    the columns ``values()`` of a distinct or grouped queryset returns. A
    queryset keeps it immutable and replaces it on each call.

    Example::

        Book.objects.distinct(on=["author"]).order_by("-year")._shape
        # -> SelectShape(distinct=False, distinct_on=(OrderAction("author"),))
        Author.objects.distinct()._shape
        # -> SelectShape(distinct=True, distinct_on=())
        Book.objects.group_by("author").having(author__in=[1, 2])._shape
        # -> SelectShape(group_by=(OrderAction("author"),), having=(
        #        HavingCondition(label="author", operator="in", value=[1, 2],
        #            slot="ormar_h0"),))

    :ivar distinct: ``values()`` returns each combination of values once
    :ivar distinct_on: fields whose combination keeps one row, the first in
        the order of ``order_by()``
    :ivar group_by: fields and annotations grouping the rows
    :ivar having: conditions on the groups
    :ivar values: what ``values()`` returns, set by it on a distinct or
        grouped queryset only
    :ivar values_joins: relations ``values()`` joins after the filters picked
        the rows, the ones its fields, groups and orders read; None to join
        all of them
    """

    distinct: bool = False
    distinct_on: tuple[OrderAction, ...] = ()
    group_by: tuple[OrderAction, ...] = ()
    having: tuple[HavingCondition, ...] = ()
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
        return self.distinct or bool(self.distinct_on) or self.grouped

    @property
    def grouped(self) -> bool:
        """
        Tell whether the rows are grouped with ``group_by()``.

        Example::

            Book.objects._shape.grouped  # -> False
            Book.objects.group_by("author")._shape.grouped  # -> True

        :return: the rows are grouped
        :rtype: bool
        """
        return bool(self.group_by)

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

    def params(self) -> dict[str, Any]:
        """
        Return the values of the ``having()`` conditions to bind, by slot
        name; ``isnull`` and ``None`` conditions bind nothing.

        Example::

            # .group_by("author__name").annotate(books=Count("id"))
            # .having(author__name="Ann", books__gt=1, books__isnull=False)
            shape.params()  # -> {"ormar_h0": "Ann", "ormar_h1": 1}

        :return: values of the ``having()`` conditions, by slot name
        :rtype: dict[str, Any]
        """
        return {
            condition.slot: condition.value
            for condition in self.having
            if condition.binds
        }

    @property
    def projects_values(self) -> bool:
        """
        Tell whether the select returns only the columns ``values()``
        returns, which is the case for ``values()`` of a ``distinct()`` or
        grouped queryset.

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
            # -> (False, ("author",), (), (), None, None,
            #     (("-year", "desc", "", None),))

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
        if self.grouped:
            raise QueryDefinitionError(GROUPED_DISTINCT_ERROR)
        names = [on] if isinstance(on, str) else list(on or ())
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
        if self.grouped:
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
            annotation = annotations.get(name)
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
        earlier ones. A name is a ``group_by()`` field of one column, its
        value converted like in ``filter()``, or an annotation.

        Example::

            # Book.objects.group_by("author__name").annotate(books=Count("id"))
            shape.with_having(
                model_cls=Book,
                conditions={"author__name": "Ann", "books__gt": 1},
                annotations=annotations,
            ).having
            # -> (HavingCondition(label="t1feedee6f3_name", operator="exact",
            #         value="Ann", slot="ormar_h0"),
            #     HavingCondition(label="books", operator="gt", value=1,
            #         slot="ormar_h1"))

        :param model_cls: queried model
        :type model_cls: type[Model]
        :param conditions: ``having()`` arguments, ``<name>__<operator>``
        :type conditions: dict[str, Any]
        :param annotations: annotations of the queryset
        :type annotations: Mapping[str, Annotation]
        :raises QueryDefinitionError: if the queryset is not grouped, a name
            is not a grouping field or annotation, an operator is unknown or
            a value is an expression
        :return: the shape with the conditions added to the earlier ones
        :rtype: SelectShape
        """
        if not self.grouped:
            raise QueryDefinitionError("having() filters the groups of group_by()")
        labels = {
            **{action.query_str: action.result_labels() for action in self.group_by},
            **{name: (name,) for name in annotations},
        }
        having = list(self.having)
        for argument, value in conditions.items():
            operator, parts = split_filter_key(key=argument)
            name = "__".join(parts)
            if operator not in HAVING_OPERATORS:
                raise QueryDefinitionError(
                    f"having({argument}=...): '{operator}' is not one of "
                    f"{', '.join(HAVING_OPERATORS)}"
                )
            if len(labels.get(name, ())) != 1:
                raise QueryDefinitionError(
                    f"having({argument}=...): '{name}' is neither a group_by() "
                    f"field of one column nor an annotation"
                )
            if isinstance(value, Expression):
                raise QueryDefinitionError(
                    f"having({argument}=...) compares with a value, not with an "
                    f"expression"
                )
            if name not in annotations:
                check_compared_field(
                    model_cls=model_cls, name=name, operator=operator, value=value
                )
                value = field_value(model_cls=model_cls, name=name, value=value)
            having.append(
                HavingCondition(
                    label=labels[name][0],
                    operator=operator,
                    value=list(value) if operator == "in" else value,
                    slot=f"{HAVING_SLOT_PREFIX}{len(having)}",
                )
            )
        return replace(self, having=tuple(having))

    def with_values(self, request: ValuesRequest) -> "SelectShape":
        """
        Return the shape projecting the select to the columns ``values()``
        returns, so ``DISTINCT`` and ``GROUP BY`` read only them. Only
        ``distinct()`` and ``group_by()`` need it; other shapes return whole
        rows and stay as they are.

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
        if self.distinct or self.grouped:
            return replace(self, values=request)
        return self

    def with_values_joins(self, read_paths: Iterable[str]) -> "SelectShape":
        """
        Return the shape with the relations ``values()`` joins after the
        filters picked the rows: only the ones the returned fields, groups and
        orders read, so relations joined only by filters do not repeat the
        rows.

        Example::

            shape = SelectShape().with_distinct(model_cls=Book, on="author")
            shape.with_values_joins(read_paths={"author"})
            # -> SelectShape(distinct_on=(...), values_joins=("author",))

        :param read_paths: relations the returned fields, groups and orders
            read
        :type read_paths: Iterable[str]
        :return: the shape joining in ``values()`` only the relations read
        :rtype: SelectShape
        """
        return replace(self, values_joins=tuple(sorted(read_paths)))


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
    except KeyError as error:
        raise QueryDefinitionError(
            f"{owner}: '{name}' follows no relation of "
            f"{model_cls.get_name(lower=False)} ({error})"
        ) from error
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


def check_compared_field(
    model_cls: type["ormar.Model"], name: str, operator: str, value: Any
) -> None:
    """
    Reject a ``having()`` comparison of a ``JSON`` field with a value: MySQL
    compares it with a text and matches no group.

    Example::

        # Book.objects.group_by("extra")
        having(extra__isnull=False)  # allowed
        having(extra={"a": 1})  # raises QueryDefinitionError

    :param model_cls: queried model
    :type model_cls: type[Model]
    :param name: path of the ``group_by()`` field
    :type name: str
    :param operator: operator of the condition
    :type operator: str
    :param value: compared value
    :type value: Any
    :raises QueryDefinitionError: if a ``JSON`` field is compared with a value
    """
    column = OrderAction(order_str=name, model_cls=model_cls).column
    tests_null = operator == "isnull" or value is None
    if isinstance(column.type, sqlalchemy.JSON) and not tests_null:
        raise QueryDefinitionError(
            f"having(): '{name}' is a JSON field, its groups can only be tested "
            f"with {name}__isnull"
        )


def field_value(model_cls: type["ormar.Model"], name: str, value: Any) -> Any:
    """
    Convert a ``having()`` value of a ``group_by()`` field like ``filter()``
    does: a model becomes the value its foreign key stores.

    Example::

        ann = await Author.objects.get(name="Ann")  # id 1
        field_value(model_cls=Book, name="author", value=ann)  # -> 1
        field_value(model_cls=Book, name="author", value=[ann, 2])  # -> [1, 2]
        field_value(model_cls=Book, name="year", value=2000)  # -> 2000

    :param model_cls: queried model
    :type model_cls: type[Model]
    :param name: field path
    :type name: str
    :param value: compared value, a list of them for ``in``
    :type value: Any
    :return: the value to compare
    :rtype: Any
    """
    if isinstance(value, (list, tuple, set)):
        return [
            field_value(model_cls=model_cls, name=name, value=item) for item in value
        ]
    return FilterAction(
        filter_str=f"{name}__exact", value=value, model_cls=model_cls
    ).bound_value()
