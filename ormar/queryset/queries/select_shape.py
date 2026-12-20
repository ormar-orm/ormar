"""
Shape of a queryset's select beyond its columns, filters and orders: which
rows it keeps (``distinct()``, ``distinct(on=...)``), how it groups them
(``group_by()``, ``having()``) and, for ``values()``, which columns it
returns. ``Query.build_select_expression`` is the one place turning a shape
into SQL.
"""

from dataclasses import dataclass, replace
from typing import Any, Iterable, Optional, Union

import sqlalchemy

import ormar
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.filter_action import (
    FilterAction,
    comparison_clause,
    split_filter_key,
)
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
    :ivar group_paths: ``group_by()`` fields returned, the others group the
        rows without being returned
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

            HavingCondition(
                label="books", operator="gt", value=1, slot="ormar_h0"
            ).binds
            # -> True
            HavingCondition(
                label="books", operator="isnull", value=False, slot="ormar_h1"
            ).binds
            # -> False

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
                type_=column.type,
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
        operator and, for an unbound value, the value itself (``IS NULL`` or
        ``IS NOT NULL``).

        Example::

            HavingCondition(
                label="books", operator="gt", value=1, slot="ormar_h0"
            ).cache_key()
            # -> ("books", "gt", None)
            HavingCondition(
                label="books", operator="isnull", value=False, slot="ormar_h1"
            ).cache_key()
            # -> ("books", "isnull", False)

        :return: what changes the SQL of the condition
        :rtype: tuple
        """
        written = None if self.binds else bool(self.value)
        return self.label, self.operator, written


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
    :ivar group_by: fields grouping the rows of ``values()``
    :ivar group_annotations: names of the annotations grouping the rows
    :ivar having: conditions on the groups
    :ivar values: what ``values()`` returns, set by it on a distinct or
        grouped queryset only
    :ivar values_joins: relations ``values()`` of a ``distinct(on=...)``
        queryset joins, the ones its fields and orders read; None to join
        all of them
    """

    distinct: bool = False
    distinct_on: tuple[OrderAction, ...] = ()
    group_by: tuple[OrderAction, ...] = ()
    group_annotations: tuple[str, ...] = ()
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
        Tell whether the rows are grouped with ``group_by()``, by fields or
        by annotations.

        Example::

            SelectShape().grouped  # -> False
            SelectShape().with_group_by(
                model_cls=Book, names=["author"], annotation_names=[]
            ).grouped
            # -> True

        :return: the rows are grouped with ``group_by()``
        :rtype: bool
        """
        return bool(self.group_by or self.group_annotations)

    @property
    def group_paths(self) -> list[str]:
        """
        Return the paths of the ``group_by()`` fields, as the user named
        them (a composite ``pk`` expanded into its fields).

        Example::

            SelectShape().with_group_by(
                model_cls=Book, names=["author__name"], annotation_names=[]
            ).group_paths
            # -> ["author__name"]

        :return: the grouping fields by path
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

    def cache_key(self) -> tuple:
        """
        Return the part of the select's cache key (see
        ``QuerySet.select_cache_key``) that the shape changes.

        Example::

            SelectShape().cache_key()  # -> ()
            SelectShape().with_distinct(model_cls=Book, on="author").cache_key()
            # -> (False, ("author",), (), (), (), None, None)

        :return: what changes the SQL of the select, empty for a plain one
        :rtype: tuple
        """
        if not self:
            return ()
        return (
            self.distinct,
            tuple(action.query_str for action in self.distinct_on),
            tuple(self.group_paths),
            self.group_annotations,
            tuple(condition.cache_key() for condition in self.having),
            self.values,
            self.values_joins,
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
            None or empty for distinct values
        :type on: Union[str, Iterable[str], None]
        :raises QueryDefinitionError: if a field is not a field of the model
            or of a model reached through foreign keys, or the queryset keeps
            distinct rows another way already
        :return: the shape keeping distinct rows
        :rtype: SelectShape
        """
        actions = field_actions(model_cls=model_cls, names=on, owner="distinct(on=...)")
        shape = replace(self, distinct=not actions, distinct_on=actions)
        if (
            self.distinct or self.distinct_on
        ) and shape.cache_key() != self.cache_key():
            raise QueryDefinitionError(
                "distinct() and distinct(on=...) can be called once per queryset, "
                "with the same fields when repeated"
            )
        return shape

    def with_group_by(
        self,
        model_cls: type["ormar.Model"],
        names: Iterable[str],
        annotation_names: Iterable[str],
    ) -> "SelectShape":
        """
        Return the shape grouping the rows by the fields and annotations of
        ``group_by()``. It can be called once per queryset.

        Example::

            shape = SelectShape().with_group_by(
                model_cls=Book, names=["author__name"], annotation_names=[]
            )
            shape.group_paths  # -> ["author__name"]
            shape.with_group_by(model_cls=Book, names=["year"], annotation_names=[])
            # raises QueryDefinitionError, the rows are grouped already

        :param model_cls: queried model
        :type model_cls: type[Model]
        :param names: grouping fields
        :type names: Iterable[str]
        :param annotation_names: grouping annotations
        :type annotation_names: Iterable[str]
        :raises QueryDefinitionError: if a field is not a field of the model
            or of a model reached through foreign keys, or the rows are
            grouped already
        :return: the shape grouping the rows by the fields and annotations
        :rtype: SelectShape
        """
        if self.grouped:
            raise QueryDefinitionError(
                "group_by() can be called once per queryset, name all the "
                "grouping fields in one call"
            )
        return replace(
            self,
            group_by=field_actions(
                model_cls=model_cls, names=names, owner="group_by()"
            ),
            group_annotations=tuple(annotation_names),
            having=(),
        )

    def with_having(
        self,
        model_cls: type["ormar.Model"],
        conditions: dict[str, Any],
        annotation_names: Iterable[str],
    ) -> "SelectShape":
        """
        Return the shape with the ``having()`` conditions added after the
        earlier ones. A name is a ``group_by()`` field of one column, its
        value converted like in ``filter()``, or an annotation.

        Example::

            shape = SelectShape().with_group_by(
                model_cls=Book, names=["author__name"], annotation_names=[]
            )
            shape.with_having(
                model_cls=Book,
                conditions={"author__name": "Ann", "books__gt": 1},
                annotation_names=["books"],
            ).having
            # -> (HavingCondition(label="t1feedee6f3_name", operator="exact",
            #         value="Ann", slot="ormar_h0"),
            #     HavingCondition(label="books", operator="gt", value=1,
            #         slot="ormar_h1"))
            shape.with_having(
                model_cls=Book,
                conditions={"books__contains": 1},
                annotation_names=["books"],
            )
            # raises QueryDefinitionError, contains is not a having() operator

        :param model_cls: queried model
        :type model_cls: type[Model]
        :param conditions: ``having()`` arguments, ``<name>__<operator>``
        :type conditions: dict[str, Any]
        :param annotation_names: annotations of the queryset
        :type annotation_names: Iterable[str]
        :raises QueryDefinitionError: if the queryset is not grouped, a name
            is not a grouping field or annotation, or an operator is unknown
        :return: the shape with the conditions added to the earlier ones
        :rtype: SelectShape
        """
        if not self.grouped:
            raise QueryDefinitionError("having() filters the groups of group_by()")
        labels = {action.query_str: action.result_labels() for action in self.group_by}
        annotations = set(annotation_names)
        having = list(self.having)
        for argument, value in conditions.items():
            operator, parts = split_filter_key(key=argument)
            name = "__".join(parts)
            if operator not in HAVING_OPERATORS:
                raise QueryDefinitionError(
                    f"having({argument}=...): '{operator}' is not one of "
                    f"{', '.join(HAVING_OPERATORS)}"
                )
            if name in labels and len(labels[name]) == 1:
                label = labels[name][0]
                value = field_value(model_cls=model_cls, name=name, value=value)
            elif name in annotations:
                label = name
            else:
                raise QueryDefinitionError(
                    f"having({argument}=...): '{name}' is neither a group_by() "
                    f"field of one column nor an annotation"
                )
            having.append(
                HavingCondition(
                    label=label,
                    operator=operator,
                    value=value,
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

    def with_values_joins(
        self, select_related: list[str], read_paths: Iterable[str]
    ) -> "SelectShape":
        """
        Return the shape with the relations ``values()`` of a
        ``distinct(on=...)`` queryset joins: only the ones the returned
        fields and orders read, so relations joined only by filters do not
        repeat the kept rows.

        Example::

            shape = SelectShape().with_distinct(model_cls=Book, on="author")
            shape.with_values_joins(
                select_related=["author", "author__country"],
                read_paths={"author"},
            )
            # -> SelectShape(distinct_on=(...), values_joins=("author",))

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


def field_actions(
    model_cls: type["ormar.Model"], names: Union[str, Iterable[str], None], owner: str
) -> tuple[OrderAction, ...]:
    """
    Resolve the fields of ``distinct(on=...)`` or ``group_by()``: ``author``,
    ``author__country``, ``pk`` (expanded into the key fields). The fields
    become ascending order actions, which give the window partition of
    ``distinct(on=...)`` and the grouped columns of ``group_by()``.

    Example::

        [
            a.query_str
            for a in field_actions(model_cls=Book, names="author", owner="group_by()")
        ]
        # -> ["author"]
        [
            a.query_str
            for a in field_actions(
                model_cls=Shelf, names=["pk", "room"], owner="group_by()"
            )
        ]
        # -> ["code", "number", "room"]  (composite primary key)
        field_actions(model_cls=Book, names=None, owner="distinct(on=...)")
        # -> ()

    :param model_cls: queried model
    :type model_cls: type[Model]
    :param names: field paths
    :type names: Union[str, Iterable[str], None]
    :param owner: the call taking the fields, for error messages
    :type owner: str
    :raises QueryDefinitionError: if a name is not a field path, is
        prefixed with ``-`` or ``?``, or follows a reverse or many to many
        relation
    :return: order actions of their columns, ascending
    :rtype: tuple[OrderAction, ...]
    """
    names = [names] if isinstance(names, str) else list(names or ())
    return tuple(
        action
        for name in names
        for action in field_path_actions(model_cls=model_cls, name=name, owner=owner)
    )


def field_path_actions(
    model_cls: type["ormar.Model"], name: str, owner: str
) -> list[OrderAction]:
    """
    Resolve one field path of ``field_actions`` and check it reads related
    models only through foreign keys, so each row keeps one value.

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
    :raises QueryDefinitionError: see ``field_actions``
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


#: shape of a queryset without ``distinct()``
PLAIN_SHAPE = SelectShape()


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
    return FilterAction(filter_str=name, value=value, model_cls=model_cls).bound_value()
