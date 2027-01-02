import copy
from collections.abc import Iterator, Set, ValuesView
from enum import Enum
from types import CoroutineType
from typing import TYPE_CHECKING, Any, Generator, Optional, Union, cast

import sqlalchemy
from pydantic import BaseModel
from sqlalchemy import ColumnElement

import ormar  # noqa I100
from ormar.exceptions import QueryDefinitionError
from ormar.fields.base import holds_model
from ormar.queryset.actions.filter_action import (
    LIST_OPERATORS,
    ExpressionFilterAction,
    FilterAction,
    KeyInFilterAction,
    KeyNullFilterAction,
    listed_values,
    split_filter_key,
)
from ormar.queryset.expressions import (
    Expression,
    ExpressionFilter,
    Subquery,
    unbindable_error,
)
from ormar.relations.querysetproxy import QuerysetProxy
from ormar.relations.utils import is_proxy

if TYPE_CHECKING:  # pragma no cover
    from ormar import ForeignKeyField, Model
    from ormar.models.primary_key import PrimaryKey
    from ormar.queryset.templates import SlotBinder


class FilterType(Enum):
    AND = 1
    OR = 2


class NullsOrdering(str, Enum):
    """Nulls placement options for the `.order_by()` queries."""

    FIRST = "first"
    LAST = "last"


class FilterGroup:
    """
    Filter groups are used in complex queries condition to group and and or
    clauses in where condition. Besides keyword filters a group holds the
    comparisons of expressions (``Func("lower", F("name")) == "abc"``).
    """

    def __init__(
        self,
        *args: Any,
        _filter_type: FilterType = FilterType.AND,
        _exclude: bool = False,
        _expression_filters: Optional[list["ExpressionFilter"]] = None,
        **kwargs: Any,
    ) -> None:
        self.filter_type = _filter_type
        self.exclude = _exclude
        self._nested_groups: list["FilterGroup"] = list(args)
        self._resolved = False
        self.is_source_model_filter = False
        self._kwargs_dict = {
            name: reusable_value(value=value) if takes_list(key=name) else value
            for name, value in kwargs.items()
        }
        self._expression_filters = _expression_filters or []
        self.actions: list[FilterAction] = []

    def __and__(self, other: "FilterGroup") -> "FilterGroup":
        return FilterGroup(self, other)

    def __or__(self, other: "FilterGroup") -> "FilterGroup":
        return FilterGroup(self, other, _filter_type=FilterType.OR)

    def __invert__(self) -> "FilterGroup":
        duplicate = self.copy_tree()
        duplicate.exclude = not self.exclude
        return duplicate

    def copy_tree(self) -> "FilterGroup":
        """
        :return: unresolved copy of the group and its nested groups, resolved
            per query without touching the group the user built (see
            ``resolve_expression``)
        :rtype: FilterGroup
        """
        duplicate = copy.copy(self)
        duplicate._nested_groups = [group.copy_tree() for group in self._nested_groups]
        duplicate._resolved = False
        duplicate.actions = []
        return duplicate

    def resolve(
        self,
        model_cls: type["Model"],
        select_related: Optional[list] = None,
        filter_clauses: Optional[list] = None,
        upsert: bool = False,
    ) -> tuple[list[FilterAction], list[str]]:
        """
        Resolves the FilterGroups actions to use proper target model, replace
        complex relation prefixes if needed and nested groups also resolved.

        :param model_cls: model from which the query is run
        :type model_cls: type["Model"]
        :param upsert: the group is a ``When`` condition in ``update_values`` of
            an upsert, where expressions may read ``Inserted`` fields
        :type upsert: bool
        :param select_related: list of models to join
        :type select_related: list[str]
        :param filter_clauses: list of filter conditions
        :type filter_clauses: list[FilterAction]
        :return: list of filter conditions and select_related list
        :rtype: tuple[list[FilterAction], list[str]]
        """
        select_related = select_related if select_related is not None else []
        filter_clauses = filter_clauses if filter_clauses is not None else []
        qryclause = QueryClause(
            model_cls=model_cls,
            select_related=select_related,
            filter_clauses=filter_clauses,
            upsert=upsert,
        )
        own_filter_clauses, select_related = qryclause.prepare_filter(
            _own_only=True, **self._kwargs_dict
        )
        for expression_filter in self._expression_filters:
            action = ExpressionFilterAction(
                lhs=expression_filter.lhs,
                operator=expression_filter.operator,
                value=compared_value(value=expression_filter.value),
                model_cls=model_cls,
                upsert=upsert,
            )
            select_related = action.update_select_related(select_related=select_related)
            own_filter_clauses.append(action)
        self.actions = own_filter_clauses
        filter_clauses = filter_clauses + own_filter_clauses
        self._resolved = True
        if self._nested_groups:
            for group in self._nested_groups:
                filter_clauses, select_related = group.resolve(
                    model_cls=model_cls,
                    select_related=select_related,
                    filter_clauses=filter_clauses,
                    upsert=upsert,
                )
        return filter_clauses, select_related

    def _iter(self) -> Generator:
        """
        Iterates all actions in a tree
        :return: generator yielding from own actions and nested groups
        :rtype: Generator
        """
        for group in self._nested_groups:
            yield from group._iter()
        yield from self.actions

    def _get_text_clauses(
        self, binder: Optional["SlotBinder"] = None, inserted: Any = None
    ) -> list[Union[sqlalchemy.sql.expression.TextClause, ColumnElement[Any]]]:
        """
        Helper to return list of text queries from actions and nested groups

        :param binder: names bound values for statement templates, if given
        :type binder: Optional[SlotBinder]
        :param inserted: columns of the inserted row of an upsert, read by
            ``Inserted`` fields of ``When`` conditions
        :type inserted: Any
        :return: list of text queries from actions and nested groups
        :rtype: list[sqlalchemy.sql.elements.TextClause]
        """
        return [
            group.get_text_clause(binder=binder, inserted=inserted)
            for group in self._nested_groups
        ] + [
            action.get_text_clause(binder=binder, inserted=inserted)
            for action in self.actions
        ]

    def get_text_clause(
        self, binder: Optional["SlotBinder"] = None, inserted: Any = None
    ) -> ColumnElement[bool]:
        """
        Returns all own actions and nested groups conditions compiled and joined
        inside parentheses.
        Escapes characters if it's required.
        Substitutes values of the models if value is a ormar Model with its pk value.
        Compiles the clause.

        :param binder: names bound values for statement templates, if given
        :type binder: Optional[SlotBinder]
        :param inserted: columns of the inserted row of an upsert, read by
            ``Inserted`` fields of ``When`` conditions
        :type inserted: Any
        :return: complied and escaped clause
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        clauses = self._get_text_clauses(binder=binder, inserted=inserted)
        if self.filter_type == FilterType.AND:
            clause = sqlalchemy.sql.and_(*clauses).self_group()
        else:
            clause = sqlalchemy.sql.or_(*clauses).self_group()
        if self.exclude:
            clause = sqlalchemy.sql.not_(clause)
        return clause


class Exists(FilterGroup):
    """
    Condition holding when a queryset finds a row, SQL ``EXISTS``, taken by
    ``filter()``, ``exclude()`` and ``get()``, composed with ``ormar.and_()``,
    ``ormar.or_()`` and ``~`` and usable as a ``When()`` condition. The
    queryset's filters compare with fields of the enclosing query through
    ``OuterRef``.

    Example::

        # authors with a book scored 5
        await Author.objects.filter(
            ormar.Exists(Book.objects.filter(author=ormar.OuterRef("id"), score=5))
        ).all()
        # -> WHERE (EXISTS (SELECT books_1.id FROM books AS books_1
        #                   WHERE books_1.author = authors.id
        #                   AND books_1.score = ?))
        # authors without books
        await Author.objects.exclude(
            ormar.Exists(Book.objects.filter(author=ormar.OuterRef("pk")))
        ).all()
        # -> WHERE (EXISTS (...)) = 0  (PostgreSQL: WHERE NOT (EXISTS (...)))
    """

    def __init__(self, queryset: Any) -> None:
        """
        Wrap the queryset in a ``Subquery`` selecting the first primary key
        column (any column will do for ``EXISTS``) and hold it as the one
        expression filter of the group, with the ``exists`` operator.

        Example::

            ormar.Exists(Book.objects.filter(author=ormar.OuterRef("id")))
            # -> FilterGroup with ExpressionFilter(lhs=Subquery(column="id"),
            #    operator="exists", value=True)
            ormar.Exists(Book)
            # raises QueryDefinitionError: Exists() takes a queryset, ...

        :param queryset: the queryset whose rows are looked for (also of a
            relation, ``author.books.filter(...)``); its filters read related
            models through foreign keys only, it takes no limit or offset
        :type queryset: QuerySet
        :raises QueryDefinitionError: if the argument is not a queryset
        """
        read = queryset_of(value=queryset)
        if read is None:
            raise QueryDefinitionError(
                f"Exists() takes a queryset, e.g. Model.objects.filter(...), got "
                f"{type(queryset).__name__}"
            )
        # any column will do, the first of the primary key
        column = read.model.ormar_config.pk.column_aliases()[0]
        super().__init__(
            _expression_filters=[
                ExpressionFilter(
                    lhs=Subquery(queryset=read, column=column),
                    operator="exists",
                    value=True,
                )
            ]
        )


def or_(*args: FilterGroup, **kwargs: Any) -> FilterGroup:
    """
    Construct or filter from nested groups and keyword arguments

    :param args: nested filter groups
    :type args: tuple[FilterGroup]
    :param kwargs: fields names and proper value types
    :type kwargs: Any
    :return: FilterGroup ready to be resolved
    :rtype: ormar.queryset.clause.FilterGroup
    """
    return FilterGroup(_filter_type=FilterType.OR, *args, **kwargs)


def and_(*args: FilterGroup, **kwargs: Any) -> FilterGroup:
    """
    Construct and filter from nested groups and keyword arguments

    :param args: nested filter groups
    :type args: tuple[FilterGroup]
    :param kwargs: fields names and proper value types
    :type kwargs: Any
    :return: FilterGroup ready to be resolved
    :rtype: ormar.queryset.clause.FilterGroup
    """
    return FilterGroup(_filter_type=FilterType.AND, *args, **kwargs)


class QueryClause:
    """
    Constructs FilterActions from strings passed as arguments
    """

    def __init__(
        self,
        model_cls: type["Model"],
        filter_clauses: list,
        select_related: list,
        upsert: bool = False,
    ) -> None:
        self.upsert = upsert
        self._select_related = select_related[:]
        self.filter_clauses = filter_clauses[:]

        self.model_cls = model_cls
        self.table = self.model_cls.ormar_config.table

    def prepare_filter(  # noqa: A003
        self, _own_only: bool = False, **kwargs: Any
    ) -> tuple[list[FilterAction], list[str]]:
        """
        Main external access point that processes the clauses into sqlalchemy text
        clauses and updates select_related list with implicit related tables
        mentioned in select_related strings but not included in select_related.

        :param _own_only:
        :type _own_only:
        :param kwargs: key, value pair with column names and values
        :type kwargs: Any
        :return: tuple with list of where clauses and updated select_related list
        :rtype: tuple[list[sqlalchemy.sql.elements.TextClause], list[str]]
        """
        filter_clauses, select_related = self._populate_filter_clauses(
            _own_only=_own_only, **kwargs
        )

        return filter_clauses, select_related

    def _populate_filter_clauses(
        self, _own_only: bool, **kwargs: Any
    ) -> tuple[list[FilterAction], list[str]]:
        """
        Iterates all clauses and extracts used operator and field from related
        models if needed. Based on the chain of related names the target table
        is determined and the final clause is escaped if needed and compiled.

        :param kwargs: key, value pair with column names and values
        :type kwargs: Any
        :return: tuple with list of where clauses and updated select_related list
        :rtype: tuple[list[sqlalchemy.sql.elements.TextClause], list[str]]
        """
        filter_clauses = self.filter_clauses
        own_filter_clauses = []
        select_related = list(self._select_related)

        for key, given_value in kwargs.items():
            value = compared_value(value=given_value)
            actions = (
                pk_filter_actions(model_cls=self.model_cls, name=key, value=value)
                or multi_column_filter_actions(
                    model_cls=self.model_cls, name=key, value=value
                )
                or [
                    FilterAction(
                        filter_str=key,
                        value=value,
                        model_cls=self.model_cls,
                        upsert=self.upsert,
                    )
                ]
            )
            for filter_action in actions:
                select_related = filter_action.update_select_related(
                    select_related=select_related
                )
                own_filter_clauses.append(filter_action)

        if _own_only:
            return own_filter_clauses, select_related
        return filter_clauses + own_filter_clauses, select_related


def pk_filter_actions(
    model_cls: type["Model"], name: str, value: Any
) -> Optional[list[FilterAction]]:
    """
    Turn a filter on ``pk`` (also through relations, ``author__pk=1``) into
    filters on the primary key fields of the model it points at::

        pk=4             -> id=4
        pk__gt=4         -> id__gt=4
        pk=(1, 7)        -> (tenant_id, number) IN ((1, 7))  (composite key)
        pk__in=[(1, 7)]  -> (tenant_id, number) IN ((1, 7))  (composite key)
        pk=order         -> (tenant_id, number) IN ((1, 7))  (order.pk == (1, 7))
        pk__in=[album]   -> id IN (1)                        (album.pk == 1)

    :raises QueryDefinitionError: for operators other than ``in`` on a
        composite key, values not matching the key, or ``pk`` after a field
        that is not a relation
    :param model_cls: queried model
    :type model_cls: type[Model]
    :param name: filter keyword
    :type name: str
    :param value: filter value
    :type value: Any
    :return: filter actions, ``None`` if the keyword is not a ``pk`` lookup
    :rtype: Optional[list[FilterAction]]
    """
    parts = name.split("__")
    if "pk" not in parts:
        return None
    position = parts.index("pk")
    prefix = "".join(f"{part}__" for part in parts[:position])
    operator = "__".join(parts[position + 1 :])
    target = model_cls
    for part in parts[:position]:
        field = target.ormar_config.model_fields.get(part)
        if field is None or not field.is_relation:
            raise QueryDefinitionError(
                f"pk lookup {name} must follow relations, {part} is not a relation "
                f"of {target.__name__}."
            )
        target = field.to
    key = target.ormar_config.pk
    if key.is_composite and isinstance(value, Subquery):
        raise QueryDefinitionError(
            f"{name} compares the composite primary key of {target.__name__} with "
            f"a queryset: subqueries select one column, compare its parts"
        )
    if key.is_composite and operator in ("", "exact"):
        key_value = key_parts_of(key=key, value=value)
        return [
            KeyInFilterAction(prefix=prefix, values=[key_value], model_cls=model_cls)
        ]
    if operator in ("", "exact"):
        (part,) = key_parts_of(key=key, value=value)
        return [
            FilterAction(
                filter_str=f"{prefix}{key.fields[0]}__exact",
                value=part,
                model_cls=model_cls,
            )
        ]
    if not key.is_composite:
        if operator in LIST_OPERATORS and not isinstance(value, Expression):
            value = listed_values(name=name, value=value)
            # only models need converting; the key field converts other keys
            if holds_model(values=value):
                value = [
                    key_parts_of(key=key, value=item)[0]
                    if isinstance(item, BaseModel)
                    else item
                    for item in value
                ]
        return [
            FilterAction(
                filter_str=f"{prefix}{key.fields[0]}__{operator}",
                value=value,
                model_cls=model_cls,
            )
        ]
    if operator != "in":
        raise QueryDefinitionError(
            f"Only pk=... and pk__in=... lookups are supported on the composite "
            f"primary key of {target.__name__}, got {name}."
        )
    values = [
        key_parts_of(key=key, value=item)
        for item in listed_values(name=name, value=value)
    ]
    return [KeyInFilterAction(prefix=prefix, values=values, model_cls=model_cls)]


def multi_column_filter_actions(
    model_cls: type["Model"], name: str, value: Any
) -> Optional[list[FilterAction]]:
    """
    Turn a filter on a foreign key stored in several columns (also through
    relations) into a row-value filter on its columns::

        order=Order(1, 7)       -> (ord_tenant, ord_no) IN ((1, 7))
        order__in=[(1, 7)]      -> (ord_tenant, ord_no) IN ((1, 7))
        order__isnull=True      -> ord_tenant IS NULL AND ord_no IS NULL

    :raises QueryDefinitionError: for other operators
    :param model_cls: model the filter starts from
    :type model_cls: type[Model]
    :param name: filter key
    :type name: str
    :param value: filter value
    :type value: Any
    :return: filter actions, ``None`` if the key is not such a filter
    :rtype: Optional[list[FilterAction]]
    """
    operator, path = split_filter_key(key=name)
    target = model_cls
    field = None
    for part in path:
        field = target.ormar_config.model_fields.get(part)
        if field is None or not field.is_relation:
            return None
        target = field.to
    if (
        field is None
        or not field.kind.holds_columns
        or len(cast("ForeignKeyField", field).link.pairs) == 1
    ):
        return None
    relation_field = cast("ForeignKeyField", field)
    prefix = "".join(f"{part}__" for part in path[:-1])
    if operator == "exact" and value is None:
        (operator, value) = ("isnull", True)
    if operator == "isnull":
        return [
            KeyNullFilterAction(
                prefix=prefix,
                values=value,
                model_cls=model_cls,
                anchor=path[-1],
                columns=relation_field.link.source_columns(),
            )
        ]
    if operator not in ("exact", "in") or isinstance(value, Subquery):
        raise QueryDefinitionError(
            f"Only =, __in and __isnull lookups with values are supported on "
            f"{'__'.join(path)}, a foreign key stored in several columns."
        )
    items = [value] if operator == "exact" else listed_values(name=name, value=value)
    values = [
        tuple(relation_field.link.values_for(related=item).values()) for item in items
    ]
    if any(None in key for key in values):
        raise QueryDefinitionError(
            f"Filter {name} needs a value for each column of the relation, "
            f"got {value!r}."
        )
    return [
        KeyInFilterAction(
            prefix=prefix,
            values=values,
            model_cls=model_cls,
            anchor=path[-1],
            columns=relation_field.link.source_columns(),
        )
    ]


def takes_list(key: str) -> bool:
    """
    Tells if a filter key ends with an operator whose value is a list of values,
    which is read when the filter is created (see ``reusable_value``).

    Example::

        takes_list(key="author__in")  # -> True
        takes_list(key="author__not_in")  # -> True
        takes_list(key="author")  # -> False

    :param key: filter key
    :type key: str
    :return: whether the value of the filter is a list of values
    :rtype: bool
    """
    return key.endswith(("__in", "__not_in"))


def reusable_value(value: Any) -> Any:
    """
    Read a list, a generator, a set or a dictionary view into a new list, as a
    filter group keeps the values it was given, is resolved by every query it is
    given to, and copied by a ``Prefetch``.

    Example::

        reusable_value(value=(key for key in (1, 2)))  # -> [1, 2]
        reusable_value(value="ann")  # -> "ann"

    :param value: value of a filter
    :type value: Any
    :return: list of the values, other values as given
    :rtype: Any
    """
    # a weak proxy to a model passes for an iterator
    is_collection = isinstance(value, (list, Iterator, Set, ValuesView))
    return list(value) if is_collection and not is_proxy(value=value) else value


def queryset_of(value: Any) -> Any:
    """
    Return a queryset, for a filtered relation of an instance the one it runs.

    Example::

        queryset_of(value=Book.objects)  # -> Book.objects
        queryset_of(value=ann.books.filter(score=5))  # -> its queryset
        queryset_of(value="ann")  # -> None

    :param value: value of a filter or argument of ``Exists``
    :type value: Any
    :return: the queryset, None for other values
    :rtype: Any
    """
    if isinstance(value, QuerysetProxy):
        return value.queryset
    return value if isinstance(value, ormar.QuerySet) else None


def compared_value(value: Any) -> Any:
    """
    Wrap a queryset given as a filter value in the ``Subquery`` reading it, so
    the actions of every kind of filter take it as an expression, and reject a
    value that cannot be bound.

    Example::

        compared_value(value=Author.objects.filter(name="Ann"))  # -> Subquery
        compared_value(value="ann")  # -> "ann"
        compared_value(value=Author.objects.all())  # QueryDefinitionError

    :param value: value of a filter
    :type value: Any
    :raises QueryDefinitionError: for a coroutine or a condition
    :return: subquery of a queryset, other values as given
    :rtype: Any
    """
    queryset = queryset_of(value=value)
    if queryset is not None:
        return Subquery(queryset=queryset)
    if isinstance(value, (CoroutineType, FilterGroup)):
        raise unbindable_error(value=value)
    return value


def key_parts_of(key: "PrimaryKey", value: Any) -> tuple[Any, ...]:
    """
    Split a key value used in a filter into the raw value of each key column
    (related models in relation parts are replaced by the values they are
    referenced by), rejecting composite values with a ``None`` part (a key
    with a missing part identifies no row).

    :raises QueryDefinitionError: if the value doesn't match the key
    :param key: primary key filtered on
    :type key: PrimaryKey
    :param value: key value
    :type value: Any
    :return: key parts in key column order
    :rtype: tuple[Any, ...]
    """
    parts = key.flat_parts(value=value)
    if key.is_composite and None in parts:
        raise QueryDefinitionError(
            f"{key.owner.__name__} composite primary key value cannot contain "
            f"None: {value!r}"
        )
    return parts
