"""
Column expressions: arithmetic and functions over columns evaluated by the
database, used as filter values and as values of ``QuerySet.update()``::

    Slot.objects.filter(taken__lt=F("capacity"))
    Slot.objects.filter(id=1).update(taken=Slot.taken + 1)
    Member.objects.filter(id=1).update(read_id=Greatest(F("read_id"), 10))
    Member.objects.filter(name=Func("lower", F("nick")))
    Player.objects.update(each=True, score=Random())

and in ``update_values`` of upserts, where ``Inserted("path")`` is the value
the insert tried to write::

    Level.objects.create(
        ...,
        on_conflict="update",
        update_values={
            "completed": F("completed") + 1,
            "read_id": Greatest(F("read_id"), Inserted("read_id")),
        },
    )

``F()``, arithmetic and functions can also be the filtered side, compared
with ``==``, ``!=``, ``<``, ``<=``, ``>``, ``>=`` or the lookup methods of
``Comparable``, which return filter groups like ``ormar.and_()``::

    Member.objects.filter(Func("lower", F("nick")) == "ann")
    Member.objects.filter(Func("lower", F("team__name")).icontains("red"))
    Slot.objects.exclude((F("capacity") - F("taken")) < 2)

``Case`` picks the value of the first ``When`` whose condition, written
like the arguments of ``filter()``, holds::

    order = [7, 3, 5]
    Item.objects.filter(id__in=order).update(
        rank=Case(*(When(id=pk, then=rank) for rank, pk in enumerate(order, 1)))
    )

``F("data")["key"]`` reads a value at a path in a JSON field, cast to the
type it is compared as or written into::

    Book.objects.filter(F("meta")["tags"][0].as_string() == "sea")
    Book.objects.filter(Book.meta["pages"].as_integer() > 100)

Aggregates of related rows (``Count``, ``Sum``, ``Avg``, ``Min``, ``Max``)
are correlated subqueries, computed per row of the queried model::

    User.objects.filter(Count("bookings").filter(status="active") > 3)
    User.objects.update(each=True, booked=Count("bookings"))

``Model.field`` accessors are expressions themselves, ``F("path")`` names a
field by its path. ``Expression`` defines only dunders and underscored names,
so it never shadows a field reached through a ``FieldAccessor``, which has
lookup methods of its own instead of ``Comparable``.
"""

import copy
import decimal
import itertools
import operator
import re
from contextvars import ContextVar
from types import CoroutineType
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Collection,
    Iterable,
    Iterator,
    Mapping,
    NamedTuple,
    Optional,
    Sequence,
    TypeVar,
    Union,
    cast,
)

import sqlalchemy
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import operators as sql_operators
from sqlalchemy.sql.compiler import SQLCompiler
from sqlalchemy.sql.elements import BinaryExpression, BindParameter, ColumnElement
from sqlalchemy.sql.functions import Function as SQLFunction
from sqlalchemy.sql.functions import GenericFunction, ReturnTypeFromArgs, coalesce
from sqlalchemy.sql.selectable import Alias
from sqlalchemy.sql.selectable import Subquery as DerivedTable
from sqlalchemy.sql.visitors import InternalTraversal, replacement_traverse
from sqlalchemy.types import JSON, Float, Integer, NullType, TypeEngine
from sqlalchemy.types import to_instance as type_instance

import ormar  # noqa: I100, I202
from ormar.exceptions import QueryDefinitionError

if TYPE_CHECKING:  # pragma: no cover
    from ormar import ForeignKeyField, ManyToManyField, Model
    from ormar.fields import BaseField
    from ormar.queryset.actions.filter_action import FilterAction
    from ormar.queryset.actions.query_action import QueryAction
    from ormar.queryset.actions.select_action import SelectAction
    from ormar.queryset.clause import FilterGroup
    from ormar.queryset.templates import SlotBinder

AggregateT = TypeVar("AggregateT", bound="Aggregate")


class Expression:
    """
    Base of column expressions, combined with ``+``, ``-`` and ``*``. The
    literal operand has to be on the right side (``F("a") + 1``).
    """

    # ``__getitem__`` of JSON paths would make expressions iterable through
    # the sequence protocol, endlessly: ``list(F("a"))`` and ``"x" in F("a")``
    # raise TypeError instead
    __iter__ = None

    def _node(self) -> "Expression":
        """
        :return: the expression as a node of an expression tree
        :rtype: Expression
        """
        return self

    def _result_type(self) -> Optional[Callable[[Any], Any]]:
        """
        Converts a value of the resolved expression where database drivers
        return different types (see ``Sum``), None to keep the value the
        driver returns. ``annotate()`` stores it to convert the values it reads.

        Example::

            F("items")._result_type()  # None
            (F("items") + 1)._result_type()  # None

        :return: the conversion or None
        :rtype: Optional[Callable[[Any], Any]]
        """
        return None

    def _combine(self, op: Callable[[Any, Any], Any], other: Any) -> "Combined":
        """
        :param op: ``operator.add``, ``operator.sub`` or ``operator.mul``
        :type op: Callable[[Any, Any], Any]
        :param other: right operand, an expression or a literal
        :type other: Any
        :raises QueryDefinitionError: if the operand is None, a bool or no value
            to bind (see ``operand_node``)
        :return: the combined expression
        :rtype: Combined
        """
        if other is None or isinstance(other, bool):
            raise QueryDefinitionError("Expressions take no None or bool operands")
        return Combined(left=self._node(), op=op, right=operand_node(value=other))

    def __add__(self, other: Any) -> "Combined":
        """SQL ``expression + other``"""
        return self._combine(op=operator.add, other=other)

    def __sub__(self, other: Any) -> "Combined":
        """SQL ``expression - other``"""
        return self._combine(op=operator.sub, other=other)

    def __mul__(self, other: Any) -> "Combined":
        """SQL ``expression * other``"""
        return self._combine(op=operator.mul, other=other)


def operand_node(value: Any) -> Any:
    """
    Return an operand of an expression as a node of its tree.

    Example::

        operand_node(value=F("score"))  # -> F("score")
        operand_node(value=1)  # -> 1
        operand_node(value=Book.objects)  # QueryDefinitionError

    :param value: operand, argument or ``Case`` value, an expression or a literal
    :type value: Any
    :raises QueryDefinitionError: if it is neither (see ``bindable_types``)
    :return: node of the expression, a literal as given
    :rtype: Any
    """
    if isinstance(value, Expression):
        return value._node()
    bindable_types(values=(value,))
    return value


def bindable_types(values: Collection[Any]) -> set[type]:
    """
    Return the distinct types of values to bind and reject what no database
    takes: a queryset, a coroutine, a condition and an expression. Drivers
    report them late, or MySQL binds their text and finds the wrong rows. Each
    type is checked once, so a long list of plain keys costs one pass.

    Example::

        bindable_types(values=[1, 2])  # -> {int}
        bindable_types(values=[1, Book.objects])  # QueryDefinitionError

    :param values: values to bind
    :type values: Collection[Any]
    :raises QueryDefinitionError: if one of the values cannot be bound
    :return: types of the values
    :rtype: set[type]
    """
    unbindable = (
        Expression,
        CoroutineType,
        ormar.QuerySet,
        ormar.relations.querysetproxy.QuerysetProxy,
        ormar.queryset.clause.FilterGroup,
    )
    value_types = set(map(type, values))
    for value_type in value_types:
        if issubclass(value_type, unbindable):
            raise unbindable_error(
                value=next(value for value in values if type(value) is value_type)
            )
    return value_types


def unbindable_error(value: Any) -> QueryDefinitionError:
    """
    Build the error of a value that cannot be bound. A coroutine is closed, as
    nobody is going to await it.

    Example::

        unbindable_error(value=Author.objects.values_list("id"))
        # -> A coroutine is no value: values() and values_list() run their query...
        unbindable_error(value=Book.objects)
        # -> QuerySet is no value to bind: ...

    :param value: value that cannot be bound
    :type value: Any
    :return: error to raise
    :rtype: QueryDefinitionError
    """
    if isinstance(value, CoroutineType):
        value.close()
        return QueryDefinitionError(
            "A coroutine is no value: values() and values_list() run their query, "
            "give __in the queryset narrowed by fields()"
        )
    return QueryDefinitionError(
        f"{type(value).__name__} is no value to bind: __in and Exists() take a "
        f"queryset itself, lists and operands take plain values"
    )


class ExpressionFilter(NamedTuple):
    """
    Comparison of an expression with a value, resolved by ``FilterGroup`` into
    an ``ExpressionFilterAction``.

    :ivar lhs: the filtered expression
    :ivar operator: filter operator (``exact``, ``icontains``, ...)
    :ivar value: compared value, a literal or an expression
    """

    lhs: Expression
    operator: str
    value: Any


class Comparable:
    """
    Comparisons and lookups of ``F``, arithmetic and functions, each returning
    a ``FilterGroup`` taken by ``filter()``, ``exclude()``, ``get()`` and
    composed with ``ormar.and_()``, ``ormar.or_()`` and ``~``::

        Func("lower", F("name")) == "abc"
        Greatest(F("home"), F("away")) >= 3
        Func("lower", F("town")).icontains("war")
        Coalesce(F("nick"), F("name")).in_(["ann", "bob"])

    Values are literals or expressions; ``like`` lookups (``iexact``,
    ``contains``, ``startswith``, ...) take strings, escaped and wrapped in
    ``%`` like in ``filter(name__icontains=...)``, or expressions, wrapped in
    ``%`` in SQL with the wildcards of their value escaped, so it matches
    literally (``in_()`` takes a list of literals or a queryset)::

        Func("unaccent", F("town")).icontains(Func("unaccent", "krakow"))
    """

    __hash__ = object.__hash__

    def _compare(self, operator: str, value: Any) -> "FilterGroup":
        """
        :param operator: filter operator
        :type operator: str
        :param value: compared value
        :type value: Any
        :return: group holding the comparison
        :rtype: FilterGroup
        """
        if operator in ("in", "not_in"):
            value = ormar.queryset.clause.reusable_value(value=value)
        return ormar.queryset.clause.FilterGroup(
            _expression_filters=[
                ExpressionFilter(
                    lhs=cast(Expression, self),
                    operator=operator,
                    value=value,
                )
            ]
        )

    def __eq__(self, other: Any) -> "FilterGroup":  # type: ignore[override]
        """SQL ``expression = other`` (``IS NULL`` for None)"""
        return self._compare(operator="exact", value=other)

    def __ne__(self, other: Any) -> "FilterGroup":  # type: ignore[override]
        """SQL ``expression != other`` (``IS NOT NULL`` for None)"""
        return self._compare(operator="ne", value=other)

    def __lt__(self, other: Any) -> "FilterGroup":
        """SQL ``expression < other``"""
        return self._compare(operator="lt", value=other)

    def __le__(self, other: Any) -> "FilterGroup":
        """SQL ``expression <= other``"""
        return self._compare(operator="lte", value=other)

    def __gt__(self, other: Any) -> "FilterGroup":
        """SQL ``expression > other``"""
        return self._compare(operator="gt", value=other)

    def __ge__(self, other: Any) -> "FilterGroup":
        """SQL ``expression >= other``"""
        return self._compare(operator="gte", value=other)

    def in_(self, other: Any) -> "FilterGroup":
        """SQL ``expression IN (<values>)``"""
        return self._compare(operator="in", value=other)

    def not_in(self, other: Any) -> "FilterGroup":
        """
        SQL ``expression NOT IN (<values>)``, the opposite of ``in_()``.

        Example::

            await Track.objects.filter(F("position").not_in([1, 2])).all()
            # WHERE tracks.position NOT IN (?, ?)  (1 and 2 bound)

        :param other: values, or a queryset read as a subquery
        :type other: Any
        :return: group holding the comparison
        :rtype: FilterGroup
        """
        return self._compare(operator="not_in", value=other)

    def iexact(self, other: Any) -> "FilterGroup":
        """SQL ``expression = other`` case-insensitive"""
        return self._compare(operator="iexact", value=other)

    def contains(self, other: Any) -> "FilterGroup":
        """SQL ``expression LIKE '%other%'``"""
        return self._compare(operator="contains", value=other)

    def icontains(self, other: Any) -> "FilterGroup":
        """SQL ``expression LIKE '%other%'`` case-insensitive"""
        return self._compare(operator="icontains", value=other)

    def startswith(self, other: Any) -> "FilterGroup":
        """SQL ``expression LIKE 'other%'``"""
        return self._compare(operator="startswith", value=other)

    def istartswith(self, other: Any) -> "FilterGroup":
        """SQL ``expression LIKE 'other%'`` case-insensitive"""
        return self._compare(operator="istartswith", value=other)

    def endswith(self, other: Any) -> "FilterGroup":
        """SQL ``expression LIKE '%other'``"""
        return self._compare(operator="endswith", value=other)

    def iendswith(self, other: Any) -> "FilterGroup":
        """SQL ``expression LIKE '%other'`` case-insensitive"""
        return self._compare(operator="iendswith", value=other)

    def isnull(self, other: bool) -> "FilterGroup":
        """SQL ``expression IS NULL`` (``IS NOT NULL`` for False)"""
        return self._compare(operator="isnull", value=other)


class F(Comparable, Expression):
    """
    Field by its path from the queried model: ``F("capacity")``, or in filters
    also a field of a related model (``filter(taken__lt=F("owner__limit"))``).
    """

    def __init__(self, path: str) -> None:
        """
        :param path: field name, prefixed by its relation path if any
        :type path: str
        """
        self._path = path

    def __getitem__(self, key: Union[str, int]) -> "JsonPath":
        """
        :param key: object key or array index in a JSON field
        :type key: Union[str, int]
        :return: the value at the key, to cast with ``as_string()``,
            ``as_integer()``, ``as_float()`` or ``as_boolean()``
        :rtype: JsonPath
        """
        return JsonPath(field=self, keys=(check_json_key(key=key),))


# keys that the JSON path syntax of every dialect reads literally: SQLite and
# MySQL bind them inside ``$."key"``, PostgreSQL nested paths as ``{a, b}``,
# and MySQL rejects control characters in paths
JSON_KEY_FORBIDDEN = re.compile(r'["\\{},\x00-\x1f]')


# SQLAlchemy casts of JSON index operations by ``JsonPath`` cast name
JSON_CASTS: dict[str, Callable[[Any], Any]] = {
    "string": operator.methodcaller("as_string"),
    "integer": operator.methodcaller("as_integer"),
    "float": operator.methodcaller("as_float"),
    "boolean": operator.methodcaller("as_boolean"),
}


def check_json_key(key: Any) -> Union[str, int]:
    """
    :param key: object key or array index of a JSON path
    :type key: Any
    :raises QueryDefinitionError: if the key is not a string or a
        non-negative int, or a string the JSON path syntax of some dialect
        does not read literally
    :return: the key
    :rtype: Union[str, int]
    """
    if isinstance(key, int) and not isinstance(key, bool) and key >= 0:
        return key
    if (
        isinstance(key, str)
        and key
        and key == key.strip()
        and key.lower() != "null"
        and not JSON_KEY_FORBIDDEN.search(key)
    ):
        return key
    raise QueryDefinitionError(
        f"JSON path keys are non-negative array indexes or object keys without "
        f'", \\, {{, }}, commas, control characters or surrounding whitespace, '
        f"and other than 'null', got {key!r}"
    )


class JsonPath(Comparable, Expression):
    """
    Value at a path of object keys and array indexes in an ``ormar.JSON``
    field, ``F("data")["a"][0]`` or ``Model.data["a"][0]``, compared or
    written after a cast: ``as_string()``, ``as_integer()``, ``as_float()``
    or ``as_boolean()``. A missing key or a JSON ``null`` reads as ``NULL``.
    """

    def __init__(
        self,
        field: F,
        keys: tuple[Union[str, int], ...],
        cast_name: Optional[str] = None,
    ) -> None:
        """
        :param field: the JSON field
        :type field: F
        :param keys: object keys and array indexes from the field's root
        :type keys: tuple[Union[str, int], ...]
        :param cast_name: name of the cast in ``JSON_CASTS``, None before one
        :type cast_name: Optional[str]
        """
        self._field = field
        self._path = field._path
        self._keys = keys
        self._cast_name = cast_name

    def _index(self) -> Union[str, int, tuple[Union[str, int], ...]]:
        """
        :return: the value bound as the path: a single key, or the keys of a
            longer path
        :rtype: Union[str, int, tuple[Union[str, int], ...]]
        """
        return self._keys[0] if len(self._keys) == 1 else self._keys

    def __getitem__(self, key: Union[str, int]) -> "JsonPath":
        """
        :param key: object key or array index below the current path
        :type key: Union[str, int]
        :raises QueryDefinitionError: if the path is already cast
        :return: the value at the longer path
        :rtype: JsonPath
        """
        if self._cast_name is not None:
            raise QueryDefinitionError("Index a JSON path before casting it")
        return JsonPath(field=self._field, keys=(*self._keys, check_json_key(key=key)))

    def _cast(self, cast_name: str) -> "JsonPath":
        """
        :param cast_name: name of the cast in ``JSON_CASTS``
        :type cast_name: str
        :raises QueryDefinitionError: if the path is already cast
        :return: the path read as the cast type
        :rtype: JsonPath
        """
        if self._cast_name is not None:
            raise QueryDefinitionError("A JSON path takes one cast")
        return JsonPath(field=self._field, keys=self._keys, cast_name=cast_name)

    def as_string(self) -> "JsonPath":
        """:return: the value as SQL text"""
        return self._cast(cast_name="string")

    def as_integer(self) -> "JsonPath":
        """:return: the value as an SQL integer"""
        return self._cast(cast_name="integer")

    def as_float(self) -> "JsonPath":
        """:return: the value as an SQL float"""
        return self._cast(cast_name="float")

    def as_boolean(self) -> "JsonPath":
        """:return: the value as an SQL boolean"""
        return self._cast(cast_name="boolean")


class Inserted(Comparable, Expression):
    """
    Value a conflicting insert tried to write into a field, only in
    ``update_values`` of ``create()`` / ``bulk_create()`` with
    ``on_conflict="update"``: ``excluded.<column>`` on PostgreSQL and SQLite,
    ``VALUES(<column>)`` on MySQL. ``F()`` there is the existing row's column.
    Its comparisons are conditions of ``When`` there
    (``When(Inserted("version") > F("version"), then=...)``).
    """

    def __init__(self, path: str) -> None:
        """
        :param path: name of a non-relation field of the inserted model
        :type path: str
        """
        self._path = path


class Combined(Comparable, Expression):
    """Two operands combined with an arithmetic operator."""

    def __init__(
        self, left: Expression, op: Callable[[Any, Any], Any], right: Any
    ) -> None:
        """
        :param left: left operand
        :type left: Expression
        :param op: arithmetic operator
        :type op: Callable[[Any, Any], Any]
        :param right: right operand, an expression or a literal
        :type right: Any
        """
        self._left = left
        self._op = op
        self._right = right


class Function(Comparable, Expression):
    """
    SQL function of expressions and literals. ``Greatest``, ``Least`` and
    ``Coalesce`` take two or more arguments, at least one of them an
    expression; ``Func`` takes any number.
    """

    _sql_name = ""
    _type: Optional[TypeEngine] = None

    def __init__(self, *arguments: Any) -> None:
        """
        :param arguments: expressions and literals
        :type arguments: Any
        :raises QueryDefinitionError: if the arguments break the arity rules of
            the function or a literal is None or a bool
        """
        self._check_arity(arguments=arguments)
        name = type(self).__name__
        if any(
            argument is None or isinstance(argument, bool) for argument in arguments
        ):
            raise QueryDefinitionError(f"{name}() takes no None or bool arguments")
        self._arguments = tuple(operand_node(value=argument) for argument in arguments)

    def _check_arity(self, arguments: tuple[Any, ...]) -> None:
        """
        Require two or more arguments, at least one of them an expression.

        :param arguments: expressions and literals
        :type arguments: tuple[Any, ...]
        :raises QueryDefinitionError: if there are less than two arguments or
            none of them is an expression
        """
        name = type(self).__name__
        if len(arguments) < 2:
            raise QueryDefinitionError(f"{name}() takes at least two arguments")
        if not any(isinstance(argument, Expression) for argument in arguments):
            raise QueryDefinitionError(
                f"{name}() needs a field or an expression among its arguments"
            )


FUNCTION_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*")


class Func(Function):
    """
    Any SQL function by its name, of any number of arguments, expressions or
    literals: ``Func("lower", F("name"))``, ``Func("replace", F("code"), "-",
    "")``, ``Func("now")``. A dotted name calls a function in a schema
    (``Func("extensions.unaccent", F("town"))``).

    Literal arguments are typed by their own value, or, when no argument is an
    expression, after the column the function is compared with or written
    to. The function returns ``type_`` if given, else the type of the first
    expression argument, else the type of that column.
    """

    def __init__(self, name: str, *arguments: Any, type_: Optional[Any] = None) -> None:
        """
        :param name: SQL name of the function, optionally schema qualified
        :type name: str
        :param arguments: expressions and literals
        :type arguments: Any
        :param type_: SQLAlchemy type (class or instance) the function returns
        :type type_: Optional[Any]
        :raises QueryDefinitionError: if the name is not a plain or dotted SQL
            identifier or a literal is None or a bool
        """
        if not isinstance(name, str) or not FUNCTION_NAME.fullmatch(name):
            raise QueryDefinitionError(
                f"Func() takes an SQL function name made of letters, digits and "
                f"underscores, optionally schema qualified with dots, got {name!r}"
            )
        self._sql_name = name
        self._type = type_instance(type_) if type_ is not None else None
        super().__init__(*arguments)

    def _check_arity(self, arguments: tuple[Any, ...]) -> None:
        """
        Accept any number of arguments, literal only ones included.

        :param arguments: expressions and literals
        :type arguments: tuple[Any, ...]
        """


class Greatest(Function):
    """
    The largest of the arguments. PostgreSQL ignores ``NULL`` arguments,
    MySQL and SQLite return ``NULL`` when any argument is ``NULL``.
    """

    _sql_name = "greatest"


class Least(Function):
    """
    The smallest of the arguments. PostgreSQL ignores ``NULL`` arguments,
    MySQL and SQLite return ``NULL`` when any argument is ``NULL``.
    """

    _sql_name = "least"


class Coalesce(Function):
    """The first argument that is not ``NULL``."""

    _sql_name = "coalesce"


class Random(Expression):
    """
    Random float from 0 (inclusive) to 1 (exclusive), drawn by the database
    for each row: ``update(each=True, score=Random())``, ``Random() * 100``.
    """


class MatchedRows(NamedTuple):
    """
    A ``When`` condition of ``update()`` reading related models, written as a
    membership test of the updated row (see ``queries.matched_rows_clause``)::

        players.id IN (SELECT ormar_matched.id FROM (
            SELECT players.id FROM players LEFT OUTER JOIN teams AS ... ON ...
            WHERE <condition>
        ) AS ormar_matched)
    """

    model: type["Model"]
    select_related: list[str]


class When:
    """
    Branch of a ``Case``: its value ``then`` where the condition holds. The
    condition takes the arguments of ``filter()``: keyword filters with
    operators, ``ormar.and_()`` / ``ormar.or_()`` groups, ``Model.field == v``
    and comparisons of expressions::

        When(id=7, then=1)
        When(ormar.or_(score__gt=10, team__name="red"), then=F("bonus") + 1)
        When(Func("lower", F("name")) == "ann", then=None)

    Conditions read the model's own fields and the fields of models reached
    through foreign keys, not reverse or many to many relations; in upserts
    own fields only, and ``Inserted`` fields. A row without the related row
    falls through to the next branch or the default, in ``update()`` too. A
    field named ``then`` is filtered as ``then__exact``.
    """

    def __init__(self, *groups: "FilterGroup", then: Any, **kwargs: Any) -> None:
        """
        :param groups: filter groups of the condition
        :type groups: FilterGroup
        :param then: value of the branch, a literal (None, True and False
            are written into the SQL) or an expression
        :type then: Any
        :param kwargs: keyword filters of the condition
        :type kwargs: Any
        :raises QueryDefinitionError: if there is no condition
        """
        if not groups and not kwargs:
            raise QueryDefinitionError("When() needs a condition")
        self.condition = ormar.queryset.clause.FilterGroup(*groups, **kwargs)
        self.then = operand_node(value=then)
        # set on the copies resolved for a query (see ``resolve_expression``)
        self.number = 0
        self.actions: list["FilterAction"] = []
        self.matched_rows: Optional[MatchedRows] = None

    def slot_prefix(self, slot: str) -> str:
        """
        :param slot: slot name of the expression
        :type slot: str
        :return: prefix of the slot names of the condition's filter values,
            ``{slot}_w{number}_``
        :rtype: str
        """
        return f"{slot}_w{self.number}_"


class Case(Comparable, Expression):
    """
    SQL ``CASE``: the ``then`` of the first ``When`` whose condition holds,
    else ``default`` (``NULL`` when not given)::

        Case(When(score__gte=10, then="high"), When(score__gte=5, then="mid"))
        Case(When(team__name="red", then=F("score") * 2), default=F("score"))

    Literal values are typed after the column the ``Case`` is written to or
    compared with, else after its first expression value. Every number of
    branches builds its own statement, kept in the model's statement cache.
    """

    def __init__(self, *whens: When, default: Any = None) -> None:
        """
        :param whens: branches in the order they are checked
        :type whens: When
        :param default: value where no condition holds, a literal or an
            expression
        :type default: Any
        :raises QueryDefinitionError: if there is no branch or an argument is
            not a ``When``
        """
        if not whens or not all(isinstance(when, When) for when in whens):
            raise QueryDefinitionError(
                "Case() takes one or more When() branches as positional arguments"
            )
        self._whens = list(whens)
        self._default = operand_node(value=default)

    def _values(self) -> list[Any]:
        """
        :return: the values of the branches, then the default
        :rtype: list[Any]
        """
        return [*(when.then for when in self._whens), self._default]


class AggregateSource(NamedTuple):
    """
    Rows an aggregate is computed over, resolved for a query (see
    ``resolve_aggregate``).

    :ivar parent: model the aggregate is computed for, one value per row
    :ivar relation: reverse foreign key or many to many relation of ``parent``
        the path starts with
    :ivar root: model of the aggregated rows, the target of ``relation``
    :ivar target: field of ``root`` or of a model reached from it through
        foreign keys whose values are aggregated, None to count the rows
    """

    parent: type["Model"]
    relation: "ForeignKeyField"
    root: type["Model"]
    target: Optional["QueryAction"]


class Aggregate(Comparable, Expression):
    """
    Aggregate of the rows related to each row of the queried model, a
    correlated scalar subquery::

        Count("bookings")
        # -> coalesce((SELECT count(*) FROM bookings AS bookings_1
        #     WHERE bookings_1.member = members.id), 0)

    The path starts with a reverse foreign key or a many to many relation of
    the queried model and may continue through foreign keys to the aggregated
    field (``Sum("bookings__training__price")``). ``filter()`` and
    ``exclude()`` restrict the aggregated rows, taking the arguments of
    ``QuerySet.filter()`` and ``QuerySet.exclude()`` of the related model:
    keyword filters and filter groups (``ormar.and_()``, ``ormar.or_()``,
    ``Booking.status == "paid"``) reading the related model's own fields and
    fields reached from it through foreign keys. Each returns a new aggregate
    and calls chain with AND::

        Count("bookings").filter(status="active").exclude(training__name="yoga")
        Sum("bookings__training__price").filter(ormar.or_(paid=True, status="new"))

    Usable wherever expressions are: as the filtered side
    (``Count("bookings") > 3``), as filter values, in ``update()`` values and
    inside ``Case`` and functions, not in upsert ``update_values``.
    """

    _sql_name = ""

    def __init__(self, path: str) -> None:
        """
        :param path: relation path from the queried model, ending in the
            aggregated field
        :type path: str
        :raises QueryDefinitionError: if the path is not a string
        """
        name = type(self).__name__
        if not isinstance(path, str) or not path:
            raise QueryDefinitionError(f"{name}() takes a relation path string")
        self._path = path
        self._distinct = False
        # condition on the aggregated rows built by ``filter()`` and
        # ``exclude()``, None to aggregate all related rows
        self.condition: Optional["FilterGroup"] = None
        # set on the copies resolved for a query (see ``resolve_aggregate``)
        self.number = 0
        self.actions: list["FilterAction"] = []
        self.source: Optional[AggregateSource] = None

    def filter(  # noqa: A003
        self: AggregateT, *args: "FilterGroup", **kwargs: Any
    ) -> AggregateT:
        """
        Return a copy aggregating only the related rows matching the
        arguments, written like those of ``QuerySet.filter()`` of the related
        model; joined with the conditions of earlier calls by AND.

        :param args: filter groups (``ormar.and_()``, ``ormar.or_()``,
            ``Booking.status == "paid"``)
        :type args: FilterGroup
        :param kwargs: keyword filters of the related model
        :type kwargs: Any
        :raises QueryDefinitionError: if a positional argument is not a
            filter group
        :return: restricted copy of the aggregate
        :rtype: Aggregate
        """
        return self._restricted(groups=args, kwargs=kwargs, exclude=False)

    def exclude(  # noqa: A003
        self: AggregateT, *args: "FilterGroup", **kwargs: Any
    ) -> AggregateT:
        """
        Return a copy leaving out the related rows matching all the arguments
        together, like ``QuerySet.exclude()``: ``exclude(a=1, b=2)`` keeps the
        rows where ``NOT (a = 1 AND b = 2)``; joined with the conditions of
        earlier calls by AND.

        :param args: filter groups
        :type args: FilterGroup
        :param kwargs: keyword filters of the related model
        :type kwargs: Any
        :raises QueryDefinitionError: if a positional argument is not a
            filter group
        :return: restricted copy of the aggregate
        :rtype: Aggregate
        """
        return self._restricted(groups=args, kwargs=kwargs, exclude=True)

    def _restricted(
        self: AggregateT,
        groups: tuple["FilterGroup", ...],
        kwargs: dict[str, Any],
        exclude: bool,
    ) -> AggregateT:
        """
        Copy the aggregate with the condition of ``filter()`` or ``exclude()``
        added. The given groups are copied (see ``FilterGroup.copy_tree``) and
        nested in a new group, negated for ``exclude()``, so neither they nor
        this aggregate change.

        :param groups: filter groups
        :type groups: tuple[FilterGroup, ...]
        :param kwargs: keyword filters
        :type kwargs: dict[str, Any]
        :param exclude: negate the condition
        :type exclude: bool
        :raises QueryDefinitionError: if a group is not a filter group
        :return: restricted copy of the aggregate
        :rtype: Aggregate
        """
        filter_group = ormar.queryset.clause.FilterGroup
        method = "exclude" if exclude else "filter"
        for group in groups:
            if not isinstance(group, filter_group):
                raise QueryDefinitionError(
                    f"{type(self).__name__}().{method}() takes filter groups "
                    f"(ormar.and_(), ormar.or_(), Model.field == value) as "
                    f"positional arguments, other values need to be passed by "
                    f"keyword arguments"
                )
        duplicate = copy.copy(self)
        if not groups and not kwargs:
            return duplicate
        condition = filter_group(
            *(group.copy_tree() for group in groups), _exclude=exclude, **kwargs
        )
        duplicate.condition = (
            condition
            if self.condition is None
            else filter_group(self.condition, condition)
        )
        return duplicate

    def slot_prefix(self, slot: str) -> str:
        """
        :param slot: slot name of the expression
        :type slot: str
        :return: prefix of the slot names of the filter values,
            ``{slot}_a{number}_``
        :rtype: str
        """
        return f"{slot}_a{self.number}_"

    def _measure(self, column: Any) -> Any:
        """
        :param column: aggregated column, None to count the rows
        :type column: Any
        :return: SQL aggregate function of the column
        :rtype: Any
        """
        return self._measure_column(column=column)

    @classmethod
    def _measure_column(cls, column: Any) -> Any:
        """
        Build the SQL aggregate function of the class (``_sql_name``) over a
        column. A class method, so ``QuerySet.sum()``, ``avg()``, ``min()``
        and ``max()`` use it without an aggregate instance.

        Example::

            Sum._measure_column(column=sales.c["items"])  # sum(sales.items)
            Max._measure_column(column=sales.c["items"])  # max(sales.items)

        :param column: aggregated column
        :type column: Any
        :return: SQL aggregate function of the column, also used by
            ``QuerySet.sum()``, ``avg()``, ``min()`` and ``max()``
        :rtype: Any
        """
        return getattr(sqlalchemy.func, cls._sql_name)(column)

    def _result_type(self) -> Optional[Callable[[Any], Any]]:
        """
        Conversion of the value of a resolved aggregate annotation, taken from
        the type of the field it aggregates.

        Example::

            queryset = Shop.objects.annotate(
                total=Sum("sales__items"), sold=Count("sales")
            )
            queryset._annotations["total"].node._result_type()  # int
            queryset._annotations["sold"].node._result_type()  # None, counts rows

        :return: the conversion of the aggregated field of the resolved
            aggregate (see ``_field_result_type``), None when it counts rows
        :rtype: Optional[Callable[[Any], Any]]
        """
        target = cast(AggregateSource, self.source).target
        if target is None:
            return None
        return self._field_result_type(
            field_type=cast("SelectAction", target).get_target_field_type()
        )

    @classmethod
    def _field_result_type(cls, field_type: Any) -> Optional[Callable[[Any], Any]]:
        """
        Converts the aggregate of a field of ``field_type`` where database
        drivers return different types, None to keep the value read with the
        type of the aggregate's column.

        Example::

            Max._field_result_type(field_type=int)  # None
            Sum._field_result_type(field_type=int)  # int

        :param field_type: Python type of the aggregated field
        :type field_type: Any
        :return: the conversion or None
        :rtype: Optional[Callable[[Any], Any]]
        """
        return None


class Count(Aggregate):
    """
    Number of related rows, ``0`` when there are none. A path ending in a
    field counts the rows where it is not ``NULL``, a path ending in a
    relation the related rows reached through it; ``distinct=True`` counts
    distinct values (``Count("bookings__training", distinct=True)``).
    """

    _sql_name = "count"

    def __init__(self, path: str, distinct: bool = False) -> None:
        """
        :param path: relation path from the queried model, ending in a relation
            or a field
        :type path: str
        :param distinct: count distinct values
        :type distinct: bool
        """
        super().__init__(path=path)
        self._distinct = distinct

    def _measure(self, column: Any) -> Any:
        """
        :param column: counted column, None to count the rows
        :type column: Any
        :return: SQL ``count``
        :rtype: Any
        """
        if column is None:
            return sqlalchemy.func.count()
        if self._distinct:
            column = sqlalchemy.distinct(expr=column)
        return sqlalchemy.func.count(column)


class Sum(Aggregate):
    """Sum of a field of the related rows, ``NULL`` when there are none."""

    _sql_name = "sum"

    @classmethod
    def _field_result_type(cls, field_type: Any) -> Optional[Callable[[Any], Any]]:
        """
        A sum of an integer field is an ``int``: MySQL returns it as a
        ``DECIMAL``, PostgreSQL a sum of a big integer too, SQLite an
        ``int``. ``Count`` is an ``int``, ``Avg`` follows its own rule and
        ``Min`` / ``Max`` take the field's type on every dialect already.

        Example::

            Sum._field_result_type(field_type=int)  # int
            Sum._field_result_type(field_type=decimal.Decimal)  # None
            Sum._field_result_type(field_type=float)  # None

        :param field_type: Python type of the summed field
        :type field_type: Any
        :return: ``int`` for an integer field, else None
        :rtype: Optional[Callable[[Any], Any]]
        """
        return int if field_type is int else None


class Avg(Aggregate):
    """
    Average of a field of the related rows, ``NULL`` when there are none: a
    ``float`` for an integer or float field, a ``Decimal`` for a decimal one.

    Example::

        shops = await Shop.objects.annotate(mean=Avg("sales__price")).all()
        ormar.annotations_of(shops[0])["mean"]  # Decimal("1.75")
        ormar.annotations_of(shops[1])["mean"]  # None, a shop without sales
    """

    _sql_name = "avg"

    @classmethod
    def _measure_column(cls, column: Any) -> Any:
        """
        Build SQL ``avg`` of a column, typed as a float for an integer or
        float column, so an expression on it (``Avg(...) * 2``) reads a float.

        Example::

            Avg._measure_column(column=sales.c["items"])  # avg(sales.items)
            Avg._measure_column(column=sales.c["items"]).type  # Float()
            Avg._measure_column(column=sales.c["price"]).type  # NullType()

        :param column: averaged column
        :type column: Any
        :return: SQL ``avg``, typed as a float for an integer or float
            column, so expressions built on it read a float on every
            database (PostgreSQL and MySQL return a ``DECIMAL`` for integers)
        :rtype: Any
        """
        if isinstance(column.type, (Integer, Float)):
            return sqlalchemy.func.avg(column, type_=Float())
        return sqlalchemy.func.avg(column)

    @classmethod
    def _field_result_type(cls, field_type: Any) -> Optional[Callable[[Any], Any]]:
        """
        The average of an integer or float field is a ``float``: PostgreSQL
        and MySQL return a ``DECIMAL`` for an integer field. The average of a
        decimal field is a ``Decimal`` with the precision the database
        computes it with: SQLite returns a ``float``.

        Example::

            Avg._field_result_type(field_type=int)  # float
            Avg._field_result_type(field_type=float)  # float
            Avg._field_result_type(field_type=decimal.Decimal)  # to_decimal
            Avg._field_result_type(field_type=str)  # None

        :param field_type: Python type of the averaged field
        :type field_type: Any
        :return: ``float``, a conversion to ``Decimal`` or None for other
            fields
        :rtype: Optional[Callable[[Any], Any]]
        """
        if field_type in (int, float):
            return float
        return to_decimal if field_type is decimal.Decimal else None


def to_decimal(value: Any) -> decimal.Decimal:
    """
    Turn the average of a decimal field into a ``Decimal``: SQLite returns a
    ``float``, the other databases a ``Decimal`` already.

    Example::

        to_decimal(value=2.5)  # Decimal("2.5")
        to_decimal(value=0.1)  # Decimal("0.1"), not 0.1000000000000000055...
        to_decimal(value=Decimal("1.75"))  # Decimal("1.75"), unchanged

    :param value: a ``Decimal`` or a ``float``
    :type value: Any
    :return: the value as a ``Decimal``, a float by its shortest repr
        (``2.5`` -> ``Decimal("2.5")``)
    :rtype: decimal.Decimal
    """
    return value if isinstance(value, decimal.Decimal) else decimal.Decimal(str(value))


class Min(Aggregate):
    """Smallest value of a field of the related rows, ``NULL`` when none."""

    _sql_name = "min"


class Max(Aggregate):
    """Largest value of a field of the related rows, ``NULL`` when none."""

    _sql_name = "max"


class OuterRef(Comparable, Expression):
    """
    Field of the query enclosing a subquery, by its path from that query's
    model, in the filters of the queryset given to ``Exists`` or compared by
    ``__in``. It refers to the query one level up; a field of a related
    model of that query is joined there (``OuterRef("author__country__iso")``).

    Example::

        await Author.objects.filter(
            ormar.Exists(Book.objects.filter(author=ormar.OuterRef("id")))
        ).all()
        # -> WHERE (EXISTS (SELECT books_1.id FROM books AS books_1
        #                   WHERE books_1.author = authors.id))
    """

    def __init__(self, path: str) -> None:
        """
        Keep the path of the field; it is resolved from the enclosing query's
        model when the subquery is resolved (see ``resolve_subquery``).

        Example::

            OuterRef("author__name")._path  # -> "author__name"

        :param path: field name, prefixed by its relation path if any
        :type path: str
        """
        self._path = path

    def __repr__(self) -> str:
        """
        :return: the expression as written, for error messages
        :rtype: str
        """
        return f"OuterRef('{self._path}')"


def stored_columns(field: "BaseField") -> tuple[str, ...]:
    """
    Return the columns the table of a field's model stores for it.

    Example::

        # fields of Book, author = ormar.ForeignKey(Author, name="author_id")
        stored_columns(field=title)  # -> ("title",)
        stored_columns(field=author)  # -> ("author_id",)
        # Author.books, the reverse side
        stored_columns(field=books)  # -> ()

    :param field: field of a model
    :type field: BaseField
    :return: column names, none for a reverse or many to many relation
    :rtype: tuple[str, ...]
    """
    if field.is_relation and not field.kind.holds_columns:
        return ()
    return field.column_aliases()


def gives_key(relation: "ForeignKeyField", field: "BaseField") -> bool:
    """
    Tell whether a field holds the key a foreign key references: it is the
    referenced field itself, or a foreign key referencing the same one.

    Example::

        # Book.author and Author.boss reference Author.id
        gives_key(relation=author, field=author_id)  # -> True
        gives_key(relation=author, field=boss)  # -> True
        gives_key(relation=author, field=author_name)  # -> False

    :param relation: foreign key stored in one column
    :type relation: ForeignKeyField
    :param field: field stored in one column
    :type field: BaseField
    :return: whether values of the field are keys the relation stores
    :rtype: bool
    """
    if field is relation.target_field():
        return True
    if not field.is_relation:
        return False
    return cast("ForeignKeyField", field).target_field() is relation.target_field()


class Subquery(Expression):
    """
    A queryset read inside another query: the value of an ``__in`` filter
    given a queryset (``filter(author__in=Author.objects.filter(...))``) or
    the subquery of ``Exists``. It selects one column of the queryset's
    model, picked by ``selecting`` for the field it is compared with.

    Resolved per query (see ``resolve_subquery``) like an aggregate: its
    filter actions are bound with the prefix ``{slot}_s{number}_`` and its
    ``OuterRef`` fields are resolved from the enclosing query's model.

    Example::

        Book.objects.filter(author__in=Author.objects.filter(name="Ann"))
        # value -> Subquery(queryset=..., column="id")
        # -> WHERE books.author IN (SELECT authors_1.id
        #    FROM authors AS authors_1 WHERE authors_1.name = ?)
    """

    def __init__(self, queryset: Any, column: Optional[str] = None) -> None:
        """
        Keep the queryset and the selected column. The resolved state
        (``number``, ``actions``, ``outer_columns``, ``outer_model``) is set on
        the copy ``resolve_subquery`` makes for each query.

        Example::

            Subquery(queryset=Author.objects.filter(name="Ann"), column="id")
            Subquery(queryset=Book.objects.fields("title"))
            # column picked by ``selecting``

        :param queryset: the read queryset
        :type queryset: QuerySet
        :param column: database name of the selected column, None until it is
            picked
        :type column: Optional[str]
        """
        self._queryset = queryset
        self._column = column
        # set on the copies resolved for a query (see ``resolve_subquery``)
        self.number = 0
        self.actions: list["FilterAction"] = []
        self.outer_columns: dict[str, "SelectAction"] = {}
        self.outer_model: Optional[type["Model"]] = None

    def selecting(self, relation: Optional["ForeignKeyField"] = None) -> "Subquery":
        """
        Pick the one column the subquery selects: the field ``fields()`` or
        ``exclude_fields()`` keep, else the key ``relation`` references, else the
        primary key. Compared with a foreign key it has to be the key the
        relation references, or a foreign key referencing the same one.

        Example::

            # Book.author = ormar.ForeignKey(Author)
            Subquery(queryset=Book.objects.fields("title")).selecting()  # title
            Subquery(queryset=Author.objects).selecting(relation=author)  # id
            Subquery(queryset=Book.objects.fields("author")).selecting(
                relation=author
            )  # author
            Subquery(queryset=Author.objects.fields("name")).selecting(
                relation=author
            )  # QueryDefinitionError

        :param relation: foreign key the subquery is compared with, None for
            another field or an expression
        :type relation: Optional[ForeignKeyField]
        :raises QueryDefinitionError: if the queryset gives several fields, a
            field of a related model, a name that is no column, or a column the
            relation does not store
        :return: subquery with its column
        :rtype: Subquery
        """
        model = self._queryset.model
        names = self.kept_fields() or self.default_fields(relation=relation)
        model_name = model.get_name(lower=False)
        if len(names) != 1:
            raise QueryDefinitionError(
                f"A queryset read as a subquery selects one column, got {names} of "
                f"{model_name}: pick one with fields()"
            )
        field = model.ormar_config.model_fields.get(names[0])
        if field is None:
            raise QueryDefinitionError(f"{model_name} has no field '{names[0]}'")
        if len(stored_columns(field=field)) != 1:
            raise QueryDefinitionError(
                f"A queryset read as a subquery selects one column, '{names[0]}' of "
                f"{model_name} is not stored in one"
            )
        if relation is not None and not gives_key(relation=relation, field=field):
            raise QueryDefinitionError(
                f"'{relation.name}' takes a queryset of "
                f"{relation.to.get_name(lower=False)} giving its "
                f"'{relation.link.target_fields()[0]}', or foreign keys to it, got "
                f"'{names[0]}' of {model_name}"
            )
        return Subquery(queryset=self._queryset, column=field.column_aliases()[0])

    def default_fields(self, relation: Optional["ForeignKeyField"]) -> list[str]:
        """
        Return the fields a queryset not narrowed by ``fields()`` gives: the
        ones ``relation`` references when it leads to the queryset's model, else
        the primary key.

        Example::

            # Author.country = ormar.ForeignKey(Country, to_field="iso")
            countries = Subquery(queryset=Country.objects)
            countries.default_fields(relation=country)  # -> ["iso"]
            countries.default_fields(relation=None)  # -> ["id"]

        :param relation: foreign key the subquery is compared with, if any
        :type relation: Optional[ForeignKeyField]
        :return: field names, several for a composite key
        :rtype: list[str]
        """
        config = self._queryset.model.ormar_config
        if relation is not None and config.table is relation.to.ormar_config.table:
            return list(relation.link.target_fields())
        return list(config.pk.fields)

    def kept_fields(self) -> list[str]:
        """
        Return the fields ``fields()`` and ``exclude_fields()`` of the queryset
        keep. Of the fields left by ``exclude_fields()`` the primary key counts
        only when there is no other.

        Example::

            Subquery(queryset=Book.objects).kept_fields()  # -> []
            Subquery(queryset=Book.objects.fields("title")).kept_fields()
            # -> ["title"]
            Subquery(queryset=Book.objects.exclude_fields("title")).kept_fields()
            # -> ["author", "score"]

        :raises QueryDefinitionError: if ``fields()`` names fields of a related
            model
        :return: field names, sorted; none when the queryset is not narrowed
        :rtype: list[str]
        """
        model = self._queryset.model
        excludable = self._queryset._excludable
        own = excludable.get(model_cls=model)
        if any(
            item is not own and item.include - {...}
            for item in excludable.items.values()
        ):
            raise QueryDefinitionError(
                f"A queryset read as a subquery selects a column of its own model "
                f"{model.get_name(lower=False)}, fields() names fields of a related "
                f"one"
            )
        if own.include:
            return sorted(own.include - own.exclude)
        if not own.exclude:
            return []
        kept = {
            name
            for name, field in model.ormar_config.model_fields.items()
            if stored_columns(field=field)
        } - own.exclude
        return sorted(kept.difference(model.ormar_config.pk.fields) or kept)

    def slot_prefix(self, slot: str) -> str:
        """
        Return the prefix of the parameter names of the subquery's filter
        values in a statement template, so two subqueries of one filter do
        not share names.

        Example::

            resolved.number  # -> 0
            resolved.slot_prefix(slot="ormar_p0")  # -> "ormar_p0_s0_"

        :param slot: slot name of the expression
        :type slot: str
        :return: prefix of the slot names of the filter values,
            ``{slot}_s{number}_``
        :rtype: str
        """
        return f"{slot}_s{self.number}_"


class OuterColumn(ColumnElement[Any]):
    """
    Placeholder of an ``OuterRef`` while the filters of a subquery are built. It
    has the type of the enclosing query's column, so operators and literals next
    to it are built like next to the column itself. The column is no part the
    traversals see, as the tables of the subquery are replaced first (see
    ``SubqueryTables``), and in a query of one model in itself both read the
    same table.

    Example::

        column = OuterColumn(column=authors.c.name)
        column + "x"  # -> concatenation, not a sum of numbers
    """

    inherit_cache = False
    _traverse_internals = [("type", InternalTraversal.dp_type)]

    def __init__(self, column: ColumnElement[Any]) -> None:
        """
        :param column: column of the enclosing query
        :type column: ColumnElement[Any]
        """
        self.column = column
        self.type = column.type


class CorrelatedColumn(ColumnElement[Any]):
    """
    Column of an enclosing query, rendered as the column. SQLAlchemy adds the
    table of a plain column to the ``FROM`` of every select reading it, unless
    the select right around it has the table; one in the filter of an aggregate
    inside the subquery would be cross joined there. This element names no table,
    so the select takes its tables from the joins only.

    Example::

        select(books_1.c.id).where(
            books_1.c.author == CorrelatedColumn(column=authors.c.id)
        )
        # -> SELECT books_1.id FROM books AS books_1 WHERE books_1.author = authors.id
    """

    inherit_cache = True
    _traverse_internals = [("column", InternalTraversal.dp_clauseelement)]

    def __init__(self, column: ColumnElement[Any]) -> None:
        """
        :param column: column of the enclosing query
        :type column: ColumnElement[Any]
        """
        self.column = column
        self.type = column.type


@compiles(CorrelatedColumn)
def compile_correlated_column(
    element: CorrelatedColumn, compiler: SQLCompiler, **kwargs: Any
) -> str:
    """
    :param element: column of an enclosing query
    :type element: CorrelatedColumn
    :param compiler: SQLAlchemy compiler
    :type compiler: SQLCompiler
    :param kwargs: options of the compilation
    :type kwargs: Any
    :return: SQL of the column
    :rtype: str
    """
    return compiler.process(element.column, **kwargs)


# fields of the enclosing query by ``OuterRef`` path while the filters of a
# subquery are built, None outside of subqueries. Not an argument, as an
# ``OuterRef`` may be nested in functions, conditions and aggregates
outer_columns_var: ContextVar[Optional[Mapping[str, "SelectAction"]]] = ContextVar(
    "outer_columns", default=None
)


def outer_column(node: OuterRef) -> OuterColumn:
    """
    Build the placeholder of an ``OuterRef`` in the subquery being built.

    Example::

        # in the filters of Book.objects.filter(author=OuterRef("id"))
        outer_column(node=OuterRef("id"))  # -> OuterColumn of authors.id
        # Book.objects.filter(author=OuterRef("id")).all()
        # raises QueryDefinitionError: OuterRef('id') reads the query
        # enclosing a subquery: ...

    :param node: field of the enclosing query
    :type node: OuterRef
    :raises QueryDefinitionError: if no subquery is being built, e.g. in a
        filter of the main query
    :return: placeholder of the column
    :rtype: OuterColumn
    """
    columns = outer_columns_var.get()
    if columns is None:
        raise QueryDefinitionError(
            f"OuterRef('{node._path}') reads the query enclosing a subquery: use it "
            f"in the filters of a queryset given to Exists() or to an __in filter"
        )
    return OuterColumn(column=columns[node._path].aliased_column)


#: aggregate expressions of ``QuerySet.sum()``, ``avg()``, ``min()`` and
#: ``max()`` by function name
AGGREGATE_FUNCTIONS: dict[str, type[Aggregate]] = {
    "sum": Sum,
    "avg": Avg,
    "min": Min,
    "max": Max,
}


def aggregated_value(aggregate: type[Aggregate], field_type: Any, value: Any) -> Any:
    """
    Value of ``QuerySet.sum()``, ``avg()``, ``min()`` or ``max()`` of a field
    as read from the database, converted where drivers differ (see
    ``Aggregate._field_result_type``). A sum of no rows, ``NULL`` in SQL, is
    the zero of the field's type.

    Example::

        aggregated_value(aggregate=Sum, field_type=int, value=None)  # 0
        aggregated_value(aggregate=Sum, field_type=Decimal, value=None)
        # Decimal("0")
        aggregated_value(aggregate=Max, field_type=int, value=None)  # None
        aggregated_value(aggregate=Sum, field_type=int, value=Decimal("3"))  # 3
        aggregated_value(aggregate=Avg, field_type=Decimal, value=1.75)
        # Decimal("1.75")

    :param aggregate: aggregate expression class of the function
    :type aggregate: type[Aggregate]
    :param field_type: Python type of the aggregated field
    :type field_type: Any
    :param value: value read from the database
    :type value: Any
    :return: the value of the aggregate
    :rtype: Any
    """
    if value is None:
        return field_type(0) if issubclass(aggregate, Sum) else None
    result_type = aggregate._field_result_type(field_type=field_type)
    return value if result_type is None else result_type(value)


def is_null_case(node: Any) -> bool:
    """
    :param node: expression node
    :type node: Any
    :return: whether the node is a ``Case`` whose values are all None
    :rtype: bool
    """
    return isinstance(node, Case) and all(value is None for value in node._values())


def fields_read(node: Any) -> list[str]:
    """
    Return the model's own fields an expression reads by ``F``, the fields its
    ``When`` conditions filter and read included, for the check that an update
    reads no column it sets. ``Inserted`` fields and fields of related models
    are not columns of the updated row, and update values take no subqueries.

    Example::

        # resolved value of
        # Case(When(title="a", then=F("score")), default=F("author__name"))
        fields_read(node=action.filter_value)  # -> ["score", "title"]
        fields_read(node=(F("score") + 1)._node())  # -> ["score"]

    :param node: resolved expression node or a value
    :type node: Any
    :return: field names
    :rtype: list[str]
    """
    names = [
        leaf._path
        for leaf in expression_leaves(node=node)
        if isinstance(leaf, (F, JsonPath)) and "__" not in leaf._path
    ]
    for action in expression_conditions(node=node):
        names += action.fields_read()
    return names


def compared_nodes(actions: Iterable["FilterAction"]) -> Iterator[Any]:
    """
    Yield the expressions and values filter actions compare (see
    ``FilterAction.compared_nodes``).

    Example::

        # actions of Book.objects.filter(F("score") > 1, title="a")
        list(compared_nodes(actions=actions))  # -> ["a", F("score"), 1]

    :param actions: resolved filter actions
    :type actions: Iterable[FilterAction]
    :return: expressions and values
    :rtype: Iterator[Any]
    """
    for action in actions:
        yield from action.compared_nodes()


def nested_holders(
    nodes: Iterable[Any], nested: bool = False
) -> Iterator[tuple[Union[When, Aggregate, "Subquery"], bool]]:
    """
    Yield the ``When`` branches, aggregates and subqueries of resolved
    expressions (see ``condition_holders``), followed by the ones in their own
    conditions and filters, at any depth, each with whether it is computed for
    the rows of an aggregate or a subquery instead of for the queried row.

    Example::

        # Case(When(Count("books").filter(Exists(...)) > 1, then=1))
        list(nested_holders(nodes=[case]))
        # -> [(When, False), (Count, False), (Subquery, True)]

    :param nodes: resolved expression nodes or values
    :type nodes: Iterable[Any]
    :param nested: the nodes are in the filter of an aggregate or a subquery
    :type nested: bool
    :return: branches, aggregates and subqueries with whether they are nested
    :rtype: Iterator[tuple[Union[When, Aggregate, Subquery], bool]]
    """
    for node in nodes:
        for holder in condition_holders(node=node):
            yield holder, nested
            yield from nested_holders(
                nodes=compared_nodes(actions=holder.actions),
                nested=nested or not isinstance(holder, When),
            )


def other_rows_fields_read(node: Any, model: type["Model"]) -> list[str]:
    """
    Return the fields of ``model`` the aggregates of a resolved expression
    read from other rows than the queried row: the aggregated fields and the
    fields their filters read, of rows of ``model`` reached as the related
    rows (a relation of a model to itself) or through foreign keys, but not
    through the foreign key back to the queried row
    (``Sum("bookings__member__booked")``).

    :param node: resolved expression node or a value
    :type node: Any
    :param model: queried model
    :type model: type[Model]
    :return: field names
    :rtype: list[str]
    """
    names = []
    for aggregate, nested in nested_holders(nodes=[node]):
        if not isinstance(aggregate, Aggregate):
            continue
        source = cast(AggregateSource, aggregate.source)
        back = (
            None
            if nested or source.relation.is_multi
            else [source.relation.get_related_name()]
        )
        reads = [path for action in aggregate.actions for path in action.path_actions()]
        if source.target is not None:
            reads.append(source.target)
        names += [
            read.field_name
            for read in reads
            if read.target_model is model and read.related_parts != back
        ]
    return names


def is_sql_constant(value: Any) -> bool:
    """
    :param value: value of a ``Case`` branch
    :type value: Any
    :return: whether the value is None or a bool, written into the SQL as
        ``NULL``, ``true`` or ``false`` instead of bound
    :rtype: bool
    """
    return value is None or isinstance(value, bool)


class GreatestOf(ReturnTypeFromArgs):
    """SQL ``greatest()``, the scalar ``max()`` on SQLite."""

    name = "greatest"
    inherit_cache = True
    _register = False


class LeastOf(ReturnTypeFromArgs):
    """SQL ``least()``, the scalar ``min()`` on SQLite."""

    name = "least"
    inherit_cache = True
    _register = False


@compiles(GreatestOf, "sqlite")
def compile_greatest_on_sqlite(
    element: GreatestOf, compiler: SQLCompiler, **kwargs: Any
) -> str:
    """
    SQLite has no ``greatest()``, its ``max()`` of several arguments is the same
    function.
    """
    return f"max({compiler.process(element.clauses, **kwargs)})"


@compiles(LeastOf, "sqlite")
def compile_least_on_sqlite(
    element: LeastOf, compiler: SQLCompiler, **kwargs: Any
) -> str:
    """
    SQLite has no ``least()``, its ``min()`` of several arguments is the same
    function.
    """
    return f"min({compiler.process(element.clauses, **kwargs)})"


class RandomFloat(GenericFunction):
    """
    SQL ``random()`` returning a float in ``[0, 1)``: ``rand()`` on MySQL, the
    low 53 bits of SQLite's 64-bit integer ``random()`` scaled into the range.
    """

    name = "random"
    type = Float()
    inherit_cache = True
    _register = False


@compiles(RandomFloat, "mysql")
def compile_random_on_mysql(
    element: RandomFloat, compiler: SQLCompiler, **kwargs: Any
) -> str:
    """MySQL names the function ``rand()``."""
    return "rand()"


@compiles(RandomFloat, "sqlite")
def compile_random_on_sqlite(
    element: RandomFloat, compiler: SQLCompiler, **kwargs: Any
) -> str:
    """
    SQLite's ``random()`` is a 64-bit integer; its remainder by 2**53 is exact
    as a double, so the absolute value divided by 2**53 stays below 1.
    """
    return "(abs(random() % 9007199254740992) / 9007199254740992.0)"


class DialectClause(ColumnElement[Any]):
    """
    Clause rendered as ``sqlite`` on SQLite, ``mysql`` on MySQL and MariaDB
    and ``default`` elsewhere, all of the type of ``default``.
    """

    inherit_cache = True
    _traverse_internals = [
        ("default", InternalTraversal.dp_clauseelement),
        ("sqlite", InternalTraversal.dp_clauseelement),
        ("mysql", InternalTraversal.dp_clauseelement),
    ]

    def __init__(
        self, default: Any, sqlite: Optional[Any] = None, mysql: Optional[Any] = None
    ) -> None:
        """
        :param default: clause of the other dialects
        :type default: Any
        :param sqlite: clause on SQLite, ``default`` if None
        :type sqlite: Optional[Any]
        :param mysql: clause on MySQL, ``default`` if None
        :type mysql: Optional[Any]
        """
        self.default = default
        self.sqlite = sqlite if sqlite is not None else default
        self.mysql = mysql if mysql is not None else default
        self.type = default.type


@compiles(DialectClause)
def compile_dialect_clause(
    element: DialectClause, compiler: SQLCompiler, **kwargs: Any
) -> str:
    """Other dialects render the default clause."""
    return compiler.process(obj=element.default, **kwargs)


@compiles(DialectClause, "sqlite")
def compile_dialect_clause_on_sqlite(
    element: DialectClause, compiler: SQLCompiler, **kwargs: Any
) -> str:
    """SQLite renders its own clause."""
    return compiler.process(obj=element.sqlite, **kwargs)


@compiles(DialectClause, "mysql")
@compiles(DialectClause, "mariadb")
def compile_dialect_clause_on_mysql(
    element: DialectClause, compiler: SQLCompiler, **kwargs: Any
) -> str:
    """MySQL and MariaDB render the MySQL clause."""
    return compiler.process(obj=element.mysql, **kwargs)


# SQLAlchemy 2.1 casts JSON index operations on SQLite itself, 2.0 renders a
# bare ``JSON_EXTRACT``, which returns the stored JSON type
SQLITE_CASTS_JSON = tuple(
    int(part) for part in sqlalchemy.__version__.split(".")[:2]
) >= (2, 1)

# the JSON index operation of a path by the number of its keys
JSON_INDEX_OPERATORS = {
    True: sql_operators.json_getitem_op,
    False: sql_operators.json_path_getitem_op,
}


# ``Case`` values written into the SQL instead of bound
SQL_CONSTANTS: dict[Optional[bool], Callable[[], Any]] = {
    None: sqlalchemy.null,
    True: sqlalchemy.true,
    False: sqlalchemy.false,
}


SQL_FUNCTIONS: dict[str, Callable[..., Any]] = {
    "greatest": GreatestOf,
    "least": LeastOf,
    "coalesce": coalesce,
}


def expression_leaves(node: Any) -> Iterator[Any]:
    """
    Yield the fields (``F``, ``Inserted``, ``JsonPath``, ``OuterRef``) and
    literals of an expression, left to right; ``Random()``, aggregates and
    subqueries, which read other rows only, are neither. ``When`` conditions
    are not walked, only the values of the branches.

    Example::

        expression_leaves(node=(F("score") + 1)._node())  # -> F("score"), 1
        expression_leaves(
            node=Case(When(F("score") > 1, then=F("title")), default="x")._node()
        )
        # -> F("title"), "x"

    :param node: expression node
    :type node: Any
    :return: leaves in order
    :rtype: Iterator[Any]
    """
    if isinstance(node, Combined):
        yield from expression_leaves(node=node._left)
        yield from expression_leaves(node=node._right)
    elif isinstance(node, Function):
        for argument in node._arguments:
            yield from expression_leaves(node=argument)
    elif isinstance(node, Case):
        for value in node._values():
            if not is_sql_constant(value=value):
                yield from expression_leaves(node=value)
    elif not isinstance(node, (Random, Aggregate, Subquery)):
        yield node


def expression_whens(node: Any) -> Iterator[When]:
    """
    Yield the ``When`` branches of the ``Case`` expressions in an expression,
    nested ones included.

    :param node: expression node or a value
    :type node: Any
    :return: branches
    :rtype: Iterator[When]
    """
    if isinstance(node, Combined):
        yield from expression_whens(node=node._left)
        yield from expression_whens(node=node._right)
    elif isinstance(node, Function):
        for argument in node._arguments:
            yield from expression_whens(node=argument)
    elif isinstance(node, Case):
        for when in node._whens:
            yield when
            yield from expression_whens(node=when.then)
        yield from expression_whens(node=node._default)


def condition_holders(node: Any) -> Iterator[Union[When, Aggregate, Subquery]]:
    """
    Yield the ``When`` branches, aggregates and subqueries of an expression,
    the ones in the values of its ``Case`` branches included, each numbered to
    name the slots of its condition (see ``resolve_expression``). Not the ones
    in ``When`` conditions or in the filters of aggregates, which are bound
    with the filter actions holding them.

    Example::

        # resolved values of filter actions
        # Case(When(title="a", then=F("score")), default=0)  -> [When]
        # Case(When(ormar.Exists(...), then=1), default=0)  -> [When]
        # Author.objects.filter(name="x"), the value of author__in -> [Subquery]

    :param node: expression node or a value
    :type node: Any
    :return: branches, aggregates and subqueries
    :rtype: Iterator[Union[When, Aggregate, Subquery]]
    """
    if isinstance(node, (Aggregate, Subquery)):
        yield node
    elif isinstance(node, Combined):
        yield from condition_holders(node=node._left)
        yield from condition_holders(node=node._right)
    elif isinstance(node, Function):
        for argument in node._arguments:
            yield from condition_holders(node=argument)
    elif isinstance(node, Case):
        yield from node._whens
        for value in node._values():
            yield from condition_holders(node=value)


def numbered_nodes(node: Any) -> int:
    """
    :param node: expression node or a value
    :type node: Any
    :return: number of ``When`` branches and aggregates of the expression
        (see ``condition_holders``)
    :rtype: int
    """
    return sum(1 for _ in condition_holders(node=node))


def expression_conditions(node: Any) -> Iterator["FilterAction"]:
    """
    Yield the filter actions of the ``When`` conditions in a resolved
    expression (see ``resolve_expression``), whose relation paths are joined
    like the fields the expression reads.

    :param node: resolved expression node or a value
    :type node: Any
    :return: filter actions of the conditions
    :rtype: Iterator[FilterAction]
    """
    for when in expression_whens(node=node):
        yield from when.actions


def condition_params(node: Any, slot: str) -> dict[str, Any]:
    """
    Return the values bound by the ``When`` conditions and the aggregate
    filters of a resolved expression, named like ``case_clause`` and
    ``aggregate_clause`` name them::

        Case(When(id=7, then=1))  # slot ormar_v0 -> {"ormar_v0_w0_0": 7}
        Count("items").filter(qty__gt=2)  # -> {"ormar_v0_a0_0": 2}

    :param node: resolved expression node or a value
    :type node: Any
    :param slot: slot name of the expression
    :type slot: str
    :return: values by bind parameter name
    :rtype: dict[str, Any]
    """
    params: dict[str, Any] = {}
    for holder in condition_holders(node=node):
        params.update(
            ormar.queryset.templates.action_params(
                actions=holder.actions, prefix=holder.slot_prefix(slot=slot)
            )
        )
    return params


def expression_key(node: Any) -> Any:
    """
    Return the shape of an expression for template cache keys: operators,
    fields and the types of the literals, which decide how they are bound::

        F("a") + 1  # -> (operator.add, ("f", "a"), int)
        Greatest(F("a"), 0)  # -> ("greatest", (("f", "a"), int))
        Func("lower", F("a"))  # -> ("lower", (("f", "a"),))
        Func("length", F("a"), type_=Integer)
        # -> ("length", (("f", "a"),), (Integer, "Integer()"))
        Random()  # -> ("random",)
        Inserted("a")  # -> ("inserted", "a")
        F("a")["b"][0].as_string()  # -> ("json", "a", (str, int), "string")
        Case(When(id=7, then=1), default=None)
        # -> ("case", ((<condition key>, False, int),), ("constant", None))
        Count("items").filter(qty__gt=2)
        # -> ("aggregate", "count", "items", False, <filter key>)

    The conditions of a ``Case`` and the filters of aggregates are keyed
    like filter clauses (see ``clauses_cache_key``), a ``When`` with
    whether it is written as a membership test (see ``When.matched_rows``),
    so the expression has to be resolved.

    :param node: expression node
    :type node: Any
    :return: hashable shape
    :rtype: Any
    """
    if isinstance(node, Combined):
        return (
            node._op,
            expression_key(node=node._left),
            expression_key(node=node._right),
        )
    if isinstance(node, Function):
        function_key = (
            node._sql_name,
            tuple(expression_key(node=argument) for argument in node._arguments),
        )
        if node._type is None:
            return function_key
        return (*function_key, (type(node._type), repr(node._type)))
    if isinstance(node, Case):
        return (
            "case",
            tuple(
                (
                    ormar.queryset.templates.clauses_cache_key(
                        clauses=[when.condition]
                    ),
                    when.matched_rows is not None,
                    case_value_key(value=when.then),
                )
                for when in node._whens
            ),
            case_value_key(value=node._default),
        )
    if isinstance(node, Aggregate):
        return (
            "aggregate",
            node._sql_name,
            node._path,
            node._distinct,
            ormar.queryset.templates.clauses_cache_key(clauses=[node.condition])
            if node.condition is not None
            else None,
        )
    if isinstance(node, Subquery):
        return subquery_key(node=node)
    if isinstance(node, Random):
        return ("random",)
    if isinstance(node, OuterRef):
        return ("outer", node._path)
    if isinstance(node, Inserted):
        return ("inserted", node._path)
    if isinstance(node, JsonPath):
        key_types = tuple(type(key) for key in node._keys)
        return ("json", node._path, key_types, node._cast_name)
    return ("f", node._path) if isinstance(node, F) else type(node)


def subquery_key(node: Subquery) -> Any:
    """
    Return the part of a statement template's cache key a subquery adds: two
    subqueries with the same key build the same SQL, only their bound values
    differ.

    Example::

        # resolved Subquery of Book.objects.filter(author=OuterRef("id"), score=5)
        subquery_key(node=resolved)
        # -> ("subquery", Book, "id",
        #     ((("author", ""), "exact", ("expr", ("outer", "id")), False),
        #      (("score", ""), "exact", ("value", int), False)),
        #     ())

    :param node: resolved subquery
    :type node: Subquery
    :return: the shape of its select: model, selected column, the cache keys
        of its filter and exclude clauses (see ``clauses_cache_key``)
    :rtype: Any
    """
    queryset = node._queryset
    cache_keys = ormar.queryset.templates.clauses_cache_key
    return (
        "subquery",
        queryset.model,
        node._column,
        cache_keys(clauses=queryset.filter_clauses),
        cache_keys(clauses=queryset.exclude_clauses),
    )


def case_value_key(value: Any) -> Any:
    """
    :param value: value of a ``Case`` branch
    :type value: Any
    :return: the value itself if written into the SQL (None, True, False),
        else its ``expression_key``
    :rtype: Any
    """
    if is_sql_constant(value=value):
        return ("constant", value)
    return expression_key(node=value)


def expression_params(value: Any, slot: str) -> dict[str, Any]:
    """
    Return the values bound for a slot: the value itself, or for an expression
    its literals named ``{slot}_{k}`` (as ``expression_clause`` names them)
    and the values of its ``When`` conditions (see ``condition_params``).

    :param value: bound value or expression
    :type value: Any
    :param slot: name of the slot
    :type slot: str
    :return: values by bind parameter name
    :rtype: dict[str, Any]
    """
    if not isinstance(value, Expression):
        return {slot: value}
    return {
        **slot_literals(literals=expression_literals(node=value), slot=slot),
        **condition_params(node=value, slot=slot),
    }


def expression_literals(node: Any) -> list[Any]:
    """
    :param node: expression node
    :type node: Any
    :return: literals of the expression in the order ``expression_clause``
        names them
    :rtype: list[Any]
    """
    return [
        leaf._index() if isinstance(leaf, JsonPath) else leaf
        for leaf in expression_leaves(node=node)
        if not isinstance(leaf, (F, Inserted, OuterRef))
    ]


def slot_literals(literals: Iterable[Any], slot: str) -> dict[str, Any]:
    """
    :param literals: bound literals in build order
    :type literals: Iterable[Any]
    :param slot: name of the slot
    :type slot: str
    :return: literals named ``{slot}_{k}``
    :rtype: dict[str, Any]
    """
    return {f"{slot}_{index}": literal for index, literal in enumerate(literals)}


def expression_clause(
    node: Any,
    columns: Mapping[str, "QueryAction"],
    slot: Optional[str],
    index: Optional[Iterator[int]] = None,
    inserted: Any = None,
    reference_type: Optional[TypeEngine] = None,
) -> Any:
    """
    Build the SQL of an expression, reading each field from the aliased column
    of its action in ``columns``. With a ``slot`` the literals become bind
    parameters named ``{slot}_{k}`` and typed from the left operand and the
    literal (``release_values`` drops the literal afterwards), without one
    they stay plain values.

    ``Inserted`` fields are read from ``inserted``, the row a conflicting
    insert tried to write (only upserts resolve them, see
    ``expression_columns``).

    ``reference_type`` is the type of the column the expression is compared
    with or written to; it types the literals of functions without an
    expression argument (``Func("upper", "abc")``).

    :param node: expression node
    :type node: Any
    :param columns: resolved field actions by field path
        (see ``expression_columns``)
    :type columns: Mapping[str, QueryAction]
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :param index: counter of the literals already named
    :type index: Optional[Iterator[int]]
    :param inserted: columns of the inserted row (``excluded`` or MySQL
        ``inserted``) of an upsert
    :type inserted: Any
    :param reference_type: type of the compared or written column
    :type reference_type: Optional[TypeEngine]
    :return: SQL expression
    :rtype: Any
    """
    if isinstance(node, F):
        return columns[node._path].aliased_column
    if isinstance(node, Inserted):
        return inserted[columns[node._path].column.name]
    if isinstance(node, Random):
        return RandomFloat()
    if isinstance(node, Aggregate):
        return aggregate_clause(node=node, slot=slot)
    if isinstance(node, Subquery):
        return subquery_clause(node=node, slot=slot)
    if isinstance(node, OuterRef):
        return outer_column(node=node)
    index = index or itertools.count()
    if isinstance(node, JsonPath):
        return json_path_clause(
            node=node,
            column=columns[node._path].aliased_column,
            key=f"{slot}_{next(index)}" if slot is not None else None,
        )
    if isinstance(node, Case):
        return case_clause(
            node=node,
            columns=columns,
            slot=slot,
            index=index,
            inserted=inserted,
            reference_type=reference_type,
        )
    if isinstance(node, Function):
        return function_clause(
            node=node,
            columns=columns,
            slot=slot,
            index=index,
            inserted=inserted,
            reference_type=reference_type,
        )
    left = expression_clause(
        node=node._left,
        columns=columns,
        slot=slot,
        index=index,
        inserted=inserted,
        reference_type=reference_type,
    )
    right = node._right
    if isinstance(right, Expression):
        right = expression_clause(
            node=right,
            columns=columns,
            slot=slot,
            index=index,
            inserted=inserted,
            reference_type=reference_type,
        )
    elif slot is not None:
        right = BindParameter(
            key=f"{slot}_{next(index)}",
            value=right,
            _compared_to_operator=node._op,
            _compared_to_type=left.type,
        )
    return node._op(left, right)


def function_clause(
    node: Function,
    columns: Mapping[str, "QueryAction"],
    slot: Optional[str],
    index: Iterator[int],
    inserted: Any = None,
    reference_type: Optional[TypeEngine] = None,
) -> Any:
    """
    Build the SQL of a function. Literal arguments are bound like the literals
    of ``expression_clause``: named ``{slot}_{k}`` in order and typed from the
    first expression argument and the literal, so ``Greatest(F("count"), 2.5)``
    binds a float; without an expression argument from ``reference_type``.
    ``Func`` binds literals next to an expression argument with the type of
    their own value, as its arguments need not share a type
    (``Func("replace", F("uid"), "-", "")`` on a UUID column).

    Functions of ``SQL_FUNCTIONS`` keep their dialect specific SQL, any other
    name is called as is. Either returns the ``type_`` of a ``Func`` if set,
    else the generic one returns the type of the first expression argument or
    ``reference_type``.

    :param node: function node
    :type node: Function
    :param columns: resolved field actions by field path
    :type columns: Mapping[str, QueryAction]
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :param index: counter of the literals already named
    :type index: Iterator[int]
    :param inserted: columns of the inserted row of an upsert
    :type inserted: Any
    :param reference_type: type of the compared or written column
    :type reference_type: Optional[TypeEngine]
    :return: SQL function call
    :rtype: Any
    """
    # literals are named in argument order, but typed after the first
    # expression argument, which may come later
    expression_clauses, literal_keys = operand_clauses(
        operands=node._arguments,
        columns=columns,
        slot=slot,
        index=index,
        inserted=inserted,
        reference_type=reference_type,
    )
    argument_type = next(
        (clause.type for clause in expression_clauses.values()), reference_type
    )
    literal_type = (
        None if isinstance(node, Func) and expression_clauses else argument_type
    )
    arguments = [
        expression_clauses[position]
        if position in expression_clauses
        else literal_bind(
            key=literal_keys[position], value=argument, compared_type=literal_type
        )
        for position, argument in enumerate(node._arguments)
    ]
    dialect_function = SQL_FUNCTIONS.get(node._sql_name.lower())
    if dialect_function is not None:
        if node._type is None:
            return dialect_function(*arguments)
        return dialect_function(*arguments, type_=node._type)
    *packagenames, name = node._sql_name.split(".")
    return SQLFunction(
        name,
        *arguments,
        type_=node._type if node._type is not None else argument_type,
        packagenames=tuple(packagenames),
    )


def case_clause(
    node: Case,
    columns: Mapping[str, "QueryAction"],
    slot: Optional[str],
    index: Iterator[int],
    inserted: Any = None,
    reference_type: Optional[TypeEngine] = None,
) -> Any:
    """
    Build the SQL ``CASE`` of a resolved ``Case`` (see ``resolve_expression``).

    The conditions are built like filters, their values named by a
    ``SlotBinder`` with the prefix ``{slot}_w{number}_`` of each branch.
    Literal values are named ``{slot}_{k}`` like the literals of
    ``expression_clause``, in the order of the branches and the default, and
    typed after ``reference_type``, else after the first expression value.
    None, True and False are written into the SQL; when all values are None
    the ``NULL`` is cast to ``reference_type``, as PostgreSQL reads an untyped
    ``CASE`` of ``NULL`` as text.

    :param node: resolved case node
    :type node: Case
    :param columns: resolved field actions by field path
    :type columns: Mapping[str, QueryAction]
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :param index: counter of the literals already named
    :type index: Iterator[int]
    :param inserted: columns of the inserted row of an upsert
    :type inserted: Any
    :param reference_type: type of the compared or written column
    :type reference_type: Optional[TypeEngine]
    :return: SQL case
    :rtype: Any
    """
    conditions = [
        when_condition(when=when, slot=slot, inserted=inserted) for when in node._whens
    ]
    values = node._values()
    expression_clauses, literal_keys = operand_clauses(
        operands=values,
        columns=columns,
        slot=slot,
        index=index,
        inserted=inserted,
        reference_type=reference_type,
    )
    literal_type = (
        reference_type
        if reference_type is not None
        else next((clause.type for clause in expression_clauses.values()), None)
    )
    null_type = (
        literal_type
        if is_null_case(node=node) and not isinstance(literal_type, NullType)
        else None
    )
    value_clauses = [
        expression_clauses[position]
        if position in expression_clauses
        else sqlalchemy.cast(expression=sqlalchemy.null(), type_=null_type)
        if null_type is not None
        else SQL_CONSTANTS[value]()
        if is_sql_constant(value=value)
        else literal_bind(
            key=literal_keys[position], value=value, compared_type=literal_type
        )
        for position, value in enumerate(values)
    ]
    *then_clauses, default_clause = value_clauses
    return sqlalchemy.case(*zip(conditions, then_clauses), else_=default_clause)


def condition_binder(
    holder: Union[When, Aggregate, Subquery], slot: Optional[str]
) -> Optional["SlotBinder"]:
    """
    Build the binder naming the values of a ``When`` condition, an aggregate
    filter or a subquery's filters in a statement template, each with the
    holder's own prefix. Outside templates values stay anonymous.

    Example::

        # resolved Subquery of Book.objects.filter(author=OuterRef("id"), score=5)
        condition_binder(holder=resolved, slot=None)  # -> None
        condition_binder(holder=resolved, slot="ormar_p0").slots
        # -> {id(author action): "ormar_p0_s0_0", id(score action): "ormar_p0_s0_1"}

    :param holder: resolved branch, aggregate or subquery
    :type holder: Union[When, Aggregate, Subquery]
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :return: binder naming the values of the holder's condition
        ``{prefix}{n}`` (see ``slot_prefix``), None outside templates
    :rtype: Optional[SlotBinder]
    """
    if slot is None:
        return None
    return ormar.queryset.templates.SlotBinder(
        actions=holder.actions, prefix=holder.slot_prefix(slot=slot)
    )


def when_condition(when: When, slot: Optional[str], inserted: Any) -> Any:
    """
    Build the condition of a resolved ``When`` like a filter, or for a
    condition of ``update()`` reading related models the membership test of
    the updated row in the rows it matches (see ``When.matched_rows``).

    :param when: resolved branch
    :type when: When
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :param inserted: columns of the inserted row of an upsert
    :type inserted: Any
    :return: SQL condition
    :rtype: Any
    """
    binder = condition_binder(holder=when, slot=slot)
    if when.matched_rows is not None:
        return ormar.queryset.queries.matched_rows_clause(
            model_cls=when.matched_rows.model,
            filter_clauses=[when.condition],
            exclude_clauses=[],
            select_related=when.matched_rows.select_related,
            binder=binder,
        )
    return when.condition.get_text_clause(binder=binder, inserted=inserted)


def aggregate_clause(node: Aggregate, slot: Optional[str]) -> Any:
    """
    Build the correlated scalar subquery of a resolved aggregate (see
    ``resolve_aggregate``)::

        Sum("bookings__training__price").filter(paid=True)
        # -> (SELECT sum(t_trainings.price) FROM bookings AS bookings_1
        #     LEFT OUTER JOIN trainings AS t_trainings
        #     ON t_trainings.id = bookings_1.training
        #     WHERE bookings_1.paid = true AND bookings_1.member = members.id)

    The rows are selected from ``aggregate_from``, the filter values named by
    a ``SlotBinder`` with the prefix ``{slot}_a{number}_``. The tables are
    then replaced (see ``AggregateTables``) and every column pair of the
    relation correlates the subquery with the queried row. ``Count`` is
    wrapped in ``coalesce(..., 0)``.

    :param node: resolved aggregate
    :type node: Aggregate
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :return: SQL scalar subquery
    :rtype: Any
    """
    source = cast(AggregateSource, node.source)
    root_table = source.root.ormar_config.table
    parent_table = source.parent.ormar_config.table
    select_from, correlated = aggregate_from(node=node)
    measured = node._measure(
        column=source.target.aliased_column if source.target is not None else None
    )
    subquery: Any = sqlalchemy.select(measured).select_from(select_from)
    if node.condition is not None:
        subquery = subquery.where(
            node.condition.get_text_clause(
                binder=condition_binder(holder=node, slot=slot)
            )
        )
    rules = source.parent.ormar_config.database.rules
    tables = AggregateTables(
        root=root_table,
        parent=parent_table,
        derived=not rules.subquery_reads_written_table,
    )
    subquery = replacement_traverse(obj=subquery, opts={}, replace=tables.replace)
    correlated = tables.replaced.get(correlated, correlated)
    subquery = (
        subquery.where(
            *(
                correlated.c[pair.target_column] == parent_table.c[pair.source_column]
                for pair in source.relation.link.pairs
            )
        )
        .correlate(parent_table)
        .scalar_subquery()
    )
    if isinstance(node, Count):
        return coalesce(subquery, sqlalchemy.literal_column(text="0", type_=Integer()))
    return subquery


def kept_element(element: Any) -> Any:
    """
    Return an element ``replacement_traverse`` must not copy, to replace it by
    itself:

    - an alias or a derived table, as the columns read from it are not copied,
      and a query enclosing this one would then take the two for different tables
    - a bind parameter, as a copy refers to the original, which would keep its
      value alive in a cached template (see ``templates.release_values``)

    Example::

        kept_element(element=books_1)  # -> books_1
        kept_element(element=books_1.c.score == 5)  # -> None

    :param element: element of a subquery
    :type element: Any
    :return: the element if it is to be kept, else None, to replace inside it
    :rtype: Any
    """
    kept = (Alias, DerivedTable, BindParameter)
    return element if isinstance(element, kept) else None


class SubqueryTables:
    """
    Gives every table of a subquery a name of its own, so none is taken for
    one of the enclosing query (a model read in a subquery of itself, or a
    relation joined in both). Where a statement may not read the table it
    writes in a subquery (MySQL error 1093), the table of the enclosing
    query's model is read from a derived table.

    Example::

        tables = SubqueryTables(parent=Author.ormar_config.table, derived=False)
        replacement_traverse(obj=select, opts={}, replace=tables.replace)
        # SELECT books.id FROM books -> SELECT books_1.id FROM books AS books_1
    """

    def __init__(self, parent: Any, derived: bool) -> None:
        """
        :param parent: table of the enclosing query's model
        :type parent: Any
        :param derived: read that table from derived tables
        :type derived: bool
        """
        self.parent = parent
        self.derived = derived
        self.replaced: dict[Any, Any] = {}

    def replacement(self, table: Any) -> Any:
        """
        Return the replacement of one table of the subquery, the same one for
        every reference. SQLAlchemy makes its name unique: with the name of the
        replaced alias, which the enclosing query may join too, an ``OuterRef``
        would read the subquery's own row.

        Example::

            books = Book.ormar_config.table
            tables.replacement(table=books)  # -> books AS books_1
            tables.replacement(table=books)  # -> the same alias again
            tables.replacement(table=books.c.id)  # -> None

        :param table: table or alias read by the subquery
        :type table: Any
        :return: its replacement, None for other elements
        :rtype: Any
        """
        source = table.element if isinstance(table, Alias) else table
        if not isinstance(source, sqlalchemy.Table):
            return None
        if table not in self.replaced:
            self.replaced[table] = (
                sqlalchemy.select(source).subquery()
                if self.derived and source is self.parent
                else source.alias()
            )
        return self.replaced[table]

    def outer_column(self, element: OuterColumn) -> ColumnElement[Any]:
        """
        :param element: placeholder of an ``OuterRef``
        :type element: OuterColumn
        :return: the column of the enclosing query
        :rtype: ColumnElement[Any]
        """
        return CorrelatedColumn(column=element.column)

    def replace(self, element: Any, **kwargs: Any) -> Any:
        """
        :param element: element of the subquery (see ``replacement_traverse``)
        :type element: Any
        :param kwargs: options of the traversal
        :type kwargs: Any
        :return: the replacement of a replaced table or of its column, None
            to keep the element and replace inside it; another alias or
            derived table is kept as it is (see ``kept_element``)
        :rtype: Any
        """
        if isinstance(element, OuterColumn):
            return self.outer_column(element=element)
        if isinstance(element, sqlalchemy.Column):
            table = self.replacement(table=element.table)
            return None if table is None else table.c[element.name]
        replacement = self.replacement(table=element)
        return kept_element(element=element) if replacement is None else replacement


class AggregateTables(SubqueryTables):
    """
    Replaces the tables of an aggregate's subquery before it is correlated:
    the related table by an alias, so a relation of a model to itself
    compares two tables, and, where the database needs it, every table of the
    queried model, aliased or not, by a derived table of it. Other tables are
    kept.
    """

    def __init__(self, root: Any, parent: Any, derived: bool) -> None:
        """
        :param root: table of the related model
        :type root: Any
        :param parent: table of the queried model
        :type parent: Any
        :param derived: read the queried model's table from derived tables
        :type derived: bool
        """
        super().__init__(parent=parent, derived=derived)
        self.root = root

    def outer_column(self, element: OuterColumn) -> ColumnElement[Any]:
        """
        :param element: placeholder of an ``OuterRef``
        :type element: OuterColumn
        :return: the placeholder itself, as it reads the query around the
            subquery this aggregate is in, whose tables are replaced later
        :rtype: ColumnElement[Any]
        """
        return element

    def replacement(self, table: Any) -> Any:
        """
        :param table: table or alias read by the subquery
        :type table: Any
        :return: its replacement, the same one for every reference, None to
            keep it
        :rtype: Any
        """
        source = table.element if isinstance(table, Alias) else table
        derived = self.derived and source is self.parent
        if not derived and table is not self.root:
            return None
        return super().replacement(table=table)


def aggregate_from(node: Aggregate) -> tuple[Any, Any]:
    """
    Return the tables an aggregate reads its rows from: the related table, for
    a many to many relation joined with the through table, and the tables of
    the aggregated field and of the filter, joined through foreign keys and
    aliased like in a select of the related model.

    :param node: resolved aggregate
    :type node: Aggregate
    :return: joined tables and the table correlated with the queried row,
        the through table or the related table
    :rtype: tuple[Any, Any]
    """
    source = cast(AggregateSource, node.source)
    root_table = source.root.ormar_config.table
    select_from: Any = root_table
    correlated: Any = root_table
    if source.relation.is_multi:
        relation = cast("ManyToManyField", source.relation)
        through_model = relation.through
        correlated = through_model.ormar_config.table.alias()
        through_link = cast(
            "ForeignKeyField",
            through_model.ormar_config.model_fields[
                relation.through_target_field_name()
            ],
        ).link
        select_from = sqlalchemy.join(
            left=select_from,
            right=correlated,
            onclause=sqlalchemy.and_(
                *(
                    correlated.c[pair.source_column] == root_table.c[pair.target_column]
                    for pair in through_link.pairs
                )
            ),
        )
    paths = [path for action in node.actions for path in action.path_actions()]
    if source.target is not None:
        paths.append(source.target)
    joined = paths_joined(select_from=select_from, model=source.root, paths=paths)
    return joined, correlated


def paths_joined(
    select_from: Any, model: type["Model"], paths: Iterable["QueryAction"]
) -> Any:
    """
    Outer join the tables of the foreign key paths a subquery or an
    aggregate reads, each table once, under the aliases a select of
    ``model`` gives them.

    Example::

        paths_joined(
            select_from=Book.ormar_config.table,
            model=Book,
            paths=[
                SelectAction(select_str="author__country__iso", model_cls=Book),
                SelectAction(select_str="author__name", model_cls=Book),
            ],
        )
        # -> books LEFT OUTER JOIN authors AS <a1>_authors
        #        ON <a1>_authors.id = books.author
        #    LEFT OUTER JOIN countries AS <a2>_countries
        #        ON <a2>_countries.iso = <a1>_authors.country
        # (<a1> = alias_for("author"), <a2> = alias_for("author__country"))

    :param select_from: table of ``model``, or a join starting with it
    :type select_from: Any
    :param model: model the paths start from
    :type model: type[Model]
    :param paths: actions each resolving a path of foreign keys
    :type paths: Iterable[QueryAction]
    :return: ``select_from`` outer joined with the tables of every path once,
        aliased like in a select of ``model``
    :rtype: Any
    """
    joined: set[str] = set()
    for path in paths:
        joins = ormar.queryset.write_statements.forward_joins(
            model=model, path=path.related_parts
        )
        for alias, join in joins.items():
            if alias not in joined:
                joined.add(alias)
                select_from = sqlalchemy.outerjoin(
                    left=select_from,
                    right=join.table,
                    onclause=sqlalchemy.and_(*join.conditions),
                )
    return select_from


def subquery_clause(node: Subquery, slot: Optional[str]) -> Any:
    """
    Build the select of a resolved subquery (see ``resolve_subquery``), put
    into the enclosing query by ``Exists`` or an ``__in`` filter.

    Example::

        # resolved Subquery of Book.objects.filter(author=OuterRef("id"), score=5)
        # read from Author
        subquery_clause(node=resolved, slot="ormar_p0")
        # -> SELECT books_1.id FROM books AS books_1
        #    WHERE books_1.author = authors.id
        #    AND books_1.score = :ormar_p0_s0_1

    The selected column is read from the queryset's model, the tables of its
    filters are joined through foreign keys and its filter values named by a
    ``SlotBinder`` with the prefix ``{slot}_s{number}_``. Every table is then
    replaced (see ``SubqueryTables``) and each ``OuterRef`` by the column of
    the enclosing query (see ``CorrelatedColumn``).

    :param node: resolved subquery
    :type node: Subquery
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :return: SQL select of one column
    :rtype: Any
    """
    outer_config = cast(type["Model"], node.outer_model).ormar_config
    tables = SubqueryTables(
        parent=outer_config.table,
        derived=not outer_config.database.rules.subquery_reads_written_table,
    )
    return replacement_traverse(
        obj=filtered_select(node=node, slot=slot), opts={}, replace=tables.replace
    )


def filtered_select(node: Subquery, slot: Optional[str]) -> sqlalchemy.Select:
    """
    Build the select of a resolved subquery with the tables as its model names
    them and placeholders for its ``OuterRef`` fields (see ``subquery_clause``).

    Example::

        # resolved Subquery of Book.objects.filter(author=OuterRef("id"), score=5)
        filtered_select(node=resolved, slot="ormar_p0")
        # -> SELECT books.id FROM books
        #    WHERE books.author = <OuterColumn id> AND books.score = :ormar_p0_s0_1

    :param node: resolved subquery
    :type node: Subquery
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :return: SQL select of one column
    :rtype: sqlalchemy.Select
    """
    queryset = node._queryset
    table = queryset.model.ormar_config.table
    binder = condition_binder(holder=node, slot=slot)
    select = sqlalchemy.select(table.c[node._column]).select_from(
        paths_joined(
            select_from=table,
            model=queryset.model,
            paths=[path for action in node.actions for path in action.path_actions()],
        )
    )
    filter_query = ormar.queryset.queries.FilterQuery
    token = outer_columns_var.set(node.outer_columns)
    try:
        select = filter_query(
            filter_clauses=queryset.filter_clauses, binder=binder
        ).apply(expr=select)
        return filter_query(
            filter_clauses=queryset.exclude_clauses, exclude=True, binder=binder
        ).apply(expr=select)
    finally:
        outer_columns_var.reset(token)


def operand_clauses(
    operands: Sequence[Any],
    columns: Mapping[str, "QueryAction"],
    slot: Optional[str],
    index: Iterator[int],
    inserted: Any = None,
    reference_type: Optional[TypeEngine] = None,
) -> tuple[dict[int, Any], dict[int, Optional[str]]]:
    """
    Build the expression operands of a function or ``Case`` and name its bound
    literals ``{slot}_{k}``, both in operand order. The literals are bound
    afterwards (see ``literal_bind``), typed after the first expression
    operand, which may come later. None and bools are not bound.

    :param operands: arguments or values, expressions and literals
    :type operands: Sequence[Any]
    :param columns: resolved field actions by field path
    :type columns: Mapping[str, QueryAction]
    :param slot: slot name of a statement template, if built for one
    :type slot: Optional[str]
    :param index: counter of the literals already named
    :type index: Iterator[int]
    :param inserted: columns of the inserted row of an upsert
    :type inserted: Any
    :param reference_type: type of the compared or written column
    :type reference_type: Optional[TypeEngine]
    :return: SQL of the expression operands and names of the literal ones,
        by position (None names without a slot)
    :rtype: tuple[dict[int, Any], dict[int, Optional[str]]]
    """
    expression_clauses: dict[int, Any] = {}
    literal_keys: dict[int, Optional[str]] = {}
    for position, operand in enumerate(operands):
        if isinstance(operand, Expression):
            expression_clauses[position] = expression_clause(
                node=operand,
                columns=columns,
                slot=slot,
                index=index,
                inserted=inserted,
                reference_type=reference_type,
            )
        elif not is_sql_constant(value=operand):
            literal_keys[position] = f"{slot}_{next(index)}" if slot else None
    return expression_clauses, literal_keys


def literal_bind(key: Optional[str], value: Any, compared_type: Any) -> BindParameter:
    """
    :param key: name of the parameter, None for an anonymous one
    :type key: Optional[str]
    :param value: literal operand
    :type value: Any
    :param compared_type: type the literal is bound with, None for the type
        of its own value
    :type compared_type: Any
    :return: bind parameter of a literal operand
    :rtype: BindParameter
    """
    return BindParameter(
        key=key,
        value=value,
        unique=key is None,
        _compared_to_operator=sql_operators.eq,
        _compared_to_type=compared_type,
    )


def json_path_clause(node: JsonPath, column: Any, key: Optional[str]) -> Any:
    """
    Build the SQL of a JSON path with SQLAlchemy's JSON index operations, a
    single key as ``->>`` on PostgreSQL, a longer path as ``#>>``, and
    ``JSON_EXTRACT`` (with ``JSON_UNQUOTE`` for strings on MySQL) elsewhere,
    each cast to the type of the path's cast, on SQLite also with SQLAlchemy
    2.0. A boolean is ``NULL`` for a missing key on MySQL too, where
    SQLAlchemy's ``as_boolean()`` reads it as false.

    The path is bound as one parameter named ``key`` like the literals of
    ``expression_clause``, so statement templates and the user variables of
    MySQL upserts bind it like any value; anonymous without a key.

    :param node: JSON path with a cast (see ``expression_columns``)
    :type node: JsonPath
    :param column: the JSON column in the aliased table of its join
    :type column: Any
    :param key: name of the bound path, None for an anonymous one
    :type key: Optional[str]
    :return: SQL of the cast value
    :rtype: Any
    """
    single = len(node._keys) == 1
    path_type = (
        (
            JSON.JSONIntIndexType
            if isinstance(node._keys[0], int)
            else JSON.JSONStrIndexType
        )
        if single
        else JSON.JSONPathType
    )
    path = BindParameter(
        key=key, value=node._index(), type_=path_type(), unique=key is None
    )
    element = BinaryExpression(
        left=column,
        right=path,
        operator=JSON_INDEX_OPERATORS[single],
        type_=column.type,
    )
    value = JSON_CASTS[cast(str, node._cast_name)](element)
    return DialectClause(
        default=value,
        sqlite=None
        if SQLITE_CASTS_JSON
        else sqlalchemy.cast(expression=value, type_=value.type),
        mysql=(
            sqlalchemy.case((element.is_not(other=None), value))
            if node._cast_name == "boolean"
            else None
        ),
    )
