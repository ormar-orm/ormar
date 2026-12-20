import datetime
import enum
import functools
import itertools
import weakref
from collections.abc import Coroutine, Iterable
from typing import TYPE_CHECKING, Any, Callable, Mapping, Optional, Sequence, cast

import sqlalchemy
from sqlalchemy import TextClause
from sqlalchemy.dialects import postgresql
from sqlalchemy.sql import operators as sql_operators
from sqlalchemy.sql.elements import BindParameter
from sqlalchemy.types import NullType

import ormar  # noqa: I100, I202
from ormar.databases.dialects import SQLITE_JSON_CONTAINS
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.query_action import QueryAction, join_paths
from ormar.queryset.actions.select_action import (
    SelectAction,
    expression_paths,
    resolve_expression,
)
from ormar.queryset.expressions import (
    Combined,
    Expression,
    F,
    Func,
    Function,
    Subquery,
    condition_params,
    expression_clause,
    expression_key,
    expression_literals,
    expression_params,
    fields_read,
    is_null_case,
    numbered_nodes,
    slot_literals,
)
from ormar.relations.querysetproxy import QuerysetProxy

if TYPE_CHECKING:  # pragma: nocover
    from ormar import ForeignKeyField, Model
    from ormar.fields import BaseField
    from ormar.queryset.templates import SlotBinder

FILTER_OPERATORS = {
    "exact": "__eq__",
    "ne": "__ne__",
    "iexact": "__eq__",
    "contains": "like",
    "icontains": "ilike",
    "startswith": "like",
    "istartswith": "ilike",
    "endswith": "like",
    "iendswith": "ilike",
    "isnull": "is_",
    "in": "in_",
    "not_in": "not_in",
    "range": "between",
    "regex": "regex",
    "iregex": "iregex",
    "contained_by": "contained_by",
    "gt": "__gt__",
    "gte": "__ge__",
    "lt": "__lt__",
    "lte": "__le__",
}
METHODS_TO_OPERATORS = {
    "__eq__": "exact",
    "__ne__": "ne",
    "__mod__": "contains",
    "__gt__": "gt",
    "__ge__": "gte",
    "__lt__": "lt",
    "__le__": "lte",
    "iexact": "iexact",
    "contains": "contains",
    "icontains": "icontains",
    "startswith": "startswith",
    "istartswith": "istartswith",
    "endswith": "endswith",
    "iendswith": "iendswith",
    "isnull": "isnull",
    "in": "in",
    "not_in": "not_in",
    "range": "range",
    "regex": "regex",
    "iregex": "iregex",
    "contained_by": "contained_by",
}
# SQLAlchemy operators of ormar's filter operator methods, used to type bound
# values exactly like a plain ``column <op> value`` comparison would.
COMPARISON_OPERATORS = {
    "__eq__": sql_operators.eq,
    "__ne__": sql_operators.ne,
    "like": sql_operators.like_op,
    "ilike": sql_operators.ilike_op,
    "in_": sql_operators.in_op,
    "not_in": sql_operators.not_in_op,
    "between": sql_operators.between_op,
    "regex": sql_operators.regexp_match_op,
    "iregex": sql_operators.regexp_match_op,
    "__gt__": sql_operators.gt,
    "__ge__": sql_operators.ge,
    "__lt__": sql_operators.lt,
    "__le__": sql_operators.le,
}
ESCAPE_CHARACTERS = ["%", "_"]
# escape character of plain string values, escaped in Python
VALUE_ESCAPE = "\\"
# escape character of expression values, escaped in SQL; unlike a backslash
# it is no escape character in MySQL string literals
EXPRESSION_ESCAPE = "!"
# operators taking an expression value; ``in`` takes a list and ``isnull`` a
# bool, so neither has an expression form
EXPRESSION_VALUE_OPERATORS = (
    "exact",
    "ne",
    "gt",
    "gte",
    "lt",
    "lte",
    "iexact",
    "contains",
    "icontains",
    "startswith",
    "istartswith",
    "endswith",
    "iendswith",
)
LIKE_OPERATORS = (
    "contains",
    "icontains",
    "startswith",
    "istartswith",
    "endswith",
    "iendswith",
)
# operators whose value is a list (or a queryset), each item converted like a
# single value
LIST_OPERATORS = ("in", "not_in")
# operators whose value is no value of the field: patterns and flags
PATTERN_OPERATORS = (*LIKE_OPERATORS, "isnull", "regex", "iregex")
# lookups of ``ormar.JSON`` fields by the filter operator naming them
JSON_LOOKUPS = ("contains", "contained_by")
# parts of dates, times and timestamps filtered like fields of their own
# (``published__year=2020``), by the types of the fields they are read from
CALENDAR_PARTS = ("year", "month", "day", "week_day", "iso_week_day")
CLOCK_PARTS = ("hour", "minute", "second")
DATE_PARTS = {
    datetime.date: CALENDAR_PARTS,
    datetime.datetime: (*CALENDAR_PARTS, *CLOCK_PARTS, "date"),
    datetime.time: CLOCK_PARTS,
}
# operators of ``year`` (and of ``date`` on a timestamp, ``exact`` only)
# written as bounds of the bare column, so an index on it can be used
BOUNDED_PART_OPERATORS = {
    "year": ("exact", "gt", "gte", "lt", "lte"),
    "date": ("exact",),
}
ALL_DATE_PARTS = frozenset(part for parts in DATE_PARTS.values() for part in parts)


def filter_value_of(field: Optional["BaseField"], value: Any) -> Any:
    """
    Convert a value a filter compares a field with into the value the
    field's column stores. It is the one conversion of every filter value
    (each item of an ``in`` list too, also in ``When`` conditions), so a
    model, a ``to_field`` key and an enum name all bind the stored value.

    Example::

        # Book.author -> Author, Author.country -> Country(to_field="iso"),
        # Book.kind = ormar.Enum(enum_class=Kind), Kind.ONE = 1
        fields = Book.ormar_config.model_fields
        filter_value_of(field=fields["author"], value=Author(id=1, name="Ann"))  # -> 1
        filter_value_of(
            field=Author.ormar_config.model_fields["country"],
            value=Country(id=5, iso="PL"),
        )  # -> "PL"
        filter_value_of(field=fields["kind"], value=1)  # -> Kind.ONE
        filter_value_of(field=fields["kind"], value="ONE")  # -> Kind.ONE
        filter_value_of(field=fields["kind"], value=3)  # -> 3 (no member)

    See ``value_converter``.

    :param field: filtered field, None when the path names no field
    :type field: Optional[BaseField]
    :param value: compared value
    :type value: Any
    :return: value to bind
    :rtype: Any
    """
    return value_converter(field=field)(value)


def value_converter(field: Optional["BaseField"]) -> Callable[[Any], Any]:
    """
    Pick the conversion of the values compared with a field, once per field:
    a foreign key replaces an ormar model by the value it stores for it, an
    enum field a member's stored form, name or value by the member (a raw
    int was bound as an integer, which PostgreSQL does not compare with a
    text enum), and any other field a model by its primary key.

    Example::

        fields = Book.ormar_config.model_fields
        value_converter(field=fields["title"])  # -> model_key
        value_converter(field=fields["author"])
        # -> partial(related_key, relation=fields["author"])
        value_converter(field=fields["kind"])(1)  # -> Kind.ONE

    :param field: filtered field, None when the path names no field
    :type field: Optional[BaseField]
    :return: conversion of one value
    :rtype: Callable[[Any], Any]
    """
    if (
        field is not None
        and field.is_relation
        and not field.virtual
        and not field.is_multi
    ):
        return functools.partial(related_key, relation=cast("ForeignKeyField", field))
    column_type = getattr(field, "column_type", None)
    enum_class = getattr(column_type, "enum_class", None)
    if enum_class is None:
        return model_key
    return functools.partial(
        enum_member,
        enum_class=enum_class,
        stored=getattr(column_type, "_object_lookup", {}),
    )


def model_key(value: Any) -> Any:
    """
    Replace an ormar model by its primary key and keep any other value. It
    converts values compared with a field that is no foreign key and no enum.

    Example::

        model_key(value=Author(id=1, name="Ann"))  # -> 1
        model_key(value="Ann")  # -> "Ann"

    :param value: compared value
    :type value: Any
    :return: the primary key of an ormar model, other values as given
    :rtype: Any
    """
    return value.pk if isinstance(value, ormar.Model) else value


def related_key(value: Any, relation: "ForeignKeyField") -> Any:
    """
    Replace an ormar model by the value a foreign key stores for it (its
    ``to_field`` column, the primary key by default) and keep any other
    value. It converts values compared with a foreign key.

    Example::

        # Author.country = ormar.ForeignKey(Country, to_field="iso")
        country = Author.ormar_config.model_fields["country"]
        related_key(value=Country(id=5, iso="PL"), relation=country)  # -> "PL"
        related_key(value="DE", relation=country)  # -> "DE"

    :param value: compared value
    :type value: Any
    :param relation: filtered foreign key
    :type relation: ForeignKeyField
    :return: the value the foreign key stores for an ormar model, other
        values as given
    :rtype: Any
    """
    if isinstance(value, ormar.Model):
        return relation.target_value_of(related=value)
    return value


def enum_member(
    value: Any, enum_class: type[enum.Enum], stored: Mapping[Any, Any]
) -> Any:
    """
    Turn a raw value of an enum field into the member, trying the form the
    column stores first (with ``store_values=True`` a stored value may equal
    another member's name), then the member name, then the member value. A
    value no member has is returned as given, so the database reports it.

    Example::

        # class Kind(enum.Enum): ONE = 1; TWO = 2
        enum_member(value="ONE", enum_class=Kind, stored={})  # -> Kind.ONE
        enum_member(value=1, enum_class=Kind, stored={})  # -> Kind.ONE
        enum_member(value=7, enum_class=Kind, stored={})  # -> 7

    :param value: compared value
    :type value: Any
    :param enum_class: enum of the field
    :type enum_class: type[enum.Enum]
    :param stored: members by the string the column stores for them
    :type stored: Mapping[Any, Any]
    :return: the member, values no member has as given
    :rtype: Any
    """
    if value is None or isinstance(value, enum_class):
        return value
    if isinstance(value, str):
        member = stored.get(value)
        if member is not None:
            return member
        if value in enum_class.__members__:
            return enum_class[value]
    try:
        return enum_class(value)
    except ValueError:
        return value


def has_like_wildcards(value: Any) -> bool:
    """
    :param value: filter value
    :type value: Any
    :return: whether the value is a string holding ``%`` or ``_``
    :rtype: bool
    """
    return isinstance(value, str) and any(
        character in value for character in ESCAPE_CHARACTERS
    )


def escape_like(value: str) -> str:
    """
    Escape the ``LIKE`` wildcards ``%`` and ``_`` with a backslash, matched
    by the ``ESCAPE '\\'`` clause ``comparison_clause`` adds.

    :param value: searched text
    :type value: str
    :return: text matching itself in ``LIKE``
    :rtype: str
    """
    for character in ESCAPE_CHARACTERS:
        value = value.replace(character, f"\\{character}")
    return value


def like_pattern(value: Any, operator: str) -> Any:
    """
    Wrap a searched text in ``%`` for a ``LIKE`` lookup. The text of an SQL
    expression is wrapped in SQL, concatenated with ``||`` (``concat()`` on
    MySQL)::

        like_pattern(value="ab", operator="icontains")  # -> "%ab%"
        like_pattern(value="ab", operator="startswith")  # -> "ab%"
        like_pattern(value=func.lower(name), operator="endswith")
        # -> '%' || lower(name)

    :param value: searched text or SQL text expression, already escaped
    :type value: Any
    :param operator: ``contains``, ``startswith`` or ``endswith`` lookup
    :type operator: str
    :return: ``LIKE`` pattern, a string or an SQL expression
    :rtype: Any
    """
    prefix = "%" if "start" not in operator else ""
    suffix = "%" if "end" not in operator else ""
    if isinstance(value, str):
        return f"{prefix}{value}{suffix}"
    wildcard = sql_string(text="%")
    if prefix:
        value = wildcard.concat(value)
    return value.concat(wildcard) if suffix else value


def sql_string(text: str) -> Any:
    """
    :param text: text without quotes
    :type text: str
    :return: the text as an SQL string literal written into the statement,
        not bound, so it takes no parameter of a statement template
    :rtype: Any
    """
    return sqlalchemy.literal_column(text=f"'{text}'", type_=sqlalchemy.String())


def escape_like_clause(value: Any) -> Any:
    """
    Escape the ``LIKE`` wildcards of an SQL expression's value in SQL, so it
    matches literally, with the ``ESCAPE '!'`` clause ``comparison_clause``
    adds. A value that is not text, or an enum, is cast to text first::

        escape_like_clause(value=func.lower(name))
        # -> replace(replace(replace(lower(name), '!', '!!'), '%', '!%'),
        #            '_', '!_')

    :param value: SQL expression
    :type value: Any
    :return: SQL text expression matching the value in ``LIKE``
    :rtype: Any
    """
    value = text_clause(value=value)
    for character in (EXPRESSION_ESCAPE, *ESCAPE_CHARACTERS):
        value = sqlalchemy.func.replace(
            value,
            sql_string(text=character),
            sql_string(text=f"{EXPRESSION_ESCAPE}{character}"),
            type_=sqlalchemy.String(),
        )
    return value


def text_clause(value: Any) -> Any:
    """
    Cast an SQL expression to text unless it already is text, so ``LIKE``,
    ``replace()`` and ``lower()`` can take it. Enums are cast too: a native
    PostgreSQL enum has no ``replace()`` or ``lower()``.

    Example::

        columns = Book.ormar_config.table.columns
        text_clause(value=columns.title)  # -> books.title
        text_clause(value=columns.score)  # -> CAST(books.score AS VARCHAR)
        text_clause(value=columns.kind)  # -> CAST(books.kind AS VARCHAR)

    :param value: SQL expression
    :type value: Any
    :return: the expression, cast to text if it is not text or is an enum
    :rtype: Any
    """
    # Enum subclasses String, but native enums (PostgreSQL) have no replace()
    # or lower()
    if not isinstance(value.type, sqlalchemy.String) or isinstance(
        value.type, sqlalchemy.Enum
    ):
        return sqlalchemy.cast(expression=value, type_=sqlalchemy.String())
    return value


def like_value_clause(value: Any, operator: str) -> Any:
    """
    Turn an SQL expression's value into the right side of a filter: for the
    ``LIKE`` lookups escaped (see ``escape_like_clause``) and wrapped in ``%``
    (see ``like_pattern``), for ``iexact`` cast to text (see ``text_clause``);
    for the other operators the value itself.

    Example::

        columns = Book.ormar_config.table.columns
        like_value_clause(value=columns.title, operator="exact")
        # -> books.title
        like_value_clause(value=columns.score, operator="iexact")
        # -> CAST(books.score AS VARCHAR)
        like_value_clause(value=columns.title, operator="startswith")
        # -> replace(replace(replace(books.title, '!', '!!'), '%', '!%'),
        #            '_', '!_') || '%'

    :param value: SQL expression
    :type value: Any
    :param operator: filter operator
    :type operator: str
    :return: right side of the condition
    :rtype: Any
    """
    if operator == "iexact":
        return text_clause(value=value)
    if operator not in LIKE_OPERATORS:
        return value
    value = escape_like_clause(value=value)
    return like_pattern(value=value, operator=operator)


def comparison_bind(
    key: Optional[str], value: Any, operator: str, compared_type: Any
) -> BindParameter:
    """
    Build the bind parameter of a compared value the way SQLAlchemy builds
    the one of ``column <op> value``: typed after ``compared_type`` (its bind
    processing for dates, JSON, enums and so on) and expanding for ``in``
    and ``not_in``, rendering one placeholder per item of the list given on
    each call (``range`` binds its ends with ``range_binds``).

    Example::

        score = Book.ormar_config.table.columns.score
        comparison_bind(
            key="ormar_p0", value=3, operator="gt", compared_type=score.type
        )
        # -> :ormar_p0, bound 3 as INTEGER
        comparison_bind(key=None, value=[1, 2], operator="in", compared_type=score.type)
        # -> anonymous expanding parameter, IN (?, ?) on each call

    :param key: name of the parameter, None for an anonymous one
    :type key: Optional[str]
    :param value: compared value
    :type value: Any
    :param operator: filter operator
    :type operator: str
    :param compared_type: type the value is compared to, None for the type of
        the value itself
    :type compared_type: Any
    :return: bind parameter
    :rtype: BindParameter
    """
    return BindParameter(
        key=key,
        value=value,
        unique=key is None,
        expanding=operator in LIST_OPERATORS,
        _compared_to_operator=COMPARISON_OPERATORS[FILTER_OPERATORS[operator]],
        _compared_to_type=compared_type,
    )


def range_binds(
    key: Optional[str], values: Sequence[Any], compared_type: Any
) -> list[Optional[BindParameter]]:
    """
    Bind the two ends of a range, named ``{key}_0`` and ``{key}_1``; an end
    given as None is left out (bounds of a date part, see
    ``FilterAction.range_ends``).

    Example::

        score_type = Book.ormar_config.table.columns.score.type
        range_binds(key="ormar_p0", values=(1, 5), compared_type=score_type)
        # -> [:ormar_p0_0 (1), :ormar_p0_1 (5)]
        range_binds(key="ormar_p0", values=(1, None), compared_type=score_type)
        # -> [:ormar_p0_0 (1), None]

    :param key: name of the action's slot, None for anonymous parameters
    :type key: Optional[str]
    :param values: lower and upper end
    :type values: Sequence[Any]
    :param compared_type: type the ends are compared to
    :type compared_type: Any
    :return: bind parameters of the ends, None for a missing end
    :rtype: list[Optional[BindParameter]]
    """
    return [
        None
        if value is None
        else comparison_bind(
            key=None if key is None else f"{key}_{index}",
            value=value,
            operator="gte",
            compared_type=compared_type,
        )
        for index, value in enumerate(values)
    ]


def comparison_clause(
    left: Any, operator: str, value: Any, escape: Optional[str]
) -> Any:
    """
    Compare an SQL expression with a value by a filter operator, the last
    step of every filter's SQL. ``isnull``, ``iexact`` and ``exists`` have
    their own SQL, the other operators call the column operator of
    ``FILTER_OPERATORS``.

    Example::

        columns = Book.ormar_config.table.columns
        comparison_clause(left=columns.score, operator="gt", value=3, escape=None)
        # -> books.score > :score_1
        comparison_clause(
            left=columns.score, operator="isnull", value=True, escape=None
        )
        # -> books.score IS NULL
        comparison_clause(
            left=columns.title, operator="contains", value="%ab%", escape=None
        )
        # -> books.title LIKE :title_1

    :param left: filtered column or expression
    :type left: Any
    :param operator: filter operator
    :type operator: str
    :param value: compared value or bind parameter; for ``isnull`` whether the
        expression is null; for ``exists`` (``left`` is a subquery) True
    :type value: Any
    :param escape: ``ESCAPE`` character of the ``LIKE`` wildcards in the
        value, None when nothing is escaped
    :type escape: Optional[str]
    :return: SQL condition
    :rtype: Any
    """
    if operator == "isnull":
        return left.is_(None) if value else left.isnot(None)
    if operator == "iexact":
        if value is None:
            return left.is_(None)
        return lower_clause(value=text_clause(value=left)) == lower_clause(
            value=text_clause(value=value)
        )
    if operator == "exists":
        return left.exists()
    if operator == "range":
        return left.between(*value)
    if operator in ("regex", "iregex"):
        return regex_clause(left=left, pattern=value, insensitive=operator == "iregex")
    clause = getattr(left, FILTER_OPERATORS[operator])(value)
    if escape is not None:
        clause.modifiers["escape"] = escape
    return clause


def regex_clause(left: Any, pattern: Any, insensitive: bool) -> Any:
    """
    Match a text expression with a regular expression, in the syntax of the
    database (POSIX on PostgreSQL, ICU on MySQL, Python's ``re`` on SQLite,
    whose ``regexp()`` SQLAlchemy registers on every connection). MySQL's
    ``REGEXP`` follows the collation, case-insensitive by default, so both
    lookups pass the match type.

    Example::

        regex_clause(left=books.c.title, pattern=bindparam("p"), insensitive=False)
        # PostgreSQL: books.title ~ :p
        # MySQL:      REGEXP_LIKE(books.title, :p, 'c')
        # SQLite:     books.title REGEXP :p
        regex_clause(left=books.c.title, pattern=bindparam("p"), insensitive=True)
        # PostgreSQL: books.title ~* :p
        # MySQL:      REGEXP_LIKE(books.title, :p, 'i')
        # SQLite:     books.title REGEXP ('(?i)' || :p)

    :param left: filtered expression
    :type left: Any
    :param pattern: bound pattern or SQL expression
    :type pattern: Any
    :param insensitive: ignore case
    :type insensitive: bool
    :return: SQL condition
    :rtype: Any
    """
    return ormar.queryset.expressions.DialectClause(
        default=left.regexp_match(pattern, flags="i" if insensitive else None),
        sqlite=(
            left.regexp_match(sql_string(text="(?i)").concat(pattern))
            if insensitive
            else None
        ),
        mysql=left.regexp_match(pattern, flags="i" if insensitive else "c"),
    )


def json_contains_clause(left: Any, value: Any, contained_by: bool) -> Any:
    """
    JSON containment of a JSON column and a bound JSON value, the SQL of
    ``contains`` and ``contained_by`` on an ``ormar.JSON`` field.

    Example::

        json_contains_clause(
            left=events.c.data, value=bindparam("v"), contained_by=False
        )
        # PostgreSQL: CAST(events.data AS JSONB) @> CAST(:v AS JSONB)
        # MySQL:      json_contains(events.data, :v)
        # SQLite:     ormar_json_contains(events.data, :v)
        json_contains_clause(
            left=events.c.data, value=bindparam("v"), contained_by=True
        )
        # the same with the two sides swapped:
        # PostgreSQL: CAST(:v AS JSONB) @> CAST(events.data AS JSONB)

    SQLite has no containment, ormar registers ``ormar_json_contains`` on its
    connections (see ``SqliteRules.prepare_connection``).

    :param left: filtered JSON column
    :type left: Any
    :param value: bound JSON value
    :type value: Any
    :param contained_by: the column is contained in the value
    :type contained_by: bool
    :return: SQL condition
    :rtype: Any
    """
    target, candidate = (value, left) if contained_by else (left, value)
    jsonb = postgresql.JSONB()
    return ormar.queryset.expressions.DialectClause(
        default=sqlalchemy.cast(expression=target, type_=jsonb).op(
            opstring="@>", return_type=sqlalchemy.Boolean()
        )(sqlalchemy.cast(expression=candidate, type_=jsonb)),
        sqlite=getattr(sqlalchemy.func, SQLITE_JSON_CONTAINS)(
            target, candidate, type_=sqlalchemy.Boolean()
        ),
        mysql=sqlalchemy.func.json_contains(
            target, candidate, type_=sqlalchemy.Boolean()
        ),
    )


def date_part_clause(column: Any, part: str) -> Any:
    """
    Read a part of a date, time or timestamp column as an integer, or for
    ``date`` the date of a timestamp, in the SQL of each database.

    Example::

        date_part_clause(column=events.c.at, part="year")
        # PostgreSQL, MySQL: EXTRACT(year FROM events.at)
        # SQLite: CAST(STRFTIME('%Y', events.at) AS INTEGER)
        date_part_clause(column=events.c.at, part="date")
        # PostgreSQL, MySQL: CAST(events.at AS DATE), SQLite: date(events.at)

    The parts::

        year, month, day, hour, minute
            EXTRACT(<part> FROM x), CAST(STRFTIME(...) AS INTEGER) on SQLite
        second       FLOOR(EXTRACT(second FROM x)) on PostgreSQL (it has a
                     fraction there)
        week_day     1 (Sunday) to 7 (Saturday): EXTRACT(dow FROM x) + 1,
                     DAYOFWEEK(x) on MySQL
        iso_week_day 1 (Monday) to 7 (Sunday): EXTRACT(isodow FROM x),
                     WEEKDAY(x) + 1 on MySQL, (STRFTIME('%w', x) + 6) % 7 + 1
                     on SQLite
        date         CAST(x AS DATE), DATE(x) on SQLite

    :param column: filtered column in the aliased table of its join
    :type column: Any
    :param part: name of the part (see ``DATE_PARTS``)
    :type part: str
    :return: SQL expression of the part
    :rtype: Any
    """
    dialect_clause = ormar.queryset.expressions.DialectClause
    if part == "date":
        return dialect_clause(
            default=sqlalchemy.cast(expression=column, type_=sqlalchemy.Date()),
            sqlite=sqlalchemy.func.date(column, type_=sqlalchemy.Date()),
        )
    if part == "iso_week_day":
        sunday_first = sqlalchemy.extract("dow", column)
        return dialect_clause(
            default=sqlalchemy.extract("isodow", column),
            sqlite=(sunday_first + 6) % 7 + 1,
            mysql=sqlalchemy.func.weekday(column, type_=sqlalchemy.Integer()) + 1,
        )
    if part == "week_day":
        return dialect_clause(
            default=sqlalchemy.extract("dow", column) + 1,
            mysql=sqlalchemy.func.dayofweek(column, type_=sqlalchemy.Integer()),
        )
    extracted = sqlalchemy.extract(part, column)
    if part == "second":
        return dialect_clause(
            default=sqlalchemy.func.floor(extracted, type_=sqlalchemy.Integer()),
            sqlite=extracted,
            mysql=extracted,
        )
    return extracted


def date_part_of(model: type["Model"], path: list[str]) -> Optional[str]:
    """
    Return the date part a filter path ends in, if its last part names one and
    the parts before it a date, time or timestamp field. A field named like
    a part (``year``) is not taken for one.

    Example::

        # Event.day = ormar.Date(), Event.tm = ormar.Time()
        date_part_of(model=Event, path=["day", "year"])  # -> "year"
        date_part_of(model=Book, path=["author", "year"])  # -> None
        date_part_of(model=Event, path=["name"])  # -> None
        date_part_of(model=Event, path=["tm", "year"])
        # raises QueryDefinitionError: 'year' is no part of the time field
        # 'tm', it has hour, minute, second

    :param model: model the path starts from
    :type model: type[Model]
    :param path: field path of the filter key
    :type path: list[str]
    :raises QueryDefinitionError: if the part is not one of the field's type
    :return: the part, None when the path names a field
    :rtype: Optional[str]
    """
    if len(path) < 2 or path[-1] not in ALL_DATE_PARTS:
        return None
    target = model
    for relation in path[:-2]:
        field = target.ormar_config.model_fields.get(relation)
        if field is None or not field.is_relation:
            return None
        target = field.to
    field = target.ormar_config.model_fields.get(path[-2])
    field_type = getattr(field, "__type__", None)
    if field is None or field.is_relation or field_type not in DATE_PARTS:
        return None
    if path[-1] not in DATE_PARTS[field_type]:
        raise QueryDefinitionError(
            f"'{path[-1]}' is no part of the {field_type.__name__} field "
            f"'{path[-2]}', it has {', '.join(DATE_PARTS[field_type])}"
        )
    return path[-1]


def lower_clause(value: Any) -> Any:
    """
    Wrap a text expression in SQL ``lower()``. ``iexact`` lowers both sides,
    ``lower(column) = lower(:value)``, so it can use an index on
    ``lower(column)``.

    Example::

        lower_clause(value=Book.ormar_config.table.columns.title)
        # -> lower(books.title)

    :param value: SQL expression or bind parameter of text
    :type value: Any
    :return: SQL ``lower()`` of the value
    :rtype: Any
    """
    return sqlalchemy.func.lower(value, type_=sqlalchemy.String())


def split_filter_key(key: str) -> tuple[str, list[str]]:
    """
    Split a filter key into its operator and the path of the filtered field.
    A trailing operator name is always the operator, so a field named like an
    operator is filtered with an explicit one::

        split_filter_key(key="album__name__ne")  # -> ("ne", ["album", "name"])
        split_filter_key(key="gt__exact")  # field gt -> ("exact", ["gt"])

    :param key: filter key
    :type key: str
    :raises QueryDefinitionError: if the key is only an operator
    :return: operator (``exact`` when none is given) and the field path parts
    :rtype: tuple[str, list[str]]
    """
    parts = key.split("__")
    if parts[-1] not in FILTER_OPERATORS:
        return "exact", parts
    if len(parts) == 1:
        raise QueryDefinitionError(
            f"Filter key '{key}' is an operator without a field, "
            f"filter a field named '{key}' with '{key}__exact'"
        )
    return parts[-1], parts[:-1]


def day_bounds(
    value: Any, date_part: str, field_type: type
) -> Optional[tuple[Any, Any]]:
    """
    Return the first day of a ``year`` (or the day of a ``date``) and the
    first day after it, as datetimes at midnight for a datetime field. A
    ``year`` or ``date`` filter compares the bare column with them, so an
    index on the column can be used.

    Example::

        day_bounds(value=2020, date_part="year", field_type=date)
        # -> (date(2020, 1, 1), date(2021, 1, 1))
        day_bounds(value=date(2020, 5, 3), date_part="date", field_type=datetime)
        # -> (datetime(2020, 5, 3, 0, 0), datetime(2020, 5, 4, 0, 0))
        day_bounds(value=9999, date_part="year", field_type=date)  # -> None

    :param value: compared year or date
    :type value: Any
    :param date_part: ``year`` or ``date``
    :type date_part: str
    :param field_type: python type of the field
    :type field_type: type
    :return: the bounds, None for a value that has none (no int or date, or
        a year or day at the end of the calendar), compared by the function
        form instead
    :rtype: Optional[tuple[Any, Any]]
    """
    try:
        if date_part == "year":
            if isinstance(value, bool) or not isinstance(value, (int, str)):
                return None
            start = datetime.date(int(value), 1, 1)
            end = datetime.date(int(value) + 1, 1, 1)
        else:
            if not isinstance(value, datetime.date):
                return None
            start = value.date() if isinstance(value, datetime.datetime) else value
            end = start + datetime.timedelta(days=1)
    except (ValueError, OverflowError):
        return None
    if field_type is datetime.datetime:
        return (
            datetime.datetime.combine(start, datetime.time.min),
            datetime.datetime.combine(end, datetime.time.min),
        )
    return start, end


class FilterAction(QueryAction):
    """
    Represents a single WHERE predicate on a queryset.

    Created for each ``key=value`` (or ``key__op=value``) passed to
    ``filter(...)`` / ``exclude(...)`` and to filtering shortcuts like
    ``get(...)`` / ``first(...)``.
    """

    # filter operator, ``exact`` when the key names none
    operator: str
    # the filter is JSON containment of an ``ormar.JSON`` field
    json_lookup: bool = False
    # part of a date, time or timestamp field the filter reads (see
    # ``date_part_of``), None to read the field
    date_part: Optional[str] = None

    def __init__(
        self,
        filter_str: str,
        value: Any,
        model_cls: type["Model"],
        upsert: bool = False,
    ) -> None:
        """
        :param filter_str: filter key, the field path and the operator
        :type filter_str: str
        :param value: filter value
        :type value: Any
        :param model_cls: queried model
        :type model_cls: type[Model]
        :param upsert: the filter is a ``When`` condition in ``update_values``
            of an upsert, where expressions may read ``Inserted`` fields
        :type upsert: bool
        """
        super().__init__(query_str=filter_str, model_cls=model_cls)
        self.expression_columns: dict[str, SelectAction] = {}
        self._bound_value: Any = None
        self._bound_ready = False
        if (
            self.field_name
            and self.filtered_field() is None
            and self.field_name not in self.table.columns
        ):
            raise QueryDefinitionError(
                f"'{self.field_name}' is no field of "
                f"{self.target_model.get_name(lower=False)}, named by the filter "
                f"'{filter_str}'"
            )
        # contains of a JSON field is JSON containment, not LIKE
        self.json_lookup = self.operator in JSON_LOOKUPS and self.filters_json()
        if self.json_lookup and (value is None or isinstance(value, Expression)):
            raise QueryDefinitionError(
                f"{self.query_str} takes a JSON value, not None or an "
                f"expression; filter missing values with __isnull"
            )
        if self.operator == "contained_by" and not self.json_lookup:
            raise QueryDefinitionError(
                f"{self.query_str}: contained_by is a lookup of ormar.JSON fields"
            )
        value = self.subquery_of(value=value)
        if self.operator in ("regex", "iregex") and value is None:
            raise QueryDefinitionError(
                f"{self.query_str} takes a pattern, not None: filter missing "
                f"values with __isnull"
            )
        if self.operator == "range" and not (
            isinstance(value, (list, tuple))
            and len(value) == 2
            and not any(item is None or isinstance(item, Expression) for item in value)
        ):
            raise QueryDefinitionError(
                f"{self.query_str} takes the two ends of the range, e.g. (1, 5), "
                f"neither None nor an expression, got {value!r}"
            )
        if isinstance(value, Subquery):
            if self.operator not in LIST_OPERATORS:
                raise QueryDefinitionError(
                    f"A queryset is compared by __in, not by '{self.operator}'"
                )
        elif isinstance(value, Expression):
            if self.operator not in EXPRESSION_VALUE_OPERATORS:
                raise QueryDefinitionError(
                    f"Expression values take comparison and like filters, not "
                    f"'{self.operator}': in takes a list of values or a "
                    f"queryset, isnull a bool"
                )
        elif self.operator in LIST_OPERATORS:
            if isinstance(value, (str, bytes)) or not isinstance(value, Iterable):
                raise QueryDefinitionError(
                    f"{filter_str} takes a list of values, got {value!r}"
                )
            # read once: a generator would be empty on the next read
            value = list(value)
        if isinstance(value, Expression):
            value, self.expression_columns = resolve_expression(
                node=value._node(), model=model_cls, upsert=upsert
            )
        self.filter_value = value
        self._escape_characters_in_clause()

    def subquery_of(self, value: Any) -> Any:
        """
        Turn a queryset value (also of a relation, ``author.books``) into the
        subquery reading it, selecting the column a foreign key references,
        or for other fields the column the queryset picks (see
        ``selected_column``). Other values are returned as given.

        Example::

            Book.objects.filter(author__in=Author.objects.filter(name="Ann"))
            # -> WHERE books.author IN (SELECT authors_1.id
            #    FROM authors AS authors_1 WHERE authors_1.name = ?)
            Book.objects.filter(title__in=Book.objects.fields("title"))
            # -> WHERE books.title IN (SELECT books_1.title
            #    FROM books AS books_1)

        :param value: filter value
        :type value: Any
        :raises QueryDefinitionError: for a coroutine (an awaited
            ``values_list()``), or a queryset of another model than the
            foreign key's or compared with a reverse or many to many relation
        :return: the subquery of a queryset, other values as given
        :rtype: Any
        """
        if isinstance(value, QuerysetProxy):
            value = value.queryset
        if not isinstance(value, ormar.QuerySet):
            if self.operator in LIST_OPERATORS and isinstance(value, Coroutine):
                value.close()
                raise QueryDefinitionError(
                    "A coroutine is no filter value: values() and values_list() "
                    "run their query, give __in the queryset narrowed by fields()"
                )
            return value
        # an expression filter compares no field
        field = self.filtered_field() if self.field_name else None
        if field is None or not field.is_relation:
            return Subquery(queryset=value)
        if field.virtual or field.is_multi:
            raise QueryDefinitionError(
                f"{self.query_str} compares a reverse or many to many relation "
                f"with a queryset: compare its key, e.g. "
                f"{self.field_name}__id__in=<queryset>"
            )
        relation = cast("ForeignKeyField", field)
        if value.model.ormar_config.table is not relation.to.ormar_config.table:
            raise QueryDefinitionError(
                f"{self.query_str} takes a queryset of "
                f"{relation.to.get_name(lower=False)}, got one of "
                f"{value.model.get_name(lower=False)}"
            )
        (pair,) = relation.link.pairs
        return Subquery(queryset=value, column=pair.target_column)

    def value_paths(self) -> list[QueryAction]:
        """
        :return: the fields an expression value reads, its ``When``
            conditions included, each resolving one relation path
        :rtype: list[QueryAction]
        """
        return expression_paths(node=self.filter_value, columns=self.expression_columns)

    def path_actions(self) -> list[QueryAction]:
        """
        :return: the action and the fields its expression reads, each resolving
            one relation path to a joined table
        :rtype: list[QueryAction]
        """
        return [self, *self.value_paths()]

    def fields_read(self) -> list[str]:
        """
        :return: the model's own fields the filter reads, the filtered field
            and the ``F`` fields of an expression value (see ``fields_read``)
        :rtype: list[str]
        """
        own = [] if self.related_parts else [self.field_name]
        return own + fields_read(node=self.filter_value)

    def update_select_related(self, select_related: list[str]) -> list[str]:
        """
        Add the joins of the filtered field and of the fields its expression
        reads (see ``QueryAction.update_select_related``).

        :param select_related: list of relation join strings
        :type select_related: list[str]
        :return: list of relation joins with implied joins from filter added
        :rtype: list[str]
        """
        return join_paths(
            select_related=super().update_select_related(select_related=select_related),
            paths=self.value_paths(),
        )

    def _split_value_into_parts(self, query_str: str) -> None:
        self.operator, path = split_filter_key(key=query_str)
        self.date_part = date_part_of(model=self.source_model, path=path)
        if self.date_part is not None:
            path = path[:-1]
        self.field_name = path[-1]
        self.related_parts = path[:-1]

    @property
    def filtered_column(self) -> Any:
        """
        Return the left side of the filter's condition: the filtered column,
        or the part of it a date part lookup reads.

        Example::

            FilterAction(filter_str="name", value="a", model_cls=Event)
            # .filtered_column -> events.name
            FilterAction(filter_str="at__hour", value=3, model_cls=Event)
            # .filtered_column -> EXTRACT(hour FROM events.at)
            #    (CAST(STRFTIME('%H', events.at) AS INTEGER) on SQLite)

        :return: the filtered column in the aliased table of its join, or the
            part of it a date part lookup reads (see ``date_part_clause``)
        :rtype: Any
        """
        if self.date_part is None:
            return self.aliased_column
        return date_part_clause(column=self.aliased_column, part=self.date_part)

    def compared_type(self) -> Any:
        """
        Return the SQL type a value is bound with, so it gets the right bind
        processing: the filtered column's, or the type of the date part.

        Example::

            FilterAction(filter_str="name", value="a", model_cls=Event)
            # .compared_type() -> VARCHAR(50)
            FilterAction(filter_str="at__hour", value=3, model_cls=Event)
            # .compared_type() -> INTEGER
            FilterAction(filter_str="at__date", value=date(2020, 5, 3), ...)
            # .compared_type() -> DATE

        :return: the type a value is bound with: the filtered column's, or
            for a date part an integer or (``date``) a date
        :rtype: Any
        """
        if self.date_part is None:
            return self.column.type
        if self.date_part == "date":
            return sqlalchemy.Date()
        return sqlalchemy.Integer()

    def _escape_characters_in_clause(self) -> None:
        """
        Prepare the value of a ``LIKE`` lookup when the action is created:
        escape the wildcards ``%`` and ``_`` with a backslash and wrap the
        text in ``%``. Other operators keep their value.

        An expression value is escaped and wrapped in ``%`` in SQL when the
        clause is built (see ``like_value_clause``), always with
        ``ESCAPE '!'``.

        Example::

            FilterAction(filter_str="title__icontains", value="50%_off", ...)
            # filter_value -> "%50\\%\\_off%", has_escaped_character -> True
            FilterAction(filter_str="title__startswith", value="ab", ...)
            # filter_value -> "ab%", has_escaped_character -> False
            FilterAction(filter_str="title", value="a%", ...)
            # filter_value -> "a%" (no LIKE lookup, nothing changes)

        :raises QueryDefinitionError: if contains or icontains is used with
            ormar model instance
        :return: None, sets ``filter_value`` and ``has_escaped_character``
        :rtype: None
        """
        self.has_escaped_character = False
        if self.operator not in LIKE_OPERATORS or self.json_lookup:
            return
        if isinstance(self.filter_value, ormar.Model):
            raise QueryDefinitionError(
                "You cannot use contains and icontains with instance of the Model"
            )
        if isinstance(self.filter_value, Expression):
            self.has_escaped_character = True
            return
        self.has_escaped_character = has_like_wildcards(value=self.filter_value)
        if self.has_escaped_character:
            self.filter_value = escape_like(value=self.filter_value)
        self.filter_value = like_pattern(
            value=self.filter_value, operator=self.operator
        )

    def escape_character(self) -> Optional[str]:
        """
        :return: ``ESCAPE`` character of the condition, ``!`` for expression
            values escaped in SQL, a backslash for strings escaped in Python,
            None when nothing is escaped
        :rtype: Optional[str]
        """
        if not self.has_escaped_character:
            return None
        if isinstance(self.filter_value, Expression):
            return EXPRESSION_ESCAPE
        return VALUE_ESCAPE

    def bound_value(self) -> Any:
        """
        Return the value bound to the query, converted like a value written
        to the filtered field (see ``filter_value_of``), each item of an
        ``in`` list on its own. ``LIKE`` patterns, ``isnull`` flags and
        expressions are returned as they are.

        Example::

            # ann = Author(id=1), bob = Author(id=2), Kind.ONE = 1
            Book.objects.filter(author=ann)  # binds 1
            Book.objects.filter(author__in=[ann, bob])  # binds [1, 2]
            Book.objects.filter(author__range=(ann, bob))  # binds (1, 2)
            Book.objects.filter(kind=1)  # binds Kind.ONE
            Book.objects.filter(kind__in=[1, "TWO"])  # binds [Kind.ONE, Kind.TWO]
            Book.objects.filter(score__in=[1, None])  # binds [1]
            Book.objects.filter(title__contains="ab")  # binds "%ab%"

        Computed once per action: the value is read by every call collecting
        the values of a cached template, and a list is converted once.

        :return: value to bind
        :rtype: Any
        """
        if self._bound_ready:
            return self._bound_value
        value = self.filter_value
        if self.operator not in PATTERN_OPERATORS and not isinstance(value, Expression):
            convert = value_converter(field=self.filtered_field())
            if self.operator == "range":
                value = tuple(convert(item) for item in value)
            elif self.operator not in LIST_OPERATORS:
                value = convert(value)
            elif None in value:
                # a NULL item matches no row in IN and no row at all in NOT IN
                value = [convert(item) for item in value if item is not None]
            elif convert is model_key:
                # the most common list, values of a plain field, is only
                # scanned for models by the types of its items, in C
                # (models in relation lists are weak proxies, ``ProxyType``)
                if any(
                    kind in weakref.ProxyTypes or issubclass(kind, ormar.Model)
                    for kind in set(map(type, value))
                ):
                    value = [model_key(item) for item in value]
            else:
                value = [convert(item) for item in value]
        self._bound_value, self._bound_ready = value, True
        return value

    def filtered_field(self) -> Optional["BaseField"]:
        """
        Return the field the filter compares, so ``bound_value`` converts the
        value for it. None when the name is a table column with no field.

        Example::

            FilterAction(filter_str="author__name", value="Ann", model_cls=Book)
            # .filtered_field() -> Author.ormar_config.model_fields["name"]

        :return: the filtered field, whose column the value is compared with
        :rtype: Optional[BaseField]
        """
        return self.target_model.ormar_config.model_fields.get(self.field_name)

    def filters_json(self) -> bool:
        """
        Tell whether the filter reads a whole ``ormar.JSON`` field, so
        ``contains`` means JSON containment instead of ``LIKE``.

        Example::

            FilterAction(filter_str="data__contains", value={"a": 1}, model_cls=Event)
            # .filters_json() -> True
            FilterAction(filter_str="name__contains", value="a", model_cls=Event)
            # .filters_json() -> False

        :return: whether the filter reads a whole ``ormar.JSON`` field, whose
            ``contains`` is JSON containment instead of ``LIKE``
        :rtype: bool
        """
        field = self.filtered_field()
        return (
            self.date_part is None
            and field is not None
            and isinstance(getattr(field, "column_type", None), sqlalchemy.JSON)
        )

    def binds_slot(self) -> bool:
        """
        Return whether the value is bound as a parameter: SQLAlchemy renders
        ``None`` (``IS NULL``), booleans and ``isnull`` checks into the SQL text.

        Only values that are bound can get a named slot in a statement
        template. The others stay in the SQL text and become part of the
        template's cache key instead (see ``templates.value_cache_key``)::

            filter(name="a")  # True  -> name = :ormar_p0
            filter(name=None)  # False -> name IS NULL

        :return: True when the value is sent as a bound parameter
        :rtype: bool
        """
        value = self.bound_value()
        return (
            self.operator != "isnull"
            and value is not None
            and not isinstance(value, bool)
        )

    def cache_key(self) -> tuple[Any, ...]:
        """
        Return the filtered side of the action for template cache keys (see
        ``templates.action_cache_key``): the field path and the table alias of
        its joined relation.

        :return: hashable key of the filtered side
        :rtype: tuple[Any, ...]
        """
        if self.date_part in BOUNDED_PART_OPERATORS:
            # bounds of the column or the function form, by the value
            return (self.query_str, self.table_prefix, self.range_ends() is None)
        return (self.query_str, self.table_prefix)

    def slot_params(self, slot: str) -> dict[str, Any]:
        """
        Return the values the action binds in a template, keyed like the
        parameters ``get_text_clause`` names for ``slot``. A cached template
        is run with these values instead of being built again.

        Example::

            # slot="ormar_p0"
            filter(name="a")  # -> {"ormar_p0": "a"}
            filter(score__lt=F("limit") + 1)  # -> {"ormar_p0_0": 1}
            filter(score__range=(1, 5))  # -> {"ormar_p0_0": 1, "ormar_p0_1": 5}
            filter(day__year__lt=2020)  # -> {"ormar_p0_1": date(2020, 1, 1)}
            filter(name=None)  # -> {}

        :param slot: slot name of the action
        :type slot: str
        :return: values by bind parameter name
        :rtype: dict[str, Any]
        """
        if not self.binds_slot():
            return {}
        ends = self.range_ends()
        if ends is not None:
            return {
                f"{slot}_{index}": end
                for index, end in enumerate(ends)
                if end is not None
            }
        return expression_params(value=self.bound_value(), slot=slot)

    def range_ends(self) -> Optional[tuple[Any, Any]]:
        """
        Return the ends a bound value is compared with: the two of ``range``,
        or the bounds of the bare column a ``year`` or ``date`` lookup is
        written as, so an index on the column can be used.

        Example::

            filter(score__range=(1, 5))  # -> (1, 5)
            filter(day__year=2020)  # -> (date(2020, 1, 1), date(2021, 1, 1))
            filter(day__year__lt=2020)  # -> (None, date(2020, 1, 1))
            filter(at__date=date(2020, 5, 3))
            # -> (datetime(2020, 5, 3, 0, 0), datetime(2020, 5, 4, 0, 0))
            filter(at__hour=3)  # -> None
            filter(day__year=F("id"))  # -> None, compared as EXTRACT(...)

        The lower end is inclusive, the upper exclusive for the bounds,
        inclusive for ``range``.

        :return: lower and upper end, None for a missing end; None when the
            value is no range
        :rtype: Optional[tuple[Any, Any]]
        """
        if self.operator == "range":
            return cast(tuple[Any, Any], self.bound_value())
        if self.operator not in BOUNDED_PART_OPERATORS.get(self.date_part or "", ()):
            return None
        value = self.bound_value()
        if isinstance(value, Expression):
            return None
        bounds = day_bounds(
            value=value,
            date_part=cast(str, self.date_part),
            field_type=cast("BaseField", self.filtered_field()).__type__,
        )
        if bounds is None:
            return None
        start, end = bounds
        return {
            "exact": (start, end),
            "gt": (end, None),
            "gte": (start, None),
            "lt": (None, start),
            "lte": (None, end),
        }[self.operator]

    def get_text_clause(
        self, binder: Optional["SlotBinder"] = None, inserted: Any = None
    ) -> TextClause:
        """
        Escapes characters if it's required.
        Substitutes values of the models if value is a ormar Model with its pk value.
        Compiles the clause.

        :param binder: names the bound value for statement templates
            (``= :ormar_p0`` instead of an anonymous parameter), if given
        :type binder: Optional[SlotBinder]
        :param inserted: columns of the inserted row of an upsert, read by
            ``Inserted`` fields of a ``When`` condition
        :type inserted: Any
        :return: complied and escaped clause
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        value = self.bound_value()
        if self.json_lookup:
            return json_contains_clause(
                left=self.aliased_column,
                # bound as a JSON document: JSON reads a string as a path
                value=BindParameter(
                    key=binder.slots[id(self)] if binder is not None else None,
                    value=value,
                    unique=binder is None,
                    type_=self.column.type,
                ),
                contained_by=self.operator == "contained_by",
            )
        filter_value = value
        if isinstance(value, Expression):
            filter_value = expression_clause(
                node=value,
                columns=self.expression_columns,
                slot=binder.slots[id(self)] if binder is not None else None,
                inserted=inserted,
                reference_type=self.compared_type(),
            )
            filter_value = like_value_clause(value=filter_value, operator=self.operator)
        elif self.binds_slot():
            ends = self.range_ends()
            if ends is not None and self.operator != "range":
                return self.bounds_clause(binder=binder, ends=ends)
            filter_value = (
                range_binds(
                    key=binder.slots[id(self)] if binder is not None else None,
                    values=value,
                    compared_type=self.compared_type(),
                )
                if ends is not None
                else binder.bind(action=self, value=value)
                if binder is not None
                else comparison_bind(
                    key=None,
                    value=value,
                    operator=self.operator,
                    compared_type=self.compared_type(),
                )
            )
        return comparison_clause(
            left=self.filtered_column,
            operator=self.operator,
            value=filter_value,
            escape=self.escape_character(),
        )

    def bounds_clause(
        self, binder: Optional["SlotBinder"], ends: tuple[Any, Any]
    ) -> Any:
        """
        Compare the bare column with the bounds of a ``year`` or ``date``
        lookup instead of the date part, so an index on the column is used.
        A missing end adds no comparison.

        Example::

            filter(day__year=2020)
            # -> events.day >= :p0 AND events.day < :p1
            #    (date(2020, 1, 1) and date(2021, 1, 1) bound)
            filter(day__year__lt=2020)  # -> events.day < :p1
            filter(at__date=date(2020, 5, 3))
            # -> events.at >= :p0 AND events.at < :p1

        :param binder: names the bound ends for statement templates, if given
        :type binder: Optional[SlotBinder]
        :param ends: lower (inclusive) and upper (exclusive) bound of the bare
            column, None for a missing one (see ``range_ends``)
        :type ends: tuple[Any, Any]
        :return: the column compared with its bounds
        :rtype: Any
        """
        lower, upper = range_binds(
            key=binder.slots[id(self)] if binder is not None else None,
            values=ends,
            # naive bounds, read in the session's time zone like the parts
            # (an aware type makes asyncpg read them in the client's)
            compared_type=(
                sqlalchemy.DateTime()
                if isinstance(self.column.type, sqlalchemy.DateTime)
                else self.column.type
            ),
        )
        column = self.aliased_column
        return sqlalchemy.and_(
            *([] if lower is None else [column >= lower]),
            *([] if upper is None else [column < upper]),
        )


class ExpressionFilterAction(FilterAction):
    """
    Filter whose filtered side is an expression instead of a field, created
    by the comparisons of ``Comparable``::

        filter(Func("lower", F("album__name")) == "malibu")
        # -> WHERE lower(albums.name) = :ormar_p0_0

    The fields the expression reads are joined like the fields of an
    expression value. In templates the literals of both sides share the
    ``{slot}_{k}`` names, the filtered side first.
    """

    def __init__(
        self,
        lhs: Expression,
        operator: str,
        value: Any,
        model_cls: type["Model"],
        upsert: bool = False,
    ) -> None:
        """
        :param lhs: filtered expression
        :type lhs: Expression
        :param operator: filter operator
        :type operator: str
        :param value: compared value, a literal or an expression
        :type value: Any
        :param model_cls: queried model
        :type model_cls: type[Model]
        :param upsert: the filter is a ``When`` condition in ``update_values``
            of an upsert, where expressions may read ``Inserted`` fields
        :type upsert: bool
        :raises QueryDefinitionError: if the expression reads a relation or a
            missing field, or an expression value is used with ``in`` or
            ``isnull``
        """
        super().__init__(
            filter_str=operator, value=value, model_cls=model_cls, upsert=upsert
        )
        self.lhs, self.lhs_columns = resolve_expression(
            node=lhs._node(),
            model=model_cls,
            upsert=upsert,
            first_branch=numbered_nodes(node=self.filter_value),
        )

    def _split_value_into_parts(self, query_str: str) -> None:
        """
        The action filters no field, its query string is the operator only.

        :param query_str: filter operator
        :type query_str: str
        """
        self.operator = query_str

    def _determine_filter_target_table(self) -> None:
        """The action has no own relation path, its fields resolve their own."""

    def filters_json(self) -> bool:
        """
        Expressions never filter a whole JSON field: ``contains`` of an
        expression is ``LIKE``, also of ``F("data")`` (a JSON path is read as
        a cast value).

        Example::

            ExpressionFilterAction(
                lhs=F("data"), operator="contains", value="a", model_cls=Event
            ).filters_json()  # -> False

        :return: False, ``contains`` of an expression is ``LIKE`` (a JSON path
            is read as a cast value)
        :rtype: bool
        """
        return False

    def filtered_field(self) -> Optional["BaseField"]:
        """
        Return the field a bare ``F("path")`` reads, so the value is converted
        like in a filter on that field; other expressions compare the value as
        given.

        Example::

            Book.objects.filter(F("kind") == 1)
            # -> Book.ormar_config.model_fields["kind"], binds Kind.ONE
            Book.objects.filter(F("author__name") == "Ann")
            # -> Author.ormar_config.model_fields["name"]
            Book.objects.filter(Func("lower", F("title")) == "ann")  # -> None

        :return: the field a bare ``F("path")`` reads, None for other
            expressions
        :rtype: Optional[BaseField]
        """
        if not isinstance(self.lhs, F):
            return None
        column = self.lhs_columns[self.lhs._path]
        return column.target_model.ormar_config.model_fields[column.field_name]

    def path_actions(self) -> list[QueryAction]:
        """
        :return: the fields both sides read, each resolving one relation path
            to a joined table
        :rtype: list[QueryAction]
        """
        return [
            *expression_paths(node=self.lhs, columns=self.lhs_columns),
            *self.value_paths(),
        ]

    def fields_read(self) -> list[str]:
        """
        :return: the model's own fields both sides read by ``F``
        :rtype: list[str]
        """
        return fields_read(node=self.lhs) + fields_read(node=self.filter_value)

    def update_select_related(self, select_related: list[str]) -> list[str]:
        """
        Add the joins of the fields both sides read.

        :param select_related: list of relation join strings
        :type select_related: list[str]
        :return: list of relation joins with implied joins from filter added
        :rtype: list[str]
        """
        return join_paths(select_related=select_related, paths=self.path_actions())

    def cache_key(self) -> tuple[Any, ...]:
        """
        :return: the shape of the filtered expression (see ``expression_key``)
            and, for a ``Case`` whose values are all None compared by ``in``,
            the type of the first listed value that is not None, which it is
            cast to (see
            ``null_case_type``)
        :rtype: tuple[Any, ...]
        """
        key = ("lhs", expression_key(node=self.lhs))
        if is_null_case(node=self.lhs) and self.operator == "in":
            return (*key, type(self.first_compared_value()))
        return key

    def first_compared_value(self) -> Any:
        """
        :return: the compared literal, for ``in`` the first listed one that is
            not None, None if there is none
        :rtype: Any
        """
        value = self.bound_value()
        listed = value if self.operator == "in" else [value]
        return next((item for item in listed if item is not None), None)

    def value_type(self, lhs_type: Any) -> Any:
        """
        Return the type a literal value is bound with: the type of the
        filtered expression, unless that type comes from a ``Func`` without
        ``type_``, whose result type is only guessed from its first argument
        (``Func("upper", F("uid")) == "AB"`` and
        ``Coalesce(Func("upper", F("uid")), F("name")) == "AB"`` bind a
        string, not a UUID). The type comes from the left operand of
        arithmetic and the first expression argument of ``Greatest``,
        ``Least`` and ``Coalesce``.

        :param lhs_type: SQL type of the filtered expression
        :type lhs_type: Any
        :return: type to compare the value to, None for the value's own type
        :rtype: Any
        """
        node: Any = self.lhs
        while isinstance(node, (Combined, Function)) and not isinstance(node, Func):
            node = (
                node._left
                if isinstance(node, Combined)
                else next(
                    argument
                    for argument in node._arguments
                    if isinstance(argument, Expression)
                )
            )
        if isinstance(node, Func) and node._type is None:
            return None
        return lhs_type

    def slot_params(self, slot: str) -> dict[str, Any]:
        """
        Return the literals of the filtered expression, then the value or the
        literals of an expression value, named in the order
        ``get_text_clause`` builds them, and the values of the ``When``
        conditions of both sides.

        :param slot: slot name of the action
        :type slot: str
        :return: values by bind parameter name
        :rtype: dict[str, Any]
        """
        literals = expression_literals(node=self.lhs)
        value = self.bound_value()
        if isinstance(value, Expression):
            literals += expression_literals(node=value)
        elif self.binds_slot():
            literals.append(value)
        return {
            **slot_literals(literals=literals, slot=slot),
            **condition_params(node=self.lhs, slot=slot),
            **condition_params(node=value, slot=slot),
        }

    def null_case_type(self, inserted: Any) -> Any:
        """
        Return the type a filtered ``Case`` whose values are all None is cast
        to, as PostgreSQL reads an untyped ``NULL`` as text: the type of the
        compared value, None when compared with None or by ``isnull``.

        :param inserted: columns of the inserted row of an upsert
        :type inserted: Any
        :raises QueryDefinitionError: if the type of the compared value is not
            known
        :return: type of the compared value
        :rtype: Any
        """
        value = self.bound_value()
        if isinstance(value, Expression):
            value_type = expression_clause(
                node=value,
                columns=self.expression_columns,
                slot=None,
                inserted=inserted,
            ).type
        else:
            compared = self.first_compared_value()
            if self.operator == "isnull" or compared is None:
                return None
            value_type = sqlalchemy.literal(value=compared).type
        if isinstance(value_type, NullType):
            raise QueryDefinitionError(
                "A Case() whose values are all None is compared with a value of "
                "unknown type: give a branch a value of the compared type"
            )
        return value_type

    def get_text_clause(
        self, binder: Optional["SlotBinder"] = None, inserted: Any = None
    ) -> TextClause:
        """
        Build the filtered expression and the value with one counter of
        literals, then compare them.

        :param binder: names the bound literals for statement templates, if
            given
        :type binder: Optional[SlotBinder]
        :param inserted: columns of the inserted row of an upsert, read by
            ``Inserted`` fields of a ``When`` condition
        :type inserted: Any
        :return: the condition
        :rtype: TextClause
        """
        slot = binder.slots[id(self)] if binder is not None else None
        index = itertools.count()
        lhs_clause = expression_clause(
            node=self.lhs,
            columns=self.lhs_columns,
            slot=slot,
            index=index,
            inserted=inserted,
            reference_type=(
                self.null_case_type(inserted=inserted)
                if is_null_case(node=self.lhs)
                else None
            ),
        )
        value = self.bound_value()
        filter_value = value
        if isinstance(value, Expression):
            filter_value = expression_clause(
                node=value,
                columns=self.expression_columns,
                slot=slot,
                index=index,
                inserted=inserted,
                reference_type=lhs_clause.type,
            )
            filter_value = like_value_clause(value=filter_value, operator=self.operator)
        elif self.binds_slot():
            filter_value = comparison_bind(
                key=f"{slot}_{next(index)}" if slot is not None else None,
                value=value,
                operator=self.operator,
                compared_type=self.value_type(lhs_type=lhs_clause.type),
            )
        return comparison_clause(
            left=lhs_clause,
            operator=self.operator,
            value=filter_value,
            escape=self.escape_character(),
        )


class KeyInFilterAction(FilterAction):
    """
    ``pk__in`` filter on a composite primary key, compiled to one row-value
    ``IN`` over the key columns::

        filter(pk__in=[(1, 7), (2, 8)])
        # -> WHERE (orders.tenant_id, orders.number) IN ((1, 7), (2, 8))

    The values are bound as one expanding parameter, so every list length
    shares one statement. With ``columns`` the action compares other columns
    of the table, e.g. the columns of a foreign key stored in several columns
    (``anchor`` names the field the columns belong to)::

        filter(order__in=[(1, 7)])
        # -> WHERE (lines.ord_tenant, lines.ord_no) IN ((1, 7))
    """

    def __init__(
        self,
        *,
        prefix: str,
        values: list[tuple[Any, ...]],
        model_cls: type["Model"],
        anchor: Optional[str] = None,
        columns: Optional[tuple[str, ...]] = None,
    ) -> None:
        """
        :param prefix: relation path to the filtered model, ``""`` or ending in
            ``__``
        :type prefix: str
        :param values: key values as tuples of parts in key order
        :type values: list[tuple[Any, ...]]
        :param model_cls: queried model
        :type model_cls: type[Model]
        """
        self.columns = columns
        if anchor is None:
            target_key = model_cls.ormar_config.pk
            for part in prefix.split("__")[:-1]:
                target_key = target_key.owner.ormar_config.model_fields[
                    part
                ].to.ormar_config.pk
            anchor = target_key.fields[0]
        super().__init__(
            filter_str=f"{prefix}{anchor}__{self.key_operator()}",
            value=values,
            model_cls=model_cls,
        )
        key_name = "pk" if columns is None else "__".join(columns)
        self.query_str = f"{prefix}{key_name}__{self.key_operator()}"

    @staticmethod
    def key_operator() -> str:
        """
        :return: lookup operator of the action
        :rtype: str
        """
        return "in"

    def key_columns(self) -> list[sqlalchemy.Column]:
        """
        :return: columns of the key, aliased to the table prefix of the filter
        :rtype: list[sqlalchemy.Column]
        """
        names = self.columns or tuple(
            column.name for column in self.target_model.ormar_config.pk.columns()
        )
        return [self.aliased_table.c[name] for name in names]

    def get_text_clause(
        self, binder: Optional["SlotBinder"] = None, inserted: Any = None
    ) -> TextClause:
        """
        :param binder: names the bound values for statement templates, if given
        :type binder: Optional[SlotBinder]
        :param inserted: columns of the inserted row of an upsert (unused)
        :type inserted: Any
        :return: row-value ``IN`` over the key columns
        :rtype: TextClause
        """
        columns = self.key_columns()
        value: Any = self.filter_value
        if binder is not None:
            value = binder.bind_key_in(
                action=self,
                value=value,
                column_types=[column.type for column in columns],
            )
        return cast(TextClause, sqlalchemy.tuple_(*columns).in_(value))


class KeyNullFilterAction(KeyInFilterAction):
    """
    ``isnull`` filter on a foreign key stored in several columns: a relation
    with any column null references no row, so it counts as missing::

        filter(order__isnull=True)
        # -> WHERE lines.ord_tenant IS NULL OR lines.ord_no IS NULL
    """

    @staticmethod
    def key_operator() -> str:
        """
        :return: lookup operator of the action
        :rtype: str
        """
        return "isnull"

    def get_text_clause(
        self, binder: Optional["SlotBinder"] = None, inserted: Any = None
    ) -> TextClause:
        """
        :param binder: slot binder of a statement template (unused, nothing is
            bound)
        :type binder: Optional[SlotBinder]
        :param inserted: columns of the inserted row of an upsert (unused)
        :type inserted: Any
        :return: the null checks of the key columns
        :rtype: TextClause
        """
        columns = self.key_columns()
        if self.filter_value:
            return cast(
                TextClause, sqlalchemy.or_(*(column.is_(None) for column in columns))
            )
        return cast(
            TextClause, sqlalchemy.and_(*(column.isnot(None) for column in columns))
        )
