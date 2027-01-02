import itertools
import json
import uuid
from types import NoneType
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Iterable,
    Iterator,
    Optional,
    cast,
)

import sqlalchemy
from pydantic import BaseModel, Json
from sqlalchemy import TextClause
from sqlalchemy.dialects import postgresql
from sqlalchemy.sql import operators as sql_operators
from sqlalchemy.sql.elements import BindParameter
from sqlalchemy.types import NullType

import ormar  # noqa: I100, I202
from ormar.databases.json_containment import SQLITE_JSON_CONTAINS
from ormar.exceptions import QueryDefinitionError
from ormar.fields.base import BaseField, holds_model
from ormar.queryset.actions.date_parts import DATE_PART_NAMES, DatePart, date_part_of
from ormar.queryset.actions.query_action import QueryAction, join_paths
from ormar.queryset.actions.select_action import (
    SelectAction,
    expression_paths,
    resolve_expression,
)
from ormar.queryset.expressions import (
    Combined,
    DialectClause,
    Expression,
    F,
    Func,
    Function,
    Subquery,
    bindable_types,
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

if TYPE_CHECKING:  # pragma: nocover
    from ormar import ForeignKeyField, Model
    from ormar.queryset.templates import SlotBinder

FILTER_OPERATORS = {
    "exact": "__eq__",
    "ne": "__ne__",
    "iexact": "ilike",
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
# operators taking an expression value; the others take a list, the ends of a
# range, a pattern or a bool, so they have no expression form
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
# operators whose value is a list of values of the field
LIST_OPERATORS = frozenset(("in", "not_in"))
# operators whose value holds several values of the field
MULTIPLE_OPERATORS = LIST_OPERATORS | {"range"}
LIKE_OPERATORS = (
    "contains",
    "icontains",
    "startswith",
    "istartswith",
    "endswith",
    "iendswith",
)
# operators matching the text with a regular expression
REGEX_OPERATORS = frozenset(("regex", "iregex"))
# operators comparing the text the column stores, so a raw value is no value
# of the field and only a model is replaced
TEXT_OPERATORS = REGEX_OPERATORS.union(LIKE_OPERATORS, ("iexact",))
# operators checked against the field they follow: a filter may have named a
# field of a related model before the operator existed
CHECKED_OPERATORS = REGEX_OPERATORS | {"not_in", "range", "contained_by"}
# JSON containment by the lookup naming it on an ``ormar.JSON`` field
JSON_OPERATORS = {"contains": "json_contains", "contained_by": "json_contained_by"}
# operators whose value is a whole JSON document
DOCUMENT_OPERATORS = frozenset(JSON_OPERATORS.values())


def reject_iterator(value: Any) -> None:
    """
    Refuse an iterator in a JSON document, which a ``json_serializer`` may take:
    it can be read once, and the document is written by each query.

    Example::

        reject_iterator(value=iter([1]))  # raises TypeError
        reject_iterator(value={1, 2})  # -> None, left to the serializer

    :param value: value in the document the standard encoder does not know
    :type value: Any
    :raises TypeError: if the value is an iterator
    """
    if isinstance(value, Iterator):
        raise TypeError(f"{type(value).__name__} can be read only once")


# refuses NaN and infinity, which JSON has no numbers for; what only the serializer
# of the database takes is left to it
FINITE_ENCODER = json.JSONEncoder(
    allow_nan=False, skipkeys=True, default=reject_iterator
)
# stands for the field of a filtered expression, which is no field of a model
PLAIN_FIELD = BaseField()


def listed_values(name: str, value: Any) -> list:
    """
    Return the values of an ``in`` or ``not_in`` filter as a new list, so a
    generator is read once and the filter keeps the values it was given.

    Example::

        listed_values(name="id__in", value={1: "a", 2: "b"}.keys())  # -> [1, 2]
        listed_values(name="id__in", value=5)  # QueryDefinitionError
        listed_values(name="name__in", value="abc")  # QueryDefinitionError

    :param name: filter key, for the error message
    :type name: str
    :param value: value of the filter
    :type value: Any
    :raises QueryDefinitionError: if the value is not a collection of values: a
        text, a model and None are single values
    :return: the values
    :rtype: list
    """
    single = isinstance(value, (str, bytes, BaseModel))
    if single or not isinstance(value, Iterable):
        raise QueryDefinitionError(f"{name} takes a list of values, got {value!r}")
    return list(value)


def missing_value_error(name: str) -> QueryDefinitionError:
    """
    Build the error of a missing value in a ``not_in`` list or a range.

    Example::

        missing_value_error(name="score__not_in")
        # -> score__not_in takes no None and no model without a key: ...

    :param name: filter key
    :type name: str
    :return: error to raise
    :rtype: QueryDefinitionError
    """
    return QueryDefinitionError(
        f"{name} takes no None and no model without a key: compared with NULL it "
        f"matches no row, filter missing values with __isnull"
    )


def excluded_values(name: str, value: Any) -> list:
    """
    Return the values of a ``not_in`` filter as a new list.

    Example::

        excluded_values(name="score__not_in", value={1, 2})  # -> [1, 2]
        excluded_values(name="score__not_in", value=[1, None])
        # QueryDefinitionError

    :param name: filter key, for the error message
    :type name: str
    :param value: value of the filter
    :type value: Any
    :raises QueryDefinitionError: if the value is not a collection of values or
        holds None
    :return: the values
    :rtype: list
    """
    values = listed_values(name=name, value=value)
    if NoneType in bindable_types(values=values):
        raise missing_value_error(name=name)
    return values


def range_ends(name: str, value: Any) -> tuple[Any, Any]:
    """
    Return the two ends of a ``range`` filter.

    Example::

        range_ends(name="score__range", value=[1, 5])  # -> (1, 5)
        range_ends(name="score__range", value=(1, None))  # QueryDefinitionError
        range_ends(name="score__range", value=5)  # QueryDefinitionError

    :param name: filter key, for the error message
    :type name: str
    :param value: value of the filter
    :type value: Any
    :raises QueryDefinitionError: if the value is no list or tuple of two values
        to bind
    :return: lower and upper end
    :rtype: tuple[Any, Any]
    """
    pair = isinstance(value, (list, tuple)) and len(value) == 2
    if not pair or NoneType in bindable_types(values=value):
        raise QueryDefinitionError(
            f"{name} takes the two ends of the range, e.g. (1, 5), got {value!r}"
        )
    return value[0], value[1]


def regex_pattern(name: str, value: Any) -> str:
    """
    Return the pattern of a ``regex`` or ``iregex`` filter.

    Example::

        regex_pattern(name="title__regex", value="^The")  # -> "^The"
        regex_pattern(name="title__regex", value=None)  # QueryDefinitionError

    :param name: filter key, for the error message
    :type name: str
    :param value: value of the filter
    :type value: Any
    :raises QueryDefinitionError: if the value is not a string
    :return: the pattern
    :rtype: str
    """
    if not isinstance(value, str):
        raise QueryDefinitionError(
            f"{name} takes a regular expression as a string, got {value!r}"
        )
    return value


def holds_text(field: BaseField) -> bool:
    """
    Tells if the column of a field holds text a regular expression can read. A
    foreign key holds what the field it references does.

    Example::

        holds_text(field=Book.ormar_config.model_fields["title"])  # -> True
        holds_text(field=Book.ormar_config.model_fields["score"])  # -> False

    :param field: filtered field or date part
    :type field: BaseField
    :return: whether it is text; an encrypted field holds none
    :rtype: bool
    """
    if field.is_relation and field.kind.holds_columns:
        field = cast("ForeignKeyField", field).target_field()
    readable = field.__type__ in (str, uuid.UUID) and not field.encrypt_secret
    return readable or field is PLAIN_FIELD


def json_document(name: str, value: Any) -> Any:
    """
    Return the value of a JSON containment filter.

    Example::

        json_document(name="info__contains", value={"year": 1990})
        # -> {"year": 1990}
        json_document(name="info__contains", value=None)  # QueryDefinitionError

    :param name: filter key, for the error message
    :type name: str
    :param value: value of the filter
    :type value: Any
    :raises QueryDefinitionError: if the value is None, which does not tell a
        missing value from a JSON null, or a model
    :return: the value
    :rtype: Any
    """
    if value is None or isinstance(value, BaseModel):
        raise QueryDefinitionError(
            f"{name} takes a JSON value: a dict, a list, a text, a number or a bool, "
            f"got {value!r}; filter missing values with __isnull"
        )
    return value


# readers of the values of operators that take no single value of the field
VALUE_READERS: dict[str, Callable[..., Any]] = {
    "in": listed_values,
    "not_in": excluded_values,
    "range": range_ends,
    "regex": regex_pattern,
    "iregex": regex_pattern,
    "json_contains": json_document,
    "json_contained_by": json_document,
}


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
    # Enum subclasses String, but native enums (PostgreSQL) have no replace()
    if not isinstance(value.type, sqlalchemy.String) or isinstance(
        value.type, sqlalchemy.Enum
    ):
        value = sqlalchemy.cast(expression=value, type_=sqlalchemy.String())
    for character in (EXPRESSION_ESCAPE, *ESCAPE_CHARACTERS):
        value = sqlalchemy.func.replace(
            value,
            sql_string(text=character),
            sql_string(text=f"{EXPRESSION_ESCAPE}{character}"),
            type_=sqlalchemy.String(),
        )
    return value


def like_value_clause(value: Any, operator: str) -> Any:
    """
    Turn an SQL expression's value into the right side of a filter: for
    ``iexact`` and the ``LIKE`` lookups escaped (see ``escape_like_clause``),
    the lookups also wrapped in ``%`` (see ``like_pattern``); for the other
    operators the value itself.

    :param value: SQL expression
    :type value: Any
    :param operator: filter operator
    :type operator: str
    :return: right side of the condition
    :rtype: Any
    """
    if operator != "iexact" and operator not in LIKE_OPERATORS:
        return value
    value = escape_like_clause(value=value)
    if operator == "iexact":
        return value
    return like_pattern(value=value, operator=operator)


def comparison_bind(
    key: Optional[str], value: Any, operator: str, compared_type: Any
) -> BindParameter:
    """
    Build the bind parameter of a compared value the way SQLAlchemy builds
    the one of ``column <op> value``: typed after ``compared_type`` (its bind
    processing for dates, JSON, enums and so on) and expanding for ``in`` and
    ``not_in``, rendering one placeholder per item of the list given on each
    call. A JSON document is bound as JSON whatever its type in Python is, a text
    would be bound as a string.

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
    if operator in DOCUMENT_OPERATORS:
        return BindParameter(
            key=key, value=value, unique=key is None, type_=compared_type
        )
    return BindParameter(
        key=key,
        value=value,
        unique=key is None,
        expanding=operator in LIST_OPERATORS,
        _compared_to_operator=COMPARISON_OPERATORS[FILTER_OPERATORS[operator]],
        _compared_to_type=compared_type,
    )


def regex_clause(left: Any, value: Any) -> Any:
    """
    Match a text with a regular expression, in the syntax of the database.
    ``REGEXP`` of MySQL follows the collation, case-insensitive by default, so
    the match type is passed.

    Example::

        regex_clause(left=books.c.title, value=bindparam("p"))
        # PostgreSQL: books.title ~ :p
        # MySQL:      REGEXP_LIKE(books.title, :p, 'c')
        # SQLite:     books.title REGEXP :p

    :param left: filtered expression
    :type left: Any
    :param value: pattern or its bind parameter
    :type value: Any
    :return: SQL condition
    :rtype: Any
    """
    return DialectClause(
        default=left.regexp_match(value), mysql=left.regexp_match(value, flags="c")
    )


def iregex_clause(left: Any, value: Any) -> Any:
    """
    Match a text with a regular expression ignoring case. SQLite matches with
    Python's ``re``, which takes the flag in the pattern.

    Example::

        iregex_clause(left=books.c.title, value=bindparam("p"))
        # PostgreSQL: books.title ~* :p
        # MySQL:      REGEXP_LIKE(books.title, :p, 'i')
        # SQLite:     books.title REGEXP '(?i)' || :p

    :param left: filtered expression
    :type left: Any
    :param value: pattern or its bind parameter
    :type value: Any
    :return: SQL condition
    :rtype: Any
    """
    return DialectClause(
        default=left.regexp_match(value, flags="i"),
        sqlite=left.regexp_match(sql_string(text="(?i)").concat(value)),
    )


def json_contains_clause(left: Any, value: Any) -> Any:
    """
    Tell if a JSON value contains another one. SQLite calls the function ormar
    registers on its connections (see ``SqliteRules.prepare_connection``).

    Example::

        json_contains_clause(left=albums.c.info, value=bindparam("v", type_=JSON()))
        # PostgreSQL: CAST(albums.info AS JSONB) @> CAST(:v AS JSONB)
        # MySQL:      json_contains(albums.info, :v)
        # SQLite:     ormar_json_contains(albums.info, :v)

    :param left: JSON column or value searched in
    :type left: Any
    :param value: JSON column or value searched for
    :type value: Any
    :return: SQL condition
    :rtype: Any
    """
    jsonb, boolean = postgresql.JSONB(), sqlalchemy.Boolean()
    contains = getattr(sqlalchemy.func, SQLITE_JSON_CONTAINS)
    return DialectClause(
        default=sqlalchemy.cast(expression=left, type_=jsonb).contains(
            sqlalchemy.cast(expression=value, type_=jsonb)
        ),
        sqlite=contains(left, value, type_=boolean),
        mysql=sqlalchemy.func.json_contains(left, value, type_=boolean),
    )


# builders of conditions that are no ``column <op> value`` of SQLAlchemy
CLAUSE_BUILDERS: dict[str, Callable[..., Any]] = {
    "isnull": lambda left, value: left.is_(None) if value else left.isnot(None),
    "exists": lambda left, value: left.exists(),
    "regex": regex_clause,
    "iregex": iregex_clause,
    "json_contains": json_contains_clause,
    "json_contained_by": lambda left, value: json_contains_clause(
        left=value, value=left
    ),
}


def comparison_clause(
    left: Any, operator: str, value: Any, escape: Optional[str]
) -> Any:
    """
    Compare an SQL expression with a value by a filter operator, the last
    step of every filter's SQL. The operators of ``CLAUSE_BUILDERS`` have their
    own SQL, the others call the column operator of ``FILTER_OPERATORS``.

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
    if operator in CLAUSE_BUILDERS:
        return CLAUSE_BUILDERS[operator](left=left, value=value)
    clause = getattr(left, FILTER_OPERATORS[operator])(value)
    if escape is not None:
        clause.modifiers["escape"] = escape
    return clause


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


class FilterAction(QueryAction):
    """
    Represents a single WHERE predicate on a queryset.

    Created for each ``key=value`` (or ``key__op=value``) passed to
    ``filter(...)`` / ``exclude(...)`` and to filtering shortcuts like
    ``get(...)`` / ``first(...)``.
    """

    # filter operator, ``exact`` when the key names none
    operator: str
    # part of a date, time or timestamp the filter reads, None for the field
    date_part: Optional[DatePart] = None
    # bounds of the column the filter of a date part is written as, by operator
    part_bounds: Optional[dict[str, Any]] = None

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
        if self.date_part is not None or self.operator in CHECKED_OPERATORS:
            self.check_operator()
        if self.operator in JSON_OPERATORS:
            self.operator = self.json_operator()
        self.expression_columns: dict[str, SelectAction] = {}
        self._bound_value: Any = None
        self._bound_once = False
        if isinstance(value, Expression):
            value, self.expression_columns = resolve_expression(
                node=self.compared_expression(value=value),
                model=model_cls,
                upsert=upsert,
            )
        elif self.operator in VALUE_READERS:
            value = VALUE_READERS[self.operator](name=filter_str, value=value)
            if self.operator in DOCUMENT_OPERATORS:
                self.check_document(value=value)
        self.filter_value = value
        self._escape_characters_in_clause()
        if self.date_part is not None:
            self.part_bounds = self.date_part.column_bounds(
                operator=self.operator, value=self.bound_value()
            )

    def check_operator(self) -> None:
        """
        Check that the operator fits the field it follows.

        Example::

            # Rule has a field named regex, Hit.rule = ormar.ForeignKey(Rule)
            Hit.objects.filter(rule__regex="a")  # QueryDefinitionError
            Book.objects.filter(score__regex="1")  # QueryDefinitionError
            Book.objects.filter(published__year__contains="20")
            # QueryDefinitionError
            Book.objects.filter(title__contained_by=["a"])  # QueryDefinitionError

        :raises QueryDefinitionError: if the related model has a field of the
            operator's name, a text is compared with a field that holds none, or
            JSON containment with a field that is no ``ormar.JSON`` field
        """
        field = self.filtered_field()
        if field.is_relation and self.operator in field.to.ormar_config.model_fields:
            raise QueryDefinitionError(
                f"{self.query_str} ends with an operator and {field.to.__name__} has "
                f"a field named '{self.operator}': filter the field with "
                f"{self.query_str}__exact, or the relation by its key, e.g. "
                f"{self.field_name}__pk__{self.operator}"
            )
        if self.operator in TEXT_OPERATORS and not holds_text(field=field):
            raise QueryDefinitionError(
                f"{self.query_str}: '{self.operator}' compares text, the field holds "
                f"none the database can read"
            )
        if self.operator == "contained_by" and field.__type__ is not Json:
            raise QueryDefinitionError(
                f"{self.query_str}: 'contained_by' compares ormar.JSON fields only"
            )

    def json_operator(self) -> str:
        """
        Return the operator the lookup of ``JSON_OPERATORS`` means for the field:
        ``contains`` is JSON containment for an ``ormar.JSON`` field and ``LIKE``
        for the others.

        Example::

            FilterAction(filter_str="info__contains", value={"a": 1}, model_cls=Album)
            # -> "json_contains"
            FilterAction(filter_str="name__contains", value="a", model_cls=Album)
            # -> "contains"

        :raises QueryDefinitionError: if the field is encrypted
        :return: filter operator
        :rtype: str
        """
        field = self.filtered_field()
        if field.__type__ is not Json:
            return self.operator
        if field.encrypt_secret:
            raise QueryDefinitionError(
                f"{self.query_str}: '{self.field_name}' is encrypted, the database "
                f"cannot read its JSON"
            )
        return JSON_OPERATORS[self.operator]

    def check_document(self, value: Any) -> None:
        """
        Check that the value of a JSON containment filter can be written as JSON.

        Example::

            Album.objects.filter(info__contains={"tags": {"live"}})
            # QueryDefinitionError, a set is no JSON value
            Album.objects.filter(info__contains=[float("nan")])
            # QueryDefinitionError

        :param value: value of the filter
        :type value: Any
        :raises QueryDefinitionError: if the value holds NaN or infinity, or
            something the JSON serializer of the database does not take
        """
        try:
            FINITE_ENCODER.encode(value)
            self.target_model.ormar_config.database.json_serializer(value)
        except (TypeError, ValueError, RecursionError) as error:
            raise QueryDefinitionError(
                f"{self.query_str} takes a JSON value: {error}"
            ) from error

    def compared_expression(self, value: Expression) -> Any:
        """
        Check that the operator takes the expression and return the node to
        resolve: for a subquery the one selecting the column the filtered field
        is compared with (see ``Subquery.selecting``).

        Example::

            Book.objects.filter(score__gt=F("pages"))  # -> F("pages")
            Book.objects.filter(author__in=Author.objects)  # -> Subquery
            Book.objects.filter(author=Author.objects)  # QueryDefinitionError
            Book.objects.filter(score__in=F("pages"))  # QueryDefinitionError

        :param value: expression value of the filter
        :type value: Expression
        :raises QueryDefinitionError: if the operator takes no such expression
        :return: expression node to resolve
        :rtype: Any
        """
        if isinstance(value, Subquery):
            if self.operator not in LIST_OPERATORS:
                raise QueryDefinitionError(
                    f"A queryset is compared by __in and __not_in, not by "
                    f"'{self.query_str}'"
                )
            return value.selecting(relation=self.compared_relation())
        if self.operator not in EXPRESSION_VALUE_OPERATORS:
            raise QueryDefinitionError(
                f"Expression values take comparison and like filters, not "
                f"'{self.query_str}': in takes a list of values or a "
                f"queryset, so does not_in, range two values, regex and iregex a "
                f"string, isnull a bool, contains and contained_by of an ormar.JSON "
                f"field a JSON value"
            )
        return value._node()

    def compared_relation(self) -> Optional["ForeignKeyField"]:
        """
        Return the foreign key a subquery is compared with.

        Example::

            Book.objects.filter(author__in=Author.objects)  # -> Book.author
            Book.objects.filter(title__in=Book.objects.fields("title"))  # -> None
            Author.objects.filter(books__in=Book.objects)  # QueryDefinitionError

        :raises QueryDefinitionError: for a reverse or many to many relation
        :return: the filtered foreign key, None for another field
        :rtype: Optional[ForeignKeyField]
        """
        field = self.filtered_field()
        if not field.is_relation:
            return None
        if not field.kind.holds_columns:
            raise QueryDefinitionError(
                f"{self.query_str} compares a reverse or many to many relation "
                f"with a queryset: compare its key, e.g. "
                f"{self.field_name}__id__in=<queryset>"
            )
        return cast("ForeignKeyField", field)

    def compared_nodes(self) -> tuple[Any, ...]:
        """
        Return the expressions and values the filter compares, read to find
        what they hold (subqueries, aggregates, ``OuterRef`` fields).

        Example::

            Book.objects.filter(score__gt=F("pages"))  # -> (F("pages"),)
            Book.objects.filter(F("score") > 1)  # -> (F("score"), 1)

        :return: the value, for a filtered expression both sides
        :rtype: tuple[Any, ...]
        """
        return (self.filter_value,)

    def value_paths(self) -> list[QueryAction]:
        """
        :return: the fields an expression value reads, its ``When``
            conditions included, each resolving one relation path
        :rtype: list[QueryAction]
        """
        if not isinstance(self.filter_value, Expression):
            return []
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
        if path[-1] in DATE_PART_NAMES and len(path) > 1:
            self.date_part = date_part_of(model=self.source_model, path=path)
            if self.date_part is not None:
                path = path[:-1]
        self.field_name = path[-1]
        self.related_parts = path[:-1]

    def _escape_characters_in_clause(self) -> None:
        """
        Escapes the special characters ["%", "_"] if needed.
        Adds `%` for `like` queries.

        ``iexact`` is compiled to ``ilike`` too, so its value is escaped the
        same way, but it is not wrapped in ``%``::

            filter(name__iexact="a_c")  # matches "A_C", not "abc"

        An expression value is escaped and wrapped in ``%`` in SQL when the
        clause is built (see ``like_value_clause``), always with
        ``ESCAPE '!'``.

        :raises QueryDefinitionError: if contains or icontains is used with
        ormar model instance
        """
        self.has_escaped_character = False
        if self.operator != "iexact" and self.operator not in LIKE_OPERATORS:
            return
        if self.operator in LIKE_OPERATORS and isinstance(
            self.filter_value, ormar.Model
        ):
            raise QueryDefinitionError(
                "You cannot use contains and icontains with instance of the Model"
            )
        if isinstance(self.filter_value, Expression):
            self.has_escaped_character = True
            return
        self.has_escaped_character = has_like_wildcards(value=self.filter_value)
        if self.has_escaped_character:
            self.filter_value = escape_like(value=self.filter_value)
        if self.operator in LIKE_OPERATORS:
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
        Return the value bound to the query, converted by the filtered field
        (see ``BaseField.filter_value``), each item of a list and each end of a
        range on its own. Expressions, ``isnull`` flags and the text of
        ``iexact``, ``LIKE`` and regular expression lookups are returned as
        they are.

        Example::

            # ann = Author(id=1), bob = Author(id=2), Kind.ONE = 1
            Book.objects.filter(author=ann)  # binds 1
            Book.objects.filter(author__in=[ann, bob])  # binds [1, 2]
            Book.objects.filter(score__range=(1, 5))  # binds (1, 5)
            Book.objects.filter(kind=1)  # binds Kind.ONE
            Book.objects.filter(kind__in=[1, "TWO"])  # binds [Kind.ONE, Kind.TWO]
            Book.objects.filter(title__contains="ab")  # binds "%ab%"

        The value is read several times per query, so it is converted once,
        unless it is or holds a model: a queryset run again binds the key the
        model has then, e.g. once it was saved.

        :return: value to bind
        :rtype: Any
        """
        if self._bound_once:
            return self._bound_value
        value = self.converted_value()
        if value is self.filter_value or not self.compares_model():
            self._bound_value, self._bound_once = value, True
        return value

    def converted_value(self) -> Any:
        """
        :raises QueryDefinitionError: if a ``not_in`` list or a range holds a
            model without a key
        :return: the value converted by the filtered field, see ``bound_value``
        :rtype: Any
        """
        if self.binds_as_given():
            return self.filter_value
        field = self.filtered_field()
        if self.operator not in MULTIPLE_OPERATORS:
            return field.filter_value(value=self.filter_value)
        values = field.filter_values(values=self.filter_value)
        if self.operator != "in" and None in values:
            raise missing_value_error(name=self.query_str)
        return values

    def compares_model(self) -> bool:
        """
        :return: whether the value is a model or holds one, whose key may change
            until the query runs again
        :rtype: bool
        """
        if self.operator in MULTIPLE_OPERATORS:
            return holds_model(values=self.filter_value)
        return isinstance(self.filter_value, ormar.Model)

    def binds_as_given(self) -> bool:
        """
        Tells if the value is no value of the filtered field: an expression, an
        ``isnull`` flag or the text of an ``iexact``, ``LIKE`` or regular
        expression lookup.

        :return: whether the value needs no conversion
        :rtype: bool
        """
        if self.operator in TEXT_OPERATORS:
            return not self.compares_model()
        return self.operator == "isnull" or isinstance(self.filter_value, Expression)

    def filtered_field(self) -> BaseField:
        """
        Return the field the filter compares, which converts the value. The
        filter may name it by its column.

        Example::

            FilterAction(filter_str="author__name", value="Ann", model_cls=Book)
            # .filtered_field() -> Author.ormar_config.model_fields["name"]
            FilterAction(filter_str="at__hour", value=3, model_cls=Event)
            # .filtered_field() -> DatePart "hour"

        :return: the filtered field or the part of it, ``PLAIN_FIELD`` for a
            column that belongs to no single field
        :rtype: BaseField
        """
        if self.date_part is not None:
            return self.date_part
        fields = self.target_model.ormar_config.model_fields
        if self.field_name in fields:
            return fields[self.field_name]
        name = self.target_model.get_column_name_from_alias(self.field_name)
        return fields.get(name, PLAIN_FIELD)

    @property
    def filtered_column(self) -> Any:
        """
        Return the left side of the condition.

        Example::

            FilterAction(filter_str="name", value="a", model_cls=Event)
            # .filtered_column -> events.name
            FilterAction(filter_str="at__hour", value=3, model_cls=Event)
            # .filtered_column -> EXTRACT(hour FROM events.at)

        :return: the filtered column in the aliased table of its join, or the
            date part read from it; as text for a regular expression, so the
            pattern is not converted like a value of the column
        :rtype: Any
        """
        column = self.aliased_column
        if self.date_part is not None:
            column = self.date_part.clause(column=column)
        if self.operator in REGEX_OPERATORS:
            return sqlalchemy.type_coerce(column, sqlalchemy.String())
        return column

    @property
    def compared_type(self) -> Any:
        """
        :return: SQL type a value is bound with: of the filtered column or date
            part, text for a regular expression
        :rtype: Any
        """
        if self.operator in REGEX_OPERATORS:
            return sqlalchemy.String()
        if self.date_part is None:
            return self.column.type
        return self.date_part.column_type

    def bounds(self) -> Optional[dict[str, Any]]:
        """
        Return the bounds the filter is written as: the ends of a range or the
        bounds of a date part (see ``DatePart.column_bounds``).

        Example::

            filter(score__range=(1, 5))  # -> {"gte": 1, "lte": 5}
            filter(day__year=2020)
            # -> {"gte": date(2020, 1, 1), "lt": date(2021, 1, 1)}
            filter(day__month=5)  # -> None

        :return: bounds by operator, None for other filters
        :rtype: Optional[dict[str, Any]]
        """
        if self.operator != "range":
            return self.part_bounds
        low, high = self.bound_value()
        return {"gte": low, "lte": high}

    def binds_slot(self) -> bool:
        """
        Return whether the value is bound as a parameter: SQLAlchemy renders
        ``None`` (``IS NULL``), booleans and ``isnull`` checks into the SQL text.

        Only values that are bound can get a named slot in a statement
        template. The others stay in the SQL text and become part of the
        template's cache key instead (see ``templates.value_cache_key``)::

            filter(name="a")  # True  -> name = :ormar_p0
            filter(name=None)  # False -> name IS NULL
            filter(info__contains=True)  # True -> a JSON document

        :return: True when the value is sent as a bound parameter
        :rtype: bool
        """
        if self.operator in DOCUMENT_OPERATORS:
            return True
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
        its joined relation. A date part is compared itself or by bounds of the
        column, depending on the value (see ``part_bounds``).

        :return: hashable key of the filtered side
        :rtype: tuple[Any, ...]
        """
        if self.date_part is None:
            return (self.query_str, self.table_prefix)
        return (self.query_str, self.table_prefix, self.part_bounds is None)

    def slot_params(self, slot: str) -> dict[str, Any]:
        """
        Return the values the action binds in a template, keyed like the
        parameters ``get_text_clause`` names for ``slot``::

            filter(name="a")  # -> {"ormar_p0": "a"}
            filter(score__lt=F("limit") + 1)  # -> {"ormar_p0_0": 1}
            filter(score__range=(1, 5))  # -> {"ormar_p0_0": 1, "ormar_p0_1": 5}
            filter(day__year__lt=2020)  # -> {"ormar_p0_0": date(2020, 1, 1)}
            filter(name=None)  # -> {}

        :param slot: slot name of the action
        :type slot: str
        :return: values by bind parameter name
        :rtype: dict[str, Any]
        """
        if not self.binds_slot():
            return {}
        bounds = self.bounds()
        if bounds is not None:
            return slot_literals(literals=bounds.values(), slot=slot)
        return expression_params(value=self.bound_value(), slot=slot)

    def bound_clause(self, value: Any, binder: Optional["SlotBinder"]) -> Any:
        """
        Return the bound value as the right side of the condition. Without a
        binder SQLAlchemy binds a plain value itself, except for a JSON document,
        which is put into SQL functions and needs its parameter.

        Example::

            # filter(info__contains={"year": 1990})
            action.bound_clause(value={"year": 1990}, binder=None)  # -> :param_1
            # filter(name="ann")
            action.bound_clause(value="ann", binder=None)  # -> "ann"

        :param value: compared value
        :type value: Any
        :param binder: names the bound value for statement templates, if given
        :type binder: Optional[SlotBinder]
        :return: bind parameter or the plain value
        :rtype: Any
        """
        if binder is not None:
            return binder.bind(action=self, value=value)
        if self.operator not in DOCUMENT_OPERATORS:
            return value
        return comparison_bind(
            key=None,
            value=value,
            operator=self.operator,
            compared_type=self.compared_type,
        )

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
        bounds = self.bounds()
        if bounds is not None:
            return self.bounds_clause(binder=binder, bounds=bounds)
        value = self.bound_value()
        filter_value = value
        if isinstance(value, Expression):
            filter_value = expression_clause(
                node=value,
                columns=self.expression_columns,
                slot=binder.slots[id(self)] if binder is not None else None,
                inserted=inserted,
                reference_type=self.compared_type,
            )
            filter_value = like_value_clause(value=filter_value, operator=self.operator)
        elif self.binds_slot():
            filter_value = self.bound_clause(value=value, binder=binder)
        return comparison_clause(
            left=self.filtered_column,
            operator=self.operator,
            value=filter_value,
            escape=self.escape_character(),
        )

    def bounds_clause(
        self, binder: Optional["SlotBinder"], bounds: dict[str, Any]
    ) -> Any:
        """
        Compare the column with the ends of a range, or the bare column with the
        bounds of a date part. These are bound without a time zone: PostgreSQL
        reads them in the time zone of the session, like the parts, while
        asyncpg would read them in the one of the client.

        Example::

            filter(score__range=(1, 5))
            # -> events.score >= :ormar_p0_0 AND events.score <= :ormar_p0_1
            filter(day__year=2020)
            # -> events.day >= :ormar_p0_0 AND events.day < :ormar_p0_1
            filter(day__year__lt=2020)  # -> events.day < :ormar_p0_0

        :param binder: names the bounds for statement templates, if given
        :type binder: Optional[SlotBinder]
        :param bounds: bounds by operator (see ``bounds``)
        :type bounds: dict[str, Any]
        :return: the column compared with its bounds
        :rtype: Any
        """
        slot = binder.slots[id(self)] if binder is not None else None
        if self.part_bounds is None:
            left, bounds_type = self.filtered_column, self.compared_type
        else:
            left, bounds_type = self.aliased_column, None
        return sqlalchemy.and_(
            *(
                comparison_clause(
                    left=left,
                    operator=operator,
                    value=comparison_bind(
                        key=f"{slot}_{index}" if slot is not None else None,
                        value=bound,
                        operator=operator,
                        compared_type=bounds_type,
                    ),
                    escape=None,
                )
                for index, (operator, bound) in enumerate(bounds.items())
            )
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

    def filtered_field(self) -> BaseField:
        """
        Return the field a bare ``F("path")`` reads, so the value is converted
        like in a filter on that field.

        Example::

            Book.objects.filter(F("kind") == 1)
            # -> Book.ormar_config.model_fields["kind"], binds Kind.ONE
            Book.objects.filter(F("author__name") == "Ann")
            # -> Author.ormar_config.model_fields["name"]
            Book.objects.filter(Func("lower", F("title")) == "ann")
            # -> PLAIN_FIELD

        :return: the field a bare ``F("path")`` reads, ``PLAIN_FIELD`` for
            other expressions
        :rtype: BaseField
        """
        if not isinstance(self.lhs, F):
            return PLAIN_FIELD
        column = self.lhs_columns[self.lhs._path]
        return column.target_model.ormar_config.model_fields[column.field_name]

    def check_operator(self) -> None:
        """An expression is no field, its value is compared as given."""

    def json_operator(self) -> str:
        """
        :return: the lookup itself, ``contains`` of an expression is ``LIKE``, also
            of a bare ``F("info")``
        :rtype: str
        """
        return self.operator

    def compared_relation(self) -> None:
        """An expression is no foreign key, a subquery selects what it gives."""

    def compared_nodes(self) -> tuple[Any, ...]:
        """
        :return: the filtered expression and the value
        :rtype: tuple[Any, ...]
        """
        return (self.lhs, self.filter_value)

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
            and, for a ``Case`` whose values are all None compared with a list,
            the type of the first listed value that is not None, which it is
            cast to (see ``null_case_type``)
        :rtype: tuple[Any, ...]
        """
        key = ("lhs", expression_key(node=self.lhs))
        if is_null_case(node=self.lhs) and self.operator in LIST_OPERATORS:
            return (*key, type(self.first_compared_value()))
        return key

    def first_compared_value(self) -> Any:
        """
        :return: the compared literal, for a list the first listed one that is
            not None, None if there is none
        :rtype: Any
        """
        value = self.bound_value()
        listed = value if self.operator in LIST_OPERATORS else [value]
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

    def filtered_field(self) -> BaseField:
        """
        :return: ``PLAIN_FIELD``, as the values are keys of several columns,
            split and converted before
        :rtype: BaseField
        """
        return PLAIN_FIELD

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
