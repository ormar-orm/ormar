import enum
import itertools
from typing import TYPE_CHECKING, Any, Optional, cast

import sqlalchemy
from sqlalchemy import TextClause
from sqlalchemy.sql import operators as sql_operators
from sqlalchemy.sql.elements import BindParameter
from sqlalchemy.types import NullType

import ormar  # noqa: I100, I202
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
    Func,
    Function,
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
    "iexact": "__eq__",
    "contains": "like",
    "icontains": "ilike",
    "startswith": "like",
    "istartswith": "ilike",
    "endswith": "like",
    "iendswith": "ilike",
    "isnull": "is_",
    "in": "in_",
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
}
# SQLAlchemy operators of ormar's filter operator methods, used to type bound
# values exactly like a plain ``column <op> value`` comparison would.
COMPARISON_OPERATORS = {
    "__eq__": sql_operators.eq,
    "__ne__": sql_operators.ne,
    "like": sql_operators.like_op,
    "ilike": sql_operators.ilike_op,
    "in_": sql_operators.in_op,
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
    if not isinstance(value.type, sqlalchemy.String) or isinstance(
        value.type, sqlalchemy.Enum
    ):
        return sqlalchemy.cast(expression=value, type_=sqlalchemy.String())
    return value


def like_value_clause(value: Any, operator: str) -> Any:
    """
    Turn an SQL expression's value into the right side of a filter: for the
    ``LIKE`` lookups escaped (see ``escape_like_clause``) and wrapped in ``%``
    (see ``like_pattern``), for the other operators the value itself.

    Example::

        columns = Book.ormar_config.table.columns
        like_value_clause(value=columns.title, operator="exact")
        # -> books.title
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
    if operator not in LIKE_OPERATORS:
        return value
    value = escape_like_clause(value=value)
    return like_pattern(value=value, operator=operator)


def binds_enum_text(value: Any, operator: str, compared_type: Any) -> bool:
    """
    Tells if the value is the text ``iexact`` compares an enum column with. It
    is bound as text, as a PostgreSQL enum type takes only its exact labels.

    Example::

        enum_type = Book.ormar_config.table.columns.kind.type
        binds_enum_text(value="Poem", operator="iexact", compared_type=enum_type)
        # -> True
        binds_enum_text(value=Kind.POEM, operator="iexact", compared_type=enum_type)
        # -> False, the column type knows the text stored for a member

    :param value: compared value
    :type value: Any
    :param operator: filter operator
    :type operator: str
    :param compared_type: type the value is compared to
    :type compared_type: Any
    :return: whether the value is bound as text instead of an enum
    :rtype: bool
    """
    return (
        operator == "iexact"
        and isinstance(compared_type, sqlalchemy.Enum)
        and isinstance(value, str)
        and not isinstance(value, enum.Enum)
    )


def comparison_bind(
    key: Optional[str], value: Any, operator: str, compared_type: Any
) -> BindParameter:
    """
    Build the bind parameter of a compared value the way SQLAlchemy builds
    the one of ``column <op> value``: typed after ``compared_type`` (its bind
    processing for dates, JSON, enums and so on) and expanding for ``in``,
    rendering one placeholder per item of the list given on each call.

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
    if binds_enum_text(value=value, operator=operator, compared_type=compared_type):
        compared_type = sqlalchemy.String()
    return BindParameter(
        key=key,
        value=value,
        unique=key is None,
        expanding=operator == "in",
        _compared_to_operator=COMPARISON_OPERATORS[FILTER_OPERATORS[operator]],
        _compared_to_type=compared_type,
    )


def comparison_clause(
    left: Any, operator: str, value: Any, escape: Optional[str]
) -> Any:
    """
    Compare an SQL expression with a value by a filter operator.

    :param left: filtered column or expression
    :type left: Any
    :param operator: filter operator
    :type operator: str
    :param value: compared value or bind parameter; for ``isnull`` whether the
        expression is null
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
    clause = getattr(left, FILTER_OPERATORS[operator])(value)
    if escape is not None:
        clause.modifiers["escape"] = escape
    return clause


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


class FilterAction(QueryAction):
    """
    Represents a single WHERE predicate on a queryset.

    Created for each ``key=value`` (or ``key__op=value``) passed to
    ``filter(...)`` / ``exclude(...)`` and to filtering shortcuts like
    ``get(...)`` / ``first(...)``.
    """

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
        if isinstance(value, Expression):
            if self.operator not in EXPRESSION_VALUE_OPERATORS:
                raise QueryDefinitionError(
                    f"Expression values take comparison and like filters, not "
                    f"'{self.operator}': in takes a list of values, isnull a bool"
                )
            value, self.expression_columns = resolve_expression(
                node=value._node(), model=model_cls, upsert=upsert
            )
        self.filter_value = value
        self._escape_characters_in_clause()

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
        self.field_name = path[-1]
        self.related_parts = path[:-1]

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
        if self.operator not in LIKE_OPERATORS:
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
        Return the value bound to the query: an ormar Model is replaced by its
        value it is referenced by (its primary key or the foreign key's
        ``to_field``), so ``filter(author=author)`` binds ``author.pk``.

        ``filter_value`` itself is left untouched, so the action can be read
        again on every call to collect the value for a cached template.

        :return: value to bind
        :rtype: Any
        """
        if isinstance(self.filter_value, ormar.Model):
            field = self.target_model.ormar_config.model_fields.get(self.field_name)
            if (
                field is not None
                and field.is_relation
                and not field.virtual
                and not field.is_multi
            ):
                relation_field = cast("ForeignKeyField", field)
                return relation_field.target_value_of(related=self.filter_value)
            return self.filter_value.pk
        return self.filter_value

    def binds_slot(self) -> bool:
        """
        Return whether the value is bound as a parameter: SQLAlchemy renders
        ``None`` (``IS NULL``), booleans and ``isnull`` checks into the SQL text.

        Only values that are bound can get a named slot in a statement
        template. The others stay in the SQL text and become part of the
        template's cache key instead (see ``templates.value_cache_key``)::

            filter(name="a")  # True  -> name = :ormar_p0
            filter(name=None)  # False -> name IS NULL
            filter(active=True)  # False -> active = true
            filter(active__iexact=True)  # True -> compared as text

        :return: True when the value is sent as a bound parameter
        :rtype: bool
        """
        value = self.bound_value()
        if value is None or self.operator == "isnull":
            return False
        return self.operator == "iexact" or not isinstance(value, bool)

    def cache_key(self) -> tuple[Any, ...]:
        """
        Return the filtered side of the action for template cache keys (see
        ``templates.action_cache_key``): the field path and the table alias of
        its joined relation.

        :return: hashable key of the filtered side
        :rtype: tuple[Any, ...]
        """
        return (self.query_str, self.table_prefix)

    def slot_params(self, slot: str) -> dict[str, Any]:
        """
        Return the values the action binds in a template, keyed like the
        parameters ``get_text_clause`` names for ``slot``::

            filter(name="a")  # -> {"ormar_p0": "a"}
            filter(score__lt=F("limit") + 1)  # -> {"ormar_p0_0": 1}
            filter(name=None)  # -> {}

        :param slot: slot name of the action
        :type slot: str
        :return: values by bind parameter name
        :rtype: dict[str, Any]
        """
        if not self.binds_slot():
            return {}
        return expression_params(value=self.bound_value(), slot=slot)

    def bound_clause(self, value: Any, binder: Optional["SlotBinder"]) -> Any:
        """
        Return the bound value as the right side of the condition. Without a
        binder SQLAlchemy binds a plain value itself, except for ``iexact``,
        which puts the value into SQL functions and needs its parameter.

        Example::

            # filter(name__iexact="ann")
            action.bound_clause(value="ann", binder=None)  # -> :param_1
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
        if self.operator != "iexact":
            return value
        return comparison_bind(
            key=None,
            value=value,
            operator=self.operator,
            compared_type=self.column.type,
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
        value = self.bound_value()
        filter_value = value
        if isinstance(value, Expression):
            filter_value = expression_clause(
                node=value,
                columns=self.expression_columns,
                slot=binder.slots[id(self)] if binder is not None else None,
                inserted=inserted,
                reference_type=self.aliased_column.type,
            )
            filter_value = like_value_clause(value=filter_value, operator=self.operator)
        elif self.binds_slot():
            filter_value = self.bound_clause(value=value, binder=binder)
        return comparison_clause(
            left=self.aliased_column,
            operator=self.operator,
            value=filter_value,
            escape=self.escape_character(),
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
