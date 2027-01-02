"""
Statements built around a queryset's select (exists, count, aggregates) and
clean-up of built templates.

The ``*_statement`` helpers are the ``wrap`` callables of
``QuerySet.build_select_template``: they run once, when a cache key is first
seen, and the wrapped statement is what gets cached.
"""

import decimal
import math
from typing import (
    TYPE_CHECKING,
    Any,
    List,
    Mapping,
    NamedTuple,
    Tuple,
)

import sqlalchemy
from sqlalchemy.exc import CompileError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import Executable, visitors
from sqlalchemy.sql.compiler import NO_LINTING, SQLCompiler
from sqlalchemy.sql.elements import BindParameter, ClauseElement

if TYPE_CHECKING:  # pragma: no cover
    from ormar.databases.connection import DatabaseConnection

#: parameter styles of drivers that fill the SQL in with the % operator
PERCENT_STYLES = ("format", "pyformat")


class Explain(Executable, ClauseElement):
    """
    The plan of a select: ``EXPLAIN <select>``, ``EXPLAIN QUERY PLAN`` on
    SQLite (see ``DialectRules.explain_prefix``), run by
    ``QuerySet.explain()``.
    """

    inherit_cache = False

    def __init__(self, select: Any, prefix: str) -> None:
        """
        :param select: explained select
        :type select: Any
        :param prefix: keyword showing the plan
        :type prefix: str
        """
        self.select = select
        self.prefix = prefix


@compiles(Explain)
def compile_explain(element: Explain, compiler: SQLCompiler, **kwargs: Any) -> str:
    """
    Compile the select after the prefix. The select's result columns are
    dropped, which forces the SQLAlchemy fallback of native execution (a
    statement without result columns), so the rows are keyed by the columns
    the database returns for the plan. The select is not linted for
    cartesian products: its joins are text conditions the linter cannot see.

    :param element: explained statement
    :type element: Explain
    :param compiler: compiler of the dialect
    :type compiler: SQLCompiler
    :param kwargs: compiler options
    :type kwargs: Any
    :return: SQL of the statement
    :rtype: str
    """
    compiler.linting = NO_LINTING
    select = compiler.process(element.select, **kwargs)
    compiler._result_columns = []
    return f"{element.prefix} {select}"


class LiteralBinds(SQLCompiler):
    """
    Part of a compiler that writes every value into the SQL. The option of
    SQLAlchemy, ``literal_binds``, misses the ``LIMIT -1`` SQLite needs before
    an offset without a limit.
    """

    #: the driver writes an aware datetime without its time zone
    drops_time_zone = False

    def visit_bindparam(  # type: ignore[override]
        self, bindparam: BindParameter, **kwargs: Any
    ) -> str:
        """
        :param bindparam: bound value
        :type bindparam: BindParameter
        :param kwargs: compiler options
        :type kwargs: Any
        :return: SQL literal of the value
        :rtype: str
        """
        return super().visit_bindparam(  # type: ignore[no-untyped-call]
            bindparam=bindparam, **{**kwargs, "literal_binds": True}
        )

    def render_literal_value(self, value: Any, type_: Any) -> str:
        """
        :param value: bound value
        :type value: Any
        :param type_: SQLAlchemy type of the value
        :type type_: Any
        :return: SQL literal of the value as the driver writes it
        :rtype: str
        """
        has_time = value is not None and isinstance(type_, sqlalchemy.DateTime)
        if has_time and self.drops_time_zone:
            value = value.replace(tzinfo=None)
        return super().render_literal_value(value=value, type_=type_)


def needs_placeholders(value: Any) -> bool:
    """
    Tell whether a bound value, or one in a list, cannot be written into SQL:
    SQLAlchemy writes binary values as text and infinity as a name.

    Example::

        needs_placeholders(value=[b"a", b"b"])  # -> True
        needs_placeholders(value=float("inf"))  # -> True
        needs_placeholders(value="a")  # -> False

    :param value: bound value
    :type value: Any
    :return: the value has no SQL literal
    :rtype: bool
    """
    if isinstance(value, (list, tuple)):
        return any(needs_placeholders(value=item) for item in value)
    if isinstance(value, (float, decimal.Decimal)):
        return not math.isfinite(value)
    return isinstance(value, bytes)


def statement_sql(
    statement: Any, params: Mapping[str, Any], database: "DatabaseConnection"
) -> str:
    """
    Return the SQL of a statement template with its values written in, for
    ``QuerySet.sql()``. A value without an SQL literal (see
    ``needs_placeholders``, and JSON) leaves all values as placeholders of the
    driver, then the SQL is the text the driver gets.

    Example::

        statement_sql(statement=select, params={"ormar_p0": "O'Re"}, database=database)
        # -> SELECT ... WHERE authors.name = 'O''Re'
        statement_sql(statement=select, params={"ormar_p0": b"a"}, database=database)
        # -> SELECT ... WHERE files.content = ?

    :param statement: select with named bind parameters
    :type statement: Any
    :param params: values by bind parameter name
    :type params: Mapping[str, Any]
    :param database: connected database
    :type database: DatabaseConnection
    :return: SQL of the statement
    :rtype: str
    """
    dialect = database.dialect
    bound = statement.params(**params)
    if not needs_placeholders(value=list(params.values())):
        compiler = type(
            "LiteralCompiler",
            (LiteralBinds, dialect.statement_compiler),
            {"drops_time_zone": database.rules.driver_drops_time_zone},
        )
        try:
            sql = str(compiler(dialect=dialect, statement=bound))
        except CompileError:
            pass
        else:
            # drivers formatting with % get every % doubled and undo it
            return sql % () if dialect.paramstyle in PERCENT_STYLES else sql
    return str(
        bound.compile(dialect=dialect, compile_kwargs={"render_postcompile": True})
    )


def exists_statement(select: sqlalchemy.sql.Select) -> Executable:
    """
    Wrap a read select into ``SELECT EXISTS (...)``, the statement run by
    ``QuerySet.exists()``.

    This and the other ``*_statement`` helpers are the ``wrap`` callables of
    ``QuerySet.build_select_template``: they run on the select once, when a
    cache key is first seen, and the wrapped statement is what gets cached.

    :param select: read select of the queryset
    :type select: sqlalchemy.sql.Select
    :return: exists statement
    :rtype: Executable
    """
    return sqlalchemy.exists(select).select()


def count_statement(
    select: sqlalchemy.sql.Select, distinct: bool, pk_column_names: Tuple[str, ...]
) -> Executable:
    """
    Wrap a read select into a row count, the statement run by
    ``QuerySet.count()``. With ``distinct`` the rows are grouped by primary key
    first, so a model joined to several related rows is counted once::

        SELECT count(*) FROM (
            SELECT count(*) FROM (<select>) AS subquery_for_count GROUP BY <pk>
        ) AS subquery_for_group

    :param select: read select of the queryset
    :type select: sqlalchemy.sql.Select
    :param distinct: count distinct primary keys only
    :type distinct: bool
    :param pk_column_names: primary key column aliases of the model
    :type pk_column_names: Tuple[str, ...]
    :return: count statement
    :rtype: Executable
    """
    subquery = select.alias(name="subquery_for_count")
    expr = sqlalchemy.func.count().select().select_from(subquery)
    if distinct:
        grouped = expr.group_by(*pk_column_names).alias(  # type: ignore[arg-type]
            name="subquery_for_group"
        )
        expr = sqlalchemy.func.count().select().select_from(grouped)
    return expr


class AggregateColumn(NamedTuple):
    """
    Column of an aggregate function: its ``label`` in the result row, its
    ``column_name`` in the read select, its ``column_type`` (the type of the
    field's column, so the result is read as the field's type), the labels
    of the primary key columns identifying the row it is read from
    (``row_key_names``), empty when the joins do not repeat its rows.

    Example::

        AggregateColumn(
            label="items",
            column_name="items",
            column_type=sqlalchemy.Integer(),
            row_key_names=("id",),  # sum each sale once
        )
    """

    label: str
    column_name: str
    column_type: Any
    row_key_names: Tuple[str, ...]

    def column(self) -> sqlalchemy.ColumnClause:
        """
        Column of the read select the aggregate function reads, by name,
        typed as the field's column.

        Example::

            AggregateColumn(
                label="items",
                column_name="items",
                column_type=sqlalchemy.Integer(),
                row_key_names=(),
            ).column()  # column "items" of type INTEGER

        :return: the column in the read select, typed as the field's column
        :rtype: sqlalchemy.ColumnClause
        """
        return sqlalchemy.column(text=self.column_name, type_=self.column_type)


def aggregate_statement(
    select: sqlalchemy.sql.Select,
    aggregate: Any,
    columns: List[AggregateColumn],
) -> Executable:
    """
    Wrap a read select into aggregate function columns, the statement run by
    ``QuerySet.max()``, ``min()``, ``sum()`` and ``avg()``.

    Example::

        select = sqlalchemy.select(sales.c["items"], sales.c.id)
        aggregate_statement(
            select=select,
            aggregate=Sum,
            columns=[
                AggregateColumn(
                    label="items",
                    column_name="items",
                    column_type=sqlalchemy.Integer(),
                    row_key_names=(),
                )
            ],
        )
        # SELECT sum(items) AS items
        # FROM (SELECT sales.items AS items, sales.id AS id FROM sales)
        #     AS subquery_for_sum

    A one-to-many or many-to-many join repeats the rows of the other tables, so
    a column with ``row_key_names`` is aggregated over the distinct rows it is
    read from, identified by the primary keys on its relation path. Every
    column then gets its own subquery, all in one statement. In the example
    below, from ``Writer.objects.sum(["rating", "articles__score"])``,
    ``<alias>`` is the alias of the joined ``articles`` table (see
    ``alias_for``), which prefixes the labels of its columns::

        SELECT (
            SELECT sum(rating) FROM (
                SELECT DISTINCT id, rating FROM (<select>) AS subquery_for_sum_0
            ) AS distinct_rows_0
        ) AS rating,
        (
            SELECT sum(<alias>_score) FROM (<select>) AS subquery_for_sum_1
        ) AS articles__score

    :param select: read select of the queryset
    :type select: sqlalchemy.sql.Select
    :param aggregate: aggregate expression class of the function
    :type aggregate: type[Aggregate]
    :param columns: aggregated columns
    :type columns: List[AggregateColumn]
    :return: aggregate statement
    :rtype: Executable
    """
    func_name = aggregate._sql_name
    if not any(column.row_key_names for column in columns):
        subquery = select.alias(name=f"subquery_for_{func_name}")
        return sqlalchemy.select(
            *(
                aggregate._measure_column(column=column.column()).label(column.label)
                for column in columns
            )
        ).select_from(subquery)
    aggregates = []
    for index, column in enumerate(columns):
        rows: Any = select.alias(name=f"subquery_for_{func_name}_{index}")
        if column.row_key_names:
            row_column_names = dict.fromkeys(
                (*column.row_key_names, column.column_name)
            )
            rows = (
                sqlalchemy.select(
                    *(
                        sqlalchemy.column(column_name)
                        for column_name in row_column_names
                    )
                )
                .select_from(rows)
                .distinct()
                .alias(name=f"distinct_rows_{index}")
            )
        measured = (
            sqlalchemy.select(aggregate._measure_column(column=column.column()))
            .select_from(rows)
            .scalar_subquery()
        )
        aggregates.append(measured.label(column.label))
    return sqlalchemy.select(*aggregates)


def release_values(statement: Executable) -> None:
    """
    Drop the values of a template's named slots, so a cached statement does
    not keep the first call's values (possibly large lists or documents) alive
    for as long as it stays cached. Every call binds its own values anyway.

    SQLAlchemy may have cloned the bind parameters while wrapping the select
    (for example into a subquery), so the whole statement is walked instead of
    clearing only the parameters ``SlotBinder`` created.

    :param statement: built template statement
    :type statement: Executable
    """
    for element in visitors.iterate(statement):  # type: ignore[arg-type]
        if isinstance(element, BindParameter) and str(element.key).startswith("ormar_"):
            element.value = None
