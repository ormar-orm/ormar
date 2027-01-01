"""
Statements built around a queryset's select (exists, count, aggregates) and
clean-up of built templates.

The ``*_statement`` helpers are the ``wrap`` callables of
``QuerySet.build_select_template``: they run once, when a cache key is first
seen, and the wrapped statement is what gets cached.
"""

from typing import (
    Any,
    List,
    NamedTuple,
    Tuple,
)

import sqlalchemy
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.sql import Executable, visitors
from sqlalchemy.sql.compiler import NO_LINTING, SQLCompiler
from sqlalchemy.sql.elements import BindParameter, ClauseElement


class Explain(Executable, ClauseElement):
    """
    The plan of a select: ``EXPLAIN <select>``, ``EXPLAIN QUERY PLAN`` on
    SQLite (see ``DialectRules.explain_prefix``), run by
    ``QuerySet.explain()``.

    Example::

        Explain(
            select=Author.objects.filter(name="Ann").build_select_expression(),
            prefix="EXPLAIN QUERY PLAN",
        )
        # -> EXPLAIN QUERY PLAN SELECT authors.id AS id, ... FROM authors
        #    WHERE authors.name = ? ORDER BY authors.id
    """

    inherit_cache = False

    def __init__(self, select: sqlalchemy.sql.Select, prefix: str) -> None:
        """
        Keep the explained select and the keyword showing its plan; the
        statement is compiled by ``compile_explain``.

        Example::

            statement = Explain(select=select, prefix="EXPLAIN")
            (statement.select is select, statement.prefix)  # -> (True, "EXPLAIN")

        :param select: explained select
        :type select: sqlalchemy.sql.Select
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

    Example::

        str(Explain(select=select, prefix="EXPLAIN").compile(dialect=dialect))
        # -> EXPLAIN SELECT authors.id AS id, ... FROM authors
        #    WHERE authors.name = ? ORDER BY authors.id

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
