from dataclasses import replace
from typing import TYPE_CHECKING, Any, Optional, Union, cast

import sqlalchemy
from sqlalchemy import Column, Select, Table, TextClause
from sqlalchemy.sql import Join
from sqlalchemy.sql.roles import FromClauseRole

import ormar  # noqa I100
from ormar.exceptions import QueryDefinitionError
from ormar.models.helpers.models import group_related_list
from ormar.queryset.actions.filter_action import FilterAction
from ormar.queryset.annotations import NO_ANNOTATIONS
from ormar.queryset.join import SqlJoin
from ormar.queryset.queries import FilterQuery, LimitQuery, OffsetQuery, OrderQuery
from ormar.queryset.queries.select_shape import (
    PLAIN_SHAPE,
    SelectShape,
    ValuesProjection,
)
from ormar.queryset.values_columns import values_column_map
from ormar.relations.aliases import prefixed_columns

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model
    from ormar.models.excludable import ExcludableItems
    from ormar.queryset import OrderAction
    from ormar.queryset.annotations import Annotations
    from ormar.queryset.templates import SlotBinder


class Query:
    """
    Builds the select of a queryset: joins of ``select_related``, selected
    columns, filters, ordering, limit and offset (with a pagination subquery
    when a limit meets ``select_related``).

    With a ``binder`` (see ``templates.SlotBinder``) every filter value, the
    limit and the offset are bound as named parameters, so the select can be
    cached as a statement template.

    ``annotations`` are selected after the columns, each under its name.

    ``shape`` (see ``SelectShape``) keeps distinct rows: one row per
    combination of the ``distinct(on=...)`` fields, the first in the order of
    ``kept_order_bys``, or for ``values()`` of a ``distinct()`` queryset only
    the columns of the ``projection``, each combination once, and for
    ``group_by()`` one row per group.

    ``row_condition`` keeps rows picked by another query (see
    ``_narrowed_query``).
    """

    def __init__(  # noqa CFQ002
        self,
        model_cls: type["Model"],
        filter_clauses: list[FilterAction],
        exclude_clauses: list[FilterAction],
        select_related: list,
        limit_count: Optional[int],
        offset: Optional[int],
        excludable: "ExcludableItems",
        order_bys: Optional[list["OrderAction"]],
        limit_raw_sql: bool,
        binder: Optional["SlotBinder"] = None,
        annotations: Optional["Annotations"] = None,
        shape: SelectShape = PLAIN_SHAPE,
        projection: Optional[ValuesProjection] = None,
        kept_order_bys: Optional[list["OrderAction"]] = None,
        row_condition: Optional[Any] = None,
    ) -> None:
        self.query_offset = offset
        self.limit_count = limit_count
        self._select_related = select_related[:]
        self.filter_clauses = filter_clauses[:]
        self.exclude_clauses = exclude_clauses[:]
        self.excludable = excludable

        self.model_cls = model_cls
        self.table = self.model_cls.ormar_config.table

        self.used_aliases: list[str] = []

        self.select_from: Union[Join, Table, list[str]] = []
        self.columns: list[Column] = []
        self.order_columns = order_bys
        self.sorted_orders: dict[OrderAction, TextClause] = {}
        self._init_sorted_orders()

        self.limit_raw_sql = limit_raw_sql
        self.binder = binder
        self.annotations = annotations or NO_ANNOTATIONS
        self.shape = shape
        self.projection = projection
        self.kept_order_bys = kept_order_bys or []
        self.row_condition = row_condition

    def _init_sorted_orders(self) -> None:
        """
        Initialize empty order_by dict to be populated later during the query call
        """
        if self.order_columns:
            for clause in self.order_columns:
                self.sorted_orders[clause] = None  # type: ignore

    def apply_order_bys_for_primary_model(self) -> None:  # noqa: CCR001
        """
        Applies order_by queries on main model when it's used as a subquery.
        That way the subquery with limit and offset only on main model has proper
        sorting applied and correct models are fetched.
        """
        current_table_sorted = False
        if self.order_columns:
            for clause in self.order_columns:
                if clause.is_source_model_order:
                    current_table_sorted = True
                    self.sorted_orders[clause] = clause.get_text_clause()

        if not current_table_sorted:
            self._apply_default_model_sorting()

    def _apply_default_model_sorting(self) -> None:
        """
        Applies orders_by from model OrmarConfig (if provided), if it was not provided
        it was filled by metaclass, so it's always there and falls back to pk column
        """
        for clause in ormar.OrderAction.from_model_defaults(self.model_cls):
            self.sorted_orders[clause] = clause.get_text_clause()

    def _pagination_query_required(self) -> bool:
        """
        Checks if limit or offset are set, the flag limit_sql_raw is not set
        and query has select_related applied. Otherwise we can limit/offset normally
        at the end of whole query.

        :return: result of the check
        :rtype: bool
        """
        return bool(
            (self.limit_count or self.query_offset)
            and not self.limit_raw_sql
            and self._select_related
            and not self._projects_values()
        )

    def _projects_values(self) -> bool:
        """
        Tell whether the select returns only the columns of the projection
        (see ``_project_values``), which ``distinct()`` compares and
        ``group_by()`` computes for each group.

        Example::

            # Book.objects.distinct().values("year")
            self._projects_values()  # -> True
            # Book.objects.distinct(on="year").values("year")
            self._projects_values()  # -> False, whole rows are selected

        :return: only the columns of the projection are selected
        :rtype: bool
        """
        picks_columns = self.shape.distinct or self.shape.group_by
        return self.projection is not None and bool(picks_columns)

    def build_select_expression(self) -> sqlalchemy.sql.Select:
        """
        Main entry point from outside (after proper initialization).

        Extracts columns list to fetch,
        construct all required joins for select related,
        then applies all conditional and sort clauses.

        Returns ready to run query with all joins and clauses.

        :return: ready to run query with all joins and clauses.
        :rtype: sqlalchemy.sql.selectable.Select
        """
        self._join_related_models()
        if self.shape.distinct_on:
            self.row_condition = self._distinct_on_condition()
        if self.projection is not None and self.projection.joins is not None:
            if self.shape.group_by:
                self.row_condition = matched_rows_clause(
                    model_cls=self.model_cls,
                    filter_clauses=self.filter_clauses,
                    exclude_clauses=self.exclude_clauses,
                    select_related=self._select_related,
                    binder=self.binder,
                )
            return self._narrowed_query(
                projection=self.projection, joins=self.projection.joins
            ).build_select_expression()
        columns = [*self.columns, *self.annotations.columns()]
        if self._projects_values():
            expr = self._project_values(columns=columns)
            self._reset_query_parameters()
            return expr

        if self._pagination_query_required():
            limit_qry, on_clause = self._build_pagination_condition()
            self.select_from = sqlalchemy.sql.join(
                cast("FromClauseRole", self.select_from), limit_qry, on_clause
            )

        expr = sqlalchemy.sql.select(*columns)
        expr = expr.select_from(cast("FromClauseRole", self.select_from))

        expr = self._apply_expression_modifiers(expr)

        # print("\n", expr.compile(compile_kwargs={"literal_binds": True}))
        self._reset_query_parameters()

        return expr

    def build_primary_key_select(self) -> sqlalchemy.sql.Select:
        """
        Select only the primary key of the rows the queryset matches, with the
        joins and filters of ``build_select_expression`` but no ordering, limit
        or offset. Updates and deletes filtering on related models restrict
        their rows to it::

            SELECT tracks.id FROM tracks
            LEFT OUTER JOIN albums AS t1b26c7_albums ON t1b26c7_albums.id = tracks.album
            WHERE t1b26c7_albums.name = :ormar_p0

        :return: select of the primary key columns
        :rtype: sqlalchemy.sql.selectable.Select
        """
        self._join_related_models()
        pk_columns = [
            self.table.c[alias]
            for alias in self.model_cls.ormar_config.pk.column_aliases()
        ]
        expr = sqlalchemy.sql.select(*pk_columns)
        expr = expr.select_from(cast("FromClauseRole", self.select_from))
        expr = self._apply_filters(expr)
        self._reset_query_parameters()
        return expr

    def _apply_filters(self, expr: sqlalchemy.sql.Select) -> sqlalchemy.sql.Select:
        """
        Apply the filter and the exclude clauses to a select.

        :param expr: select expression
        :type expr: sqlalchemy.sql.selectable.Select
        :return: filtered select
        :rtype: sqlalchemy.sql.selectable.Select
        """
        expr = FilterQuery(
            filter_clauses=self.filter_clauses, binder=self.binder
        ).apply(expr=expr)
        return FilterQuery(
            filter_clauses=self.exclude_clauses, exclude=True, binder=self.binder
        ).apply(expr=expr)

    def _apply_row_filters(self, expr: sqlalchemy.sql.Select) -> sqlalchemy.sql.Select:
        """
        Apply the filters and the rows ``distinct(on=...)`` keeps (see
        ``_distinct_on_condition``) to a select reading the joined tables.

        Example::

            # Book.objects.filter(year__gt=1999).distinct(on="author")
            self._apply_row_filters(expr=select(books.c.id).select_from(books))
            # -> SELECT books.id FROM books
            #    WHERE books.year > ? AND books.id IN (<kept rows>)

        :param expr: select expression
        :type expr: sqlalchemy.sql.selectable.Select
        :return: filtered select
        :rtype: sqlalchemy.sql.selectable.Select
        """
        expr = self._apply_filters(expr)
        if self.row_condition is not None:
            expr = expr.where(self.row_condition)
        return expr

    def _narrowed_query(
        self, projection: ValuesProjection, joins: tuple[str, ...]
    ) -> "Query":
        """
        Return the query of ``values()`` reading the rows ``row_condition``
        keeps, joined only with the relations it reads. The condition applied
        the filters already, so relations joined only by filters, e.g. reverse
        ones repeating the rows, are left out with the filters.

        Example::

            # Book.objects.filter(author__tags__name="red")
            #     .distinct(on="author").values(["title", "author__name"])
            self._narrowed_query(projection=projection, joins=("author",))
            # selects from books and authors only, not authors_tags and tags:
            # FROM books LEFT OUTER JOIN authors AS t1feedee6f3_authors
            #     ON t1feedee6f3_authors.id=books.author
            # WHERE books.id IN (<kept rows>)

        :param projection: what ``values()`` returns
        :type projection: ValuesProjection
        :param joins: relations it reads
        :type joins: tuple[str, ...]
        :return: query of the kept rows
        :rtype: Query
        """
        return Query(
            model_cls=self.model_cls,
            filter_clauses=[],
            exclude_clauses=[],
            select_related=list(joins),
            limit_count=self.limit_count,
            offset=self.query_offset,
            excludable=self.excludable,
            order_bys=self.order_columns,
            limit_raw_sql=self.limit_raw_sql,
            binder=self.binder,
            annotations=self.annotations,
            shape=replace(self.shape, distinct_on=()),
            projection=replace(projection, joins=None),
            row_condition=self.row_condition,
        )

    def _distinct_on_condition(self) -> Any:
        """
        Keep the first row of each combination of the ``distinct(on=...)``
        fields, in the order of ``_kept_row_order`` and then of the primary
        key, by primary key. The rows are numbered with a window function over
        the joined and filtered tables.

        Example::

            # Book.objects.filter(year__gt=1999).distinct(on="author")
            #     .order_by("-year")
            self._distinct_on_condition()
            # -> books.id IN (SELECT ormar_distinct.id FROM (
            #        SELECT books.id AS id, row_number() OVER (
            #            PARTITION BY books.author
            #            ORDER BY books.year desc, books.id
            #        ) AS ormar_row FROM books WHERE books.year > ?
            #    ) AS ormar_distinct WHERE ormar_distinct.ormar_row = 1)

        :return: condition on the primary key columns
        :rtype: Any
        """
        pk_columns = [
            self.table.c[alias]
            for alias in self.model_cls.ormar_config.pk.column_aliases()
        ]
        rules = self.model_cls.ormar_config.database.rules
        row_number = sqlalchemy.func.row_number().over(
            partition_by=rules.comparable_columns(
                columns=[
                    action.aliased_table.c[alias]
                    for action in self.shape.distinct_on
                    for alias in action.field_aliases
                ]
            ),
            order_by=[*self._kept_row_order(), *pk_columns],
        )
        numbered = self._apply_filters(
            sqlalchemy.sql.select(
                *pk_columns, row_number.label(name="ormar_row")
            ).select_from(cast("FromClauseRole", self.select_from))
        ).subquery(name="ormar_distinct")
        kept = sqlalchemy.sql.select(
            *(numbered.c[column.name] for column in pk_columns)
        ).where(numbered.c.ormar_row == sqlalchemy.literal_column(text="1"))
        return self.model_cls.ormar_config.pk.row_value().in_(kept)

    def _kept_row_order(self) -> list[Any]:
        """
        Return the order in which ``distinct(on=...)`` takes the first row:
        the one of ``order_by()``, then the default order of the model unless
        ``order_by()`` orders by the model's own fields.

        Example::

            # Book.objects.distinct(on="author").order_by("-year")
            self._kept_row_order()  # -> [books.year desc]
            # Book.objects.distinct(on="author")
            self._kept_row_order()  # -> [books.id]

        :raises QueryDefinitionError: if an order reads a relation that is
            not joined
        :return: clauses ordering the window
        :rtype: list[Any]
        """
        orders = list(self.kept_order_bys)
        for order in orders:
            if self.sorted_orders.get(order) is None:
                raise QueryDefinitionError(
                    f"distinct(on=...) picks the kept rows by order_by("
                    f"'{order.query_str}'), which reads a relation that is not "
                    f"joined, add select_related('{order.related_str}')"
                )
        if not any(order.is_source_model_order for order in orders):
            orders += ormar.OrderAction.from_model_defaults(self.model_cls)
        return [order.window_clause() for order in orders]

    def _returned_labels(self, projection: ValuesProjection) -> list[str]:
        """
        Return the labels of the columns ``values()`` returns.

        Example::

            # Book.objects.group_by(["year", "author__name"])
            #     .annotate(books=Count("id")).values(["author__name", "books"])
            self._returned_labels(projection=projection)
            # -> ["t1feedee6f3_name", "books"]

        :param projection: what ``values()`` returns
        :type projection: ValuesProjection
        :return: labels, each once
        :rtype: list[str]
        """
        if self.shape.group_by:
            labels = {
                action.query_str: action.result_labels()
                for action in self.shape.group_by
            }
            return list(
                dict.fromkeys(
                    label
                    for name in projection.annotation_names
                    for label in labels.get(name, (name,))
                )
            )
        returned = values_column_map(
            model_cls=self.model_cls,
            select_related=self._select_related,
            excludable=self.excludable,
            exclude_through=projection.exclude_through,
            column_names=(
                [column.key for column in self.columns]
                if projection.model_columns
                else []
            ),
            annotation_names=projection.annotation_names,
        )
        return list(dict.fromkeys(label for label, _ in returned.names))

    def _grouped_select(self) -> sqlalchemy.sql.Select:
        """
        Select the ``group_by()`` columns and the annotations of each group.
        The groups are named by the position of their columns: a name could be
        the one of a column of a joined table.

        Example::

            # Book.objects.group_by("author").annotate(books=Count("id"))
            self._grouped_select()
            # -> SELECT books.author AS author, count(books.id) AS books
            #    FROM books GROUP BY 1

        :return: select of the groups, before the filters
        :rtype: sqlalchemy.sql.selectable.Select
        """
        groups = {
            column.key: column
            for action in self.shape.group_by
            for column in action.result_columns()
        }
        rules = self.model_cls.ormar_config.database.rules
        return sqlalchemy.sql.select(
            *rules.comparable_columns(columns=list(groups.values())),
            *(
                column
                for column in self.annotations.columns()
                if column.key not in groups
            ),
        ).group_by(
            *(
                sqlalchemy.literal_column(text=str(position))
                for position in range(1, len(groups) + 1)
            )
        )

    def _project_values(self, columns: list[Any]) -> sqlalchemy.sql.Select:
        """
        Select only the columns ``values()`` returns from a derived table, which
        holds each combination once for ``distinct()`` and one row per group for
        ``group_by()``. The conditions of ``having()``, the orders and the limit
        read its columns by their labels: a ``DISTINCT`` select can be ordered
        only by the selected expressions, and the aggregates are not repeated.

        Example::

            # Author.objects.filter(books__year__gt=2000).distinct()
            #     .order_by("-name").limit(10).values_list("name", flatten=True)
            self._project_values(columns=[authors_name, ...])
            # -> SELECT ormar_values.name FROM (
            #        SELECT DISTINCT authors.name AS name FROM authors
            #        LEFT OUTER JOIN books AS t75e414b1b9_books
            #            ON t75e414b1b9_books.author=authors.id
            #        WHERE t75e414b1b9_books.year > ?
            #    ) AS ormar_values ORDER BY ormar_values.name desc
            #    LIMIT ? OFFSET ?
            # rows: ["Bob", "Ann"]

            # Author.objects.group_by("country")
            #     .annotate(authors=Count("id")).having(authors__gt=1)
            # -> SELECT ormar_values.country, ormar_values.authors FROM (
            #        SELECT authors.country AS country,
            #            count(authors.id) AS authors
            #        FROM authors GROUP BY 1
            #    ) AS ormar_values WHERE ormar_values.authors > ?

        :param columns: labelled columns and annotations of the select
        :type columns: list[Any]
        :raises QueryDefinitionError: if no column is returned or
            ``order_by()`` orders by one that is not
        :return: projected select
        :rtype: sqlalchemy.sql.selectable.Select
        """
        labels = self._returned_labels(
            projection=cast(ValuesProjection, self.projection)
        )
        if not labels:
            raise QueryDefinitionError("distinct() values() returns no field")
        config = self.model_cls.ormar_config
        if self.shape.group_by:
            inner = self._grouped_select()
        else:
            by_label = {column.key: column for column in columns}
            inner = sqlalchemy.sql.select(
                *config.database.rules.comparable_columns(
                    columns=[by_label[label] for label in labels]
                )
            ).distinct()
        derived = self._apply_row_filters(
            inner.select_from(cast("FromClauseRole", self.select_from))
        ).subquery(name="ormar_values")
        expr = sqlalchemy.sql.select(*(derived.c[label] for label in labels))
        for condition in self.shape.having:
            expr = expr.where(condition.clause(column=derived.c[condition.label]))
        source = config.database.dialect.identifier_preparer.quote("ormar_values")
        for order in self.order_columns or []:
            if any(label not in derived.c for label in order.result_labels()):
                raise QueryDefinitionError(
                    f"order_by('{order.query_str}') orders the groups by a field "
                    f"that is not in group_by(): order by its fields and the "
                    f"annotations"
                    if self.shape.group_by
                    else f"distinct() values are ordered by the returned fields only, "
                    f"not by '{order.query_str}' (without order_by() a negative "
                    f"slice is ordered by the default order of the model)"
                )
            expr = expr.order_by(order.projected_clause(source=source))
        expr = LimitQuery(limit_count=self.limit_count, binder=self.binder).apply(
            expr=expr
        )
        return OffsetQuery(query_offset=self.query_offset, binder=self.binder).apply(
            expr=expr
        )

    def _join_related_models(self) -> None:
        """
        Set the own columns and default ordering of the main model, then join
        every ``select_related`` relation, extending ``select_from``, the
        selected columns and the orders.
        """
        self_related_fields = self.model_cls.own_table_columns(
            model=self.model_cls, excludable=self.excludable, use_alias=True
        )
        self.columns = prefixed_columns("", self.table, self_related_fields)  # type: ignore
        self.apply_order_bys_for_primary_model()
        self.select_from = self.table

        related_models = group_related_list(self._select_related)

        for related in related_models:
            remainder = None
            if isinstance(related_models, dict) and related_models[related]:
                remainder = related_models[related]
            sql_join = SqlJoin(
                used_aliases=self.used_aliases,
                select_from=self.select_from,  # type: ignore
                columns=self.columns,
                excludable=self.excludable,
                order_columns=self.order_columns,
                sorted_orders=self.sorted_orders,
                main_model=self.model_cls,
                relation_name=related,
                relation_str=related,
                related_models=remainder,
            )

            (
                self.used_aliases,
                self.select_from,
                self.columns,
                self.sorted_orders,
            ) = sql_join.build_join()  # type: ignore

    def _build_pagination_condition(
        self,
    ) -> tuple[
        sqlalchemy.sql.expression.TextClause, sqlalchemy.sql.expression.TextClause
    ]:
        """
        In order to apply limit and offset on main table in join only
        (otherwise you can get only partially constructed main model
        if number of children exceeds the applied limit and select_related is used)

        Used also to change first and get() without argument behaviour.
        Needed only if limit or offset are set, the flag limit_sql_raw is not set
        and query has select_related applied. Otherwise we can limit/offset normally
        at the end of whole query.

        The condition is added to filters to filter out desired number of main model
        primary key values. Whole query is used to determine the values.
        """
        pk_aliases = self.model_cls.ormar_config.pk.column_aliases()
        pk_aliased_names = tuple(f"{self.table.name}.{alias}" for alias in pk_aliases)
        qry_texts = [sqlalchemy.text(name) for name in pk_aliased_names]
        maxes = {}
        for order in list(self.sorted_orders.keys()):
            if (
                order is not None
                and order.get_field_name_text() not in pk_aliased_names
            ):
                aliased_col = order.get_field_name_text()
                maxes[aliased_col] = order.get_min_or_max()
            elif order.get_field_name_text() in pk_aliased_names:
                maxes[order.get_field_name_text()] = order.get_text_clause()

        limit_qry: Select[Any] = sqlalchemy.sql.select(*qry_texts)
        limit_qry = limit_qry.select_from(self.select_from)  # type: ignore
        limit_qry = self._apply_row_filters(limit_qry)
        limit_qry = limit_qry.group_by(*qry_texts)
        for order_by in maxes.values():
            limit_qry = limit_qry.order_by(order_by)
        limit_qry = LimitQuery(limit_count=self.limit_count, binder=self.binder).apply(
            expr=limit_qry
        )
        limit_qry = OffsetQuery(
            query_offset=self.query_offset, binder=self.binder
        ).apply(expr=limit_qry)
        limit_qry = limit_qry.alias("limit_query")  # type: ignore
        on_clause = sqlalchemy.text(
            " AND ".join(
                f"limit_query.{alias}={self.table.name}.{alias}" for alias in pk_aliases
            )
        )
        return limit_qry, on_clause  # type: ignore

    def _apply_expression_modifiers(
        self, expr: sqlalchemy.sql.Select
    ) -> sqlalchemy.sql.Select:
        """
        Receives the select query (might be join) and applies:
        * Filter clauses
        * Exclude filter clauses
        * Limit clauses
        * Offset clauses
        * Order by clauses

        Returns complete ready to run query.

        :param expr: select expression before clauses
        :type expr: sqlalchemy.sql.selectable.Select
        :return: expression with all present clauses applied
        :rtype: sqlalchemy.sql.selectable.Select
        """
        if self._pagination_query_required():
            # the limited sub query keeps the distinct(on=...) rows already
            expr = self._apply_filters(expr)
        else:
            expr = self._apply_row_filters(expr)
            expr = LimitQuery(limit_count=self.limit_count, binder=self.binder).apply(
                expr=expr
            )
            expr = OffsetQuery(
                query_offset=self.query_offset, binder=self.binder
            ).apply(expr=expr)
        expr = OrderQuery(sorted_orders=self.sorted_orders).apply(expr)
        return expr

    def _reset_query_parameters(self) -> None:
        """
        Although it should be created each time before the call we reset the key params
        anyway.
        """
        self.select_from = []
        self.columns = []
        self.used_aliases = []


def matched_rows_clause(
    model_cls: type["Model"],
    filter_clauses: list,
    exclude_clauses: list,
    select_related: list,
    binder: Optional["SlotBinder"],
    excludable: Optional["ExcludableItems"] = None,
) -> Any:
    """
    Return the condition keeping the rows of a model the filters select with
    outer joins, by primary key, for writes reading related models::

        tracks.id IN (SELECT ormar_matched.id FROM (
            SELECT tracks.id FROM tracks LEFT OUTER JOIN albums AS ... ON ...
            WHERE <filters>
        ) AS ormar_matched)

    The select is wrapped in a derived table, as MySQL does not let a
    statement select from the table it updates or deletes from (error
    1093). A composite primary key is compared as a tuple.

    :param model_cls: written model
    :type model_cls: type[Model]
    :param filter_clauses: filter actions and groups
    :type filter_clauses: list
    :param exclude_clauses: exclude actions and groups
    :type exclude_clauses: list
    :param select_related: relations the filters join
    :type select_related: list
    :param binder: names filter values for templates, None binds them as
        plain values
    :type binder: Optional[SlotBinder]
    :param excludable: selected fields, none excluded when not given
    :type excludable: Optional[ExcludableItems]
    :return: condition on the primary key columns
    :rtype: Any
    """
    matched = (
        Query(
            model_cls=model_cls,
            filter_clauses=filter_clauses,
            exclude_clauses=exclude_clauses,
            select_related=select_related,
            limit_count=None,
            offset=None,
            excludable=(
                excludable
                if excludable is not None
                else ormar.models.excludable.ExcludableItems()
            ),
            order_bys=None,
            limit_raw_sql=False,
            binder=binder,
        )
        .build_primary_key_select()
        .subquery(name="ormar_matched")
    )
    return model_cls.ormar_config.pk.row_value().in_(sqlalchemy.select(*matched.c))
