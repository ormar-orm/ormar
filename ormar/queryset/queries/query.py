from typing import TYPE_CHECKING, Any, Optional, Union, cast

import sqlalchemy
from sqlalchemy import Column, Select, Table, TextClause
from sqlalchemy.sql import Join
from sqlalchemy.sql.roles import FromClauseRole

import ormar  # noqa I100
from ormar.models.helpers.models import group_related_list
from ormar.queryset.actions.filter_action import FilterAction
from ormar.queryset.annotations import NO_ANNOTATIONS
from ormar.queryset.join import SqlJoin
from ormar.queryset.queries import FilterQuery, LimitQuery, OffsetQuery, OrderQuery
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

    ``inner_joins`` are the relation paths joined with an inner join instead
    of an outer one, the related rows ``select_for_update(of=...)`` locks.

    Example::

        # Track.album and Album.artist are required foreign keys
        Track.objects.select_for_update(of="album")
        # -> Query(..., select_related=["album"], inner_joins={"album"})
        #    SELECT tracks.*, <a>_albums.* FROM tracks
        #    JOIN albums AS <a>_albums ON <a>_albums.id = tracks.album
        #    FOR UPDATE OF tracks, <a>_albums   (<a> = alias_for("album"))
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
        inner_joins: frozenset[str] = frozenset(),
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
        self.inner_joins = inner_joins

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
        )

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
        columns = [*self.columns, *self.annotations.columns()]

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
                inner_joins=self.inner_joins,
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
        limit_qry = self._apply_filters(limit_qry)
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
        expr = self._apply_filters(expr)
        if not self._pagination_query_required():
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
