import asyncio
import decimal
import functools
from contextlib import aclosing
from typing import (
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Callable,
    Generic,
    Iterable,
    Literal,
    Optional,
    Sequence,
    TypeVar,
    Union,
    cast,
    overload,
)

import sqlalchemy

import ormar  # noqa I100
from ormar import MultipleMatches, NoMatch
from ormar.exceptions import (
    ModelListEmptyError,
    ModelPersistenceError,
    QueryDefinitionError,
)
from ormar.models.row_registry import RowRegistry
from ormar.protocols.queryset_protocol import NumberT, ValueT
from ormar.queryset import FieldAccessor, SelectAction
from ormar.queryset.actions.order_action import (
    AnnotationOrderAction,
    OrderAction,
    RandomOrder,
    expand_pk_orders,
)
from ormar.queryset.actions.query_action import join_paths
from ormar.queryset.actions.select_action import (
    expression_paths,
    resolve_expression,
)
from ormar.queryset.annotations import NO_ANNOTATIONS, Annotations
from ormar.queryset.clause import FilterGroup, QueryClause
from ormar.queryset.expressions import (
    AGGREGATE_FUNCTIONS,
    Aggregate,
    Expression,
    Random,
    aggregated_value,
    expression_key,
    expression_params,
    fields_read,
    other_rows_fields_read,
)
from ormar.queryset.prefetch import Prefetch
from ormar.queryset.queries.prefetch_query import PrefetchQuery
from ormar.queryset.queries.query import Query, matched_rows_clause
from ormar.queryset.queries.select_shape import (
    PLAIN_SHAPE,
    SelectShape,
    ValuesProjection,
    as_names,
)
from ormar.queryset.templates import (
    PKS_SLOT,
    AggregateColumn,
    SlotBinder,
    StatementTemplate,
    aggregate_statement,
    build_update_assignment,
    cached_statement,
    canonical_actions,
    clauses_cache_key,
    count_statement,
    excludable_cache_key,
    exists_statement,
    insert_statement,
    order_cache_key,
    release_values,
    template_cache_for,
    template_params,
    update_assignment_params,
    update_list_keys,
    update_values_key,
    update_values_params,
    value_params,
)
from ormar.queryset.utils import (
    extract_access_chains,
    get_or_create_with_retry,
    get_relationship_alias_model_and_str,
    normalize_slice,
    requested_groups,
    to_many_relation_paths,
    translate_pk_paths,
)
from ormar.queryset.values_columns import (
    extract_values,
    field_positions,
    joined_table_columns,
    values_column_map,
)
from ormar.queryset.write_statements import (
    BulkUpdateWrite,
    DeleteWrite,
    LockWrite,
    RowsLockWrite,
    UpdateLockedWrite,
    UpdateReturningWrite,
    UpdateWrite,
    WriteStatement,
    forward_join_conditions,
    row_template,
)

# rows built between yields to the event loop when materializing flat rows
FLAT_ROWS_CHUNK = 500


def dump_for_save(obj: "Model") -> dict:
    """
    Return the field values of a model with ``flat_row_model()`` for
    ``bulk_create``.

    Without relations, converted fields or custom serializers, pydantic's
    ``model_dump()`` returns the same values as a copy of the ``__dict__``,
    at a fraction of the cost::

        dump_for_save(obj=Author(id=1, name="a"))  # -> {"id": 1, "name": "a"}

    :param obj: model to save
    :type obj: Model
    :return: field values
    :rtype: dict
    """
    return dict(obj.__dict__)


def rows_by_columns(
    rows: list[dict[str, Any]], columns: tuple[str, ...]
) -> dict[tuple[str, ...], list[dict[str, Any]]]:
    """
    Group the rows of ``bulk_update`` by the updated columns each row holds, so
    a model holding only some fields (a key-only model, or one loaded without
    some columns) writes those, as its ``update()`` does. Rows holding none of
    them are left out.

    Example::

        rows_by_columns(
            rows=[{"new_id": 1, "new_name": "a"}, {"new_id": 2}],
            columns=("name",),
        )  # -> {("name",): [{"new_id": 1, "new_name": "a"}]}
        rows_by_columns(
            rows=[
                {"new_id": 1, "new_name": "a", "new_title": "t"},
                {"new_id": 2, "new_title": "u"},
            ],
            columns=("name", "title"),
        )
        # -> {
        #     ("name", "title"): [{"new_id": 1, "new_name": "a", "new_title": "t"}],
        #     ("title",): [{"new_id": 2, "new_title": "u"}],
        # }

    :param rows: parameters of each row, keyed ``new_<column>``
    :type rows: list[dict[str, Any]]
    :param columns: updated columns
    :type columns: tuple[str, ...]
    :return: rows by the columns they update
    :rtype: dict[tuple[str, ...], list[dict[str, Any]]]
    """
    all_keys = {"new_" + column for column in columns}
    groups: dict[tuple[str, ...], list[dict[str, Any]]] = {}
    for row in rows:
        row_columns = (
            columns
            if row.keys() >= all_keys
            else tuple(column for column in columns if "new_" + column in row)
        )
        if row_columns:
            groups.setdefault(row_columns, []).append(row)
    return groups


if TYPE_CHECKING:  # pragma no cover
    from ormar import Model
    from ormar.models import T
    from ormar.models.excludable import ExcludableItems, Slot
    from ormar.models.ormar_config import OrmarConfig
else:
    T = TypeVar("T", bound="Model")


#: attributes of a queryset by the arguments of ``__init__`` and
#: ``QuerySet.rebuild_self`` setting them
QUERYSET_ATTRIBUTES = {
    "filter_clauses": "filter_clauses",
    "exclude_clauses": "exclude_clauses",
    "select_related": "_select_related",
    "limit_count": "limit_count",
    "offset": "query_offset",
    "excludable": "_excludable",
    "order_bys": "order_bys",
    "prefetch_related": "_prefetch_related",
    "limit_raw_sql": "limit_sql_raw",
    "proxy_source_model": "proxy_source_model",
    "reverse_result": "_reverse_result",
    "prefetch_querysets": "_prefetch_querysets",
    "row_lock": "row_lock",
    "annotations": "_annotations",
    "shape": "_shape",
}


class QuerySet(Generic[T]):
    """
    Main class to perform database queries, exposed on each model as objects attribute.
    """

    def __init__(  # noqa CFQ002
        self,
        model_cls: Optional[type["T"]] = None,
        filter_clauses: Optional[list] = None,
        exclude_clauses: Optional[list] = None,
        select_related: Optional[list] = None,
        limit_count: Optional[int] = None,
        offset: Optional[int] = None,
        excludable: Optional["ExcludableItems"] = None,
        order_bys: Optional[list] = None,
        prefetch_related: Optional[list] = None,
        limit_raw_sql: bool = False,
        proxy_source_model: Optional[type["Model"]] = None,
        reverse_result: bool = False,
        prefetch_querysets: Optional[dict[str, "QuerySet"]] = None,
        row_lock: Optional[dict[str, bool]] = None,
        annotations: Optional[Annotations] = None,
        shape: Optional[SelectShape] = None,
    ) -> None:
        self.proxy_source_model = proxy_source_model
        self.model_cls = model_cls
        self.filter_clauses = [] if filter_clauses is None else filter_clauses
        self.exclude_clauses = [] if exclude_clauses is None else exclude_clauses
        self._select_related = [] if select_related is None else select_related
        self._prefetch_related = [] if prefetch_related is None else prefetch_related
        self.limit_count = limit_count
        self.query_offset = offset
        self._excludable = excludable or ormar.ExcludableItems()
        self.order_bys = order_bys or []
        self.limit_sql_raw = limit_raw_sql
        self._reverse_result = reverse_result
        self._prefetch_querysets: dict[str, "QuerySet"] = (
            {} if prefetch_querysets is None else prefetch_querysets
        )
        self.row_lock = row_lock or {}
        self._annotations: Annotations = annotations or NO_ANNOTATIONS
        self._shape: SelectShape = PLAIN_SHAPE if shape is None else shape

    @property
    def model_config(self) -> "OrmarConfig":
        """
        Shortcut to model class OrmarConfig set on QuerySet model.

        :return: OrmarConfig of the model
        :rtype: model's OrmarConfig
        """
        if not self.model_cls:  # pragma nocover
            raise ValueError("Model class of QuerySet is not initialized")
        return self.model_cls.ormar_config

    @property
    def model(self) -> type["T"]:
        """
        Shortcut to model class set on QuerySet.

        :return: model class
        :rtype: type[Model]
        """
        if not self.model_cls:  # pragma nocover
            raise ValueError("Model class of QuerySet is not initialized")
        return self.model_cls

    def rebuild_self(  # noqa: CFQ002
        self,
        filter_clauses: Optional[list] = None,
        exclude_clauses: Optional[list] = None,
        select_related: Optional[list] = None,
        limit_count: Optional[int] = None,
        offset: Optional[int] = None,
        excludable: Optional["ExcludableItems"] = None,
        order_bys: Optional[list] = None,
        prefetch_related: Optional[list] = None,
        limit_raw_sql: Optional[bool] = None,
        proxy_source_model: Optional[type["Model"]] = None,
        reverse_result: Optional[bool] = None,
        prefetch_querysets: Optional[dict[str, "QuerySet"]] = None,
        row_lock: Optional[dict[str, bool]] = None,
        annotations: Optional[Annotations] = None,
        shape: Optional[SelectShape] = None,
    ) -> "QuerySet":
        """
        Method that returns new instance of queryset based on passed params,
        all not passed params are taken from current values.

        Every chained call ends here, so the attributes are copied instead of
        passed through ``__init__``. A subclass is built by calling it, as it may
        keep state of its own that belongs to one queryset, e.g. fetched rows.

        Example::

            Author.objects.rebuild_self(limit_count=5).limit_count  # -> 5

        :return: changed copy of the queryset
        :rtype: QuerySet
        """
        passed = locals()
        if self.__class__ is not QuerySet:
            return self._rebuild_subclass(passed=passed)
        rebuilt = QuerySet.__new__(QuerySet)
        state = rebuilt.__dict__
        state.update(self.__dict__)
        for argument, attribute in QUERYSET_ATTRIBUTES.items():
            value = passed[argument]
            if value is not None:
                state[attribute] = value
        return rebuilt

    def _rebuild_subclass(self, passed: dict[str, Any]) -> "QuerySet":
        """
        Build a changed copy of a queryset of a subclass by calling the class.

        Example::

            # class Cached(QuerySet): rows = None
            Cached(model_cls=Author)._rebuild_subclass(passed={"limit_count": 5})
            # -> Cached with limit_count 5 and rows None

        :param passed: changed arguments of ``__init__``, None for unchanged ones
        :type passed: dict[str, Any]
        :return: changed copy of the queryset
        :rtype: QuerySet
        """
        arguments = {}
        for argument, attribute in QUERYSET_ATTRIBUTES.items():
            value = passed.get(argument)
            arguments[argument] = getattr(self, attribute) if value is None else value
        if not arguments["shape"]:
            # a subclass may list the arguments of __init__ known before shape
            del arguments["shape"]
        return self.__class__(model_cls=self.model_cls, **arguments)

    async def _prefetch_related_models(
        self, models: list["T"], rows: list
    ) -> list["T"]:
        """
        Performs prefetch query for selected models names.

        :param models: list of already parsed main Models from main query
        :type models: list[Model]
        :param rows: database rows from main query
        :type rows: list[sqlalchemy.engine.result.RowProxy]
        :return: list of models with prefetch models populated
        :rtype: list[Model]
        """
        query = PrefetchQuery(
            model_cls=self.model,
            excludable=self._excludable,
            prefetch_related=self._prefetch_related,
            select_related=self._select_related,
            orders_by=self.order_bys,
            prefetch_querysets=self._prefetch_querysets,
        )
        return await query.prefetch_related(models=models)  # type: ignore

    async def _process_query_result_rows(
        self, rows: list, plan_cache: Optional[dict] = None
    ) -> list["T"]:
        """
        Process database rows and initialize ormar Model from each of the rows.

        :param rows: list of database rows from query result
        :type rows: list[sqlalchemy.engine.result.RowProxy]
        :param plan_cache: optional row-extraction plan cache; ``iterate``
            passes a single dict shared across all chunks so amortization
            survives the per-chunk ``_process_query_result_rows`` boundary
        :type plan_cache: Optional[dict]
        :return: list of models
        :rtype: list[Model]
        """
        if plan_cache is None:
            plan_cache = {}
        if not self._select_related and self.model.trusted_row_construction():
            return await self._process_flat_rows(rows=rows, plan_cache=plan_cache)
        registry = RowRegistry()
        result_rows = []
        for i, row in enumerate(rows):
            result_rows.append(
                self.model.from_row(
                    row=row,
                    select_related=self._select_related,
                    excludable=self._excludable,
                    source_model=self.model,
                    proxy_source_model=self.proxy_source_model,
                    plan_cache=plan_cache,
                    registry=registry,
                )
            )
            if i % 100 == 99:  # pragma: no cover
                await asyncio.sleep(0)
        if self._annotations:
            self._annotations.attach(instances=result_rows, rows=rows)

        if result_rows:
            return self.model.merge_instances_list(  # type: ignore[return-value]
                result_rows,  # type: ignore[arg-type]
                excludable=self._excludable,
            )
        return cast(list["T"], result_rows)

    async def _process_flat_rows(self, rows: list, plan_cache: dict) -> list["T"]:
        """
        Build models of rows without joined relations of models with
        ``trusted_row_construction()`` (see ``ModelRow.from_flat_rows``).

        The rows are built in chunks of ``FLAT_ROWS_CHUNK`` with a yield to the
        event loop in between, so a large result does not block other tasks
        for the whole time it takes to build.

        :param rows: list of database rows from query result
        :type rows: list
        :param plan_cache: row-extraction plan cache
        :type plan_cache: dict
        :return: list of models
        :rtype: list[Model]
        """
        result: list["T"] = []
        registry = RowRegistry()
        annotations = self._annotations
        for start in range(0, len(rows), FLAT_ROWS_CHUNK):
            if start:
                await asyncio.sleep(0)
            chunk = rows[start : start + FLAT_ROWS_CHUNK]
            instances = cast(
                list["T"],
                self.model.from_flat_rows(
                    rows=chunk,
                    excludable=self._excludable,
                    plan_cache=plan_cache,
                    registry=registry,
                ),
            )
            if annotations:
                annotations.attach(instances=instances, rows=chunk)
            result.extend(instances)
        return result

    def _resolve_filter_groups(
        self, groups: Any
    ) -> tuple[list[FilterGroup], list[str]]:
        """
        Resolves filter groups to populate FilterAction params in group tree.

        :param groups: tuple of FilterGroups
        :type groups: Any
        :return: list of resolver groups
        :rtype: tuple[list[FilterGroup], list[str]]
        """
        filter_groups = []
        select_related = self._select_related
        if groups:
            for group in groups:
                if not isinstance(group, FilterGroup):
                    raise QueryDefinitionError(
                        "Only ormar.and_ and ormar.or_ "
                        "can be passed as filter positional"
                        " arguments,"
                        "other values need to be passed by"
                        "keyword arguments"
                    )
                _, select_related = group.resolve(
                    model_cls=self.model,
                    select_related=select_related,
                    filter_clauses=self.filter_clauses,
                )
                filter_groups.append(group)
        return filter_groups, select_related

    @staticmethod
    def check_single_result_rows_count(rows: Sequence[Optional["T"]]) -> None:
        """
        Verifies if the result has one and only one row.

        :param rows: one element list of Models
        :type rows: list[Model]
        """
        if not rows or rows[0] is None:
            raise NoMatch()
        if len(rows) > 1:
            raise MultipleMatches()

    @property
    def table(self) -> sqlalchemy.Table:
        """
        Shortcut to models table from OrmarConfig.

        :return: database table
        :rtype: sqlalchemy.Table
        """
        return self.model_config.table

    def build_select_expression(
        self,
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        order_bys: Optional[list] = None,
        binder: Optional[SlotBinder] = None,
        projection: Optional[ValuesProjection] = None,
    ) -> sqlalchemy.sql.Select:
        """
        Constructs the actual database query used in the QuerySet.
        If any of the params is not passed the QuerySet own value is used.

        :param limit: number to limit the query
        :type limit: int
        :param offset: number to offset by
        :type offset: int
        :param order_bys: list of order-by fields names
        :type order_bys: list
        :param binder: names per-call values for statement templates, if given
        :type binder: Optional[SlotBinder]
        :param projection: what ``values()`` of a distinct queryset returns
        :type projection: Optional[ValuesProjection]
        :return: built sqlalchemy select expression
        :rtype: sqlalchemy.sql.selectable.Select
        """
        qry = Query(
            model_cls=self.model,
            select_related=self._select_related,
            filter_clauses=self.filter_clauses,
            exclude_clauses=self.exclude_clauses,
            offset=offset or self.query_offset,
            excludable=self._excludable,
            order_bys=order_bys or self.order_bys,
            limit_raw_sql=self.limit_sql_raw,
            limit_count=limit if limit is not None else self.limit_count,
            binder=binder,
            annotations=self._annotations,
            shape=self._shape,
            projection=projection,
            kept_order_bys=(
                self._kept_order_bys() if self._shape.distinct_on else None
            ),
        )
        exp = qry.build_select_expression()
        if self.row_lock:
            exp = exp.with_for_update(of=self.table, **self.row_lock)
        return exp

    def build_select_template(
        self,
        variant: tuple = (),
        limit: Optional[int] = None,
        offset: Optional[int] = None,
        order_bys: Optional[list] = None,
        wrap: Optional[Callable[[sqlalchemy.sql.Select], Any]] = None,
        projection: Optional[ValuesProjection] = None,
    ) -> StatementTemplate:
        """
        Return the read statement for this queryset from the model's template
        cache (building and caching it on the first call of a cache key) together
        with the values to bind for this call::

            Author.objects.filter(name="a").build_select_template()
            # -> StatementTemplate(statement=SELECT ... WHERE name = :ormar_p0,
            #                      params={"ormar_p0": "a"})

        Every read that runs a select (``all``, ``get``, ``first``,
        ``iterate``, ``values``, ``exists``, ``count`` and the aggregates)
        goes through here instead of ``build_select_expression``. A statement
        that is not a plain select passes ``wrap`` to build the executed
        statement around the select and ``variant`` to keep its cache key apart
        from the plain select's, e.g. ``count()`` passes
        ``variant=("count", distinct)`` and ``wrap=count_statement``.

        On a cache hit nothing is built: only the cache key and the values are
        collected from the queryset.

        :param variant: how the select is used (plain, count, aggregate, ...)
        :type variant: tuple
        :param limit: number to limit the query
        :type limit: Optional[int]
        :param offset: number to offset by
        :type offset: Optional[int]
        :param order_bys: list of order actions
        :type order_bys: Optional[list]
        :param wrap: turns the built select into the executed statement
        :type wrap: Optional[Callable[[sqlalchemy.sql.Select], Any]]
        :param projection: what ``values()`` of a distinct queryset returns
        :type projection: Optional[ValuesProjection]
        A wrapped statement returns no rows, so it is built without the
        annotations and the orders by them.

        :raises QueryDefinitionError: if a ``select_for_update`` queryset runs
            outside a transaction or as count, exists or an aggregate
        :return: statement and values to bind
        :rtype: StatementTemplate
        """
        if self._shape.group_by and projection is None:
            raise QueryDefinitionError(
                "group_by() querysets return their groups with values() and "
                "values_list(), count() and exists(), not models or aggregates"
            )
        wrapped = self if wrap is None else self._without_projection()
        if wrapped is not self:
            return wrapped.build_select_template(
                variant=variant,
                limit=limit,
                offset=offset,
                order_bys=order_bys,
                wrap=wrap,
                projection=projection,
            )
        if self.row_lock:
            if wrap is not None:
                raise QueryDefinitionError(
                    "select_for_update cannot lock count, exists or aggregates, "
                    "use get_or_none() / limit(1).values_list('id') instead."
                )
            if projection is not None and not self._shape.distinct_on:
                raise QueryDefinitionError(
                    "select_for_update cannot lock the values of distinct() and "
                    "group_by(), which belong to no single row."
                )
            if self.model_config.database.get_transaction_connection() is None:
                raise QueryDefinitionError(
                    "select_for_update has to run inside a transaction."
                )
        actions = canonical_actions(
            filter_clauses=self.filter_clauses, exclude_clauses=self.exclude_clauses
        )
        params = template_params(
            actions=actions,
            limit=limit if limit is not None else self.limit_count,
            offset=offset or self.query_offset,
        )
        if self._annotations:
            params.update(self._annotations.params())
        for condition in self._shape.having:
            if condition.binds:
                params[condition.slot] = condition.value
        key = self.select_cache_key(
            variant=variant,
            limit=limit,
            offset=offset,
            order_bys=order_bys,
            projection=projection,
        )
        cache = template_cache_for(model_cls=self.model)
        statement = cache.get(key)
        if statement is None:
            statement = self.build_template_statement(
                actions=actions,
                limit=limit,
                offset=offset,
                order_bys=order_bys,
                wrap=wrap,
                projection=projection,
            )
            cache.put(key=key, statement=statement)
        return StatementTemplate(statement=statement, params=params)

    def build_template_statement(
        self,
        actions: list,
        limit: Optional[int],
        offset: Optional[int],
        order_bys: Optional[list],
        wrap: Optional[Callable[[sqlalchemy.sql.Select], Any]],
        projection: Optional[ValuesProjection],
    ) -> Any:
        """
        Build the read statement of a new cache key with named value slots, the
        statement that is then cached.

        The select is built by ``build_select_expression`` as usual, but with a
        ``SlotBinder`` that turns every filter value, the limit and the offset
        into a named bind parameter. ``wrap`` then builds the executed statement
        around it, and the values of this first call are cleared from the
        result (see ``release_values``).

        :param actions: filter actions in canonical order
        :type actions: list
        :param limit: number to limit the query
        :type limit: Optional[int]
        :param offset: number to offset by
        :type offset: Optional[int]
        :param order_bys: list of order actions
        :type order_bys: Optional[list]
        :param wrap: turns the built select into the executed statement
        :type wrap: Optional[Callable[[sqlalchemy.sql.Select], Any]]
        :param projection: what ``values()`` of a distinct queryset returns
        :type projection: Optional[ValuesProjection]
        :return: statement to execute
        :rtype: Any
        """
        binder = SlotBinder(actions=actions)
        select = self.build_select_expression(
            limit=limit,
            offset=offset,
            order_bys=order_bys,
            binder=binder,
            projection=projection,
        )
        statement = wrap(select) if wrap is not None else select
        release_values(statement=statement)
        return statement

    def build_write_template(
        self, statement: type[WriteStatement], values: dict
    ) -> StatementTemplate:
        """
        Return the filtered update or delete of this queryset, or a statement
        of ``update_returning()`` (see ``write_statements``), from the model's
        template cache, with the values to bind::

            Author.objects.filter(score__lt=5).build_write_template(
                statement=UpdateWrite, values={"name": "x"}
            )
            # -> UPDATE authors SET name=:ormar_v0 WHERE authors.score < :ormar_p0
            #    {"ormar_p0": 5, "ormar_v0": "x"}

        The cache key is the statement class, the filter and exclude clauses
        (see ``templates.clauses_cache_key``), the joined relations (filters
        on related models select the matched primary keys through them) and
        the updated column names. Updates and deletes take no ordering or
        limit, so nothing else changes their SQL. Filter values are named by
        ``SlotBinder`` like in reads, updated values like in single-row writes
        (``ormar_v{i}``).

        :param statement: statement class
        :type statement: type[WriteStatement]
        :param values: updated values by column name (empty for delete)
        :type values: dict
        :raises QueryDefinitionError: if the queryset keeps rows with
            ``distinct(on=...)`` or groups them, which writes do not apply
        :return: statement and values to bind
        :rtype: StatementTemplate
        """
        if self._shape.distinct_on or self._shape.group_by:
            raise QueryDefinitionError(
                "update() and delete() do not apply distinct(on=...) and "
                "group_by(), select the primary keys of the rows first and filter "
                "by them instead"
            )
        actions = canonical_actions(
            filter_clauses=self.filter_clauses, exclude_clauses=self.exclude_clauses
        )
        names = tuple(sorted(values))
        params = template_params(actions=actions, limit=None, offset=None)
        for index, name in enumerate(names):
            params.update(expression_params(value=values[name], slot=f"ormar_v{index}"))
        key = (
            statement,
            clauses_cache_key(clauses=self.filter_clauses),
            clauses_cache_key(clauses=self.exclude_clauses),
            tuple(self._select_related),
            tuple(
                (name, expression_key(node=values[name]))
                if isinstance(values[name], Expression)
                else name
                for name in names
            ),
        )
        cache = template_cache_for(model_cls=self.model)
        cached = cache.get(key)
        if cached is None:
            cached = statement.make(
                model=self.model,
                queryset=self,
                values=values,
                binder=SlotBinder(actions=actions),
            )
            release_values(statement=cached)
            cache.put(key=key, statement=cached)
        return StatementTemplate(statement=cached, params=params)

    def matched_rows_clause(self, binder: Optional[SlotBinder]) -> Any:
        """
        Return the condition keeping the rows this queryset selects, by primary
        key, for an update or delete filtering on related models (see
        ``queries.matched_rows_clause``).

        :param binder: names filter values for templates, None binds them as
            plain values
        :type binder: Optional[SlotBinder]
        :return: condition on the primary key columns
        :rtype: Any
        """
        return matched_rows_clause(
            model_cls=self.model,
            filter_clauses=self.filter_clauses,
            exclude_clauses=self.exclude_clauses,
            select_related=self._select_related,
            binder=binder,
            excludable=self._excludable,
        )

    def limit_cache_key(self, limit: Optional[int]) -> tuple:
        """
        Return how the effective limit changes the SQL: whether a LIMIT is
        applied at all, and whether it is non-zero (only a non-zero limit with
        ``select_related`` builds the pagination subquery). The limit value
        itself is bound, so ``limit(5)`` and ``limit(10)`` share a statement::

            limit(None) -> (False, False)
            limit(0)    -> (True, False)
            limit(10)   -> (True, True)

        :param limit: limit passed to ``build_select_expression``
        :type limit: Optional[int]
        :return: limit presence and truthiness
        :rtype: tuple
        """
        effective = limit if limit is not None else self.limit_count
        return effective is not None, bool(effective)

    def select_cache_key(
        self,
        variant: tuple,
        limit: Optional[int],
        offset: Optional[int],
        order_bys: Optional[list],
        projection: Optional[ValuesProjection] = None,
    ) -> tuple:
        """
        Return the cache key of the statement ``build_select_expression`` would build
        with the given arguments: everything that changes its SQL text and none
        of the bound values. Two querysets with the same key must build the
        same SQL, or one would run the other's statement, so each part covers
        one input of the build:

        * ``variant`` - plain select, exists, count or aggregate
        * filter and exclude clauses - see ``clauses_cache_key``
        * ``select_related`` - the joins
        * selected fields - see ``excludable_cache_key``
        * ordering - see ``order_cache_key``
        * limit and offset presence - see ``limit_cache_key``
        * ``limit_raw_sql`` - limit on raw rows instead of main models
        * ``row_lock`` - the ``select_for_update`` options
        * annotations - see ``Annotations.cache_key``
        * distinct rows and groups - see ``SelectShape.cache_key`` - and what their
          ``values()`` return

        Any new queryset option that changes the built SQL has to be added
        here; the cross check of the test suite fails when one is missing.

        :param variant: how the select is used (plain, count, aggregate, ...)
        :type variant: tuple
        :param limit: limit passed to ``build_select_expression``
        :type limit: Optional[int]
        :param offset: offset passed to ``build_select_expression``
        :type offset: Optional[int]
        :param order_bys: order actions passed to ``build_select_expression``
        :type order_bys: Optional[list]
        :param projection: what ``values()`` of a distinct queryset returns
        :type projection: Optional[ValuesProjection]
        :return: hashable cache key of the statement
        :rtype: tuple
        """
        return (
            variant,
            clauses_cache_key(clauses=self.filter_clauses),
            clauses_cache_key(clauses=self.exclude_clauses),
            tuple(self._select_related),
            excludable_cache_key(excludable=self._excludable),
            order_cache_key(order_bys=order_bys or self.order_bys),
            self.limit_cache_key(limit=limit),
            bool(offset or self.query_offset),
            self.limit_sql_raw,
            tuple(self.row_lock.items()),
            self._annotations.cache_key(),
            (
                ()
                if not self._shape
                else (
                    self._shape.cache_key(order_bys=self._kept_order_bys()),
                    projection,
                )
            ),
        )

    def _kept_order_bys(self) -> list["OrderAction"]:
        """
        Return the orders ``distinct(on=...)`` picks the first row by: the
        ones of ``order_by()``, also when ``last()``, ``get()`` or a negative
        slice reads the kept rows in another order.

        Example::

            queryset = Book.objects.distinct(on="author").order_by("-year")
            queryset[-1:].order_bys  # -> [OrderAction("year")], reversed
            queryset[-1:]._kept_order_bys()  # -> [OrderAction("-year")]

        :return: orders of the rows before any reversal
        :rtype: list[OrderAction]
        """
        if not self._reverse_result:
            return self.order_bys
        return [order.flipped() for order in self.order_bys]

    def filter(  # noqa: A003
        self, *args: Any, _exclude: bool = False, **kwargs: Any
    ) -> "QuerySet[T]":
        """
        Allows you to filter by any `Model` attribute/field
        as well as to fetch instances, with a filter across an FK relationship.

        You can use special filter suffix to change the filter operands:

        *  exact - like `album__name__exact='Malibu'` (exact match)
        *  iexact - like `album__name__iexact='malibu'` (exact match case insensitive)
        *  contains - like `album__name__contains='Mal'` (sql like)
        *  icontains - like `album__name__icontains='mal'` (sql like case insensitive)
        *  in - like `album__name__in=['Malibu', 'Barclay']` (sql in)
        *  isnull - like `album__name__isnull=True` (sql is null)
           (isnotnull `album__name__isnull=False` (sql is not null))
        *  gt - like `position__gt=3` (sql >)
        *  gte - like `position__gte=3` (sql >=)
        *  lt - like `position__lt=3` (sql <)
        *  lte - like `position__lte=3` (sql <=)
        *  startswith - like `album__name__startswith='Mal'` (exact start match)
        *  istartswith - like `album__name__istartswith='mal'` (case insensitive)
        *  endswith - like `album__name__endswith='ibu'` (exact end match)
        *  iendswith - like `album__name__iendswith='IBU'` (case insensitive)

        Note that you can also use python style filters - check the docs!

        :param _exclude: flag if it should be exclude or filter
        :type _exclude: bool
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: filtered QuerySet
        :rtype: QuerySet
        """
        filter_groups, select_related = self._resolve_filter_groups(groups=args)
        qryclause = QueryClause(
            model_cls=self.model,
            select_related=select_related,
            filter_clauses=self.filter_clauses,
        )
        if _exclude:
            own_clauses, select_related = qryclause.prepare_filter(
                _own_only=True, **kwargs
            )
            if not own_clauses and not filter_groups:
                return self.rebuild_self(select_related=select_related)
            # groups are already resolved, so own actions are attached directly
            exclude_group = FilterGroup(*filter_groups)
            exclude_group.actions = own_clauses
            return self.rebuild_self(
                exclude_clauses=self.exclude_clauses + [exclude_group],
                select_related=select_related,
            )
        filter_clauses, select_related = qryclause.prepare_filter(**kwargs)
        return self.rebuild_self(
            filter_clauses=filter_clauses + filter_groups,  # type: ignore
            select_related=select_related,
        )

    def exclude(self, *args: Any, **kwargs: Any) -> "QuerySet[T]":  # noqa: A003
        """
        Works exactly the same as filter and all modifiers (suffixes) are the same,
        but returns a *not* condition.

        So if you use `filter(name='John')` which is `where name = 'John'` in SQL,
        the `exclude(name='John')` equals to `where name <> 'John'`

        Note that all conditions are joined so if you pass multiple values it
        becomes a union of conditions.

        `exclude(name='John', age>=35)` will become
        `where not (name='John' and age>=35)`

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: filtered QuerySet
        :rtype: QuerySet
        """
        return self.filter(_exclude=True, *args, **kwargs)

    def select_related(self, related: Union[list, str, FieldAccessor]) -> "QuerySet[T]":
        """
        Allows to prefetch related models during the same query.

        **With `select_related` always only one query is run against the database**,
        meaning that one (sometimes complicated) join is generated and later nested
        models are processed in python.

        To fetch related model use `ForeignKey` names.

        To chain related `Models` relation use double underscores between names.

        :param related: list of relation field names, can be linked by '__' to nest
        :type related: Union[list, str]
        :return: QuerySet
        :rtype: QuerySet
        """
        if not isinstance(related, list):
            related = [related]
        related = cast(list, extract_access_chains(related))

        related = sorted(list(set(list(self._select_related) + related)))
        return self.rebuild_self(select_related=related)

    def select_all(
        self,
        follow: bool = False,
        max_depth: Optional[int] = None,
        follow_reverse: Union[bool, int] = 0,
    ) -> "QuerySet[T]":
        """
        By default adds only directly related models.

        If follow=True is set it adds also related models of related models.

        To not get stuck in an infinite loop as related models also keep a relation
        to parent model visited models set is kept.

        That way already visited models that are nested are loaded, but the load do not
        follow them inside. So Model A -> Model B -> Model C -> Model A -> Model X
        will load second Model A but will never follow into Model X.
        Nested relations of those kind need to be loaded manually.

        :param follow: flag to trigger deep save -
        by default only directly related models are saved
        with follow=True also related models of related models are saved
        :type follow: bool
        :param max_depth: number of relations to follow at most with
            follow=True, forward foreign keys ``DEFAULT_FOLLOW_DEPTH`` (5) deep by
            default
        :type max_depth: Optional[int]
        :param follow_reverse: number of first levels where follow=True also
            follows reverse and many to many relations, ``True`` = 1
        :type follow_reverse: Union[bool, int]
        :return: reloaded Model
        :rtype: Model
        """
        relations = list(self.model.extract_related_names())
        if follow:
            relations = self.model._follow_relation_paths(
                max_depth=max_depth, follow_reverse=follow_reverse
            )
        return self.rebuild_self(select_related=relations)

    def prefetch_related(
        self, related: Union[list, str, FieldAccessor, Prefetch]
    ) -> "QuerySet[T]":
        """
        Allows to prefetch related models during query - but opposite to
        `select_related` each subsequent model is fetched in a separate database query.

        **With `prefetch_related` always one query per Model is run against the
        database**, meaning that you will have multiple queries executed one
        after another.

        To fetch related model use `ForeignKey` names.

        To chain related `Models` relation use double underscores between names.

        :param related: list of relation field names, can be linked by '__' to nest
        :type related: Union[list, str]
        :return: QuerySet
        :rtype: QuerySet
        """
        if not isinstance(related, list):
            related = [related]
        querysets = dict(self._prefetch_querysets)
        for item in related:
            if isinstance(item, Prefetch):
                if not isinstance(item.queryset, QuerySet):
                    raise QueryDefinitionError(
                        f"Prefetch queryset must be a QuerySet, got {item.queryset!r}."
                    )
                (path,) = extract_access_chains([item.relation])
                querysets[path] = item.queryset
        related = [
            item.relation if isinstance(item, Prefetch) else item for item in related
        ]
        related = cast(list, extract_access_chains(related))

        related = list(set(list(self._prefetch_related) + related))
        return self.rebuild_self(prefetch_related=related, prefetch_querysets=querysets)

    def flatten_fields(
        self,
        columns: Union[list, str, set, tuple, dict, FieldAccessor],
    ) -> "QuerySet[T]":
        """
        Render selected related models as their primary-key value on
        ``model_dump()`` instead of the default nested dict.

        Accepts the same input forms as :py:meth:`fields` / :py:meth:`exclude_fields`
        plus ``FieldAccessor`` / list of accessors. Missing relations are
        auto-loaded: single-valued foreign keys go into ``select_related``,
        many-to-many and reverse relations into ``prefetch_related``.

        Chained calls merge. A flatten directive conflicts with any include or
        exclude sub-field selection on the same relation (scalar output has no
        place for children).

        :param columns: relations to flatten on serialization
        :type columns: Union[list, str, set, tuple, dict, FieldAccessor]
        :return: new QuerySet with the flatten spec applied
        :rtype: QuerySet[T]
        """
        normalized = extract_access_chains(columns)

        excludable = ormar.ExcludableItems.from_excludable(self._excludable)
        excludable.build(
            items=normalized,
            model_cls=self.model_cls,  # type: ignore
            slot="flatten",
        )
        excludable.validate_flatten_vs_excludable(
            source_model=self.model_cls  # type: ignore
        )

        select_to_add, prefetch_to_add = self._classify_flatten_paths(
            excludable.flatten_paths
        )
        new_select = sorted(set(self._select_related) | select_to_add)
        new_prefetch = sorted(set(self._prefetch_related) | prefetch_to_add)
        return self.rebuild_self(
            excludable=excludable,
            select_related=new_select,
            prefetch_related=new_prefetch,
        )

    def _classify_flatten_paths(
        self, paths: Iterable[tuple[str, ...]]
    ) -> tuple[set[str], set[str]]:
        """
        Split flatten tuple paths into ``select_related`` (single-valued FK,
        incl. self-ref) and ``prefetch_related`` (m2m / reverse) buckets so
        the caller can auto-add whichever the user hasn't loaded already.

        :param paths: pre-split tuple paths collected during flatten build
        :type paths: Iterable[tuple[str, ...]]
        :return: (paths for select_related, paths for prefetch_related) — each
            as dunder strings for downstream ``select_related`` /
            ``prefetch_related`` call sites
        :rtype: tuple[set[str], set[str]]
        """
        select_paths: set[str] = set()
        prefetch_paths: set[str] = set()
        source_model = self.model
        for parts in paths:
            parent_model: type["Model"] = source_model
            if len(parts) > 1:
                _, parent_model, _, _ = get_relationship_alias_model_and_str(
                    source_model=source_model,
                    related_parts=list(parts[:-1]),
                )
            field = parent_model.ormar_config.model_fields[parts[-1]]
            bucket = (
                prefetch_paths
                if getattr(field, "is_multi", False) or getattr(field, "virtual", False)
                else select_paths
            )
            bucket.add("__".join(parts))
        return select_paths, prefetch_paths

    def fields(
        self, columns: Union[list, str, set, dict], slot: "Slot" = "include"
    ) -> "QuerySet[T]":
        """
        With `fields()` you can select subset of model columns to limit the data load.

        Note that `fields()` and `exclude_fields()` works both for main models
        (on normal queries like `get`, `all` etc.)
        as well as `select_related` and `prefetch_related`
        models (with nested notation).

        You can select specified fields by passing a `str, list[str], set[str] or
        dict` with nested definition.

        To include related models use notation
        `{related_name}__{column}[__{optional_next} etc.]`.

        `fields()` can be called several times, building up the columns to select.

        If you include related models into `select_related()` call but you won't specify
        columns for those models in fields - implies a list of all fields for
        those nested models.

        Mandatory fields cannot be excluded as it will raise `ValidationError`,
        to exclude a field it has to be nullable.

        Pk column cannot be excluded - it's always auto added even if
        not explicitly included.

        You can also pass fields to include as dictionary or set.

        To mark a field as included in a dictionary use it's name as key
        and ellipsis as value.

        To traverse nested models use nested dictionaries.

        To include fields at last level instead of nested dictionary a set can be used.

        To include whole nested model specify model related field name and ellipsis.

        :param slot: which Excludable slot to write into ("include" or "exclude")
        :type slot: Slot
        :param columns: columns to include
        :type columns: Union[list, str, set, dict]
        :return: QuerySet
        :rtype: QuerySet
        """
        excludable = ormar.ExcludableItems.from_excludable(self._excludable)
        excludable.build(
            items=columns,
            model_cls=self.model_cls,  # type: ignore
            slot=slot,
        )
        if excludable.flatten_paths:
            excludable.validate_flatten_vs_excludable(
                source_model=self.model_cls  # type: ignore
            )

        return self.rebuild_self(excludable=excludable)

    def exclude_fields(self, columns: Union[list, str, set, dict]) -> "QuerySet[T]":
        """
        With `exclude_fields()` you can select subset of model columns that will
        be excluded to limit the data load.

        It's the opposite of `fields()` method so check documentation above
        to see what options are available.

        Especially check above how you can pass also nested dictionaries
        and sets as a mask to exclude fields from whole hierarchy.

        Note that `fields()` and `exclude_fields()` works both for main models
        (on normal queries like `get`, `all` etc.)
        as well as `select_related` and `prefetch_related` models
        (with nested notation).

        Mandatory fields cannot be excluded as it will raise `ValidationError`,
        to exclude a field it has to be nullable.

        Pk column cannot be excluded - it's always auto added even
        if explicitly excluded.

        :param columns: columns to exclude
        :type columns: Union[list, str, set, dict]
        :return: QuerySet
        :rtype: QuerySet
        """
        return self.fields(columns=columns, slot="exclude")

    def order_by(
        self, columns: Union[list, str, OrderAction, RandomOrder, Random]
    ) -> "QuerySet[T]":
        """
        With `order_by()` you can order the results from database based on your
        choice of fields.

        You can provide a string with field name or list of strings with fields names.

        Ordering in sql will be applied in order of names you provide in order_by.

        By default if you do not provide ordering `ormar` explicitly orders by
        all primary keys

        If you are sorting by nested models that causes that the result rows are
        unsorted by the main model `ormar` will combine those children rows into
        one main model.

        The main model will never duplicate in the result

        To order by main model field just provide a field name

        To sort on nested models separate field names with dunder '__'.

        You can sort this way across all relation types -> `ForeignKey`,
        reverse virtual FK and `ManyToMany` fields.

        To sort in descending order provide a hyphen in front of the field name

        To sort randomly provide ``"?"``, ``ormar.random()`` or ``ormar.Random()``

        To sort by an annotation provide its name, after the ``annotate()``
        call adding it

        :param columns: columns by which models should be sorted
        :type columns: Union[list, str]
        :raises QueryDefinitionError: if a name without relations is neither
            a field nor an annotation
        :return: QuerySet
        :rtype: QuerySet
        """
        if not isinstance(columns, list):
            columns = [columns]
        orders_by = expand_pk_orders(
            model_cls=self.model, columns=columns, annotations=self._annotations
        )

        order_bys = self.order_bys + [x for x in orders_by if x not in self.order_bys]
        return self.rebuild_self(order_bys=order_bys)

    def annotate(self, **expressions: Any) -> "QuerySet[T]":
        """
        Add values computed by the database for each row, by name::

            users = (
                await User.objects.annotate(
                    active=ormar.Count("bookings").filter(status="active")
                )
                .order_by(["-active", "id"])
                .limit(20)
                .all()
            )
            ormar.annotations_of(users[0])["active"]

        An annotation is any expression: an aggregate of related rows
        (``Count``, ``Sum``...), ``Func``, ``Case`` or arithmetic of fields
        of the model and of models reached through foreign keys, which are
        joined like ``select_related``. Read the values with
        ``ormar.annotations_of()`` or name them in ``values()``, order by
        them with ``order_by()`` called after ``annotate()``. They are not
        fields: not dumped and not saved. After ``group_by()`` the aggregates
        aggregate the rows of each group.

        :param expressions: expressions by annotation name
        :type expressions: Any
        :raises QueryDefinitionError: if a name is a field, relation or
            column of the model or already annotated, or a value is not an
            expression or reads a reverse or many to many relation
        :return: QuerySet
        :rtype: QuerySet
        """
        annotations = self._annotations.add(
            model=self.model,
            expressions=expressions,
            group_paths=self._shape.group_paths if self._shape.group_by else None,
        )
        select_related = join_paths(
            select_related=self._select_related,
            paths=(path for name in expressions for path in annotations[name].paths()),
        )
        return self.rebuild_self(annotations=annotations, select_related=select_related)

    def distinct(
        self, on: Union[str, FieldAccessor, list, None] = None
    ) -> "QuerySet[T]":
        """
        Keep distinct rows: drop repeated values from ``values()``, or keep
        one row per combination of the ``on`` fields, e.g. the newest book of
        each author.

        Without ``on`` ``values()`` and ``values_list()`` return each
        combination of the returned values once, e.g. rows repeated by a
        filter on a reverse relation. Models are always returned once, so
        ``all()``, ``get()`` and ``count()`` do not change.

        With ``on`` the queryset keeps one row per combination of the given
        fields, of the rows matching the filters: the first one in the order
        of ``order_by()``.

        Example::

            # authors Ann (books 2000, 2010), Bob (2005, 2007), Cid (1999)
            await (
                Author.objects.filter(books__year__gt=2000)
                .distinct()
                .values_list("name", flatten=True)
            )
            # -> ["Ann", "Bob"]  (Bob once, though two of his books match)

            await (
                Book.objects.distinct(on=["author"])
                .order_by("-year")
                .values_list("year", flatten=True)
            )
            # -> [2010, 2007, 1999]  (the newest book of each author)

        The fields belong to the model or to models reached through foreign
        keys, which are joined like in ``select_related()``.

        :param on: fields keeping one row per combination of their values
        :type on: Union[str, FieldAccessor, list, None]
        :raises QueryDefinitionError: if a field is not a field of the model
            or of a model reached through foreign keys, or ``on`` is empty
        :return: QuerySet
        :rtype: QuerySet
        """
        shape = self._shape.with_distinct(
            model_cls=self.model, on=extract_access_chains(on)
        )
        return self.rebuild_self(
            shape=shape,
            select_related=join_paths(
                select_related=self._select_related, paths=shape.distinct_on
            ),
        )

    def group_by(self, columns: Union[str, FieldAccessor, list]) -> "QuerySet[T]":
        """
        Group the rows by fields and annotations, for ``values()`` and
        ``values_list()`` returning one row per group, e.g. the number of
        books of each author.

        Example::

            # Ann: books of 2000 and 2010, Bob: 2005 and 2007, Cid: 1999
            await (
                Book.objects.group_by("author__name")
                .annotate(books=ormar.Count("id"), newest=ormar.Max("year"))
                .having(books__gt=1)
                .order_by("-books")
                .values()
            )
            # -> [
            #     {"author__name": "Ann", "books": 2, "newest": 2010},
            #     {"author__name": "Bob", "books": 2, "newest": 2007},
            # ]

        The fields belong to the model or to models reached through foreign
        keys, which are joined like in ``select_related()``. Annotations
        added before ``group_by()`` have to be named in it, they group the
        rows too. Aggregates given to ``annotate()`` after ``group_by()``
        aggregate the rows of each group: ``Count("id")`` counts them,
        ``Sum("price")`` adds up a field, also of a model reached through
        foreign keys. Each row matching the filters is aggregated once,
        also when it matches several rows of a reverse or many to many relation.

        :param columns: grouping fields and annotation names
        :type columns: Union[str, FieldAccessor, list]
        :raises QueryDefinitionError: if a name is not a field of the model or
            of a model reached through foreign keys, or an annotation is not
            named, or the queryset is distinct or grouped already
        :return: QuerySet
        :rtype: QuerySet
        """
        shape = self._shape.with_group_by(
            model_cls=self.model,
            names=as_names(names=extract_access_chains(columns)),
            annotations=self._annotations,
        )
        return self.rebuild_self(
            shape=shape,
            select_related=join_paths(
                select_related=self._select_related, paths=shape.group_by
            ),
        )

    def having(self, **conditions: Any) -> "QuerySet[T]":
        """
        Keep the groups of ``group_by()`` matching the conditions, on its
        fields and annotations, joined with the conditions of earlier calls
        by AND. It is the ``filter()`` of groups: ``filter()`` keeps rows
        before they are grouped.

        Example::

            # Ann (id 1): 2 books, Bob (id 2): 2 books, Cid (id 3): 1 book
            await (
                Book.objects.group_by("author")
                .annotate(books=Count("id"))
                .having(books__gte=2, author__in=[1, 3])
                .values()
            )
            # -> [{"author": 1, "books": 2}]

        The operators are ``exact`` (the default), ``ne``, ``gt``, ``gte``,
        ``lt``, ``lte``, ``in`` and ``isnull``.

        :param conditions: ``<name>__<operator>`` and the compared value
        :type conditions: Any
        :raises QueryDefinitionError: if the queryset is not grouped or a name
            is neither a ``group_by()`` field nor an annotation
        :return: QuerySet
        :rtype: QuerySet
        """
        return self.rebuild_self(
            shape=self._shape.with_having(
                model_cls=self.model,
                conditions=conditions,
                annotations=self._annotations,
            )
        )

    def _without_projection(self) -> "QuerySet[T]":
        """
        Copy of the queryset for statements that return no model rows, so
        the columns chosen for the models do not limit what they read.

        Example::

            queryset = Shop.objects.annotate(total=Sum(path="sales__items")).order_by(
                columns="-total"
            )
            queryset._without_projection()._annotations  # empty
            queryset._without_projection().order_bys  # [], the order was by total
            await Sale.objects.exclude_fields(columns="items").sum(columns="items")
            # 3

        ``distinct(on=...)`` keeps the annotations, as its order may read them,
        and ``group_by()``, as it computes them.

        :return: the queryset without annotations, the orders by them and
            the fields chosen with ``fields()`` / ``exclude_fields()``, for
            ``count()``, ``exists()`` and the aggregates, which return no rows
            and read any column of the joined tables; this queryset if it has
            none of them
        :rtype: QuerySet
        """
        shape = self._shape
        keeps_annotations = not self._annotations or shape.distinct_on or shape.group_by
        if keeps_annotations and not self._excludable.items:
            return self
        if keeps_annotations:
            return self.rebuild_self(excludable=ormar.ExcludableItems())
        return self.rebuild_self(
            annotations=NO_ANNOTATIONS,
            excludable=ormar.ExcludableItems(),
            order_bys=[
                order
                for order in self.order_bys
                if not isinstance(order, AnnotationOrderAction)
            ],
        )

    async def values(
        self,
        fields: Union[list, str, set, dict, FieldAccessor, None] = None,
        exclude_through: bool = False,
        _as_dict: bool = True,
        _flatten: bool = False,
    ) -> list:
        """
        Return a list of dictionaries with column values in order of the fields
        passed or all fields from queried models.

        With ``fields`` the keys come in the order of ``fields`` (a set has no
        order, so its fields come in model order); columns not named, like
        those of through models, come after them. Without ``fields`` the keys
        follow the ``fields()`` calls of the queryset the same way, and come
        in model order without them. ``pk`` names the primary key.

        To filter for given row use filter/exclude methods before values,
        to limit number of rows use limit/offset or paginate before values.

        Annotations are returned too: all of them, after the fields, when no
        ``fields`` are given, otherwise only the ones named in ``fields``, at
        their place.

        Note that it always return a list even for one row from database.

        Example::

            await Book.objects.values(fields=["author__name", "title"])
            # [{"author__name": "Ann", "title": "Dune"}]
            await Book.objects.values(fields=["pages", "pk"])
            # [{"pages": 100, "id": 1}]
            await Book.objects.fields(columns="pages").fields(columns="title").values()
            # [{"pages": 100, "title": "Dune"}]
            await Book.objects.values(fields={"pages", "title"})
            # [{"title": "Dune", "pages": 100}], a set keeps model order

        :param exclude_through: flag if through models should be excluded
        :type exclude_through: bool
        :param _flatten: internal parameter to flatten one element tuples
        :type _flatten: bool
        :param _as_dict: internal parameter if return dict or tuples
        :type _as_dict: bool
        :param fields: field name or list of field names to extract from db
        :type fields:  Union[list, str, set, dict]
        :return: one dictionary per row
        :rtype: list
        """
        if fields:
            fields = translate_pk_paths(
                fields=extract_access_chains(fields), model_cls=self.model
            )
        selecting, groups = self, []
        if self._shape.group_by:
            fields = groups = self._returned_groups(fields=fields)
            selecting = self.rebuild_self(excludable=ormar.ExcludableItems())
        queryset, annotation_names, model_columns = selecting._values_queryset(
            fields=fields
        )
        excludable = queryset._excludable.with_projection_exclusions(
            source_model=self.model,
            select_related=queryset._select_related,
        )
        projected = (
            queryset
            if excludable is queryset._excludable
            else queryset.rebuild_self(excludable=excludable)
        )
        projection = None
        if self._shape:
            projection = ValuesProjection(
                exclude_through=exclude_through,
                annotation_names=tuple(groups or annotation_names),
                model_columns=model_columns,
                joins=projected._values_joins(exclude_through=exclude_through),
            )
        template = projected.build_select_template(projection=projection)
        async with self.model_config.database.get_query_executor() as executor:
            rows = await executor.fetch_all(template.statement, template.params)
        if not rows:
            return []
        columns = values_column_map(
            model_cls=self.model,
            select_related=queryset._select_related,
            excludable=excludable,
            exclude_through=exclude_through,
            column_names=list(rows[0].keys()) if model_columns else [],  # type: ignore
            annotation_names=annotation_names,
            field_order=field_positions(
                groups=requested_groups(fields=fields or ())
                + list(self._excludable.include_groups)
            ),
        )
        result = extract_values(rows=rows, columns=columns, as_dict=_as_dict)
        names = columns.returned_names()
        if annotation_names:
            result = self._annotations.convert_values(
                values=result, names=names, as_dict=_as_dict
            )
        if _as_dict:
            return result
        if _flatten and len(names) != 1:
            message = (
                "You cannot flatten values_list if more than one field is selected!"
            )
            if len(names) - len(columns.through_names) == 1:
                message += (
                    " Pass exclude_through=True to skip the through model columns."
                )
            raise QueryDefinitionError(message)
        return result if not _flatten else [x[0] for x in result]

    def _returned_groups(self, fields: Any) -> list[str]:
        """
        Return the names ``values()`` of a grouped queryset returns: the ones
        in ``fields``, or without them the ``group_by()`` fields and the
        annotations. The other ``group_by()`` fields still group the rows.

        Example::

            grouped = Book.objects.group_by(["year", "author"]).annotate(
                books=Count("id")
            )
            grouped._returned_groups(fields=None)  # -> ["year", "author", "books"]
            grouped._returned_groups(fields=["books", "year"])  # -> ["books", "year"]
            grouped._returned_groups(fields="title")
            # raises QueryDefinitionError, title is not a group_by() field

        :param fields: ``fields`` of ``values()``
        :type fields: Any
        :raises QueryDefinitionError: if a field is not grouped
        :return: returned names, in order
        :rtype: list[str]
        """
        names = list(dict.fromkeys([*self._shape.group_paths, *self._annotations]))
        if not fields:
            return names
        returned = [name for group in requested_groups(fields=fields) for name in group]
        ungrouped = [name for name in returned if name not in names]
        if ungrouped:
            raise QueryDefinitionError(
                f"values() of a grouped queryset returns its group_by() fields "
                f"and annotations, {ungrouped} are not grouped"
            )
        return returned

    def _groups_projection(self) -> Optional[ValuesProjection]:
        """
        Return the projection of all groups, which ``count()`` and ``exists()``
        of a grouped queryset wrap, so they count groups.

        Example::

            Book.objects._groups_projection()  # -> None
            Book.objects.group_by("author")._groups_projection()
            # -> ValuesProjection(..., annotation_names=("author",), joins=None)

        :return: projection returning all names, None if nothing is grouped
        :rtype: Optional[ValuesProjection]
        """
        if not self._shape.group_by:
            return None
        return ValuesProjection(
            exclude_through=False,
            annotation_names=tuple(self._returned_groups(fields=None)),
            model_columns=True,
            joins=self._values_joins(exclude_through=False),
        )

    def _values_joins(self, exclude_through: bool) -> Optional[tuple[str, ...]]:
        """
        Return the relations ``values()`` of a ``distinct(on=...)`` or grouped
        queryset reads, when a reverse or many to many relation joined only by a
        filter would repeat the rows. A returned or ordered relation of this
        kind needs its filters, so then everything stays joined; groups never
        read one.

        Example::

            red = Author.objects.filter(tags__name="red").distinct(on="name")
            red.fields("country__code")._values_joins(exclude_through=True)
            # -> ("country",), tags are joined only by the filter
            red.fields("tags__name")._values_joins(exclude_through=True)
            # -> None, only the red tags are returned

        :param exclude_through: through models are not returned
        :type exclude_through: bool
        :return: relations to join after the filters picked the rows, None to
            join all of them
        :rtype: Optional[tuple[str, ...]]
        """
        if self._shape.distinct or not self._reads_many(paths=self._select_related):
            return None
        actions = [
            *self._shape.group_by,
            *self.order_bys,
            *(
                path
                for annotation in self._annotations.values()
                for path in annotation.paths()
            ),
        ]
        read = {action.related_str for action in actions if action.related_str}
        if self._shape.group_by:
            return tuple(sorted(read))
        tables = joined_table_columns(
            model_cls=self.model,
            select_related=self._select_related,
            excludable=self._excludable,
            exclude_through=exclude_through,
        )
        returned = [table for table in tables.values() if table.columns]
        read.update(table.label for table in returned if not table.is_through)
        returns_through = any(table.is_through for table in returned)
        if returns_through or self._reads_many(paths=list(read)):
            return None
        return tuple(sorted(read))

    def _reads_many(self, paths: list[str]) -> bool:
        """
        Tell whether a path follows a reverse or many to many relation.

        Example::

            Author.objects._reads_many(paths=["country", "tags"])  # -> True

        :param paths: relation paths of the model
        :type paths: list[str]
        :return: a path can match many rows
        :rtype: bool
        """
        return bool(
            to_many_relation_paths(source_model=self.model, relation_paths=paths)
        )

    def _values_queryset(self, fields: Any) -> tuple["QuerySet[T]", list[str], bool]:
        """
        Split the ``fields`` of ``values()`` into the model's fields and the
        names of annotations, and return the queryset selecting those fields
        with the relations they read joined. A queryset returning only
        annotations selects only the primary key of the model.

        :param fields: field name, list, set or dict of fields, None for all
        :type fields: Any
        :return: the queryset, the names of the returned annotations and
            whether fields of the models are returned
        :rtype: tuple[QuerySet, list[str], bool]
        """
        queryset, names, model_columns = self, list(self._annotations), True
        if fields:
            model_fields, names = self._annotations.split_fields(fields=fields)
            model_columns = model_fields is not None
            queryset = self.fields(
                columns=model_fields
                if model_columns
                else list(self.model_config.pk.fields)
            )
        missing_joins = queryset._excludable.included_relation_paths().difference(
            queryset._select_related
        )
        if missing_joins:
            queryset = queryset.select_related(related=sorted(missing_joins))
        return queryset, names, model_columns

    async def values_list(
        self,
        fields: Union[list, str, set, dict, FieldAccessor, None] = None,
        flatten: bool = False,
        exclude_through: bool = False,
    ) -> list:
        """
        Return a list of tuples with column values in order of the fields passed or
        all fields from queried models.

        With ``fields`` the values come in the order of ``fields``, so they can be
        unpacked in that order (a set has no order, so its fields come in model
        order); columns not named, like those of through models, come after
        them. Without ``fields`` the values follow the ``fields()`` calls of the
        queryset the same way, and come in model order without them.

        When one field is passed you can flatten the list of tuples into list of values
        of that single field.

        To filter for given row use filter/exclude methods before values,
        to limit number of rows use limit/offset or paginate before values.

        Note that it always return a list even for one row from database.

        Example::

            await Book.objects.values_list(fields=["pages", "title"])
            # [(100, "Dune")]
            await Book.objects.values_list(fields="title", flatten=True)
            # ["Dune"]
            await Book.objects.values_list(fields=["shelf", "pages"])
            # [((1, 7), 100)], a composite foreign key as a tuple

        :param exclude_through: flag if through models should be excluded
        :type exclude_through: bool
        :param fields: field name or list of field names to extract from db
        :type fields: Union[str, list[str]]
        :param flatten: when one field is passed you can flatten the list of tuples
        :type flatten: bool
        :return: one tuple per row, or one value per row when flattened
        :rtype: list
        """
        return await self.values(
            fields=fields,
            exclude_through=exclude_through,
            _as_dict=False,
            _flatten=flatten,
        )

    async def exists(self) -> bool:
        """
        Returns a bool value to confirm if there are rows matching the given criteria
        (applied with `filter` and `exclude` if set).

        :return: result of the check
        :rtype: bool
        """
        template = self.build_select_template(
            variant=("exists",),
            wrap=exists_statement,
            projection=self._groups_projection(),
        )
        async with self.model_config.database.get_query_executor() as executor:
            result = await executor.fetch_val(
                query=template.statement, params=template.params
            )
            return bool(result)

    async def count(self, distinct: bool = True) -> int:
        """
        Returns number of rows matching the given criteria
        (applied with `filter` and `exclude` if set before).
        If `distinct` is `True` (the default), this will return
        the number of primary rows selected. If `False`,
        the count will be the total number of rows returned
        (including extra rows for `one-to-many` or `many-to-many`
        left `select_related` table joins).
        `False` is the legacy (buggy) behavior for workflows that depend on it.
        A queryset grouped with `group_by()` returns the number of its groups.

        :param distinct: flag if the primary table rows should be distinct or not

        :return: number of rows
        :rtype: int
        """
        projection = self._groups_projection()
        distinct = distinct and projection is None
        wrap = functools.partial(
            count_statement,
            distinct=distinct,
            pk_column_names=self.model_config.pk.column_aliases(),
        )
        template = self.build_select_template(
            variant=("count", distinct), wrap=wrap, projection=projection
        )
        async with self.model_config.database.get_query_executor() as executor:
            result = await executor.fetch_val(
                query=template.statement, params=template.params
            )
            return int(result) if result is not None else 0

    async def _query_aggr_function(
        self, func_name: str, columns: Union[str, FieldAccessor, list]
    ) -> Any:
        """
        Runs the aggregate function ``func_name`` on ``columns``, joining the
        relations of related columns first.

        ``sum`` and ``avg`` aggregate a column repeated by a one-to-many or
        many-to-many join outside of its relation path over the distinct rows
        it is read from, so each of them is counted once. ``max`` and ``min``
        do not depend on repeated rows and read the joined select directly.

        Each value has the type of its field on every database (``avg`` a
        ``float``, a ``Decimal`` for a decimal field, see
        ``Avg._field_result_type``), and ``sum`` of no rows is zero.

        Example::

            await Sale.objects._query_aggr_function(func_name="sum", columns="items")
            # 3
            await Shop.objects._query_aggr_function(
                func_name="sum", columns=["rank", "sales__items"]
            )
            # {"rank": 8, "sales__items": 3}, each shop's rank counted once

        :param func_name: aggregate function name
        :type func_name: str
        :param columns: dunder path or field accessor of the aggregated
            column, or a list of them
        :type columns: Union[str, FieldAccessor, list]
        :raises QueryDefinitionError: if a column does not exist or ``sum`` /
            ``avg`` get a non numeric column
        :return: aggregated value, or values by column if several were passed
        :rtype: Any
        """
        paths = extract_access_chains(columns)
        if isinstance(paths, str):
            paths = [paths]
        if not paths:
            raise QueryDefinitionError(
                f"{func_name}() takes at least one column, none were passed"
            )
        select_actions = [
            SelectAction(select_str=column, model_cls=self.model) for column in paths
        ]
        if func_name in ["sum", "avg"]:
            if any(not x.is_numeric for x in select_actions):
                raise QueryDefinitionError(
                    "You can use sum and svg only with numeric types of columns"
                )
        if any(x.field_name not in x.target_model.model_fields for x in select_actions):
            raise QueryDefinitionError(
                "You can use aggregate functions only on "
                "existing columns of the target model"
            )
        select_related = self._select_related
        for select_action in select_actions:
            select_related = select_action.update_select_related(
                select_related=select_related
            )
        missing_joins = select_related[len(self._select_related) :]
        if missing_joins:
            return await self.select_related(
                related=missing_joins
            )._query_aggr_function(func_name=func_name, columns=paths)
        aggregate = AGGREGATE_FUNCTIONS[func_name]
        wrap = functools.partial(
            self._aggregate_statement,
            aggregate=aggregate,
            select_actions=select_actions,
        )
        template = self.build_select_template(
            variant=("aggregate", func_name, tuple(paths)), wrap=wrap
        )
        async with self.model_config.database.get_query_executor() as executor:
            result = await executor.fetch_one(
                query=template.statement, params=template.params
            )
        values_by_column = {
            column: aggregated_value(
                aggregate=aggregate,
                field_type=select_action.get_target_field_type(),
                value=value,
            )
            for column, select_action, value in zip(
                paths,
                select_actions,
                result.values(),  # type: ignore
            )
        }
        return values_by_column if len(paths) > 1 else values_by_column[paths[0]]

    def _aggregate_statement(
        self,
        select: sqlalchemy.sql.Select,
        aggregate: type[Aggregate],
        select_actions: list[SelectAction],
    ) -> Any:
        """
        Wraps the read select into the aggregate statement, marking for ``sum``
        and ``avg`` the columns whose rows a one-to-many or many-to-many join
        repeats (see ``aggregate_statement``). Runs only when the statement is
        not cached yet.

        Example::

            # Shop.objects.sum(columns=["rank", "sales__items"]): the join to sales
            # repeats each shop's rows, so rank is summed over distinct shops
            Shop.objects.select_related(related="sales")._aggregate_statement(
                select=read_select, aggregate=Sum, select_actions=actions
            )
            # SELECT (SELECT sum(rank) FROM (SELECT DISTINCT id, rank ...)) AS rank,
            #        (SELECT sum(<alias>_items) FROM (...)) AS sales__items

        :param select: read select of the queryset
        :type select: sqlalchemy.sql.Select
        :param aggregate: aggregate expression class of the function
        :type aggregate: type[Aggregate]
        :param select_actions: aggregated columns
        :type select_actions: list[SelectAction]
        :return: aggregate statement
        :rtype: Any
        """
        many_paths = (
            to_many_relation_paths(
                source_model=self.model, relation_paths=self._select_related
            )
            if aggregate._sql_name in ["sum", "avg"]
            else set()
        )
        columns = [
            AggregateColumn(
                label=select_action.result_label,
                column_name=select_action.get_text_clause().name,
                column_type=select_action.column.type,
                row_key_names=(
                    select_action.row_key_names()
                    if select_action.repeated_by(many_paths=many_paths)
                    else ()
                ),
            )
            for select_action in select_actions
        ]
        return aggregate_statement(select=select, aggregate=aggregate, columns=columns)

    @overload
    async def max(self, columns: str) -> Any: ...  # noqa: A003

    @overload
    async def max(self, columns: list) -> Any: ...  # noqa: A003

    @overload
    async def max(self, columns: Optional[ValueT]) -> Optional[ValueT]: ...  # noqa: A003

    async def max(self, columns: Any) -> Any:  # noqa: A003
        """
        Returns max value of columns for rows matching the given criteria
        (applied with `filter` and `exclude` if set before), None when no row
        matches. The value has the type of the field.

        Pass a field accessor (``Book.year``) for a value typed as the field.

        Example::

            await Sale.objects.max(columns="day")  # datetime.date(2022, 1, 1)
            await Sale.objects.max(columns=["items", "price"])
            # {"items": 2, "price": Decimal("2.25")}
            await Sale.objects.filter(items__gt=5).max(columns="items")  # None

        :param columns: dunder path or field accessor of the column, or a
            list of them
        :type columns: Union[str, FieldAccessor, list]
        :return: max value of the column, or values by column if several
            columns were passed
        :rtype: Any
        """
        return await self._query_aggr_function(func_name="max", columns=columns)

    @overload
    async def min(self, columns: str) -> Any: ...  # noqa: A003

    @overload
    async def min(self, columns: list) -> Any: ...  # noqa: A003

    @overload
    async def min(self, columns: Optional[ValueT]) -> Optional[ValueT]: ...  # noqa: A003

    async def min(self, columns: Any) -> Any:  # noqa: A003
        """
        Returns min value of columns for rows matching the given criteria
        (applied with `filter` and `exclude` if set before), None when no row
        matches. The value has the type of the field.

        Pass a field accessor (``Book.year``) for a value typed as the field.

        Example::

            await Sale.objects.min(columns=Sale.items)  # 1
            await Sale.objects.min(columns="price")  # Decimal("1.25")

        :param columns: dunder path or field accessor of the column, or a
            list of them
        :type columns: Union[str, FieldAccessor, list]
        :return: min value of the column, or values by column if several
            columns were passed
        :rtype: Any
        """
        return await self._query_aggr_function(func_name="min", columns=columns)

    @overload
    async def sum(self, columns: str) -> Any: ...  # noqa: A003

    @overload
    async def sum(self, columns: list) -> Any: ...  # noqa: A003

    @overload
    async def sum(self, columns: Optional[NumberT]) -> NumberT: ...  # noqa: A003

    async def sum(self, columns: Any) -> Any:  # noqa: A003
        """
        Returns sum value of columns for rows matching the given criteria
        (applied with `filter` and `exclude` if set before). The sum has the
        type of the field (``int``, ``float`` or ``Decimal``) and is zero when
        no row matches.

        Pass a field accessor (``Book.pages``) for a sum typed as the field.

        Example::

            await Sale.objects.sum(columns="items")  # 3
            await Sale.objects.sum(columns=["items", "price"])
            # {"items": 3, "price": Decimal("3.50")}
            await Sale.objects.filter(items__gt=5).sum(columns="items")  # 0
            await Shop.objects.sum(columns="sales__items")  # 3

        :param columns: dunder path or field accessor of a numeric column, or
            a list of them
        :type columns: Union[str, FieldAccessor, list]
        :return: sum of the column, or sums by column if several columns
            were passed
        :rtype: Union[int, float, Decimal, dict]
        """
        return await self._query_aggr_function(func_name="sum", columns=columns)

    @overload
    async def avg(self, columns: str) -> Any: ...

    @overload
    async def avg(self, columns: list) -> Any: ...

    @overload
    async def avg(  # type: ignore[overload-overlap]
        self, columns: Optional[float]
    ) -> Optional[float]: ...

    @overload
    async def avg(
        self, columns: Optional[decimal.Decimal]
    ) -> Optional[decimal.Decimal]: ...

    async def avg(self, columns: Any) -> Any:
        """
        Returns avg value of columns for rows matching the given criteria
        (applied with `filter` and `exclude` if set before), None when no row
        matches: a ``float`` for an integer or float field, a ``Decimal`` for a
        decimal field.

        Example::

            await Sale.objects.avg(columns="items")  # 1.5
            await Sale.objects.avg(columns="price")  # Decimal("1.75")
            await Sale.objects.filter(items__gt=5).avg(columns="items")  # None

        :param columns: dunder path or field accessor of a numeric column, or
            a list of them
        :type columns: Union[str, FieldAccessor, list]
        :return: average of the column, or averages by column if several
            columns were passed
        :rtype: Union[float, Decimal, None, dict]
        """
        return await self._query_aggr_function(func_name="avg", columns=columns)

    def _filters_read_related(self) -> bool:
        """
        :return: whether a filter or exclude clause reads a related model, by
            its key or by an expression
        :rtype: bool
        """
        for clause in self.filter_clauses + self.exclude_clauses:
            actions = clause._iter() if isinstance(clause, FilterGroup) else [clause]
            for action in actions:
                if any(path.related_parts for path in action.path_actions()):
                    return True
        return False

    async def update(self, each: bool = False, **kwargs: Any) -> int:
        """
        Updates the model table after applying the filters from kwargs.

        You have to either pass a filter to narrow down a query or explicitly pass
        each=True flag to affect whole table.

        Filters on related models (``filter(album__name="A")``) are supported,
        the update touches the rows the same filters select in ``all()`` (limit
        and offset do not apply). Expressions may read fields of models reached
        through foreign keys (``position=F("album__rank")``); rows without a
        related row on such a path are not updated and not counted. ``When``
        conditions on related fields do not restrict the rows, a row without
        the related row takes the next branch or the default.

        :param each: flag if whole table should be affected if no filter is passed
        :type each: bool
        :param kwargs: fields names and proper value types, or column expressions
            (``taken=Slot.taken + 1``, ``position=F("album__rank")``)
        :type kwargs: Any
        :raises QueryDefinitionError: if an expression sets a relation, reads a
            reverse or many to many relation or reads another column set by
            this update
        :return: number of updated rows
        :rtype: int
        """
        updates = self.update_values(each=each, values=kwargs)
        template = self.build_write_template(statement=UpdateWrite, values=updates)
        async with self.model_config.database.get_query_executor() as executor:
            return await executor.execute(template.statement, template.params)

    async def update_returning(self, each: bool = False, **kwargs: Any) -> list["T"]:
        """
        Updates the rows like ``update()`` and returns them as stored after the
        update::

            expired = await Booking.objects.filter(status="waitlist").update_returning(
                status="expired"
            )

        The models hold the columns of the model's own table only: relations
        are not loaded, foreign keys are models with only the primary key set,
        like ``all()`` without ``select_related``. ``fields()``,
        ``select_related()`` and the ordering of the queryset do not apply,
        the rows come back in no particular order. No signals are sent.

        PostgreSQL and SQLite (3.35+) run one ``UPDATE ... RETURNING``. MySQL
        has no ``RETURNING``: in the open transaction, or a new one, the rows
        are selected ``FOR UPDATE``, updated and read back by primary key.

        :param each: flag if whole table should be affected if no filter is passed
        :type each: bool
        :param kwargs: fields names and proper value types, or column expressions
        :type kwargs: Any
        :raises QueryDefinitionError: like ``update()``
        :return: updated models
        :rtype: list[Model]
        """
        updates = self.update_values(each=each, values=kwargs)
        database = self.model_config.database
        if database.rules.update_returning:
            template = self.build_write_template(
                statement=UpdateReturningWrite, values=updates
            )
            async with database.get_query_executor() as executor:
                rows = await executor.fetch_all(template.statement, template.params)
        else:
            rows = await self.update_locked_rows(updates=updates)
        return await QuerySet(model_cls=self.model)._process_query_result_rows(rows)

    async def update_locked_rows(self, updates: dict) -> list:
        """
        Update the rows of ``update_returning()`` without ``RETURNING``, in the
        open transaction or a new one, and return them as stored::

            SELECT tracks.id FROM tracks WHERE <filters> FOR UPDATE OF tracks
            UPDATE tracks SET ... WHERE tracks.id IN (<locked keys>)
            SELECT tracks.* FROM tracks WHERE tracks.id IN (<locked keys>) FOR UPDATE

        The lock keeps other transactions from changing the rows in between,
        and the locking read back sees the latest committed versions (not the
        snapshot of a REPEATABLE READ transaction), so the rows read back are
        the rows as this update left them.

        :param updates: updated values by column name
        :type updates: dict
        :return: rows of the updated models
        :rtype: list
        """
        lock = self.build_write_template(statement=LockWrite, values=updates)
        update = self.build_write_template(statement=UpdateLockedWrite, values=updates)
        aliases = self.model_config.pk.column_aliases()
        async with self.model_config.database.get_query_executor(
            transactional=True
        ) as executor:
            locked = await executor.fetch_all(lock.statement, lock.params)
            if not locked:
                return []
            keys = [tuple(row[alias] for alias in aliases) for row in locked]
            if len(aliases) == 1:
                keys = [key[0] for key in keys]
            await executor.execute(update.statement, {**update.params, PKS_SLOT: keys})
            rows = row_template(statement=RowsLockWrite, model_cls=self.model, pk=keys)
            return await executor.fetch_all(rows.statement, rows.params)

    def update_values(self, each: bool, values: dict) -> dict:
        """
        Check an ``update()`` and turn its keyword arguments into the values
        to write, by column name: own fields only, ``on_update`` values added,
        plain values validated and converted, expressions as expression nodes.

        :param each: flag if whole table should be affected if no filter is passed
        :type each: bool
        :param values: keyword arguments of the update
        :type values: dict
        :raises QueryDefinitionError: if the queryset has no filters and
            ``each`` is not set, or an expression is not allowed (see
            ``update()``)
        :return: values to write by column name
        :rtype: dict
        """
        self.model.verify_writable()
        if not each and not (self.filter_clauses or self.exclude_clauses):
            raise QueryDefinitionError(
                "You cannot update without filtering the queryset first. "
                "If you want to update all rows pass each=True."
            )

        self_fields = self.model.extract_db_own_fields().union(
            self.model.extract_related_names()
        )
        updates = {
            field_name: value
            for field_name, value in values.items()
            if field_name in self_fields
        }
        updates = self.model.populate_onupdate_value(updates)
        expressions = {}
        for name, value in updates.items():
            if not isinstance(value, Expression):
                continue
            node, columns = resolve_expression(
                node=value._node(), model=self.model, update=True
            )
            expressions[name] = node
            for path in expression_paths(node=node, columns=columns):
                # only validates the path here, the joins are built with the statement
                forward_join_conditions(model=self.model, path=path.related_parts)
            read = fields_read(node=node)
            if name in self.model.extract_related_names() or any(
                field != name and field in updates for field in read
            ):
                raise QueryDefinitionError(
                    f"update() cannot set '{name}' from an expression reading "
                    f"{read}: expressions set no relations and read no columns "
                    f"set by the same update."
                )
            other_rows = [
                field
                for field in other_rows_fields_read(node=node, model=self.model)
                if field in updates
            ]
            if (
                other_rows
                and self.model.ormar_config.database.rules.subquery_reads_updated_rows
            ):
                raise QueryDefinitionError(
                    f"update() cannot set '{name}' from an aggregate reading "
                    f"{other_rows} of other {self.model.get_name(lower=False)} "
                    f"rows on SQLite: SQLite evaluates the subquery row by row "
                    f"and would read rows the update already changed."
                )
        updates = self.model.validate_update_values(
            {
                field_name: value
                for field_name, value in updates.items()
                if field_name not in expressions
            }
        )
        updates = self.model.reconvert_str_to_bytes(updates)
        updates = self.model.translate_columns_to_aliases({**updates, **expressions})
        unconsumed = [name for name in updates if name not in self.table.c]
        if unconsumed:
            raise sqlalchemy.exc.CompileError(
                f"Unconsumed column names: {', '.join(unconsumed)}"
            )
        return updates

    async def delete(self, *args: Any, each: bool = False, **kwargs: Any) -> int:
        """
        Deletes from the model table after applying the filters from kwargs.

        You have to either pass a filter to narrow down a query or explicitly pass
        each=True flag to affect whole table.

        Filters on related models (``filter(training__instructor=instructor)``)
        are supported, the delete removes the rows the same filters select in
        ``all()`` (limit and offset do not apply).

        :param each: flag if whole table should be affected if no filter is passed
        :type each: bool
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: number of deleted rows
        :rtype: int
        """
        self.model.verify_writable()
        if kwargs or args:
            return await self.filter(*args, **kwargs).delete()
        if not each and not (self.filter_clauses or self.exclude_clauses):
            raise QueryDefinitionError(
                "You cannot delete without filtering the queryset first. "
                "If you want to delete all rows use delete(each=True)"
            )
        template = self.build_write_template(statement=DeleteWrite, values={})
        async with self.model_config.database.get_query_executor() as executor:
            return await executor.execute(template.statement, template.params)

    def paginate(self, page: int, page_size: int = 20) -> "QuerySet[T]":
        """
        You can paginate the result which is a combination of offset and limit clauses.
        Limit is set to page size and offset is set to (page-1) * page_size.

        :param page_size: numbers of items per page
        :type page_size: int
        :param page: page number
        :type page: int
        :return: QuerySet
        :rtype: QuerySet
        """
        if page < 1 or page_size < 1:
            raise QueryDefinitionError("Page size and page have to be greater than 0.")

        limit_count = page_size
        query_offset = (page - 1) * page_size
        return self.rebuild_self(limit_count=limit_count, offset=query_offset)

    def select_for_update(
        self,
        nowait: bool = False,
        skip_locked: bool = False,
        read: bool = False,
        no_key: bool = False,
    ) -> "QuerySet[T]":
        """
        Lock the rows of the main model read by this queryset until the end of
        the transaction (``SELECT ... FOR UPDATE OF <table>``). It has to run
        inside a transaction; joined related models are not locked and SQLite
        runs the query without locks.

        :param nowait: raise instead of waiting for rows locked by others
        :type nowait: bool
        :param skip_locked: skip rows locked by others instead of waiting
        :type skip_locked: bool
        :param read: take a shared lock (``FOR SHARE``)
        :type read: bool
        :param no_key: weaker PostgreSQL lock that does not block inserts of
            rows referencing the locked ones (``FOR NO KEY UPDATE`` /
            ``FOR KEY SHARE``)
        :type no_key: bool
        :raises QueryDefinitionError: if both nowait and skip_locked are set
        :return: QuerySet
        :rtype: QuerySet
        """
        if nowait and skip_locked:
            raise QueryDefinitionError("Use either nowait or skip_locked, not both.")
        return self.rebuild_self(
            row_lock={
                "nowait": nowait,
                "skip_locked": skip_locked,
                "read": read,
                "key_share": no_key,
            }
        )

    def limit(
        self, limit_count: int, limit_raw_sql: Optional[bool] = None
    ) -> "QuerySet[T]":
        """
        You can limit the results to desired number of parent models.

        To limit the actual number of database query rows instead of number of main
        models use the `limit_raw_sql` parameter flag, and set it to `True`.

        :param limit_raw_sql: flag if raw sql should be limited
        :type limit_raw_sql: bool
        :param limit_count: number of models to limit
        :type limit_count: int
        :return: QuerySet
        :rtype: QuerySet
        """
        limit_raw_sql = self.limit_sql_raw if limit_raw_sql is None else limit_raw_sql
        return self.rebuild_self(limit_count=limit_count, limit_raw_sql=limit_raw_sql)

    def offset(
        self, offset: int, limit_raw_sql: Optional[bool] = None
    ) -> "QuerySet[T]":
        """
        You can also offset the results by desired number of main models.

        To offset the actual number of database query rows instead of number of main
        models use the `limit_raw_sql` parameter flag, and set it to `True`.

        :param limit_raw_sql: flag if raw sql should be offset
        :type limit_raw_sql: bool
        :param offset: numbers of models to offset
        :type offset: int
        :return: QuerySet
        :rtype: QuerySet
        """
        limit_raw_sql = self.limit_sql_raw if limit_raw_sql is None else limit_raw_sql
        return self.rebuild_self(offset=offset, limit_raw_sql=limit_raw_sql)

    def _single_row_order_bys(self, reverse: bool) -> list["OrderAction"]:
        """
        Builds the ``order_bys`` list used by :meth:`first` and :meth:`last`.

        A pk-based tiebreaker is prepended only when the user has not
        supplied an ordering on the source model (otherwise the user's
        choice must win). For :meth:`last`, both the pk tiebreaker and the
        user's order_bys are flipped so that ``LIMIT 1`` pulls the tail of
        the user's natural order.

        :param reverse: whether to flip directions for the ``last()`` case
        :type reverse: bool
        :return: combined list of OrderAction objects
        :rtype: list[OrderAction]
        """
        pk_defaults = [
            OrderAction(order_str=field, model_cls=self.model_cls)  # type: ignore
            for field in self.model_config.pk.fields
        ]
        user_orders = self.order_bys
        if reverse:
            pk_defaults = [order.flipped() for order in pk_defaults]
            user_orders = [ob.flipped() for ob in user_orders]
        has_source_order = any(x.is_source_model_order for x in self.order_bys)
        prefix: list["OrderAction"] = [] if has_source_order else pk_defaults
        return prefix + list(user_orders)

    async def _fetch_single(self, order_bys: list["OrderAction"]) -> "T":
        """
        Runs a ``LIMIT 1`` select with the given ``order_bys``, merges results,
        runs any configured prefetch, and enforces the single-row contract
        (raises ``NoMatch`` / ``MultipleMatches``). Shared implementation
        backing :meth:`first` and :meth:`last`.

        :param order_bys: fully-resolved order list to apply to the query
        :type order_bys: list[OrderAction]
        :return: the single fetched model
        :rtype: Model
        """
        template = self.build_select_template(limit=1, order_bys=order_bys)
        async with self.model_config.database.get_query_executor() as executor:
            rows = await executor.fetch_all(template.statement, template.params)
        processed_rows = await self._process_query_result_rows(rows)
        if self._prefetch_related and processed_rows:
            processed_rows = await self._prefetch_related_models(processed_rows, rows)
        self.check_single_result_rows_count(processed_rows)
        return processed_rows[0]  # type: ignore

    async def first(self, *args: Any, **kwargs: Any) -> "T":
        """
        Gets the first row from the db ordered by primary key column ascending.

        Passing args and/or kwargs is a shortcut and equals to calling
        ``filter(*args, **kwargs).first()``.

        The query is always executed with ``LIMIT 1`` so at most one row is
        fetched; use :meth:`get` if you want to assert that the criteria
        match exactly one row.

        :raises NoMatch: if no rows match the criteria
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model
        :rtype: Model
        """
        if kwargs or args:
            return await self.filter(*args, **kwargs).first()
        return await self._fetch_single(self._single_row_order_bys(reverse=False))

    async def first_or_none(self, *args: Any, **kwargs: Any) -> Optional["T"]:
        """
        Gets the first row from the db ordered by primary key column ascending.

        Behaves like :meth:`first` but returns ``None`` instead of raising
        ``NoMatch`` when no row matches.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model or None
        :rtype: Optional[Model]
        """
        try:
            return await self.first(*args, **kwargs)
        except ormar.NoMatch:
            return None

    async def last(self, *args: Any, **kwargs: Any) -> "T":
        """
        Gets the last row from the db ordered by primary key column descending.

        Complementary to :meth:`first`: the default pk ordering is flipped
        and the top row is returned. Passing args and/or kwargs is a shortcut
        and equals to calling ``filter(*args, **kwargs).last()``.

        The query is always executed with ``LIMIT 1`` so at most one row is
        fetched; use :meth:`get` if you want to assert that the criteria
        match exactly one row.

        :raises NoMatch: if no rows match the criteria
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model
        :rtype: Model
        """
        if kwargs or args:
            return await self.filter(*args, **kwargs).last()
        return await self._fetch_single(self._single_row_order_bys(reverse=True))

    async def last_or_none(self, *args: Any, **kwargs: Any) -> Optional["T"]:
        """
        Gets the last row from the db ordered by primary key column descending.

        Behaves like :meth:`last` but returns ``None`` instead of raising
        ``NoMatch`` when no row matches.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model or None
        :rtype: Optional[Model]
        """
        try:
            return await self.last(*args, **kwargs)
        except ormar.NoMatch:
            return None

    async def get_or_none(self, *args: Any, **kwargs: Any) -> Optional["T"]:
        """
        Gets a single row from the db matching the criteria set by args/kwargs.

        Behaves like :meth:`get` but returns ``None`` instead of raising
        ``NoMatch`` when no row matches. ``MultipleMatches`` is still raised
        when criteria are provided and more than one row matches.

        :raises MultipleMatches: when criteria are set (via ``filter``/``exclude``
            or args/kwargs) and more than one row matches them.
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model or None
        :rtype: Optional[Model]
        """
        try:
            return await self.get(*args, **kwargs)
        except ormar.NoMatch:
            return None

    async def get(self, *args: Any, **kwargs: Any) -> "T":  # noqa: CCR001
        """
        Gets a single row from the db matching the criteria set by args/kwargs.

        Passing args/kwargs is a shortcut for ``filter(*args, **kwargs).get()``.

        When criteria are set (either through args/kwargs here or via a
        chained :meth:`filter`/:meth:`exclude`) the query fetches every
        matching row and asserts that exactly one comes back — ``NoMatch``
        is raised when none match and ``MultipleMatches`` when more than one
        matches.

        When no criteria are set, ``get()`` falls back to returning the last
        row of the table ordered by primary key descending (``LIMIT 1``); in
        that mode ``MultipleMatches`` cannot be raised.

        :raises NoMatch: if no rows match the criteria
        :raises MultipleMatches: when criteria are set and more than one row
            matches them.
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model
        :rtype: Model
        """
        if kwargs or args:
            return await self.filter(*args, **kwargs).get()

        if not (self.filter_clauses or self.exclude_clauses):
            template = self.build_select_template(
                limit=1,
                order_bys=(
                    [
                        OrderAction(
                            order_str=f"-{field}",
                            model_cls=self.model_cls,  # type: ignore
                        )
                        for field in self.model_config.pk.fields
                    ]
                    if not any([x.is_source_model_order for x in self.order_bys])
                    else []
                )
                + self.order_bys,
            )
        else:
            template = self.build_select_template()

        async with self.model_config.database.get_query_executor() as executor:
            rows = await executor.fetch_all(template.statement, template.params)
        processed_rows = await self._process_query_result_rows(rows)
        if self._prefetch_related and processed_rows:
            processed_rows = await self._prefetch_related_models(processed_rows, rows)
        self.check_single_result_rows_count(processed_rows)
        return processed_rows[0]  # type: ignore

    async def get_or_create(
        self,
        _defaults: Optional[dict[str, Any]] = None,
        *args: Any,
        **kwargs: Any,
    ) -> tuple["T", bool]:
        """
        Combination of create and get methods.

        Tries to get a row meeting the criteria for kwargs
        and if `NoMatch` exception is raised
        it creates a new one with given kwargs and _defaults.

        If a concurrent caller wins the race and creates a matching row
        between this call's ``get`` and ``create``, the ``create`` raises
        ``sqlalchemy.exc.IntegrityError`` and ``get`` is retried once.
        If the retry still finds no row, the original ``IntegrityError`` is
        re-raised because the violation isn't a race but a legitimate
        constraint conflict (e.g. a different unique key). Inside a transaction
        the ``create`` runs in a savepoint, so the transaction stays usable.

        Passing a criteria is actually calling filter(*args, **kwargs) method described
        below.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :param _defaults: default values for creating object
        :type _defaults: Optional[dict[str, Any]]
        :return: model instance and a boolean
        :rtype: tuple("T", bool)
        """
        _defaults = _defaults or {}
        return await get_or_create_with_retry(
            database=self.model_config.database,
            get=lambda: self.get(*args, **kwargs),
            create=lambda: self.create(**{**kwargs, **_defaults}),
        )

    async def update_or_create(self, **kwargs: Any) -> "T":
        """
        Updates the model, or in case there is no match in database creates a new one.

        If a pk is supplied but no row exists with that pk, a new row is
        created with the supplied pk and field values rather than raising
        ``NoMatch``.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: updated or created model
        :rtype: Model
        """
        key = self.model_config.pk
        kwargs = key.expand_pk_kwarg(kwargs=kwargs)
        lookup = key.lookup(kwargs=kwargs)
        if lookup is None:
            return await self.create(**kwargs)
        try:
            model = await self.get(**lookup)
        except NoMatch:
            return await self.create(**kwargs)
        return await model.update(_partial=True, **kwargs)

    async def all(self, *args: Any, **kwargs: Any) -> list["T"]:  # noqa: A003
        """
        Returns all rows from a database for given model for set filter options.

        Passing args and/or kwargs is a shortcut and equals to calling
        `filter(*args, **kwargs).all()`.

        If there are no rows meeting the criteria an empty list is returned.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: list of returned models
        :rtype: list[Model]
        """
        if kwargs or args:
            return await self.filter(*args, **kwargs).all()

        template = self.build_select_template()
        async with self.model_config.database.get_query_executor() as executor:
            rows = await executor.fetch_all(template.statement, template.params)
        result_rows = await self._process_query_result_rows(rows)
        if self._prefetch_related and result_rows:
            result_rows = await self._prefetch_related_models(result_rows, rows)
        if self._reverse_result:
            result_rows.reverse()

        return result_rows

    async def iterate(  # noqa: A003
        self,
        *args: Any,
        **kwargs: Any,
    ) -> AsyncGenerator["T", None]:
        """
        Return async iterable generator for all rows from a database for given model.

        Passing args and/or kwargs is a shortcut and equals to calling
        `filter(*args, **kwargs).iterate()`.

        If there are no rows meeting the criteria an empty async generator is returned.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: asynchronous iterable generator of returned models
        :rtype: AsyncGenerator[Model]
        """

        if self._prefetch_related:
            raise QueryDefinitionError(
                "Prefetch related queries are not supported in iterators"
            )

        if kwargs or args:
            async with aclosing(self.filter(*args, **kwargs).iterate()) as results:
                async for result in results:
                    yield result
            return

        template = self.build_select_template()

        rows: list = []
        last_primary_key = None
        read_pk = self.model_config.pk.getter(
            keys=self.model_config.pk.column_aliases()
        )
        # Single shared cache across all yielded chunks so 1-row chunks
        # (the common iterate case) still amortize the plan build.
        plan_cache: dict = {}

        database = self.model_config.database
        # closed with this iterator, so its connection is freed right away
        async with aclosing(
            database.iterate(query=template.statement, params=template.params)
        ) as database_rows:
            async for row in database_rows:
                current_primary_key = read_pk(row)
                if last_primary_key == current_primary_key or last_primary_key is None:
                    last_primary_key = current_primary_key
                    rows.append(row)
                    continue

                yield (await self._process_query_result_rows(rows, plan_cache))[0]
                last_primary_key = current_primary_key
                rows = [row]

        if rows:
            yield (await self._process_query_result_rows(rows, plan_cache))[0]

    @overload
    async def create(
        self, *, on_conflict: Literal["ignore"], **kwargs: Any
    ) -> Optional["T"]: ...

    @overload
    async def create(
        self,
        *,
        on_conflict: Literal["update"],
        conflict_target: Optional[list[str]] = None,
        update_fields: Optional[list[str]] = None,
        update_values: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> "T": ...

    @overload
    async def create(self, *, on_conflict: None = None, **kwargs: Any) -> "T": ...

    async def create(
        self,
        *,
        on_conflict: Optional[Literal["ignore", "update"]] = None,
        conflict_target: Optional[list[str]] = None,
        update_fields: Optional[list[str]] = None,
        update_values: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> Optional["T"]:
        """
        Creates the model instance, saves it in a database and returns the updates model
        (with pk populated if not passed and autoincrement is set).

        The allowed kwargs are `Model` fields names and proper value types.

        With ``on_conflict="ignore"`` a row conflicting with an existing one on
        any unique key is skipped and ``None`` is returned.

        With ``on_conflict="update"`` a row conflicting on ``conflict_target``
        (the primary key by default) is updated instead, in the same statement:
        ``update_fields`` (by default all passed fields but the target and the
        key, none when ``update_values`` are given), ``update_values`` and the
        fields with ``on_update``. The stored row is returned. pre_save and
        post_save are sent in both cases.

        :param on_conflict: ``ignore`` to skip a conflicting row, ``update`` to
            update it
        :type on_conflict: Optional[Literal["ignore", "update"]]
        :param conflict_target: names of the fields of the unique key the row
            conflicts on, only with ``update``
        :type conflict_target: Optional[list[str]]
        :param update_fields: names of the fields updated from the inserted
            row, only with ``update``
        :type update_fields: Optional[list[str]]
        :param update_values: values or expressions set on conflict by field
            name, only with ``update``: ``F("x")`` reads the existing row,
            ``Inserted("x")`` the inserted one
        :type update_values: Optional[dict[str, Any]]
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :raises QueryDefinitionError: for ``conflict_target``,
            ``update_fields`` or ``update_values`` without
            ``on_conflict="update"``, a target field without a value or invalid
            ``update_values``
        :return: created or stored model, ``None`` when the row was skipped
        :rtype: Optional[Model]
        """
        if (conflict_target or update_fields or update_values) and (
            on_conflict != "update"
        ):
            raise QueryDefinitionError(
                "conflict_target, update_fields and update_values need "
                "on_conflict='update'"
            )
        instance = self.model(**kwargs)
        if on_conflict == "update":
            return await instance._upsert(
                conflict_target=conflict_target,
                update_fields=update_fields,
                update_values=update_values,
            )
        if on_conflict:
            return await instance._save(on_conflict=on_conflict)
        return await instance.save()

    async def bulk_create(
        self,
        objects: Union[list["T"], list[dict[str, Any]]],
        on_conflict: Optional[Literal["ignore", "update"]] = None,
        conflict_target: Optional[list[str]] = None,
        update_fields: Optional[list[str]] = None,
        update_values: Optional[dict[str, Any]] = None,
    ) -> None:
        """
        Performs a bulk create in one database session to speed up the process.

        Allows you to create multiple objects at once.

        A list of `Model` objects or a list of dictionaries of field values
        needs to be passed, not both in one call. Dictionaries skip building
        the models: their values are validated by the field validators,
        foreign keys take the related model or its pk and missing fields get
        their defaults (see ``prepare_dict_to_save``).

        Objects that provide different sets of fields (e.g. an explicit pk or a
        server_default value) are inserted in separate statements, so generated
        primary keys may not follow the order of the passed list.

        With ``on_conflict="ignore"`` rows conflicting with existing ones on any
        unique key are skipped. With ``on_conflict="update"`` rows conflicting on
        ``conflict_target`` (the primary key by default) update ``update_fields``
        (by default all inserted fields but the target and the key, none when
        ``update_values`` are given), ``update_values`` and fields with
        ``on_update``. Skipped objects are marked as saved too.

        As in ``save()``, reverse and many to many relations of the models
        are not saved.

        Bulk operations do not send signals.

        :param objects: ormar models already initialized and ready to save, or
            dictionaries of field values
        :type objects: Union[list[Model], list[dict[str, Any]]]
        :param on_conflict: ``ignore`` or ``update`` rows conflicting with
            existing ones
        :type on_conflict: Optional[Literal["ignore", "update"]]
        :param conflict_target: names of the fields of the unique key the rows
            conflict on, only with ``update``
        :type conflict_target: Optional[list[str]]
        :param update_fields: names of the fields updated from the inserted
            rows, only with ``update``
        :type update_fields: Optional[list[str]]
        :param update_values: values or expressions set on conflict by field
            name, the same for every row, only with ``update`` (see ``create``)
        :type update_values: Optional[dict[str, Any]]
        :raises QueryDefinitionError: for models mixed with dictionaries or
            conflict options without ``on_conflict="update"``
        """
        self.model.verify_writable()

        if not objects:
            raise ModelListEmptyError("Bulk create objects are empty!")
        rows_are_dicts = isinstance(objects[0], dict)
        if any(isinstance(item, dict) != rows_are_dicts for item in objects):
            raise QueryDefinitionError(
                "bulk_create takes either models or dictionaries, not both in one call"
            )
        if (conflict_target or update_fields or update_values) and (
            on_conflict != "update"
        ):
            raise QueryDefinitionError(
                "conflict_target, update_fields and update_values need "
                "on_conflict='update'"
            )
        on_update, conflict_values = (
            self.model._conflict_updates(
                update_fields=update_fields, update_values=update_values
            )
            if on_conflict == "update"
            else ({}, {})
        )
        # bound after the VALUES clause, the same for every row
        conflict_params = update_values_params(update_values=conflict_values)
        update_params = {
            **{
                f"ormar_on_update_{column}": value
                for column, value in on_update.items()
            },
            **conflict_params,
        }

        ready_objects = []
        trusted = self.model.flat_row_model()
        # a key the database generates has no parts to check
        verify_key = not self.model.ormar_config.pk.autoincrement
        items = cast(Sequence[Union["T", dict[str, Any]]], objects)
        for index, item in enumerate(items):
            if isinstance(item, dict):
                ready_objects.append(self.model.prepare_dict_to_save(values=item))
            else:
                values = dump_for_save(obj=item) if trusted else item.model_dump()
                row = item.prepare_model_to_save(new_kwargs=values)
                if verify_key:
                    item._verify_key_parts_set(row=row)
                ready_objects.append(row)
            if index % 100 == 99:  # pragma: no cover
                await asyncio.sleep(0)

        # rows with different key sets (explicit vs omitted pk or server_default)
        # need different inserts, so each key set runs its own insert template;
        # anything beyond a single statement (or a lone batch the driver runs
        # atomically) runs in one transaction
        rows_by_keys: dict[frozenset[str], list[dict]] = {}
        for row in ready_objects:
            rows_by_keys.setdefault(frozenset(row), []).append(row)
        database = self.model_config.database
        several_statements = len(rows_by_keys) > 1 or (
            len(ready_objects) > 1 and not database.atomic_execute_many
        )
        on_update_columns = tuple(sorted(on_update))
        # MySQL drivers turn executemany into one multi-row VALUES and leave
        # the binds after it unfilled, so a batch reads the on_update values
        # and update_values literals from user variables set once before it
        update_variables = (
            bool(update_params)
            and not database.rules.execute_many_with_trailing_binds
            and any(len(rows) > 1 for rows in rows_by_keys.values())
        )
        async with database.get_query_executor(
            transactional=several_statements
        ) as executor:
            list_lengths: tuple[int, ...] = ()
            if update_variables:  # pragma: no cover
                # an in list reads one variable per item, so the statements
                # are cached per length of the lists
                list_keys = update_list_keys(
                    model=self.model, update_values=conflict_values
                )
                list_lengths = tuple(len(conflict_params[key]) for key, _ in list_keys)
                assignment_params = update_assignment_params(
                    on_update=on_update,
                    update_params=conflict_params,
                    list_keys=list_keys,
                )
                # only empty in lists bound: there is nothing to set
                if assignment_params:
                    await executor.execute(
                        query=cached_statement(
                            model_cls=self.model,
                            key=(
                                "update_assignment",
                                on_update_columns,
                                update_values_key(update_values=conflict_values),
                                list_lengths,
                            ),
                            builder=build_update_assignment,
                            model=self.model,
                            on_update=on_update_columns,
                            update_values=conflict_values,
                        ),
                        params=assignment_params,
                    )
            for rows in rows_by_keys.values():
                names = tuple(sorted(rows[0]))
                # duplicates in one batch: the last wins, only while there is no
                # RETURNING (SQLAlchemy would then send a multi-row VALUES, which
                # PostgreSQL rejects for a row affected twice)
                statement = insert_statement(
                    model_cls=self.model,
                    names=names,
                    on_conflict=on_conflict,
                    conflict_target=conflict_target,
                    update_fields=update_fields,
                    on_update=on_update_columns,
                    update_values=conflict_values,
                    update_variables=update_variables,
                    list_lengths=list_lengths,
                )
                bound_updates = {} if update_variables else update_params
                params = [value_params(names=names, values=row) for row in rows]
                if bound_updates:
                    for row_params in params:
                        row_params.update(bound_updates)
                if len(rows) == 1:
                    await executor.execute(query=statement, params=params[0])
                else:
                    await executor.execute_many(query=statement, values=params)

        if not rows_are_dicts:
            for obj in cast(list["T"], objects):
                obj.set_save_status(True)

    async def bulk_update(  # noqa:  CCR001
        self, objects: list["T"], columns: Optional[list[str]] = None
    ) -> None:
        """
        Performs bulk update in one database session to speed up the process.

        Allows you to update multiple instance at once.

        All `Models` passed need to have primary key column populated.

        You can also select which fields to update by passing `columns` list
        as a list of string names.

        A model holding only some fields, like a key-only related model,
        writes only the columns it holds (and its ``onupdate`` fields), as its
        ``update()`` does; one holding none of them is skipped. Models holding
        different columns are written by one statement per set of columns, so
        with the same pk passed twice the statements run in the order of the
        column sets, not of the list.

        Columns a model was loaded without (``fields()``, ``exclude_fields()``)
        are not written for it unless assigned since.

        No per-model signals are sent; ``post_bulk_update`` is sent once with
        all the passed models, the skipped ones included.

        Example::

            albums = await Album.objects.fields(["id", "name"]).all()
            for album in albums:
                album.name = album.name.upper()
            await Album.objects.bulk_update(objects=albums)
            # writes name of every album, year (not loaded) keeps its value

            await Album.objects.bulk_update(objects=albums, columns=["year"])
            # ModelPersistenceError: Album was loaded without year, ...

        :param objects: list of ormar models
        :type objects: list[Model]
        :param columns: list of columns to update
        :type columns: list[str]
        :raises ModelPersistenceError: if ``columns`` names a field a model
            was loaded without
        :return: None
        :rtype: None
        """
        self.model.verify_writable()
        if not objects:
            raise ModelListEmptyError("Bulk update objects are empty!")

        ready_objects = []
        persisted_keys: list[Any] = []
        key = self.model_config.pk
        onupdate_fields = self.model._onupdate_fields
        if columns:
            # ``on_update`` fields get their value below, like in ``update()``
            written = [
                name
                for name in columns
                if self.model.get_column_name_from_alias(alias=name)
                not in onupdate_fields
            ]
            for obj in objects:
                obj.verify_columns_loaded(columns=written)
        columns = (
            list(columns)
            if columns
            else list(
                self.model.extract_db_own_fields().union(
                    self.model.extract_related_names()
                )
            )
        )

        for field in key.fields:
            if field not in columns:
                columns.append(field)

        for field_name in onupdate_fields:
            if field_name not in columns:
                columns.append(field_name)

        columns = [
            alias
            for field_name in columns
            for alias in self.model.get_column_aliases(field_name=field_name)
        ]

        for i, obj in enumerate(objects):
            explicit_fields = obj.__setattr_fields__
            new_kwargs = obj.model_dump()
            if any(new_kwargs.get(field) is None for field in key.fields):
                raise ModelPersistenceError(
                    "You cannot update unsaved objects. "
                    f"{self.model.__name__} has to have {', '.join(key.fields)} "
                    "filled."
                )
            new_kwargs = obj.populate_onupdate_value(
                new_kwargs, explicit_fields=explicit_fields
            )
            obj.update_from_dict(
                {
                    field_name: new_kwargs[field_name]
                    for field_name in onupdate_fields - explicit_fields
                }
            )
            new_kwargs = obj.prepare_model_to_update(new_kwargs)
            # columns of fields the model was loaded without keep their value
            skipped = self.model.columns_stored_only_by(
                field_names=obj._unloaded_fields()
            )
            ready_objects.append(
                {
                    "new_" + k: v
                    for k, v in new_kwargs.items()
                    if k in columns and k not in skipped
                }
            )
            persisted_keys.append(obj.persisted_key)
            if i % 100 == 99:  # pragma: no cover
                await asyncio.sleep(0)

        pk_column_names = key.column_aliases()
        table_columns = [c.name for c in self.model_config.table.c]
        keys_moved = any(
            persisted != obj.pk for persisted, obj in zip(persisted_keys, objects)
        )
        where_prefix = "old_" if keys_moved else "new_"
        updated = tuple(
            k
            for k in columns
            if (keys_moved or k not in pk_column_names) and k in table_columns
        )
        if keys_moved:
            for row, persisted in zip(ready_objects, persisted_keys):
                parts = key.flat_parts(value=persisted)
                row.update(
                    {
                        f"old_{alias}": part
                        for alias, part in zip(pk_column_names, parts)
                    }
                )
        row_groups = rows_by_columns(rows=ready_objects, columns=updated)
        if row_groups:
            # Multi-row execute_many: run in an explicit transaction so all rows
            # share a single COMMIT instead of one per row under AUTOCOMMIT.
            async with self.model_config.database.get_query_executor(
                transactional=True
            ) as executor:
                for row_columns, rows in row_groups.items():
                    expr = cached_statement(
                        model_cls=self.model,
                        key=("bulk_update", row_columns, where_prefix),
                        builder=BulkUpdateWrite.make,
                        model=self.model,
                        columns=row_columns,
                        where_prefix=where_prefix,
                    )
                    await executor.execute_many(expr, rows)

        for obj in objects:
            obj.set_save_status(True)
            obj._reset_change_tracking()

        await cast(
            type["Model"], self.model_cls
        ).ormar_config.signals.post_bulk_update.send(
            sender=self.model_cls,  # type: ignore
            instances=objects,
        )

    def __getitem__(self, key: Union[int, slice]) -> "QuerySet[T]":
        """
        Returns a new ``QuerySet`` with LIMIT/OFFSET derived from a Python
        integer index or slice.

        Negative indices and negative slice bounds are translated into a
        reversed-order query plus an in-memory list reversal on ``.all()``,
        so that ``Model.objects[-N:]`` returns the last ``N`` rows in the
        original ordering. Slice shapes that would require a ``COUNT(*)``
        round-trip (a bare ``[:-N]``, or mixed positive/negative bounds) are
        rejected with a ``QueryDefinitionError``; use ``.count()`` combined
        with ``.offset()``/``.limit()`` instead.

        Each call replaces the previous pagination state rather than composing
        with it — subsequent slicing on an already-sliced queryset is not
        guaranteed to compose in a Python-list-like way.

        :param key: integer index or slice
        :type key: int | slice
        :raises QueryDefinitionError: when ``key`` is not an ``int``/``slice``
            or when the slice cannot be expressed without a count
        :return: new QuerySet with updated pagination
        :rtype: QuerySet
        """
        bounds = normalize_slice(key)
        order_bys = self.order_bys
        if self._reverse_result != bounds.reverse:
            if not order_bys:
                order_bys = OrderAction.from_model_defaults(self.model)
            order_bys = [ob.flipped() for ob in order_bys]
        return self.rebuild_self(
            limit_count=bounds.limit,
            offset=bounds.offset,
            order_bys=order_bys,
            reverse_result=bounds.reverse,
        )
