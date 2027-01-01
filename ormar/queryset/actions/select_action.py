import copy
import decimal
import itertools
from typing import TYPE_CHECKING, Any, Iterable, Iterator, Optional, cast

import sqlalchemy

import ormar  # noqa: I100
from ormar.exceptions import QueryDefinitionError  # noqa: I202
from ormar.queryset.actions.query_action import QueryAction
from ormar.queryset.expressions import (
    Aggregate,
    AggregateSource,
    Case,
    Combined,
    Count,
    F,
    Function,
    Inserted,
    JsonPath,
    MatchedRows,
    OuterRef,
    Subquery,
    When,
    condition_holders,
    expression_leaves,
    expression_whens,
)
from ormar.queryset.utils import relation_steps
from ormar.relations.aliases import alias_for, prefixed_column_name

if TYPE_CHECKING:  # pragma: no cover
    from ormar import ForeignKeyField, Model, QuerySet
    from ormar.queryset.actions.filter_action import FilterAction
    from ormar.queryset.clause import FilterGroup


class SelectAction(QueryAction):
    """
    Represents a single column target for an aggregate function on a queryset.

    Created when ``.min()`` / ``.max()`` / ``.sum()`` / ``.avg()`` is called,
    optionally traversing relations via ``__``. Also resolves the fields read
    by column expressions (see ``expression_columns``).
    """

    def __init__(self, select_str: str, model_cls: type["Model"]) -> None:
        super().__init__(query_str=select_str, model_cls=model_cls)

    def _split_value_into_parts(self, order_str: str) -> None:
        parts = order_str.split("__")
        self.field_name = parts[-1]
        self.related_parts = parts[:-1]

    @property
    def is_numeric(self) -> bool:
        return self.get_target_field_type() in [int, float, decimal.Decimal]

    def get_target_field_type(self) -> Any:
        return self.target_model.ormar_config.model_fields[self.field_name].__type__

    @property
    def column_label(self) -> str:
        """
        :return: label of the column in the read select, its database name
            prefixed with the alias of its table
        :rtype: str
        """
        return prefixed_column_name(
            alias=self.table_prefix,
            column_name=self.target_model.get_column_alias(field_name=self.field_name),
        )

    def get_text_clause(self) -> sqlalchemy.sql.expression.ColumnClause:
        return sqlalchemy.column(self.column_label)

    @property
    def result_label(self) -> str:
        """
        :return: label of the aggregated column in the result row, its dunder path
            without the through model name
        :rtype: str
        """
        rel_prefix = f"{self.related_str}__" if self.related_str else ""
        return f"{rel_prefix}{self.field_name}"

    def repeated_by(self, many_paths: set[str]) -> bool:
        """
        Checks if a join of a relation holding many models repeats the rows the
        column is read from, which is the case for every such relation that is
        not on the column's own relation path, e.g. ``"articles"`` for
        ``rating`` but not for ``articles__score`` from ``Writer``.

        :param many_paths: dunder paths of the joined relations holding many
            models
        :type many_paths: set[str]
        :return: whether some of the joins repeat the column's rows
        :rtype: bool
        """
        return any(
            self.related_str != many_path
            and not self.related_str.startswith(f"{many_path}__")
            for many_path in many_paths
        )

    def row_key_names(self) -> tuple[str, ...]:
        """
        Returns the labels of the primary key columns of the queried model and of
        every table joined on the way to the column, through tables of many to
        many relations included. Together they identify one row of the related
        model the column is read from, so the rows repeated by other joins can
        be dropped. For ``articles__score`` from ``Writer`` these are ``"id"``
        of the writer and ``"<alias>_id"`` of the article, where ``<alias>`` is
        the alias of the joined ``articles`` table (see ``alias_for``).

        :return: primary key column labels in the joined select
        :rtype: tuple[str, ...]
        """
        tables: list[tuple[str, type["Model"]]] = [("", self.source_model)]
        for relation_path, related_field in relation_steps(
            source_model=self.source_model, related_parts=self.related_parts
        ):
            if related_field.is_multi:
                through_model = related_field.through
                through_path = f"{relation_path}__{through_model.get_name()}"
                tables.append((alias_for(through_path), through_model))
            tables.append((alias_for(relation_path), related_field.to))
        return tuple(
            prefixed_column_name(alias=table_prefix, column_name=column_name)
            for table_prefix, model in tables
            for column_name in model.ormar_config.pk.column_aliases()
        )


def expression_columns(
    node: Any, model: type["Model"], upsert: bool = False
) -> dict[str, SelectAction]:
    """
    Resolve the fields an expression reads, by path from ``model``, to the
    model and table alias each one is read from, like a filter on that path.

    In the ``update_values`` of an upsert (``upsert=True``) fields are the
    model's own only, as there are no joins, and ``Inserted`` fields resolve
    like ``F`` ones; anywhere else ``Inserted`` is rejected.

    :param node: expression node
    :type node: Any
    :param model: queried model
    :type model: type[Model]
    :param upsert: the expression is a value of an upsert's ``update_values``
    :type upsert: bool
    :raises QueryDefinitionError: if a path does not lead to a non-relation
        field, an upsert reads a related model, ``Inserted`` is used outside
        an upsert or a JSON path is not valid (see ``check_json_path``)
    :return: resolved field actions by field path
    :rtype: dict[str, SelectAction]
    """
    columns: dict[str, SelectAction] = {}
    for leaf in expression_leaves(node=node):
        if isinstance(leaf, Inserted) and not upsert:
            raise QueryDefinitionError(
                f"Inserted('{leaf._path}') is only allowed in update_values of "
                f"create() and bulk_create() with on_conflict='update'"
            )
        if isinstance(leaf, (F, Inserted, JsonPath)) and leaf._path not in columns:
            name = type(leaf._field if isinstance(leaf, JsonPath) else leaf).__name__
            column = field_column(path=leaf._path, model=model, name=name)
            if upsert and column.related_parts:
                raise QueryDefinitionError(
                    f"{name}('{leaf._path}') reads a related model: update_values "
                    f"of an upsert read only fields of the inserted model"
                )
            columns[leaf._path] = column
        if isinstance(leaf, JsonPath):
            check_json_path(leaf=leaf, column=columns[leaf._path])
    return columns


def field_column(
    path: str, model: type["Model"], name: str, foreign_key: bool = False
) -> SelectAction:
    """
    Resolve the path of a field an expression or a subquery reads (``F``,
    ``OuterRef``, ``fields()`` of the queryset) to the model and the table
    alias it is read from, and check that it names a column: a non-relation
    field or, with ``foreign_key``, a foreign key stored in one column.

    Example::

        field_column(path="author__name", model=Book, name="OuterRef")
        # -> SelectAction of Author.name, its aliased_column
        #    <alias_for("author")>_authors.name
        field_column(path="author", model=Book, name="OuterRef", foreign_key=True)
        # -> SelectAction of Book.author, aliased_column books.author
        field_column(path="author", model=Book, name="OuterRef")
        # raises QueryDefinitionError: OuterRef('author') has to name a
        # non-relation field, ...

    :param path: field name, prefixed by its relation path if any
    :type path: str
    :param model: model the path starts from
    :type model: type[Model]
    :param name: name of the expression reading the field, for errors
    :type name: str
    :param foreign_key: also accept a foreign key stored in one column
    :type foreign_key: bool
    :raises QueryDefinitionError: if the path does not lead to a non-relation
        field (or such a foreign key)
    :return: the field resolved to the model and table alias it is read from
    :rtype: SelectAction
    """
    try:
        column = SelectAction(select_str=path, model_cls=model)
        field = column.target_model.ormar_config.model_fields.get(column.field_name)
    except (KeyError, AttributeError):
        field = None
    readable = field is not None and (
        not field.is_relation or (foreign_key and is_single_column_key(field=field))
    )
    if not readable:
        raise QueryDefinitionError(
            f"{name}('{path}') has to name a non-relation field"
            f"{' or a foreign key' if foreign_key else ''}, after the relations "
            f"leading to its model if any."
        )
    return column


def is_single_column_key(field: Any) -> bool:
    """
    Tell whether a relation field is a foreign key stored in one column, the
    only relation a subquery can select or an ``OuterRef`` can read.
    Reverse, many to many and composite foreign keys are not.

    Example::

        is_single_column_key(field=Book.ormar_config.model_fields["author"])
        # -> True
        is_single_column_key(field=Author.ormar_config.model_fields["books"])
        # -> False (reverse side)

    :param field: relation field
    :type field: Any
    :return: whether the field is a foreign key stored in one column
    :rtype: bool
    """
    return (
        field.kind.holds_columns and len(cast("ForeignKeyField", field).link.pairs) == 1
    )


def check_json_path(leaf: JsonPath, column: SelectAction) -> None:
    """
    :param leaf: JSON path read by an expression
    :type leaf: JsonPath
    :param column: resolved field of the path
    :type column: SelectAction
    :raises QueryDefinitionError: if the field is not an ``ormar.JSON`` field
        or the path has no cast
    """
    if not isinstance(column.column.type, sqlalchemy.JSON):
        raise QueryDefinitionError(
            f"F('{leaf._path}')[...] reads a JSON path, but '{leaf._path}' is "
            f"not an ormar.JSON field"
        )
    if leaf._cast_name is None:
        raise QueryDefinitionError(
            f"The JSON path {list(leaf._keys)} of '{leaf._path}' needs a cast: "
            f"as_string(), as_integer(), as_float() or as_boolean()"
        )


def resolve_expression(
    node: Any,
    model: type["Model"],
    upsert: bool = False,
    update: bool = False,
    first_branch: int = 0,
) -> tuple[Any, dict[str, SelectAction]]:
    """
    Resolve an expression for a query from ``model``: the fields it reads (see
    ``expression_columns``), the conditions of its ``When`` branches,
    resolved into filter actions like ``filter()`` arguments, and its
    aggregates (see ``resolve_aggregate``). The actions are kept on copies of
    the ``Case``, ``When`` and aggregate nodes and of the nodes holding them,
    so an expression can be reused in other queries.

    Branches and aggregates are numbered from ``first_branch`` to name the
    slots of their conditions (see ``When.slot_prefix``); the two sides of a
    filter share one slot, so the second side continues the numbering of the
    first.

    :param node: expression node
    :type node: Any
    :param model: queried model
    :type model: type[Model]
    :param upsert: the expression is a value of an upsert's ``update_values``
    :type upsert: bool
    :param update: the expression is a value of ``update()``
    :type update: bool
    :param first_branch: number of the first ``When`` branch or aggregate
    :type first_branch: int
    :raises QueryDefinitionError: if a field is not allowed (see
        ``expression_columns``) or a condition reads a related model through a
        reverse or many to many relation, or in an upsert any related model,
        or an aggregate is not allowed (see ``resolve_aggregate``)
    :return: resolved expression and its fields by path
    :rtype: tuple[Any, dict[str, SelectAction]]
    """
    resolved = resolve_branches(
        node=node,
        model=model,
        upsert=upsert,
        update=update,
        numbers=itertools.count(start=first_branch),
    )
    return resolved, expression_columns(node=resolved, model=model, upsert=upsert)


def resolve_branches(
    node: Any,
    model: type["Model"],
    upsert: bool,
    update: bool,
    numbers: Iterator[int],
) -> Any:
    """
    Copy the nodes of an expression down to its ``When`` branches and
    aggregates and resolve the copies (see ``resolve_when`` and
    ``resolve_aggregate``).

    :param node: expression node or a literal
    :type node: Any
    :param model: queried model
    :type model: type[Model]
    :param upsert: the expression is a value of an upsert's ``update_values``
    :type upsert: bool
    :param update: the expression is a value of ``update()``
    :type update: bool
    :param numbers: numbers of the branches
    :type numbers: Iterator[int]
    :return: resolved node
    :rtype: Any
    """
    if isinstance(node, Combined):
        combined = copy.copy(node)
        combined._left = resolve_branches(
            node=node._left, model=model, upsert=upsert, update=update, numbers=numbers
        )
        combined._right = resolve_branches(
            node=node._right, model=model, upsert=upsert, update=update, numbers=numbers
        )
        return combined
    if isinstance(node, Function):
        function = copy.copy(node)
        function._arguments = tuple(
            resolve_branches(
                node=argument,
                model=model,
                upsert=upsert,
                update=update,
                numbers=numbers,
            )
            for argument in node._arguments
        )
        return function
    if isinstance(node, Case):
        case = copy.copy(node)
        case._whens = [
            resolve_when(
                when=when, model=model, upsert=upsert, update=update, numbers=numbers
            )
            for when in node._whens
        ]
        case._default = resolve_branches(
            node=node._default,
            model=model,
            upsert=upsert,
            update=update,
            numbers=numbers,
        )
        return case
    if isinstance(node, Aggregate):
        return resolve_aggregate(
            aggregate=node, model=model, upsert=upsert, numbers=numbers
        )
    if isinstance(node, Subquery):
        return resolve_subquery(
            subquery=node, model=model, upsert=upsert, numbers=numbers
        )
    return node


def resolve_condition(
    condition: "FilterGroup",
    model: type["Model"],
    upsert: bool,
    owner: str,
) -> tuple["FilterGroup", list["FilterAction"], list[str]]:
    """
    Resolve a copy of a condition into filter actions, in the order
    ``FilterGroup.get_text_clause`` builds them, reading related models only
    through foreign keys (see ``check_condition_path``).

    :param condition: condition as given
    :type condition: FilterGroup
    :param model: model the condition filters
    :type model: type[Model]
    :param upsert: the condition is in ``update_values`` of an upsert
    :type upsert: bool
    :param owner: what the condition belongs to, for error messages
    :type owner: str
    :return: resolved copy of the condition, its filter actions and the
        relations it joins
    :rtype: tuple[FilterGroup, list[FilterAction], list[str]]
    """
    resolved = condition.copy_tree()
    joins = resolved.resolve(model_cls=model, upsert=upsert)[1]
    actions = list(resolved._iter())
    for action in actions:
        for path in action.path_actions():
            check_condition_path(
                model=model,
                path=path.related_parts,
                upsert=upsert,
                owner=owner,
            )
    return resolved, actions, joins


def resolve_aggregate(
    aggregate: Aggregate,
    model: type["Model"],
    upsert: bool,
    numbers: Iterator[int],
) -> Aggregate:
    """
    Copy an aggregate with its rows resolved from ``model`` (see
    ``aggregate_source``) and its filter resolved into filter actions of the
    related model, like ``When`` conditions (see ``resolve_condition``).

    :param aggregate: aggregate as given
    :type aggregate: Aggregate
    :param model: queried model
    :type model: type[Model]
    :param upsert: the expression is a value of an upsert's ``update_values``
    :type upsert: bool
    :param numbers: numbers of the branches and aggregates
    :type numbers: Iterator[int]
    :raises QueryDefinitionError: if the aggregate is in an upsert, its path
        is not allowed (see ``aggregate_source``) or its filter reads a
        related model through a reverse or many to many relation
    :return: resolved aggregate
    :rtype: Aggregate
    """
    name = type(aggregate).__name__
    if upsert:
        raise QueryDefinitionError(
            f"{name}() is not allowed in update_values of an upsert"
        )
    duplicate = copy.copy(aggregate)
    duplicate.number = next(numbers)
    duplicate.source = aggregate_source(aggregate=aggregate, model=model)
    if aggregate.condition is not None:
        duplicate.condition, duplicate.actions, _ = resolve_condition(
            condition=aggregate.condition,
            model=duplicate.source.root,
            upsert=False,
            owner=f"{name}() filters",
        )
    return duplicate


def resolve_subquery(
    subquery: Subquery,
    model: type["Model"],
    upsert: bool,
    numbers: Iterator[int],
) -> Subquery:
    """
    Copy a subquery with its queryset's filter actions, in the order its
    select builds them, its selected column (see ``selected_column``) and its
    ``OuterRef`` fields resolved from ``model``, the enclosing query's model.
    It runs once per query that holds the subquery, the given one is not
    changed.

    Example::

        subquery = Subquery(
            queryset=Book.objects.filter(author=OuterRef("id"), score=5)
        )
        resolved = resolve_subquery(
            subquery=subquery, model=Author, upsert=False, numbers=count()
        )
        resolved.number  # -> 0
        resolved._column  # -> "id"
        [action.query_str for action in resolved.actions]  # -> ["author", "score"]
        resolved.outer_columns  # -> {"id": SelectAction of Author.id}

    :param subquery: subquery as given
    :type subquery: Subquery
    :param model: model of the enclosing query
    :type model: type[Model]
    :param upsert: the expression is a value of an upsert's ``update_values``
    :type upsert: bool
    :param numbers: numbers of the branches, aggregates and subqueries
    :type numbers: Iterator[int]
    :raises QueryDefinitionError: if the subquery is in an upsert, its
        queryset has a limit or an offset, its filters read related models
        through a reverse or many to many relation, or the column it selects
        is not one
    :return: resolved subquery
    :rtype: Subquery
    """
    if upsert:
        raise QueryDefinitionError(
            "Subqueries are not allowed in update_values of an upsert"
        )
    queryset = subquery._queryset
    if queryset.limit_count is not None or queryset.query_offset:
        raise QueryDefinitionError(
            "A queryset read as a subquery takes no limit() or offset()"
        )
    duplicate = copy.copy(subquery)
    duplicate.number = next(numbers)
    duplicate.actions = ormar.queryset.templates.canonical_actions(
        filter_clauses=queryset.filter_clauses,
        exclude_clauses=queryset.exclude_clauses,
    )
    for action in duplicate.actions:
        for path in action.path_actions():
            check_condition_path(
                model=queryset.model,
                path=path.related_parts,
                upsert=False,
                owner="Filters of a subquery",
                hint=", filter it in a nested Exists() instead",
            )
    if duplicate._column is None:
        duplicate._column = selected_column(queryset=queryset)
    duplicate.outer_model = model
    duplicate.outer_columns = {
        path: field_column(
            path=pk_path(path=path, model=model),
            model=model,
            name="OuterRef",
            foreign_key=True,
        )
        for path in outer_ref_paths(actions=duplicate.actions)
    }
    return duplicate


def pk_path(path: str, model: type["Model"]) -> str:
    """
    Replace a trailing ``pk`` of a field path by the name of the primary key
    field of the model the path ends at, so ``OuterRef("pk")`` resolves like
    a field. Other paths are returned as given.

    Example::

        pk_path(path="pk", model=Book)  # -> "id"
        pk_path(path="author__pk", model=Book)  # -> "author__id"
        pk_path(path="title", model=Book)  # -> "title"

    :param path: field path, ``pk`` naming the primary key of the model it
        ends at (``OuterRef("pk")``, ``OuterRef("author__pk")``)
    :type path: str
    :param model: model the path starts from
    :type model: type[Model]
    :raises QueryDefinitionError: if ``pk`` names a primary key of several
        columns
    :return: the path with ``pk`` replaced by the primary key field
    :rtype: str
    """
    *relations, last = path.split("__")
    if last != "pk":
        return path
    target = model
    for relation in relations:
        field = target.ormar_config.model_fields.get(relation)
        if field is None or not field.is_relation:
            return path
        target = field.to
    key = target.ormar_config.pk
    if key.is_composite:
        raise QueryDefinitionError(
            f"OuterRef('{path}') names the composite primary key of "
            f"{target.get_name(lower=False)}: name one of its fields"
        )
    return "__".join([*relations, key.fields[0]])


def kept_fields(queryset: "QuerySet") -> list[str]:
    """
    Return the fields a queryset read as a subquery may select: the ones
    ``fields()`` and ``exclude_fields()`` keep, without the primary key when
    they keep another field, as they always read it. Not narrowed, a queryset
    gives its primary key.

    Example::

        kept_fields(queryset=Book.objects)  # -> ["id"]
        kept_fields(queryset=Book.objects.fields("title"))  # -> ["title"]
        kept_fields(queryset=Book.objects.exclude_fields("title"))
        # -> ["author", "score"]
        # Order has the primary key (tenant, number)
        kept_fields(queryset=Order.objects.fields("tenant"))  # -> ["tenant"]

    :param queryset: queryset read as a subquery
    :type queryset: QuerySet
    :return: field names, sorted
    :rtype: list[str]
    """
    model_config = queryset.model.ormar_config
    key_fields = model_config.pk.fields
    excludable = queryset._excludable.get(model_cls=queryset.model)
    if not excludable.include and not excludable.exclude:
        return sorted(key_fields)
    stored = {
        name
        for name, field in model_config.model_fields.items()
        if not field.is_relation or field.kind.holds_columns
    }
    names = (excludable.include or stored) - excludable.exclude
    return sorted(names.difference(key_fields) or names.intersection(key_fields))


def reads_related_fields(queryset: "QuerySet") -> bool:
    """
    Tell whether ``fields()`` of a queryset names fields of a related model.

    Example::

        reads_related_fields(queryset=Book.objects.fields("author"))  # -> False
        reads_related_fields(queryset=Book.objects.fields("author__name"))  # -> True

    :param queryset: queryset read as a subquery
    :type queryset: QuerySet
    :return: whether a field of a related model is selected
    :rtype: bool
    """
    own = queryset._excludable.get(model_cls=queryset.model)
    return any(
        item is not own and item.include - {...}
        for item in queryset._excludable.items.values()
    )


def selected_column(queryset: "QuerySet") -> str:
    """
    Pick the one column a queryset read as a subquery selects: the field
    ``fields()`` (or ``exclude_fields()``) narrows it to, else the primary
    key. A foreign key selects its own column.

    Example::

        selected_column(queryset=Book.objects)  # -> "id"
        selected_column(queryset=Book.objects.fields("title"))  # -> "title"
        selected_column(queryset=Book.objects.fields("author"))  # -> "author"
        selected_column(queryset=Book.objects.fields(["title", "score"]))
        # raises QueryDefinitionError: ... got ['score', 'title'] of Book

    :param queryset: queryset read as a subquery
    :type queryset: QuerySet
    :raises QueryDefinitionError: if the queryset gives several fields, a field
        of a related model, or a name that is no column (see ``field_column``)
    :return: database name of the column the subquery selects
    :rtype: str
    """
    model = queryset.model
    if reads_related_fields(queryset=queryset):
        raise QueryDefinitionError(
            f"A queryset read as a subquery selects a column of its own model "
            f"{model.get_name(lower=False)}, fields() names fields of a related one"
        )
    names = kept_fields(queryset=queryset)
    if len(names) != 1:
        raise QueryDefinitionError(
            f"A queryset read as a subquery selects one column, got {names} of "
            f"{model.get_name(lower=False)}: pick one with fields()"
        )
    column = field_column(path=names[0], model=model, name="fields", foreign_key=True)
    return column.column.name


def holds_subquery(actions: Iterable["FilterAction"]) -> bool:
    """
    Tell whether filter actions read a subquery, also in their ``When``
    conditions and aggregate filters.

    Example::

        # actions of Author.objects.filter(Exists(Book.objects), name="Ann")
        holds_subquery(actions=actions)  # -> True
        # actions of Author.objects.filter(name="Ann")
        holds_subquery(actions=actions)  # -> False

    :param actions: resolved filter actions
    :type actions: Iterable[FilterAction]
    :return: whether one of them holds a ``Subquery``
    :rtype: bool
    """
    return any(
        isinstance(holder, Subquery) or holds_subquery(actions=holder.actions)
        for action in actions
        for value in action.compared_nodes()
        for holder in condition_holders(node=value)
    )


def outer_ref_paths(actions: Iterable["FilterAction"]) -> Iterator[str]:
    """
    Yield the paths of the ``OuterRef`` fields filter actions read, the ones
    in their ``When`` conditions and aggregate filters included, but not in
    nested subqueries, whose ``OuterRef`` fields read the query enclosing
    them. ``resolve_subquery`` resolves each path from the enclosing model.

    Example::

        # actions of Book.objects.filter(author=OuterRef("id"), score=5)
        list(outer_ref_paths(actions=resolved.actions))  # -> ["id"]

    :param actions: resolved filter actions of a subquery
    :type actions: Iterable[FilterAction]
    :return: paths, possibly repeated
    :rtype: Iterator[str]
    """
    for action in actions:
        for value in action.compared_nodes():
            for leaf in expression_leaves(node=value):
                if isinstance(leaf, OuterRef):
                    yield leaf._path
            for holder in condition_holders(node=value):
                if not isinstance(holder, Subquery):
                    yield from outer_ref_paths(actions=holder.actions)


def aggregate_source(aggregate: Aggregate, model: type["Model"]) -> AggregateSource:
    """
    Resolve the path of an aggregate from ``model``: its first step is a
    reverse foreign key or a many to many relation, the related model, the
    next steps foreign keys, then the aggregated field. ``Count`` may end in
    a relation, counting the rows of its model (all related rows when the
    path is the first relation only).

    :param aggregate: aggregate as given
    :type aggregate: Aggregate
    :param model: queried model
    :type model: type[Model]
    :raises QueryDefinitionError: if the path does not start with a reverse
        foreign key or many to many relation, continues through another
        relation than a foreign key, names a missing field, ends in a relation
        for another aggregate than ``Count``, or a distinct ``Count`` of rows
        has a primary key of several columns
    :return: resolved rows of the aggregate
    :rtype: AggregateSource
    """
    name = type(aggregate).__name__
    first, *rest = aggregate._path.split("__")
    relation = model.ormar_config.model_fields.get(first)
    if (
        relation is None
        or not relation.is_relation
        or not (relation.is_multi or relation.virtual)
    ):
        raise QueryDefinitionError(
            f"{name}('{aggregate._path}') has to start with a reverse foreign key "
            f"or many to many relation of {model.get_name(lower=False)}; to "
            f"aggregate fields of the queried rows use queryset.{name.lower()}()"
        )
    if relation.is_through:
        raise QueryDefinitionError(
            f"{name}('{aggregate._path}') starts with a through model, name its "
            f"many to many relation instead"
        )
    relation_field = cast("ForeignKeyField", relation)
    root = relation.to
    target_model = root
    for position, part in enumerate(rest):
        field = target_model.ormar_config.model_fields.get(part)
        if field is None:
            raise QueryDefinitionError(
                f"{name}('{aggregate._path}'): {target_model.get_name(lower=False)} "
                f"has no field '{part}'"
            )
        if not field.is_relation:
            if position != len(rest) - 1:
                raise QueryDefinitionError(
                    f"{name}('{aggregate._path}'): '{part}' is not a relation"
                )
            return AggregateSource(
                parent=model,
                relation=relation_field,
                root=root,
                target=SelectAction(select_str="__".join(rest), model_cls=root),
            )
        if field.is_multi or field.virtual or field.is_through:
            raise QueryDefinitionError(
                f"{name}('{aggregate._path}') continues after its first relation "
                f"only through foreign keys, '{part}' is a reverse or many to many "
                f"relation"
            )
        target_model = field.to
    if not isinstance(aggregate, Count):
        raise QueryDefinitionError(
            f"{name}('{aggregate._path}') has to end in a non-relation field"
        )
    return AggregateSource(
        parent=model,
        relation=relation_field,
        root=root,
        target=counted_relation(aggregate=aggregate, root=root, rest=rest),
    )


def counted_relation(
    aggregate: Aggregate, root: type["Model"], rest: list[str]
) -> Optional[SelectAction]:
    """
    Return the column ``Count`` counts for a path ending in a relation: none
    (``count(*)``) for the related rows, or their primary key when distinct;
    for a foreign key further on its own column, so the counted model is not
    joined, or for a foreign key of several columns the first primary key
    column of the joined model.

    :param aggregate: resolved ``Count``
    :type aggregate: Aggregate
    :param root: related model the path starts from
    :type root: type[Model]
    :param rest: relations after the first one
    :type rest: list[str]
    :raises QueryDefinitionError: if a distinct count would compare several
        columns
    :return: counted column, None to count the rows
    :rtype: Optional[SelectAction]
    """
    if rest:
        source = SelectAction(select_str="__".join(rest), model_cls=root)
        key = cast(
            "ForeignKeyField",
            source.target_model.ormar_config.model_fields[source.field_name],
        )
        if len(key.link.pairs) == 1:
            return source
        target_model = key.to
    elif not aggregate._distinct:
        return None
    else:
        target_model = root
    key_fields = target_model.ormar_config.pk.fields
    if aggregate._distinct and len(key_fields) > 1:
        raise QueryDefinitionError(
            f"{type(aggregate).__name__}('{aggregate._path}', distinct=True) "
            f"counts rows of {target_model.get_name(lower=False)}, whose primary "
            f"key has several columns: count a field instead"
        )
    return SelectAction(select_str="__".join([*rest, key_fields[0]]), model_cls=root)


def resolve_when(
    when: When,
    model: type["Model"],
    upsert: bool,
    update: bool,
    numbers: Iterator[int],
) -> When:
    """
    Copy a ``When`` with its condition resolved into filter actions, in the
    order ``FilterGroup.get_text_clause`` builds them, and its value resolved.

    In ``update()`` a condition reading related models is kept with the
    relations it joins (``When.matched_rows``): it is written as a membership
    test of the updated row in the rows the condition matches with outer
    joins, so a row without the related row falls through to the next branch
    or the default, like in a select, instead of being skipped by the join of
    the update.

    Example::

        when = When(F("author__name") == "Ann", then=1)
        resolve_when(when=when, model=Book, upsert=False, update=False, numbers=count())
        # -> copy with number 0, one ExpressionFilterAction, matched_rows None
        resolve_when(when=when, model=Book, upsert=False, update=True, numbers=count())
        # -> matched_rows MatchedRows(model=Book, select_related=["author"])
        resolve_when(
            when=When(author__in=Author.objects.filter(name="A"), then=1),
            model=Book,
            upsert=False,
            update=True,
            numbers=count(),
        )
        # raises QueryDefinitionError: When() conditions of update() values
        # take no subqueries ...

    :param when: branch
    :type when: When
    :param model: queried model
    :type model: type[Model]
    :param upsert: the expression is a value of an upsert's ``update_values``
    :type upsert: bool
    :param update: the expression is a value of ``update()``
    :type update: bool
    :param numbers: numbers of the branches
    :type numbers: Iterator[int]
    :raises QueryDefinitionError: if the condition reads a related model
        through a reverse or many to many relation, or in an upsert any related
        model, or it holds a subquery in ``update()``
    :return: resolved branch
    :rtype: When
    """
    duplicate = copy.copy(when)
    duplicate.number = next(numbers)
    duplicate.condition, duplicate.actions, joins = resolve_condition(
        condition=when.condition,
        model=model,
        upsert=upsert,
        owner="When() conditions",
    )
    if update and holds_subquery(actions=duplicate.actions):
        raise QueryDefinitionError(
            "When() conditions of update() values take no subqueries (Exists() "
            "or __in=<queryset>): filter the updated rows with them instead"
        )
    if update and joins:
        duplicate.matched_rows = MatchedRows(model=model, select_related=joins)
    duplicate.then = resolve_branches(
        node=when.then, model=model, upsert=upsert, update=update, numbers=numbers
    )
    return duplicate


def multi_row_relation(model: type["Model"], path: list[str]) -> Optional[str]:
    """
    :param model: model the path starts from
    :type model: type[Model]
    :param path: relation names leading to the read model
    :type path: list[str]
    :return: the first reverse, many to many or through relation of the path,
        which can match many rows, None when it follows foreign keys only
    :rtype: Optional[str]
    """
    target = model
    for relation in path:
        field = target.ormar_config.model_fields[relation]
        if field.is_multi or field.virtual or field.is_through:
            return relation
        target = field.to
    return None


def check_condition_path(
    model: type["Model"], path: list[str], upsert: bool, owner: str, hint: str = ""
) -> None:
    """
    Allow ``When`` conditions and aggregate filters to read related models
    only through foreign keys, which match at most one row, and ``When``
    conditions in an upsert none: an upsert has no stored row to look its
    related rows up for.

    :param model: queried model
    :type model: type[Model]
    :param path: relation names leading to the read model
    :type path: list[str]
    :param upsert: the expression is a value of an upsert's ``update_values``
    :type upsert: bool
    :param owner: what the condition belongs to, for error messages
    :type owner: str
    :param hint: appended to the error of a reverse or many to many relation
    :type hint: str
    :raises QueryDefinitionError: if the path follows a reverse, many to many
        or through relation, or reads a related model in an upsert
    """
    relation = multi_row_relation(model=model, path=path)
    if relation is not None:
        raise QueryDefinitionError(
            f"{owner} read related models only through foreign "
            f"keys, '{'__'.join(path)}' follows the reverse or many to many "
            f"relation '{relation}'{hint}"
        )
    if upsert and path:
        raise QueryDefinitionError(
            f"When() conditions in update_values of an upsert read only fields of "
            f"the inserted model, not '{'__'.join(path)}'"
        )


def expression_paths(node: Any, columns: dict[str, SelectAction]) -> list[QueryAction]:
    """
    Return the actions resolving the relation paths an expression reads, the
    tables an update joins: its fields, the fields of its ``When``
    conditions, but not of the conditions an update matches in a subquery
    (see ``When.matched_rows``), and the ``OuterRef`` fields of its
    subqueries. Aggregates read related models in their own subqueries, so
    they add no paths.

    Example::

        # filter(score=Case(When(author__name="Ann", then=F("score")), default=0))
        expression_paths(node=action.filter_value, columns=action.expression_columns)
        # -> [SelectAction "score", FilterAction "author__name"]
        # filter(author__in=Author.objects.filter(
        #     country__iso=OuterRef("author__country__iso")))
        # -> [SelectAction "author__country__iso"], joined by the outer query

    :param node: resolved expression node or a value
    :type node: Any
    :param columns: fields of the expression by path
    :type columns: dict[str, SelectAction]
    :return: actions each resolving one relation path
    :rtype: list[QueryAction]
    """
    return [
        *columns.values(),
        *(
            path
            for when in expression_whens(node=node)
            if when.matched_rows is None
            for action in when.actions
            for path in action.path_actions()
        ),
        *(
            column
            for holder in condition_holders(node=node)
            if isinstance(holder, Subquery)
            for column in holder.outer_columns.values()
        ),
    ]
