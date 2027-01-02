"""
Test-suite safety net for statement templates and trusted model construction.

``install()`` (called by ``tests/conftest.py``) wraps the functions that build
templates and trusted instances. With ``ENABLED`` on, every call also builds
the result the old way and fails if the two differ:

- a read or write template must run the same SQL, values and bind types as
  the statement built without templates, which catches a cache key missing
  something that changes the SQL
- an instance built straight from a row (``_construct_from_row``) must equal
  the one built with validation, including the relations registered on both
  sides
- the instances built by the plain rows loop (``_from_plain_rows``) must
  equal the ones the regular loop of ``from_flat_rows`` builds from the same
  rows, including every internal attribute
- ``dump_for_save`` must return the same values as ``model_dump()``

Only tests that count built statements or constructed instances switch it off with
``monkeypatch.setattr(cross_check, "ENABLED", False)``.
"""

import re
import sys
from typing import Any, Callable, Dict, Mapping, Optional, Tuple

import sqlalchemy
from sqlalchemy.dialects.sqlite.base import SQLiteDialect
from sqlalchemy.engine.interfaces import Dialect
from sqlalchemy.sql import Executable

import ormar
from ormar.models.model_row import ModelRow, RowExtractionPlan
from ormar.models.row_registry import RowRegistry
from ormar.queryset import FilterQuery
from ormar.queryset import queryset as queryset_module
from ormar.queryset.actions.select_action import (
    expression_columns,
    expression_paths,
)
from ormar.queryset.expressions import Expression, expression_clause
from ormar.queryset.queries.select_shape import ValuesProjection
from ormar.queryset.queryset import QuerySet, forward_join_conditions
from ormar.queryset.templates import StatementTemplate, insert_template
from ormar.queryset.write_statements import (
    DeleteWrite,
    LockWrite,
    RowSelectWrite,
    UpdateLockedWrite,
    UpdateReturningWrite,
    UpdateWrite,
    WriteStatement,
    row_template,
)

ENABLED = True


def primary_key_condition(model_cls: Any, pk: Any) -> Any:
    """
    Build the condition matching one row of a model by primary key, with the
    key value inlined as literals (as the fresh statements here are built).

    :param model_cls: model class
    :type model_cls: Any
    :param pk: primary key value
    :type pk: Any
    :return: condition over the key columns
    :rtype: Any
    """
    key = model_cls.ormar_config.pk
    return sqlalchemy.and_(
        *(
            column == part
            for column, part in zip(key.columns(), key.flat_parts(value=pk))
        )
    )


# numbered placeholders in rendered SQL: ``$1`` (asyncpg) or ``:1`` (numeric)
NUMBERED = re.compile(r"[$:](\d+)")

ORIGINAL_SELECT_TEMPLATE = QuerySet.build_select_template
ORIGINAL_WRITE_TEMPLATE = QuerySet.build_write_template
ORIGINAL_CONSTRUCT_ROW = ModelRow.__dict__["construct_row_instance"].__func__
ORIGINAL_FROM_PLAIN_ROWS = ModelRow.__dict__["_from_plain_rows"].__func__

ORIGINAL_PLAIN_ROWS = ModelRow.__dict__["_plain_rows"].__func__

# set while the plain rows check builds its reference with the regular loop
FORCE_REGULAR_ROWS = False

# instance attributes outside ``__dict__``: every slot of the model classes,
# so a slot the regular construction sets and the plain rows loop misses
# shows up as a difference (the relations manager is compared separately)
INTERNAL_ATTRIBUTES = tuple(
    name
    for klass in reversed(ormar.Model.__mro__)
    for name in getattr(klass, "__slots__", ())
    if name not in ("__dict__", "__weakref__", "_orm")
)
UNSET = object()
ORIGINAL_INSERT_TEMPLATE = insert_template
ORIGINAL_ROW_TEMPLATE = row_template
ORIGINAL_DUMP_FOR_SAVE = queryset_module.dump_for_save


def rendered_statement(
    statement: Executable, params: Optional[Dict[str, Any]], dialect: Dialect
) -> Tuple[Any, ...]:
    """
    Render a statement to positional SQL, values and bind types, so statements
    with differently named parameters can be compared.

    A template names its parameters ``ormar_p0``, ``ormar_limit`` and so on,
    while a statement built without templates gets SQLAlchemy's anonymous
    names, so their named SQL never matches. Rendered with positional
    placeholders, the two match whenever they would run the same query::

        cached: "... WHERE authors.name = :ormar_p0", {"ormar_p0": "a"}
        fresh:  "... WHERE authors.name = :name_1", {"name_1": "a"}
        # both -> ("... WHERE authors.name = ?", ["a"], ["String"])

    Dialects with named placeholders (aiopg) are rendered with the SQLite
    dialect instead, which is positional.

    :param statement: statement to render
    :type statement: Executable
    :param params: values for named bind parameters, or None to use the
        values stored on the statement
    :type params: Optional[Dict[str, Any]]
    :param dialect: dialect to render with
    :type dialect: Dialect
    :return: SQL, positional values and bind type classes
    :rtype: Tuple[Any, ...]
    """
    if not dialect.positional:  # pragma: no cover - aiopg only
        dialect = SQLiteDialect()
    compiled = statement.compile(dialect=dialect)  # type: ignore[attr-defined]
    bound = compiled.construct_params(params=params)
    expanded = compiled.construct_expanded_state(params=bound)
    names = list(expanded.positiontup or [])
    sql = expanded.statement
    if dialect.paramstyle.startswith("numeric"):
        # numbered placeholders render a repeated parameter once; list it per
        # occurrence so one shared slot equals two separate parameters
        names = [names[int(number) - 1] for number in NUMBERED.findall(sql)]
        sql = NUMBERED.sub("?", sql)
    values = [expanded.parameters[name] for name in names]
    types = [
        type(compiled.binds[name].type).__name__
        for name in names
        if name in compiled.binds
    ]
    return sql, values, types


def assert_same_statement(
    cached: Executable, fresh: Executable, params: Dict[str, Any], dialect: Dialect
) -> None:
    """
    Fail if a template would run different SQL, values or bind types than the
    statement built without templates for the same call.

    :param cached: statement taken from the template cache
    :type cached: Executable
    :param fresh: statement built without named slots for this call
    :type fresh: Executable
    :param params: values bound to the cached statement
    :type params: Dict[str, Any]
    :param dialect: dialect the statements run on
    :type dialect: Dialect
    :raises AssertionError: when the statements differ
    """
    cached_render = rendered_statement(statement=cached, params=params, dialect=dialect)
    fresh_render = rendered_statement(statement=fresh, params=None, dialect=dialect)
    if cached_render != fresh_render:
        raise AssertionError(
            f"Query template mismatch:\ncached: {cached_render}\nfresh:  {fresh_render}"
        )


def assert_same_write(
    model_cls: Any, template: StatementTemplate, fresh: Executable
) -> None:
    """
    Fail if a write template differs from the statement built with literal
    values, e.g. two column sets sharing one cached insert.

    :param model_cls: written model
    :type model_cls: Any
    :param template: template statement and its values
    :type template: StatementTemplate
    :param fresh: statement built with literal values
    :type fresh: Executable
    :raises AssertionError: when the statements differ
    """
    assert_same_statement(
        cached=template.statement,
        fresh=fresh,
        params=template.params,
        dialect=model_cls.ormar_config.database.dialect,
    )


def value_types(values: Dict[str, Any]) -> Dict[str, type]:
    """
    Return the type of each value, so values that compare equal across types
    (``1 == 1.0 == True``, str enums and strings) are told apart::

        {"a": 1} == {"a": True}  # -> True
        value_types(values={"a": 1}) == value_types(values={"a": True})  # -> False

    :param values: field values
    :type values: Dict[str, Any]
    :return: type per field name
    :rtype: Dict[str, type]
    """
    return {name: type(value) for name, value in values.items()}


def literal_values(
    table: sqlalchemy.Table, values: Mapping[str, Any], model: Any = None
) -> Dict[Any, Any]:
    """
    Return the written values keyed by column, in the template's column order
    (sorted by name), to build a write with literal values. Expressions keep
    their literals as plain values, so SQLAlchemy types them on its own.

    :param table: written table
    :type table: sqlalchemy.Table
    :param values: written values by column name
    :type values: Mapping[str, Any]
    :param model: written model, needed for expressions
    :type model: Any
    :return: value per column
    :rtype: Dict[Any, Any]
    """
    return {
        table.c[name]: expression_clause(
            node=values[name],
            columns=expression_columns(node=values[name], model=model),
            slot=None,
            reference_type=table.c[name].type,
        )
        if isinstance(values[name], Expression)
        else values[name]
        for name in sorted(values)
    }


def checked_select_template(
    self: QuerySet,
    variant: tuple = (),
    limit: Optional[int] = None,
    offset: Optional[int] = None,
    order_bys: Optional[list] = None,
    wrap: Optional[Callable[[Any], Any]] = None,
    projection: Optional[ValuesProjection] = None,
) -> StatementTemplate:
    """
    ``QuerySet.build_select_template`` compared with the statement built by
    ``build_select_expression`` without templates.

    :param self: queryset
    :type self: QuerySet
    :param variant: how the select is used (plain, count, aggregate, ...)
    :type variant: tuple
    :param limit: number to limit the query
    :type limit: Optional[int]
    :param offset: number to offset by
    :type offset: Optional[int]
    :param order_bys: list of order actions
    :type order_bys: Optional[list]
    :param wrap: turns the built select into the executed statement
    :type wrap: Optional[Callable[[Any], Any]]
    :param projection: what ``values()`` of a distinct queryset returns
    :type projection: Optional[ValuesProjection]
    :return: statement and values to bind
    :rtype: StatementTemplate
    """
    template = ORIGINAL_SELECT_TEMPLATE(
        self,
        variant=variant,
        limit=limit,
        offset=offset,
        order_bys=order_bys,
        wrap=wrap,
        projection=projection,
    )
    # a wrapped statement of an annotated queryset or one choosing fields is
    # built, and checked, by the call on the queryset without them
    if ENABLED and (wrap is None or self._without_projection() is self):
        fresh = self.build_select_expression(
            limit=limit, offset=offset, order_bys=order_bys, projection=projection
        )
        assert_same_statement(
            cached=template.statement,
            fresh=wrap(fresh) if wrap is not None else fresh,
            params=template.params,
            dialect=self.model_config.database.dialect,
        )
    return template


def checked_write_template(
    self: QuerySet, statement: type[WriteStatement], values: dict
) -> StatementTemplate:
    """
    ``QuerySet.build_write_template`` compared with the filtered update,
    delete, update with ``RETURNING`` or row lock of ``update_returning()``
    built with literal values. The update by locked primary keys binds the
    keys only when it runs, so it is not compared.

    :param self: queryset
    :type self: QuerySet
    :param statement: statement class
    :type statement: type[WriteStatement]
    :param values: updated values by column name (empty for delete)
    :type values: dict
    :return: statement and values to bind
    :rtype: StatementTemplate
    """
    template = ORIGINAL_WRITE_TEMPLATE(self, statement=statement, values=values)
    if ENABLED and statement is not UpdateLockedWrite:
        table = self.table
        expr: Any
        if statement is DeleteWrite:
            expr = table.delete()
        elif statement is LockWrite:
            expr = sqlalchemy.select(*self.model_config.pk.columns()).with_for_update(
                of=table
            )
        else:
            expr = table.update().values(
                literal_values(table=table, values=values, model=self.model)
            )
        join_conditions: Dict[str, list] = {}
        for name in sorted(values):
            if isinstance(values[name], Expression):
                columns = expression_columns(node=values[name], model=self.model)
                for path in expression_paths(node=values[name], columns=columns):
                    join_conditions.update(
                        forward_join_conditions(
                            model=self.model, path=path.related_parts
                        )
                    )
        for conditions in join_conditions.values():
            expr = expr.where(*conditions)
        if self._filters_read_related():
            expr = expr.where(self.matched_rows_clause(binder=None))
        else:
            expr = FilterQuery(filter_clauses=self.filter_clauses).apply(expr=expr)
            expr = FilterQuery(filter_clauses=self.exclude_clauses, exclude=True).apply(
                expr=expr
            )
        if statement is UpdateReturningWrite:
            expr = expr.returning(*table.c)
        assert_same_write(model_cls=self.model, template=template, fresh=expr)
    return template


def checked_insert_template(
    model_cls: Any, values: Mapping[str, Any], **statement_kwargs: Any
) -> StatementTemplate:
    """
    ``insert_template`` compared with the insert built with literal values.
    Inserts handling conflicts are not compared.

    :param model_cls: inserted model
    :type model_cls: Any
    :param values: values by column name
    :type values: Mapping[str, Any]
    :param statement_kwargs: conflict handling of the insert
    :type statement_kwargs: Any
    :return: statement and values to bind
    :rtype: StatementTemplate
    """
    template = ORIGINAL_INSERT_TEMPLATE(
        model_cls=model_cls, values=values, **statement_kwargs
    )
    if ENABLED and not statement_kwargs.get("on_conflict"):
        table = model_cls.ormar_config.table
        fresh = table.insert().values(literal_values(table=table, values=values))
        assert_same_write(model_cls=model_cls, template=template, fresh=fresh)
    return template


def checked_row_template(
    statement: type[WriteStatement],
    model_cls: Any,
    pk: Any,
    values: Optional[Mapping[str, Any]] = None,
) -> StatementTemplate:
    """
    ``row_template`` compared with the update, delete or select built with
    literal values and pk. The locking select of many keys binds the keys as
    one expanding parameter, so it is not compared.

    :param statement: statement class
    :type statement: type[WriteStatement]
    :param model_cls: model
    :type model_cls: Any
    :param pk: primary key of the row
    :type pk: Any
    :param values: values by column name, for an update
    :type values: Optional[Mapping[str, Any]]
    :return: statement and values to bind
    :rtype: StatementTemplate
    """
    template = ORIGINAL_ROW_TEMPLATE(
        statement=statement, model_cls=model_cls, pk=pk, values=values
    )
    table = model_cls.ormar_config.table
    targets = {
        UpdateWrite: lambda: table.update().values(
            literal_values(table=table, values=values or {})
        ),
        DeleteWrite: table.delete,
        RowSelectWrite: table.select,
    }
    if ENABLED and statement in targets:
        fresh = targets[statement]().where(
            primary_key_condition(model_cls=model_cls, pk=pk)
        )
        assert_same_write(model_cls=model_cls, template=template, fresh=fresh)
    return template


def bare_copy(model: Any) -> Any:
    """
    Return a copy of a model with the same field values and its own, empty
    relation manager, so it has no relations and relations registered on the
    copy do not reach the model.

    :param model: model to copy
    :type model: Any
    :return: copy without relations
    :rtype: Any
    """
    copy = object.__new__(type(model))
    for name in (
        "__pydantic_fields_set__",
        "__pydantic_extra__",
        "__pydantic_private__",
        "__pk_only__",
        "__ormar_excludable__",
    ):
        object.__setattr__(copy, name, getattr(model, name, None))
    object.__setattr__(copy, "__dict__", dict(model.__dict__))
    copy._initialize_internal_attributes()
    return copy


def detached_copy(model: Any) -> Any:
    """
    Return a copy of a related model with the same field values and its own
    relation manager, so relations registered on the copy do not reach the
    model.

    The models the copy points at through its foreign keys are registered on
    it as detached copies too, as deep as the chain of foreign keys goes: a
    required foreign key, e.g. one in the primary key, would otherwise read
    ``None`` and fail validation or differ from the trusted build (in
    ``Widget -> Settings -> Profile -> Member``, where each key is the foreign
    key to the next model, ``settings.profile.member`` must be there). A
    model reached twice is copied once. Reverse and many-to-many relations
    stay empty.

    Example::

        copy = detached_copy(model=settings)  # Settings(profile=Profile(...))
        copy.profile is settings.profile  # False, a copy
        copy.profile.member.pk == settings.profile.member.pk  # True

    :param model: related model
    :type model: Any
    :return: detached copy
    :rtype: Any
    """
    return copy_with_parents(model=model, copies={})


def copy_with_parents(model: Any, copies: Dict[int, Any]) -> Any:
    """
    Build the copy of ``detached_copy`` for one model of the chain and, through
    its foreign keys, for the models it points at. Each model is copied once:
    ``copies`` holds the copies made so far by the ``id`` of the model, so a
    model reached through two foreign keys gets one copy.

    Example::

        # Visit.owner and Visit.sitter are the same Owner instance
        copy = copy_with_parents(model=visit, copies={})
        copy.owner is copy.sitter  # True
        copy.owner is visit.owner  # False

    :param model: model to copy
    :type model: Any
    :param copies: copies made so far, by the ``id`` of the copied model
    :type copies: Dict[int, Any]
    :return: detached copy
    :rtype: Any
    """
    copy = copies.get(id(model))
    if copy is not None:
        return copy
    copy = bare_copy(model=model)
    copies[id(model)] = copy
    fields = type(model).ormar_config.model_fields
    for name in type(model).extract_related_names():
        field = fields[name]
        if field.virtual or field.is_multi:
            continue
        related = model._orm.get(name)
        if isinstance(related, ormar.Model):
            field.expand_relationship(
                value=copy_with_parents(model=related, copies=copies), child=copy
            )
    return copy


def detached_values(cls: Any, item: Dict[str, Any]) -> Dict[str, Any]:
    """
    Return a copy of the row values with related models replaced by detached
    copies, so building a second instance from them registers relations on
    the copies and leaves the related models of the query untouched.

    :param cls: model class
    :type cls: Any
    :param item: field values of the row
    :type item: Dict[str, Any]
    :return: values with detached related models
    :rtype: Dict[str, Any]
    """
    values = dict(item)
    for name in cls._row_relation_names:
        value = values.get(name)
        if isinstance(value, ormar.Model):
            values[name] = detached_copy(model=value)
    return values


def back_references(instance: Any) -> Dict[str, bool]:
    """
    Return per relation of an instance whether every related model has the
    instance registered on its side of the relation.

    :param instance: model instance
    :type instance: Any
    :return: whether the relation is registered back, per relation name
    :rtype: Dict[str, bool]
    """
    fields = type(instance).ormar_config.model_fields
    result = {}
    for name in type(instance)._row_relation_names:
        value = instance.__dict__.get(name)
        if value is None:
            continue
        related_name = fields[name].get_related_name()
        related = value if isinstance(value, list) else [value]
        result[name] = all(
            instance in model.__dict__.get(related_name)
            if isinstance(model.__dict__.get(related_name), list)
            else model.__dict__.get(related_name) == instance
            for model in related
        )
    return result


def checked_construct_row_instance(
    cls: Any, plan: RowExtractionPlan, item: Dict[str, Any], excluded: frozenset[str]
) -> Any:
    """
    ``ModelRow.construct_row_instance`` where a trusted build must hold the
    same values of the same types, the same set fields and the same
    registered relations as the instance built with validation.

    :param cls: model class
    :type cls: Any
    :param plan: extraction plan of the row position
    :type plan: RowExtractionPlan
    :param item: field values of the row
    :type item: Dict[str, Any]
    :param excluded: fields the row does not hold
    :type excluded: frozenset[str]
    :raises AssertionError: when trusted and regular builds differ
    :return: model instance
    :rtype: Any
    """
    checked = ENABLED and cls.constructs_from_row(item=item)
    values = detached_values(cls=cls, item=item) if checked else {}
    instance = ORIGINAL_CONSTRUCT_ROW(cls, plan=plan, item=item, excluded=excluded)
    if not checked:
        return instance
    built = cls._construct_with_excluded(excluded=excluded, **values)
    if (
        instance.__dict__ != built.__dict__
        or value_types(values=instance.__dict__) != value_types(values=built.__dict__)
        or instance.__pydantic_fields_set__ != built.__pydantic_fields_set__
        or back_references(instance=instance) != back_references(instance=built)
    ):
        raise AssertionError(
            f"Trusted row construction mismatch for {cls.__name__}: "
            f"{instance.__dict__} != {built.__dict__}"
        )
    return instance


def internal_state(instance: Any) -> Dict[str, Any]:
    """
    Return the state of an instance besides its field values: the internal
    attributes, the field order and its relations manager (its type, the
    relation fields it serves, the relations registered so far and whether
    it belongs to the instance).

    :param instance: model instance
    :type instance: Any
    :return: internal state by attribute name
    :rtype: Dict[str, Any]
    """
    state = {}
    for name in INTERNAL_ATTRIBUTES:
        try:
            state[name] = object.__getattribute__(instance, name)
        except AttributeError:
            state[name] = UNSET
    manager = object.__getattribute__(instance, "_orm")
    state["field_order"] = list(instance.__dict__)
    state["_orm"] = (
        type(manager),
        manager._field_map,
        dict(manager._relations),
        manager.owner.__dict__ is instance.__dict__,
    )
    return state


def checked_plain_rows(cls: Any, plan: RowExtractionPlan) -> bool:
    """
    ``ModelRow._plain_rows``, answering ``False`` while the plain rows check
    builds its reference, so that ``from_flat_rows`` takes its regular loop.

    :param cls: model class
    :type cls: Any
    :param plan: extraction plan of the main model
    :type plan: RowExtractionPlan
    :return: whether ``_from_plain_rows`` builds the rows
    :rtype: bool
    """
    return not FORCE_REGULAR_ROWS and ORIGINAL_PLAIN_ROWS(cls, plan=plan)


def checked_from_plain_rows(
    cls: Any, rows: Any, plan: RowExtractionPlan, excludable: Any
) -> Any:
    """
    ``ModelRow._from_plain_rows`` compared with the regular loop of
    ``from_flat_rows`` over the same rows: the same number of instances (the
    first row of each primary key) holding the same values of the same types
    in the same order and the same internal state. The regular loop is
    itself checked against the build with validation
    (``checked_construct_row_instance``).

    :param cls: model class
    :type cls: Any
    :param rows: database rows of the main model only
    :type rows: Any
    :param plan: extraction plan of the main model
    :type plan: RowExtractionPlan
    :param excludable: structure of fields to include and exclude
    :type excludable: Any
    :raises AssertionError: when the plain rows and regular builds differ
    :return: models built from the rows
    :rtype: Any
    """
    global FORCE_REGULAR_ROWS
    instances = ORIGINAL_FROM_PLAIN_ROWS(
        cls, rows=rows, plan=plan, excludable=excludable
    )
    if not ENABLED:
        return instances
    FORCE_REGULAR_ROWS = True
    try:
        regular = cls.from_flat_rows(
            rows=rows,
            excludable=excludable,
            plan_cache=None,
            registry=RowRegistry(),
        )
    finally:
        FORCE_REGULAR_ROWS = False
    if len(instances) != len(regular) or any(
        instance.__dict__ != other.__dict__
        or value_types(values=instance.__dict__) != value_types(values=other.__dict__)
        or internal_state(instance=instance) != internal_state(instance=other)
        for instance, other in zip(instances, regular)
    ):
        raise AssertionError(
            f"Trusted row construction mismatch for {cls.__name__} "
            f"(plain rows): {[i.__dict__ for i in instances]} != "
            f"{[i.__dict__ for i in regular]}"
        )
    return instances


def checked_dump_for_save(obj: Any) -> dict:
    """
    ``dump_for_save`` compared with ``model_dump()``, including the types of
    the values.

    :param obj: model to save
    :type obj: Any
    :raises AssertionError: when the copy differs from ``model_dump()``
    :return: field values
    :rtype: dict
    """
    values = ORIGINAL_DUMP_FOR_SAVE(obj=obj)
    if ENABLED:
        dumped = obj.model_dump()
        if values != dumped or value_types(values=values) != value_types(values=dumped):
            raise AssertionError(
                f"Trusted dump mismatch for {obj.get_name()}: {values} != {dumped}"
            )
    return values


def replace_function(original: Callable[..., Any], checked: Callable[..., Any]) -> None:
    """
    Replace a module-level function in every loaded ormar module that holds
    it, so modules that imported it by name call the checked version too.

    :param original: function to replace
    :type original: Callable[..., Any]
    :param checked: checked version of the function
    :type checked: Callable[..., Any]
    """
    for name, module in list(sys.modules.items()):
        if name.split(".")[0] != "ormar" or module is None:
            continue
        for attribute, value in list(vars(module).items()):
            if value is original:
                setattr(module, attribute, checked)


def install() -> None:
    """
    Wrap the template and trusted construction functions with their checked
    versions for the whole test run.
    """
    QuerySet.build_select_template = checked_select_template  # type: ignore[method-assign,assignment]
    QuerySet.build_write_template = checked_write_template  # type: ignore[method-assign,assignment]
    ModelRow.construct_row_instance = classmethod(checked_construct_row_instance)  # type: ignore[method-assign,assignment]
    ModelRow._from_plain_rows = classmethod(checked_from_plain_rows)  # type: ignore[method-assign,assignment]
    ModelRow._plain_rows = classmethod(checked_plain_rows)  # type: ignore[method-assign,assignment]
    for original, checked in (
        (ORIGINAL_INSERT_TEMPLATE, checked_insert_template),
        (ORIGINAL_ROW_TEMPLATE, checked_row_template),
        (ORIGINAL_DUMP_FOR_SAVE, checked_dump_for_save),
    ):
        replace_function(original=original, checked=checked)
