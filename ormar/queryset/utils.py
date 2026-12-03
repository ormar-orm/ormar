import asyncio
import collections.abc
import copy
from contextlib import nullcontext
from contextvars import ContextVar
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    Any,
    Awaitable,
    Callable,
    Iterable,
    Optional,
    TypeVar,
    Union,
)
from weakref import WeakKeyDictionary

import ormar_rust_utils
import sqlalchemy.exc
from sqlalchemy.ext.asyncio import AsyncConnection

from ormar.exceptions import NoMatch, QueryDefinitionError
from ormar.relations.aliases import alias_for

if TYPE_CHECKING:  # pragma no cover
    from ormar import BaseField, Model
    from ormar.databases.connection import DatabaseConnection
    from ormar.queryset.actions.select_action import SelectAction

T = TypeVar("T")

savepoint_locks: "WeakKeyDictionary[AsyncConnection, asyncio.Lock]" = (
    WeakKeyDictionary()
)
holds_savepoint_lock = ContextVar("holds_savepoint_lock", default=False)


PathParts = tuple[str, ...]


def build_flatten_map(paths: Iterable[PathParts]) -> dict:
    """
    Build a nested-Ellipsis dict from pre-split flatten path tuples — the
    runtime representation threaded through ``model_dump`` recursion.

    Example::

        paths = [
            ("author", "name"),
            ("author", "email"),
            ("category", "title"),
        ]
        build_flatten_map(paths) == {
            "author": {"name": ..., "email": ...},
            "category": {"title": ...},
        }

    :param paths: iterable of tuple paths (each path already split on ``__``)
    :type paths: Iterable[PathParts]
    :return: nested dict where leaves are ``...``
    :rtype: dict
    """
    result: dict = {}
    for parts in paths:
        current = result
        last = len(parts) - 1
        for i, part in enumerate(parts):
            if i == last:
                current[part] = ...
            else:
                current = current.setdefault(part, {})
    return result


def extract_access_chains(value: Any) -> Any:
    """
    Unwrap ``FieldAccessor`` inputs (or lists that contain them) into their
    underlying dunder-path strings so downstream parsers see a uniform shape.
    Anything that isn't an accessor (or list of accessors) is returned
    unchanged — sets, tuples, dicts, and plain strings all pass through.

    :param value: user input for a relation-spec method (``select_related``,
        ``prefetch_related``, ``flatten_fields``)
    :type value: Any
    :return: a dunder string, a list with each accessor replaced by its chain,
        or the original value unchanged
    :rtype: Any
    """
    # Late import to avoid circular dependency with queryset package.
    from ormar.queryset.field_accessor import FieldAccessor

    if isinstance(value, FieldAccessor):
        return [value._access_chain]
    if isinstance(value, list):
        return [
            item._access_chain if isinstance(item, FieldAccessor) else item
            for item in value
        ]
    return value


@dataclass(frozen=True)
class SliceBounds:
    """
    Normalized pagination parameters produced by :func:`normalize_slice`.

    ``reverse=True`` signals that the ORDER BY directions should be flipped
    at query build time and the fetched list reversed in memory so the
    caller still sees rows in the original ordering. This is how negative
    indices and negative slice bounds are emulated without a ``COUNT(*)``
    round-trip.

    :ivar limit: row count for ``LIMIT``; ``None`` means "no limit"
    :vartype limit: Optional[int]
    :ivar offset: row count for ``OFFSET``; always non-negative
    :vartype offset: int
    :ivar reverse: whether the query ordering must be flipped and the
        result list reversed in memory
    :vartype reverse: bool
    """

    limit: Optional[int]
    offset: int
    reverse: bool


def normalize_slice(key: Union[int, slice]) -> SliceBounds:
    """
    Top-level dispatcher: turns a Python integer index or slice into a
    :class:`SliceBounds` suitable for ``QuerySet``.

    Delegates to a dedicated helper for each shape. Any shape that would
    require a ``COUNT(*)`` round-trip (``step != 1``, a bare ``[:-N]``, or
    mixed-sign bounds) raises ``QueryDefinitionError``.

    Examples::

        5           → SliceBounds(limit=1, offset=5,  reverse=False)
        slice(2, 8) → SliceBounds(limit=6, offset=2,  reverse=False)
        slice(-3, None) → SliceBounds(limit=3, offset=0, reverse=True)

    :param key: integer or slice passed to ``QuerySet.__getitem__``
    :type key: int | slice
    :return: normalized slice parameters
    :rtype: SliceBounds
    """
    if isinstance(key, int):
        return _int_to_limit_offset(key)
    if isinstance(key, slice):
        return _slice_to_limit_offset(key)
    raise QueryDefinitionError(
        f"QuerySet indices must be integers or slices, not {type(key).__name__}."
    )


def _int_to_limit_offset(key: int) -> SliceBounds:
    """
    Handles ``Model.objects[N]`` and ``Model.objects[-N]`` — a single-row
    pick from the head or tail of the result. Negative indices are emulated
    by flipping the ORDER BY and offsetting ``|N|-1`` rows from the end.

    Examples::

        [0]  → SliceBounds(limit=1, offset=0, reverse=False)
        [5]  → SliceBounds(limit=1, offset=5, reverse=False)
        [-1] → SliceBounds(limit=1, offset=0, reverse=True)
        [-3] → SliceBounds(limit=1, offset=2, reverse=True)

    :param key: non-negative index from the head, or negative from the tail
    :type key: int
    :return: ``SliceBounds(limit=1, offset=..., reverse=...)``
    :rtype: SliceBounds
    """
    if key >= 0:
        return SliceBounds(limit=1, offset=key, reverse=False)
    return SliceBounds(limit=1, offset=-key - 1, reverse=True)


def _slice_to_limit_offset(key: slice) -> SliceBounds:
    """
    Dispatches a ``slice`` object to the shape-specific helper: open on both
    ends, open-start, open-stop, or fully bounded. Validates ``step`` up
    front because it is the only constraint that applies to every shape.

    Examples::

        [:]     → SliceBounds(limit=None, offset=0, reverse=False)
        [:8]    → _slice_head(8)
        [3:]    → _slice_tail(3)
        [2:8]   → _slice_range(2, 8)
        [::2]   → raises QueryDefinitionError (step != 1)

    :param key: Python slice passed to ``__getitem__``
    :type key: slice
    :return: normalized slice parameters
    :rtype: SliceBounds
    """
    if key.step is not None and key.step != 1:
        raise QueryDefinitionError(f"Slice step {key.step} is not supported, only 1.")

    start, stop = key.start, key.stop
    if start is None and stop is None:
        return SliceBounds(limit=None, offset=0, reverse=False)
    if start is None:
        return _slice_head(stop)
    if stop is None:
        return _slice_tail(start)
    return _slice_range(start, stop)


def _slice_head(stop: int) -> SliceBounds:
    """
    Handles ``Model.objects[:N]`` — the first ``N`` rows of the result set.
    Negative ``stop`` would mean "everything except the last ``|N|`` rows",
    which needs a ``COUNT(*)`` to resolve, so it is rejected.

    Examples::

        [:5]  → SliceBounds(limit=5, offset=0, reverse=False)
        [:0]  → SliceBounds(limit=0, offset=0, reverse=False)
        [:-2] → raises QueryDefinitionError

    :param stop: upper bound from the slice
    :type stop: int
    :return: ``SliceBounds(limit=stop, offset=0, reverse=False)``
    :rtype: SliceBounds
    """
    if stop < 0:
        raise QueryDefinitionError(
            "Negative slice stop without a start requires an explicit count; "
            "use .count() with .offset()/.limit() instead."
        )
    return SliceBounds(limit=stop, offset=0, reverse=False)


def _slice_tail(start: int) -> SliceBounds:
    """
    Handles ``Model.objects[N:]`` and ``Model.objects[-N:]`` — everything
    from ``N`` onwards, or the last ``|N|`` rows. The negative case is
    emulated by flipping the ORDER BY and taking the first ``|N|`` rows.

    Examples::

        [3:]  → SliceBounds(limit=None, offset=3, reverse=False)
        [-5:] → SliceBounds(limit=5,    offset=0, reverse=True)
        [-1:] → SliceBounds(limit=1,    offset=0, reverse=True)

    :param start: lower bound from the slice
    :type start: int
    :return: normalized slice parameters; ``limit`` is ``None`` for the
        positive case (no upper bound)
    :rtype: SliceBounds
    """
    if start < 0:
        return SliceBounds(limit=-start, offset=0, reverse=True)
    return SliceBounds(limit=None, offset=start, reverse=False)


def _slice_range(start: int, stop: int) -> SliceBounds:
    """
    Handles ``Model.objects[A:B]`` with both bounds set. Mixed-sign bounds
    (e.g. ``[3:-2]``) need a ``COUNT(*)`` to resolve so they are rejected;
    otherwise the sign of the bounds picks the forward or reverse variant.

    Examples::

        [2:8]   → _forward_range(2, 8)
        [-5:-2] → _reverse_range(-5, -2)
        [3:-2]  → raises QueryDefinitionError (mixed sign)

    :param start: lower bound from the slice
    :type start: int
    :param stop: upper bound from the slice
    :type stop: int
    :return: normalized slice parameters
    :rtype: SliceBounds
    """
    start_neg = start < 0
    stop_neg = stop < 0
    if start_neg != stop_neg:
        raise QueryDefinitionError(
            "Mixed positive and negative slice bounds are not supported "
            "without an explicit count; use .count() with "
            ".offset()/.limit() instead."
        )
    if start_neg:
        return _reverse_range(start, stop)
    return _forward_range(start, stop)


def _forward_range(start: int, stop: int) -> SliceBounds:
    """
    Handles ``[A:B]`` with ``A, B >= 0``. Out-of-order bounds (``A > B``)
    clamp to an empty result to match Python list semantics, rather than
    emitting a nonsensical negative ``LIMIT``.

    Examples::

        [2:8] → SliceBounds(limit=6, offset=2, reverse=False)
        [0:3] → SliceBounds(limit=3, offset=0, reverse=False)
        [8:2] → SliceBounds(limit=0, offset=8, reverse=False)  # empty

    :param start: non-negative lower bound
    :type start: int
    :param stop: non-negative upper bound
    :type stop: int
    :return: ``SliceBounds(limit=max(stop-start, 0), offset=start,
        reverse=False)``
    :rtype: SliceBounds
    """
    return SliceBounds(limit=max(stop - start, 0), offset=start, reverse=False)


def _reverse_range(start: int, stop: int) -> SliceBounds:
    """
    Handles ``[-A:-B]`` (both bounds negative). Out-of-order bounds
    (``start >= stop``, e.g. ``[-2:-5]``) clamp to empty; otherwise the
    slice is emulated by flipping the ORDER BY, offsetting ``|stop|`` rows
    from the end, and limiting to ``|start| - |stop|`` rows.

    Examples::

        [-5:-2] → SliceBounds(limit=3, offset=2, reverse=True)
        [-3:-1] → SliceBounds(limit=2, offset=1, reverse=True)
        [-2:-5] → SliceBounds(limit=0, offset=0, reverse=True)  # empty

    :param start: negative lower bound
    :type start: int
    :param stop: negative upper bound
    :type stop: int
    :return: ``SliceBounds(..., reverse=True)``
    :rtype: SliceBounds
    """
    if start >= stop:
        return SliceBounds(limit=0, offset=0, reverse=True)
    return SliceBounds(limit=stop - start, offset=-stop, reverse=True)


def translate_list_to_dict(  # noqa: CCR001
    list_to_trans: Union[list, set], default: Any = ...
) -> dict:
    """
    Splits the list of strings by '__' and converts them to dictionary with nested
    models grouped by parent model. That way each model appears only once in the whole
    dictionary and children are grouped under parent name.

    Default required key ise Ellipsis like in pydantic.

    :param list_to_trans: input list
    :type list_to_trans: Union[list, set]
    :param default: value to use as a default value
    :type default: Any
    :return: converted to dictionary input list
    :rtype: dict
    """
    return ormar_rust_utils.translate_list_to_dict(list(list_to_trans), default)


def convert_set_to_required_dict(set_to_convert: set) -> dict:
    """
    Converts set to dictionary of required keys.
    Required key is Ellipsis.

    :param set_to_convert: set to convert to dict
    :type set_to_convert: set
    :return: set converted to dict of ellipsis
    :rtype: dict
    """
    new_dict = dict()
    for key in set_to_convert:
        new_dict[key] = Ellipsis
    return new_dict


def update(current_dict: Any, updating_dict: Any) -> dict:  # noqa: CCR001
    """
    Update one dict with another but with regard for nested keys.

    That way nested sets are unionised, dicts updated and
    only other values are overwritten.

    :param current_dict: dict to update
    :type current_dict: dict[str, ellipsis]
    :param updating_dict: dict with values to update
    :type updating_dict: dict
    :return: combination of both dicts
    :rtype: dict
    """
    if current_dict is Ellipsis:
        current_dict = dict()
    for key, value in updating_dict.items():
        if isinstance(value, collections.abc.Mapping):
            old_key = current_dict.get(key, {})
            if isinstance(old_key, set):
                old_key = convert_set_to_required_dict(old_key)
            current_dict[key] = update(old_key, value)
        elif isinstance(value, set) and isinstance(current_dict.get(key), set):
            current_dict[key] = current_dict.get(key).union(value)
        else:
            current_dict[key] = value
    return current_dict


def subtract_dict(current_dict: Any, updating_dict: Any) -> dict:  # noqa: CCR001
    """
    Subtract one dict from another with regard for nested keys.

    That way nested sets are differenced, nested dicts subtracted and keys
    left empty removed. Returns a new dict and leaves ``current_dict`` (and
    the dicts nested in it) unchanged, so it can be a shared cached map::

        subtract_dict({"a": {"b": ..., "c": ...}}, {"a": {"b": ...}})
        # -> {"a": {"c": ...}}

    :param current_dict: dict to subtract from
    :type current_dict: dict[str, ellipsis]
    :param updating_dict: dict with values to subtract
    :type updating_dict: dict
    :return: current_dict without the values of updating_dict
    :rtype: dict
    """
    current_dict = dict(current_dict.items())
    for key, value in updating_dict.items():
        old_key = current_dict.get(key, {})
        new_value: Optional[Union[dict, set]] = None
        if not old_key:
            continue
        if isinstance(value, set) and isinstance(old_key, set):
            new_value = old_key.difference(value)
        elif isinstance(value, (set, collections.abc.Mapping)) and isinstance(
            old_key, (set, collections.abc.Mapping)
        ):
            value = (
                convert_set_to_required_dict(value)
                if not isinstance(value, collections.abc.Mapping)
                else value
            )
            old_key = (
                convert_set_to_required_dict(old_key)
                if not isinstance(old_key, collections.abc.Mapping)
                else old_key
            )
            new_value = subtract_dict(old_key, value)

        if new_value:
            current_dict[key] = new_value
        else:
            current_dict.pop(key, None)
    return current_dict


def update_dict_from_list(curr_dict: dict, list_to_update: Union[list, set]) -> dict:
    """
    Converts the list into dictionary and later performs special update, where
    nested keys that are sets or dicts are combined and not overwritten.

    :param curr_dict: dict to update
    :type curr_dict: dict
    :param list_to_update: list with values to update the dict
    :type list_to_update: list[str]
    :return: updated dict
    :rtype: dict
    """
    updated_dict = copy.copy(curr_dict)
    dict_to_update = translate_list_to_dict(list_to_update)
    update(updated_dict, dict_to_update)
    return updated_dict


def is_model_name(model: type["Model"], name: str) -> bool:
    """
    :param model: queried model
    :type model: type[Model]
    :param name: name without relations
    :type name: str
    :return: whether the name is a field, ``pk`` or a database column of the
        model
    :rtype: bool
    """
    config = model.ormar_config
    return name in config.model_fields or name == "pk" or name in config.table.columns


def get_relationship_alias_model_and_str(
    source_model: type["Model"], related_parts: list
) -> tuple[str, type["Model"], str, bool]:
    """
    Walks the relation to retrieve the actual model on which the clause should be
    constructed and the alias of the table under which that model is joined.

    The alias is derived from the path of the joined table, which for through
    models is the path of the many to many relation followed by the through model
    name - also when the relation itself was omitted in the related parts.

    Note that through model names are removed from passed related_parts, or
    replaced with the many to many relation they belong to if it was omitted, so
    that the relation string joins the through model.

    :param related_parts: list of related names extracted from string
    :type related_parts: Union[list, list[str]]
    :param source_model: model from which relation starts
    :type source_model: type[Model]
    :return: table prefix, target model, relation string and is through flag
    :rtype: tuple[str, type["Model"], str, bool]
    """
    is_through = False
    target_model = source_model
    previous_models = [target_model]
    table_path_parts: list[str] = []
    for relation in related_parts[:]:
        related_field = target_model.ormar_config.model_fields[relation]
        if related_field.is_through:
            is_through = True
            implicit_relation = resolve_implicit_through_relation(
                related_parts=related_parts,
                relation=relation,
                related_field=related_field,
                previous_models=previous_models,
            )
            if implicit_relation:
                table_path_parts.append(implicit_relation)
        table_path_parts.append(relation)
        target_model = related_field.to
        if not is_through:
            previous_models.append(target_model)
    relation_str = "__".join(related_parts)
    table_prefix = alias_for("__".join(table_path_parts))
    return table_prefix, target_model, relation_str, is_through


def to_many_relation_paths(
    source_model: type["Model"], relation_paths: list[str]
) -> set[str]:
    """
    Returns the prefixes of relation paths that end on a relation holding many
    models (reverse foreign key or many to many), e.g. ``{"posts",
    "posts__categories"}`` for ``["posts__author", "posts__categories"]``
    from ``Author``.

    :param source_model: model from which the relation paths start
    :type source_model: type[Model]
    :param relation_paths: dunder relation paths
    :type relation_paths: list[str]
    :return: dunder paths of the relations holding many models
    :rtype: set[str]
    """
    many_paths: set[str] = set()
    for relation_path in relation_paths:
        target_model = source_model
        path_parts: list[str] = []
        for relation in relation_path.split("__"):
            related_field = target_model.ormar_config.model_fields[relation]
            path_parts.append(relation)
            if related_field.kind.many:
                many_paths.add("__".join(path_parts))
            target_model = related_field.to
    return many_paths


def validate_aggregate_joins(
    func_name: str,
    source_model: type["Model"],
    select_actions: list["SelectAction"],
    added_joins: list[str],
) -> None:
    """
    Checks that relations joined only for ``sum()`` / ``avg()`` columns do not
    repeat the rows of other aggregated columns.

    A reverse foreign key or many to many join returns one row per related
    model, so a column whose path does not go through that relation would be
    counted once per related row, e.g. ``rating`` in
    ``Author.objects.sum(["rating", "posts__score"])``.

    :param func_name: aggregate function name
    :type func_name: str
    :param source_model: queried model
    :type source_model: type[Model]
    :param select_actions: aggregated columns
    :type select_actions: list[SelectAction]
    :param added_joins: relation paths joined for the aggregated columns
    :type added_joins: list[str]
    :raises QueryDefinitionError: if a column is not under a joined relation
        holding many models
    """
    if func_name not in ["sum", "avg"]:
        return
    many_paths = to_many_relation_paths(
        source_model=source_model, relation_paths=added_joins
    )
    for select_action in select_actions:
        for many_path in sorted(many_paths):
            related_str = select_action.related_str
            if related_str != many_path and not related_str.startswith(
                f"{many_path}__"
            ):
                raise QueryDefinitionError(
                    f"{func_name}('{select_action.query_str}') would count each "
                    f"row once per related model joined for '{many_path}'. "
                    f"Call {func_name}() separately for these columns."
                )


def resolve_implicit_through_relation(
    related_parts: list,
    relation: str,
    related_field: "BaseField",
    previous_models: list[type["Model"]],
) -> Optional[str]:
    """
    Removes the through model name from related parts, or replaces it with the
    name of the many to many relation the through model belongs to and returns
    that name, if the relation was not part of the path
    (i.e. ``postcategory__sort_order`` used from ``Post``).

    :param related_parts: split relation string, through name is removed or
        replaced in place
    :type related_parts: list[str]
    :param relation: name of the through field
    :type relation: str
    :param related_field: through field
    :type related_field: BaseField
    :param previous_models: already visited models in relation chain
    :type previous_models: list[type["Model"]]
    :return: name of the omitted many to many relation or None if it was in the path
    :rtype: Optional[str]
    """
    through_index = related_parts.index(relation)
    relation_name = related_field.related_name or ""
    through_field = related_field.owner.ormar_config.model_fields[relation_name]
    if len(previous_models) > 1 and previous_models[-2] == through_field.to:
        del related_parts[through_index]
        return None
    related_parts[through_index] = relation_name
    return relation_name


async def get_or_create_with_retry(
    database: "DatabaseConnection",
    get: Callable[[], Awaitable[T]],
    create: Callable[[], Awaitable[T]],
) -> tuple[T, bool]:
    """
    Shared body of ``get_or_create`` for querysets and relation proxies.

    On ``IntegrityError`` from ``create`` the ``get`` is retried once and the
    error re-raised if it still finds nothing. Inside a transaction ``create``
    runs in a savepoint, serialised per transaction connection because
    releasing a savepoint releases the ones opened after it; nested calls in
    the same task (e.g. from a ``pre_save`` signal) reuse the held lock.

    :param database: database the model belongs to
    :type database: DatabaseConnection
    :param get: coroutine factory looking up the row
    :type get: Callable[[], Awaitable[T]]
    :param create: coroutine factory creating the row
    :type create: Callable[[], Awaitable[T]]
    :return: model instance and whether it was created
    :rtype: tuple[T, bool]
    """
    try:
        return await get(), False
    except NoMatch:
        pass
    connection = database.get_transaction_connection()
    try:
        if connection is None:
            return await create(), True
        lock = savepoint_locks.setdefault(connection, asyncio.Lock())
        async with nullcontext() if holds_savepoint_lock.get() else lock:
            token = holds_savepoint_lock.set(True)
            try:
                async with database.transaction():
                    return await create(), True
            finally:
                holds_savepoint_lock.reset(token)
    except sqlalchemy.exc.IntegrityError as integrity_error:
        try:
            return await get(), False
        except NoMatch:
            raise integrity_error from None
