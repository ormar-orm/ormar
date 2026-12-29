from collections import Counter
from dataclasses import dataclass
from functools import lru_cache
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    Callable,
    Mapping,
    Optional,
    Sequence,
    Union,
    cast,
)

try:
    from sqlalchemy.engine.result import ResultProxy  # type: ignore
except ImportError:  # pragma: no cover
    from sqlalchemy.engine.result import Row as ResultProxy  # type: ignore

from ormar.models import NewBaseModel  # noqa: I202
from ormar.models.excludable import ExcludableItems
from ormar.models.helpers.models import group_related_list
from ormar.models.newbasemodel import NO_FIELDS
from ormar.models.row_registry import RegistryKey, RowRegistry, selects_multi_relation
from ormar.relations.aliases import alias_for
from ormar.relations.relation_manager import RelationsManager

if TYPE_CHECKING:  # pragma: no cover
    from ormar.fields import ForeignKeyField
    from ormar.models import Model


@dataclass(frozen=True)
class RowExtractionPlan:
    """
    Precomputed per-``(model_cls, table_prefix, excludable)`` view of the work
    that ``from_row`` used to redo for every row: which columns to read from
    the SA row (already prefixed and filtered), which field names to nullify
    after construction, and how to read the model's primary key.

    Example::

        plan = build_shared_row_plan(
            model_cls=Track,  # id, title, album = ForeignKey(Album)
            table_prefix="",
            include=frozenset({"id", "title"}),
            exclude=frozenset(),
            pk_only=False,
        )
        plan.column_mappings  # (("id", "id"), ("title", "title"))
        plan.pk_columns  # ("id",)
        plan.excluded_field_names  # frozenset()
        plan.unread_relation_names  # ("album",)
        plan.not_read_field_names  # frozenset({"album"})

    :ivar column_mappings: ordered ``(prefixed_db_column, field_name)`` pairs
        the row reader iterates over to populate the model dict
    :ivar excluded_field_names: field names to nullify via
        ``_construct_with_excluded`` after pydantic validation
    :ivar pk_columns: prefixed db columns holding the primary key, ``None``
        when the key is not among the selected columns
    :ivar read_pk_from_row: reads the key value out of a row (``None`` when the
        key is not selected), resolved once so the row reader does no per-row
        name lookups
    :ivar read_pk_from_item: reads the key value out of the model dict built
        from a row, ``None`` when the key is not selected
    :ivar foreign_key_names: selected forward foreign key fields, whose raw pk
        value becomes a pk-only related model unless the relation is selected
    :ivar holds_required_fields: every required field of the model is among
        the mapped fields, so every row built with this plan holds them
    :ivar multi_column_keys: ``(field_name, prefixed_db_columns)`` of foreign
        keys stored in several columns, read as one tuple value
    :ivar unread_relation_names: foreign keys some of whose columns are not
        read, filled in only by a selected related model
    :ivar not_read_field_names: ``excluded_field_names`` and
        ``unread_relation_names`` together
    """

    column_mappings: tuple[tuple[str, str], ...]
    excluded_field_names: frozenset[str]
    pk_columns: Optional[tuple[str, ...]] = None
    read_pk_from_row: Optional[Callable[[Mapping[str, Any]], Any]] = None
    read_pk_from_item: Optional[Callable[[Mapping[str, Any]], Any]] = None
    foreign_key_names: tuple[str, ...] = ()
    holds_required_fields: bool = False
    multi_column_keys: tuple[tuple[str, tuple[str, ...]], ...] = ()
    unread_relation_names: tuple[str, ...] = ()
    not_read_field_names: frozenset[str] = frozenset()

    def excluded_from(self, item: Mapping[str, Any]) -> frozenset[str]:
        """
        Returns the fields of a row's model the query did not read, which the
        model is built without (see ``_unloaded_fields``): the excluded ones
        and the foreign keys whose columns are not read, unless a selected
        related model filled them in.

        Example::

            # plan of Track(id, title, album) read with
            # fields(["id", "title"]), see the class example
            plan.excluded_from(item={"id": 1, "title": "a"})
            # frozenset({"album"})
            # with select_related("album") the related model fills it in
            plan.excluded_from(
                item={"id": 1, "title": "a", "album": Album(id=1, name="Rock")}
            )
            # frozenset()

        :param item: field values of the row
        :type item: Mapping[str, Any]
        :return: names of fields not read
        :rtype: frozenset[str]
        """
        filled = 0
        for field_name in self.unread_relation_names:
            if item.get(field_name) is not None:
                filled += 1
        if not filled:
            return self.not_read_field_names
        if filled == len(self.unread_relation_names):
            return self.excluded_field_names
        return self.not_read_field_names.difference(
            field_name
            for field_name in self.unread_relation_names
            if item.get(field_name) is not None
        )


def read_multi_column_keys(
    plan: RowExtractionPlan, row: Mapping[str, Any], item: dict
) -> None:
    """
    Set the values of foreign keys stored in several columns as tuples of
    their column values, ``None`` when any column is null (a partial key
    references no row). Keys already in ``item`` are kept.

    :param plan: row extraction plan of the model
    :type plan: RowExtractionPlan
    :param row: database row
    :type row: Mapping[str, Any]
    :param item: model dict being built from the row
    :type item: dict
    """
    for field_name, columns in plan.multi_column_keys:
        if field_name in item:
            continue
        parts = tuple(row[column] for column in columns)
        item[field_name] = None if None in parts else parts


PlanCache = dict[tuple[type, str, int], RowExtractionPlan]


@lru_cache(maxsize=2048)
def build_shared_row_plan(
    *,
    model_cls: type["ModelRow"],
    table_prefix: str,
    include: frozenset,
    exclude: frozenset,
    pk_only: bool,
) -> RowExtractionPlan:
    """
    Builds a row extraction plan shared between querysets. A plan only depends
    on the model, the table prefix and the model's own include/exclude/pk_only
    settings, so those are the cache key.

    :param model_cls: model the plan is built for
    :type model_cls: type[ModelRow]
    :param table_prefix: alias of the table from alias_for
    :type table_prefix: str
    :param include: fields to include for this model
    :type include: frozenset
    :param exclude: fields to exclude for this model
    :type exclude: frozenset
    :param pk_only: flag if only the primary key is selected
    :type pk_only: bool
    :return: extraction plan for this row position
    :rtype: RowExtractionPlan
    """
    excludable = ExcludableItems()
    model_excludable = excludable.get(model_cls=model_cls, alias=table_prefix)  # type: ignore
    model_excludable.include = set(include)
    model_excludable.exclude = set(exclude)
    model_excludable.pk_only = pk_only
    return model_cls.build_row_extraction_plan(table_prefix, excludable)


class ModelRow(NewBaseModel):
    @classmethod
    def from_row(  # noqa: CFQ002
        cls,
        row: ResultProxy,
        source_model: type["Model"],
        select_related: Optional[list] = None,
        related_models: Any = None,
        related_field: Optional["ForeignKeyField"] = None,
        excludable: Optional[ExcludableItems] = None,
        current_relation_str: str = "",
        proxy_source_model: Optional[type["Model"]] = None,
        plan_cache: Optional[PlanCache] = None,
        registry: Optional[RowRegistry] = None,
        scope: Any = None,
    ) -> Optional["Model"]:
        """
        Model method to convert raw sql row from database into ormar.Model instance.
        Traverses nested models if they were specified in select_related for query.

        Called recurrently and returns model instance if it's present in the row.
        Note that it's processing one row at a time, so if there are duplicates of
        parent row that needs to be joined/combined
        (like parent row in sql join with 2+ child rows)
        instances populated in this method are later combined in the QuerySet.
        Other method working directly on raw database results is in prefetch_query,
        where rows are populated in a different way as they do not have
        nested models in result.

        :param proxy_source_model: source model from which querysetproxy is constructed
        :type proxy_source_model: Optional[type["ModelRow"]]
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :param current_relation_str: name of the relation field
        :type current_relation_str: str
        :param source_model: model on which relation was defined
        :type source_model: type[Model]
        :param row: raw result row from the database
        :type row: ResultProxy
        :param select_related: list of names of related models fetched from database
        :type select_related: list
        :param related_models: list or dict of related models
        :type related_models: Union[list, dict]
        :param related_field: field with relation declaration
        :type related_field: ForeignKeyField
        :param plan_cache: optional per-queryset plan cache
        :type plan_cache: Optional[PlanCache]
        :param registry: optional per-query identity map; when passed, a model
            already built for the same relation path and pk is reused and only
            new reverse/many-to-many children from this row are attached to it
        :type registry: Optional[RowRegistry]
        :param scope: registry key of the closest parent reached through a
            many-to-many relation, ``None`` outside of such relations
        :type scope: Any
        :return: returns model if model is populated from database
        :rtype: Optional[Model]
        """
        if select_related:
            related_models = group_related_list(select_related)
        instance, _ = cls._materialize_row(
            row=row,
            source_model=source_model,
            related_models=related_models or [],
            related_field=related_field,
            excludable=excludable or ExcludableItems(),
            current_relation_str=current_relation_str,
            proxy_source_model=proxy_source_model,
            plan_cache=plan_cache,
            registry=registry,
            scope=scope,
        )
        return instance

    @classmethod
    def from_flat_rows(
        cls,
        rows: Sequence[Any],
        excludable: ExcludableItems,
        plan_cache: Optional[PlanCache],
        registry: RowRegistry,
    ) -> list["Model"]:
        """
        Build models of a query without joined relations of a model with
        ``trusted_row_construction()``.

        Without joins every row is one model, so what ``from_row`` does per row
        is not needed here: looking up the extraction plan, the identity map,
        building nested models and merging rows of the same model. One plan
        is looked up for all the rows and each row becomes a model directly::

            await Author.objects.all()
            # rows [{"id": 1, "name": "a"}, {"id": 2, "name": "b"}]
            # -> [Author(id=1, name="a"), Author(id=2, name="b")]

        Foreign key values become pk-only related models, one per related pk
        shared by every row of the query (kept in ``registry``), registered
        on both sides. Repeated primary keys (views or tables without a
        unique pk) keep the first row, like merging does. Rows of plain column
        values only (see ``_plain_rows``) are built by ``_from_plain_rows``.

        :param rows: database rows of the main model only
        :type rows: Sequence[Any]
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :param plan_cache: per-queryset plan cache
        :type plan_cache: Optional[PlanCache]
        :param registry: identity map of the query, sharing pk-only related
            models between rows
        :type registry: RowRegistry
        :return: models built from the rows
        :rtype: list[Model]
        """
        plan = cls.get_or_build_row_plan(
            table_prefix="", excludable=excludable, plan_cache=plan_cache
        )
        if cls._plain_rows(plan=plan):
            return cls._from_plain_rows(rows=rows, plan=plan, excludable=excludable)
        mappings = plan.column_mappings
        foreign_keys = plan.foreign_key_names
        read_pk = cast(Callable[[Mapping[str, Any]], Any], plan.read_pk_from_item)
        # rows of the main model only: no related model fills a foreign key
        excluded = plan.not_read_field_names
        seen: set[Any] = set()
        instances: list["Model"] = []
        for row in rows:
            item = {field_name: row[column] for column, field_name in mappings}
            if plan.multi_column_keys:
                read_multi_column_keys(plan=plan, row=row, item=item)
            pk = read_pk(item)
            if pk in seen:
                continue
            seen.add(pk)
            if foreign_keys:
                cls._share_pk_only_models(
                    plan=plan, item=item, registry=registry, position=(None, "")
                )
            instance = cast(
                "Model",
                cls.construct_row_instance(plan=plan, item=item, excluded=excluded),
            )
            object.__setattr__(instance, "_orm_saved", True)
            object.__setattr__(instance, "_orm_persisted", True)
            object.__setattr__(instance, "__ormar_excludable__", excludable)
            instances.append(instance)
        return instances

    @classmethod
    def _plain_rows(cls, plan: RowExtractionPlan) -> bool:
        """
        Return whether rows read with the plan hold plain column values only,
        so ``_from_plain_rows`` can build them: the model has
        ``trusted_row_construction()`` and no relations, the plan selects
        every field in field order, excludes nothing and reads no foreign
        keys, and loaded instances need no JSON snapshot (``partial_updates``).

        For such rows ``_construct_from_row`` registers no relations, takes
        no snapshot and uses the row dict itself as the ``__dict__``.

        :param plan: extraction plan of the main model
        :type plan: RowExtractionPlan
        :return: whether ``_from_plain_rows`` builds the rows
        :rtype: bool
        """
        return (
            bool(cls.__dict__.get("_trusted_rows"))
            and plan.holds_required_fields
            and not plan.excluded_field_names
            and not plan.foreign_key_names
            and not plan.multi_column_keys
            and not cls._row_relation_names
            and not cls._row_through_names
            and not (cls._json_fields and cls.ormar_config.partial_updates)
            and tuple(name for _, name in plan.column_mappings) == cls._row_field_order
        )

    @classmethod
    def _from_plain_rows(
        cls,
        rows: Sequence[Any],
        plan: RowExtractionPlan,
        excludable: ExcludableItems,
    ) -> list["Model"]:
        """
        ``from_flat_rows`` for rows that ``_plain_rows`` accepts. Each instance
        gets the state ``_construct_from_row`` and ``from_flat_rows`` leave
        behind, set directly in one loop: the row dict as ``__dict__``, its
        fields as ``model_fields_set``, an empty relations manager, saved and
        persisted status and the query's excludable items. Repeated primary
        keys keep the first row.

        :param rows: database rows of the main model only
        :type rows: Sequence[Any]
        :param plan: extraction plan of the main model
        :type plan: RowExtractionPlan
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :return: models built from the rows
        :rtype: list[Model]
        """
        mappings = plan.column_mappings
        read_pk = cast(Callable[[Mapping[str, Any]], Any], plan.read_pk_from_item)
        field_map = cls.extract_related_field_map()
        new = cast(Callable[[type], "Model"], cls.__new__)
        set_attribute = object.__setattr__
        seen: set[Any] = set()
        instances: list["Model"] = []
        for row in rows:
            item = {field_name: row[column] for column, field_name in mappings}
            pk = read_pk(item)
            if pk in seen:
                continue
            seen.add(pk)
            instance = new(cls)
            set_attribute(instance, "_orm_saved", True)
            set_attribute(instance, "_orm_persisted", True)
            set_attribute(instance, "_orm_persisted_key", None)
            set_attribute(instance, "__cached_hash__", None)
            set_attribute(instance, "__setattr_fields__", set())
            set_attribute(instance, "__json_snapshot__", None)
            set_attribute(instance, "__ormar_unloaded__", NO_FIELDS)
            set_attribute(
                instance, "_orm", RelationsManager(field_map=field_map, owner=instance)
            )
            set_attribute(instance, "__pk_only__", False)
            set_attribute(instance, "__ormar_excludable__", excludable)
            set_attribute(instance, "__dict__", item)
            set_attribute(instance, "__pydantic_fields_set__", set(item))
            set_attribute(instance, "__pydantic_extra__", None)
            set_attribute(instance, "__pydantic_private__", None)
            instances.append(instance)
        return instances

    @classmethod
    def construct_row_instance(
        cls, plan: RowExtractionPlan, item: dict[str, Any], excluded: frozenset[str]
    ) -> "ModelRow":
        """
        Build the model instance of one row.

        For models with ``trusted_row_construction()`` the instance is built
        directly from the row values (``_construct_from_row``), as long as the
        row holds every required field. Otherwise it goes
        through ``_construct_with_excluded``, which validates the values,
        registers relations and raises for excluded required fields.

        When the plan already holds every required field, the cached trust of
        the model is enough and the row is not checked again; a model whose
        trust was reset (``reset_relation_caches``) is checked again first.

        Example::

            # plan of Album(id, name, year) read with fields(["id", "name"])
            album = Album.construct_row_instance(
                plan=plan, item={"id": 1, "name": "Rock"}, excluded=frozenset({"year"})
            )
            album  # Album(id=1, name="Rock", year=None)
            album._unloaded_fields()  # frozenset({"year"})

        :param plan: extraction plan of the row position
        :type plan: RowExtractionPlan
        :param item: field values of the row
        :type item: dict[str, Any]
        :param excluded: fields the row does not hold (see
            ``RowExtractionPlan.excluded_from``)
        :type excluded: frozenset[str]
        :return: model instance
        :rtype: ModelRow
        """
        if (
            plan.holds_required_fields and cls.__dict__.get("_trusted_rows")
        ) or cls.constructs_from_row(item=item):
            return cls._construct_from_row(excluded=excluded, values=item)
        return cls._construct_with_excluded(excluded=excluded, **item)

    @classmethod
    def constructs_from_row(cls, item: dict[str, Any]) -> bool:
        """
        Return whether the instance of a row is built directly from the row
        values: the model allows ``trusted_row_construction()`` and the row
        holds every required field.

        :param item: field values of the row
        :type item: dict[str, Any]
        :return: whether ``_construct_from_row`` builds the instance
        :rtype: bool
        """
        return cls.trusted_row_construction() and cls._required_row_fields.issubset(
            item
        )

    @classmethod
    def _materialize_row(  # noqa: CFQ002
        cls,
        row: ResultProxy,
        source_model: type["Model"],
        related_models: Any,
        related_field: Optional["ForeignKeyField"],
        excludable: ExcludableItems,
        current_relation_str: str,
        proxy_source_model: Optional[type["Model"]],
        plan_cache: Optional[PlanCache],
        registry: Optional[RowRegistry],
        scope: Any,
    ) -> tuple[Optional["Model"], bool]:
        """
        Builds a model (and its selected relations) from a database row, or
        reuses the model already built for the same relation path and pk.

        :param row: raw result row from the database
        :type row: ResultProxy
        :param source_model: model on which relation was defined
        :type source_model: type[Model]
        :param related_models: list or dict of related models
        :type related_models: Union[list, dict]
        :param related_field: field with relation declaration
        :type related_field: Optional[ForeignKeyField]
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :param current_relation_str: name of the relation field
        :type current_relation_str: str
        :param proxy_source_model: source model from which querysetproxy is constructed
        :type proxy_source_model: Optional[type[Model]]
        :param plan_cache: optional per-queryset plan cache
        :type plan_cache: Optional[PlanCache]
        :param registry: optional per-query identity map
        :type registry: Optional[RowRegistry]
        :param scope: registry key of the closest parent reached through a
            many-to-many relation, ``None`` outside of such relations
        :type scope: Any
        :return: the model (``None`` if the row has no pk for it) and a flag
            whether it was reused from the registry, i.e. built from an
            earlier row and already registered on its parent
        :rtype: tuple[Optional[Model], bool]
        """
        table_prefix = alias_for(current_relation_str) if related_field else ""

        plan = cls.get_or_build_row_plan(table_prefix, excludable, plan_cache)
        key: Optional[RegistryKey] = None
        if registry is not None and plan.read_pk_from_row is not None:
            pk = plan.read_pk_from_row(row)
            if pk is None:
                return None, False
            key = (scope, table_prefix, pk)
            existing = registry.instances.get(key)
            if existing is not None:
                if cls._selects_multi_relation(registry, table_prefix, related_models):
                    children, reused = cls._populate_nested_models_from_row(
                        item={},
                        row=row,
                        related_models=related_models,
                        excludable=excludable,
                        current_relation_str=current_relation_str,
                        source_model=source_model,  # type: ignore
                        proxy_source_model=proxy_source_model,  # type: ignore
                        table_prefix=table_prefix,
                        plan_cache=plan_cache,
                        registry=registry,
                        parent_key=key,
                        scope=scope,
                    )
                    cls._attach_children(existing, children, reused)
                return existing, True

        item, _ = cls._populate_nested_models_from_row(
            item={},
            row=row,
            related_models=related_models,
            excludable=excludable,
            current_relation_str=current_relation_str,
            source_model=source_model,  # type: ignore
            proxy_source_model=proxy_source_model,  # type: ignore
            table_prefix=table_prefix,
            plan_cache=plan_cache,
            registry=registry,
            parent_key=key,
            scope=scope,
        )
        item = cls.apply_row_plan(plan, row, item)
        if registry is not None and plan.foreign_key_names:
            cls._share_pk_only_models(plan, item, registry, (scope, table_prefix))

        instance: Optional["Model"] = None
        if (
            plan.read_pk_from_item is not None
            and plan.read_pk_from_item(item) is not None
        ):
            excluded = (
                plan.excluded_from(item=item)
                if related_models and plan.unread_relation_names
                else plan.not_read_field_names
            )
            instance = cast(
                "Model",
                cls.construct_row_instance(plan=plan, item=item, excluded=excluded),
            )
            instance.set_save_status(True)
            if key is not None:
                registry.instances[key] = instance  # type: ignore[union-attr]
        return instance, False

    @classmethod
    def _share_pk_only_models(
        cls,
        plan: RowExtractionPlan,
        item: dict,
        registry: RowRegistry,
        position: tuple[Any, str],
    ) -> None:
        """
        Replaces raw foreign key values of not selected relations with pk-only
        related models shared by every row of the query that points to the
        same pk from the same position.

        :param plan: extraction plan of the model being built
        :type plan: RowExtractionPlan
        :param item: model kwargs read from the row, updated in place
        :type item: dict
        :param registry: per-query identity map
        :type registry: RowRegistry
        :param position: scope and table prefix of the model being built
        :type position: tuple[Any, str]
        """
        model_fields = cls.ormar_config.model_fields
        instances = registry.instances
        for field_name in plan.foreign_key_names:
            value = item[field_name]
            field = cast("ForeignKeyField", model_fields[field_name])
            if value is None or value.__class__ is field.to:
                continue
            key = (position, field_name, value)
            related = instances.get(key)
            if related is None:
                related = field.construct_key_only_model(value=value)
                instances[key] = related
            item[field_name] = related

    @classmethod
    def _selects_multi_relation(
        cls, registry: RowRegistry, table_prefix: str, related_models: Any
    ) -> bool:
        """
        Memoized per query check if relations selected below this model contain
        a reverse or many-to-many relation that a repeated row can extend.

        :param registry: per-query identity map holding the memo
        :type registry: RowRegistry
        :param table_prefix: alias of the model table in the query
        :type table_prefix: str
        :param related_models: selected relations as list or nested dict
        :type related_models: Union[list, dict]
        :return: True if repeated rows may carry new children for this model
        :rtype: bool
        """
        memo_key = (cls, table_prefix)
        result = registry.subtree_has_multi.get(memo_key)
        if result is None:
            result = selects_multi_relation(cls, related_models)
            registry.subtree_has_multi[memo_key] = result
        return result

    @classmethod
    def _attach_children(
        cls, instance: "Model", children: dict, reused: AbstractSet[str]
    ) -> None:
        """
        Registers children read from a repeated row on an already built model.

        Only reverse, many-to-many and through relations can bring new children;
        a forward foreign key of the same model always resolves to the same,
        already registered instance. Children reused from the registry were
        registered on this model by the row that built them, so they are skipped.

        :param instance: model built from an earlier row
        :type instance: Model
        :param children: related models read from the current row by field name
        :type children: dict
        :param reused: names of relations whose child was reused from the registry
        :type reused: AbstractSet[str]
        """
        model_fields = cls.ormar_config.model_fields
        for name, child in children.items():
            if name in reused:
                continue
            field = model_fields[name]
            if child is not None and (
                field.is_multi or field.virtual or field.is_through
            ):
                field.expand_relationship(child, instance, to_register=True)

    @classmethod
    def _populate_nested_models_from_row(  # noqa: CFQ002
        cls,
        item: dict,
        row: ResultProxy,
        source_model: type["Model"],
        related_models: Any,
        excludable: ExcludableItems,
        table_prefix: str,
        current_relation_str: Optional[str] = None,
        proxy_source_model: Optional[type["Model"]] = None,
        plan_cache: Optional[PlanCache] = None,
        registry: Optional[RowRegistry] = None,
        parent_key: Optional[RegistryKey] = None,
        scope: Any = None,
    ) -> tuple[dict, set[str]]:
        """
        Traverses structure of related models and populates the nested models
        from the database row.
        Related models can be a list if only directly related models are to be
        populated, converted to dict if related models also have their own related
        models to be populated.

        Recurrently calls from_row method on nested instances and create nested
        instances. In the end those instances are added to the final model dictionary.

        :param proxy_source_model: source model from which querysetproxy is constructed
        :type proxy_source_model: Optional[type["ModelRow"]]
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :param source_model: source model from which relation started
        :type source_model: type[Model]
        :param current_relation_str: joined related parts into one string
        :type current_relation_str: str
        :param item: dictionary of already populated nested models, otherwise empty dict
        :type item: dict
        :param row: raw result row from the database
        :type row: ResultProxy
        :param related_models: list or dict of related models
        :type related_models: Union[dict, list]
        :param plan_cache: optional per-queryset plan cache
        :type plan_cache: Optional[PlanCache]
        :param registry: optional per-query identity map
        :type registry: Optional[RowRegistry]
        :param parent_key: registry key of the model the children belong to,
            used as the scope of children reached through many-to-many
        :type parent_key: Optional[RegistryKey]
        :param scope: registry scope of the model the children belong to
        :type scope: Any
        :return: dictionary with keys corresponding to model fields names
            and values are database values, and names of relations whose
            child was reused from the registry
        :rtype: tuple[dict, set[str]]
        """
        reused: set[str] = set()

        for related in related_models:
            field = cls.ormar_config.model_fields[related]
            field = cast("ForeignKeyField", field)
            model_cls = field.to
            model_excludable = excludable.get(
                model_cls=cast(type["Model"], cls), alias=table_prefix
            )
            if model_excludable.is_excluded(related):
                continue

            relation_str, remainder = cls._process_remainder_and_relation_string(
                related_models=related_models,
                current_relation_str=current_relation_str,
                related=related,
            )
            child, child_reused = model_cls._materialize_row(
                row=row,
                source_model=source_model,
                related_models=remainder or [],
                related_field=field,
                excludable=excludable,
                current_relation_str=relation_str,
                proxy_source_model=proxy_source_model,
                plan_cache=plan_cache,
                registry=registry,
                scope=parent_key if field.is_multi else scope,
            )
            item[related] = child
            if child_reused:
                reused.add(related)
            elif (
                field.is_multi
                and child
                and not model_excludable.is_excluded(field.through.get_name())
            ):
                cls._populate_through_instance(
                    row=row,
                    item=item,
                    related=related,
                    relation_str=relation_str,
                    excludable=excludable,
                    child=child,
                    proxy_source_model=proxy_source_model,
                    plan_cache=plan_cache,
                )

        return item, reused

    @staticmethod
    def _process_remainder_and_relation_string(
        related_models: Union[dict, list],
        current_relation_str: Optional[str],
        related: str,
    ) -> tuple[str, Optional[Union[dict, list]]]:
        """
        Process remainder models and relation string

        :param related_models: list or dict of related models
        :type related_models: Union[dict, list]
        :param current_relation_str: current relation string
        :type current_relation_str: Optional[str]
        :param related: name of the relation
        :type related: str
        """
        relation_str = (
            "__".join([current_relation_str, related])
            if current_relation_str
            else related
        )

        remainder = None
        if isinstance(related_models, dict) and related_models[related]:
            remainder = related_models[related]
        return relation_str, remainder

    @classmethod
    def _populate_through_instance(  # noqa: CFQ002
        cls,
        row: ResultProxy,
        item: dict,
        related: str,
        relation_str: str,
        excludable: ExcludableItems,
        child: "Model",
        proxy_source_model: Optional[type["Model"]],
        plan_cache: Optional[PlanCache] = None,
    ) -> None:
        """
        Populates the through model on reverse side of current query.
        Normally it's child class, unless the query is from queryset.

        :param row: row from db result
        :type row: ResultProxy
        :param item: parent item dict
        :type item: dict
        :param related: current relation name
        :type related: str
        :param relation_str: path of the many to many relation from the query root
        :type relation_str: str
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :param child: child item of parent
        :type child: "Model"
        :param proxy_source_model: source model from which querysetproxy is constructed
        :type proxy_source_model: type["Model"]
        :param plan_cache: optional per-queryset plan cache
        :type plan_cache: Optional[PlanCache]
        """
        through_name = cls.ormar_config.model_fields[related].through.get_name()
        through_child = cls._create_through_instance(
            row=row,
            through_name=through_name,
            relation_str=relation_str,
            excludable=excludable,
            plan_cache=plan_cache,
        )

        if child.__class__ != proxy_source_model:
            setattr(child, through_name, through_child)
        else:
            item[through_name] = through_child
        child.set_save_status(True)

    @classmethod
    def _create_through_instance(
        cls,
        row: ResultProxy,
        through_name: str,
        relation_str: str,
        excludable: ExcludableItems,
        plan_cache: Optional[PlanCache] = None,
    ) -> "ModelRow":
        """
        Initialize the through model from db row.
        Excluded all relation fields and other exclude/include set in excludable.

        :param row: loaded row from database
        :type row: sqlalchemy.engine.ResultProxy
        :param through_name: name of the through field
        :type through_name: str
        :param relation_str: path of the many to many relation from the query root
        :type relation_str: str
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :param plan_cache: optional per-queryset plan cache
        :type plan_cache: Optional[PlanCache]
        :return: initialized through model without relation
        :rtype: "ModelRow"
        """
        model_cls = cls.ormar_config.model_fields[through_name].to
        table_prefix = alias_for(f"{relation_str}__{through_name}")
        # remove relations on through field — must happen before the plan is
        # built so the plan reflects the through-model's full exclude set
        model_excludable = excludable.get(model_cls=model_cls, alias=table_prefix)
        model_excludable.set_values(
            value=model_cls.extract_related_names(), slot="exclude"
        )
        plan = model_cls.get_or_build_row_plan(table_prefix, excludable, plan_cache)
        child_dict = model_cls.apply_row_plan(plan, row, {})
        return cast(
            "ModelRow",
            model_cls.construct_row_instance(
                plan=plan, item=child_dict, excluded=plan.not_read_field_names
            ),
        )

    @classmethod
    def build_row_extraction_plan(
        cls,
        table_prefix: str,
        excludable: ExcludableItems,
    ) -> RowExtractionPlan:
        """
        Compute the per-row extraction plan for a ``(cls, table_prefix,
        excludable)`` triple — the work that previously ran inside
        ``extract_prefixed_table_columns`` for every row.

        :param table_prefix: alias of the table from alias_for
        :type table_prefix: str
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :return: cacheable plan for fast per-row extraction
        :rtype: RowExtractionPlan
        """
        selected_columns = set(
            cls.own_table_columns(
                model=cls, excludable=excludable, alias=table_prefix, use_alias=False
            )
        )
        column_prefix = table_prefix + "_" if table_prefix else ""
        column_pairs = cls._get_table_column_pairs(cls)
        all_mappings = tuple(
            (f"{column_prefix}{col_name}", field_name)
            for col_name, field_name in column_pairs
            if field_name in selected_columns
        )
        column_counts = Counter(field_name for _, field_name in all_mappings)
        mappings = tuple(pair for pair in all_mappings if column_counts[pair[1]] == 1)
        multi_column_keys = tuple(
            (
                field_name,
                tuple(
                    f"{column_prefix}{column}"
                    for column in cls.ormar_config.model_fields[
                        field_name
                    ].column_aliases()
                ),
            )
            for field_name, count in column_counts.items()
            if count > 1
        )
        excluded = frozenset(
            cls.get_names_to_exclude(excludable=excludable, alias=table_prefix)
        )
        read_columns = {
            column for column, field_name in column_pairs if field_name in column_counts
        }
        unread_relation_names = tuple(
            dict.fromkeys(
                field_name
                for column, field_name in column_pairs
                if column not in read_columns
                and cls.ormar_config.model_fields[field_name].is_relation
            )
        )
        key = cls.ormar_config.pk
        pk_columns: Optional[tuple[str, ...]] = None
        read_pk_from_row = None
        read_pk_from_item = None
        selected = {column for column, _ in all_mappings}
        key_columns = tuple(
            f"{column_prefix}{column}" for column in key.column_aliases()
        )
        if all(column in selected for column in key_columns):
            pk_columns = key_columns
            read_pk_from_row = key.getter(keys=pk_columns)
            read_pk_from_item = key.item_reader()
        model_fields = cls.ormar_config.model_fields
        foreign_key_names = tuple(
            field_name
            for field_name in column_counts
            if model_fields[field_name].is_relation
        )
        cls.trusted_row_construction()  # fills ``_required_row_fields``
        return RowExtractionPlan(
            column_mappings=mappings,
            excluded_field_names=excluded,
            pk_columns=pk_columns,
            read_pk_from_row=read_pk_from_row,
            read_pk_from_item=read_pk_from_item,
            foreign_key_names=foreign_key_names,
            holds_required_fields=cls._required_row_fields.issubset(column_counts),
            multi_column_keys=multi_column_keys,
            unread_relation_names=unread_relation_names,
            not_read_field_names=excluded.union(unread_relation_names),
        )

    @classmethod
    def get_or_build_row_plan(
        cls,
        table_prefix: str,
        excludable: ExcludableItems,
        plan_cache: Optional[PlanCache],
    ) -> RowExtractionPlan:
        """
        Return a plan from the per-queryset cache, falling back to the plans
        shared between querysets. When ``plan_cache`` is ``None`` (legacy /
        external caller) only the shared plans are used.

        :param table_prefix: alias of the table from alias_for
        :type table_prefix: str
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :param plan_cache: per-queryset cache keyed by
            ``(cls, table_prefix, id(excludable))``; ``None`` to bypass
        :type plan_cache: Optional[PlanCache]
        :return: extraction plan for this row position
        :rtype: RowExtractionPlan
        """
        if plan_cache is None:
            return cls.get_shared_row_plan(table_prefix, excludable)
        key = (cls, table_prefix, id(excludable))
        plan = plan_cache.get(key)
        if plan is None:
            plan = cls.get_shared_row_plan(table_prefix, excludable)
            plan_cache[key] = plan
        return plan

    @classmethod
    def get_shared_row_plan(
        cls, table_prefix: str, excludable: ExcludableItems
    ) -> RowExtractionPlan:
        """
        Return a plan shared between querysets for the model's own
        include/exclude/pk_only settings at the given table prefix.

        :param table_prefix: alias of the table from alias_for
        :type table_prefix: str
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :return: extraction plan for this row position
        :rtype: RowExtractionPlan
        """
        model_excludable = excludable.get(model_cls=cls, alias=table_prefix)  # type: ignore
        return build_shared_row_plan(
            model_cls=cls,
            table_prefix=table_prefix,
            include=frozenset(model_excludable.include),
            exclude=frozenset(model_excludable.exclude),
            pk_only=model_excludable.pk_only,
        )

    @staticmethod
    def apply_row_plan(
        plan: RowExtractionPlan,
        row: ResultProxy,
        item: dict,
    ) -> dict:
        """
        Populate ``item`` from ``row`` using ``plan.column_mappings``. Skips
        keys already present so a partially populated dict (e.g. from
        ``_populate_nested_models_from_row``) is not overwritten.

        :param plan: precomputed extraction plan
        :type plan: RowExtractionPlan
        :param row: raw result row from the database
        :type row: sqlalchemy.engine.result.ResultProxy
        :param item: dict to populate in place
        :type item: dict
        :return: ``item`` (returned for chaining symmetry with the legacy API)
        :rtype: dict
        """
        for prefixed_name, field_name in plan.column_mappings:
            if field_name not in item:
                item[field_name] = row[prefixed_name]
        if plan.multi_column_keys:
            read_multi_column_keys(plan=plan, row=row, item=item)
        return item
