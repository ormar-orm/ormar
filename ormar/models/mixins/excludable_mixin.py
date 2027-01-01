from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    Mapping,
    Union,
    cast,
)

from ormar.models.excludable import ExcludableItems
from ormar.models.mixins.relation_mixin import RelationMixin

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model

    IntStr = Union[int, str]
    AbstractSetIntStr = AbstractSet[IntStr]
    MappingIntStrAny = Mapping[IntStr, Any]


class ExcludableMixin(RelationMixin):
    """
    Used to include/exclude given set of fields on models during load and
    model_dump() calls.
    """

    if TYPE_CHECKING:  # pragma: no cover
        from ormar import Model
        from ormar.models import ModelRow

    @staticmethod
    def _populate_pk_columns(
        model: Union[type["Model"], type["ModelRow"]],
        columns: list[str],
        use_alias: bool = False,
    ) -> list[str]:
        """
        Adds the primary key columns/aliases (depends on use_alias flag) missing
        from the list of column names that are selected.

        :param model: model on columns are selected
        :type model: type["Model"]
        :param columns: list of columns names
        :type columns: list[str]
        :param use_alias: flag to set if aliases or field names should be used
        :type use_alias: bool
        :return: list of columns names with pk column in it
        :rtype: list[str]
        """
        key = model.ormar_config.pk
        names = key.column_aliases() if use_alias else key.fields
        for name in names:
            if name not in columns:
                columns.append(name)
        return columns

    @staticmethod
    def _get_table_column_pairs(
        model: Union[type["Model"], type["ModelRow"]],
    ) -> list[tuple[str, str]]:
        """
        Returns cached list of (col_name, field_name) tuples for the model's table,
        one per field storing the column (several for a shared column).
        Built once per model class and cached to avoid repeated SA column iteration.

        :param model: model to get column pairs for
        :type model: type["Model"]
        :return: list of (column_name, field_name) tuples
        :rtype: list[tuple[str, str]]
        """
        cached = getattr(model, "_table_column_pairs", None)
        if cached is not None:
            return cached
        pairs = [
            (col.name, field_name)
            for col in model.ormar_config.table.columns
            for field_name in model.get_field_names_of_column(column=col.name)
        ]
        model._table_column_pairs = pairs  # type: ignore[union-attr]
        return pairs

    @classmethod
    def columns_stored_only_by(cls, field_names: frozenset[str]) -> frozenset[str]:
        """
        Returns the columns of the model's table that no other field than the
        given ones stores, e.g. the columns of fields a model was loaded
        without, which writes skip. A column also stored by another field
        is not returned, as writes still need it for that field.

        Example::

            Track.columns_stored_only_by(field_names=frozenset({"title"}))
            # frozenset({"title"})
            Track.columns_stored_only_by(field_names=frozenset())
            # frozenset()

        :param field_names: names of fields
        :type field_names: frozenset[str]
        :return: names of the columns only those fields store
        :rtype: frozenset[str]
        """
        if not field_names:
            return field_names
        pairs = cls._get_table_column_pairs(cast(type["Model"], cls))
        stored_by_others = {
            column for column, field_name in pairs if field_name not in field_names
        }
        return frozenset(
            column
            for column, field_name in pairs
            if field_name in field_names and column not in stored_by_others
        )

    @classmethod
    def own_table_columns(
        cls,
        model: Union[type["Model"], type["ModelRow"]],
        excludable: ExcludableItems,
        alias: str = "",
        use_alias: bool = False,
        add_pk_columns: bool = True,
    ) -> list[str]:
        """
        Returns list of aliases or field names for given model.
        Aliases/names switch is use_alias flag.

        If provided only fields included in fields will be returned.
        If provided fields in exclude_fields will be excluded in return.

        Primary key field is always added and cannot be excluded (will be added anyway).

        :param add_pk_columns: flag if add primary key - always yes if ormar parses data
        :type add_pk_columns: bool
        :param alias: relation prefix
        :type alias: str
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :param model: model on columns are selected
        :type model: type["Model"]
        :param use_alias: flag if aliases or field names should be used
        :type use_alias: bool
        :return: list of column field names or aliases
        :rtype: list[str]
        """
        model_excludable = excludable.get(model_cls=model, alias=alias)  # type: ignore
        if model_excludable.pk_only:
            if not add_pk_columns:
                return []
            return cls._populate_pk_columns(
                model=model, columns=[], use_alias=use_alias
            )
        has_include = bool(model_excludable.include)
        has_exclude = bool(model_excludable.exclude)

        column_pairs = cls._get_table_column_pairs(model)
        columns = []
        for col_name, field_name in column_pairs:
            if has_include and not model_excludable.is_included(field_name):
                continue
            if has_exclude and model_excludable.is_excluded(field_name):
                continue
            name = col_name if use_alias else field_name
            if name not in columns:
                columns.append(name)

        # always has to return pk column for ormar to work
        if add_pk_columns:
            columns = cls._populate_pk_columns(
                model=model, columns=columns, use_alias=use_alias
            )

        return columns

    @classmethod
    def _update_excluded_with_related(cls, exclude: Union[set, dict, None]) -> set:
        """
        Used during generation of the model_dump().
        To avoid cyclical references and max recurrence limit nested models have to
        exclude related models that are not mandatory.

        For a main model (not nested) only nullable related field names are added to
        exclusion, for nested models all related models are excluded.

        :param exclude: set/dict with fields to exclude
        :type exclude: Union[set, dict, None]
        :return: set or dict with excluded fields added.
        :rtype: Union[set, dict]
        """
        exclude = exclude or set()
        related_set = cls.extract_related_names()
        if isinstance(exclude, set):
            exclude = {s for s in exclude}
            exclude = exclude.union(related_set)
        elif isinstance(exclude, dict):
            # relations are handled in ormar - take only own fields (ellipsis in dict)
            exclude = {k for k, v in exclude.items() if v is Ellipsis}
            exclude = exclude.union(related_set)
        return exclude

    @classmethod
    def _update_excluded_with_pks_and_through(
        cls, exclude: set, exclude_primary_keys: bool, exclude_through_models: bool
    ) -> set:
        """
        Updates excluded names with name of pk column if exclude flag is set.

        :param exclude: set of names to exclude
        :type exclude: set
        :param exclude_primary_keys: flag if the primary keys should be excluded
        :type exclude_primary_keys: bool
        :return: set updated with pk if flag is set
        :rtype: set
        """
        if exclude_primary_keys:
            exclude.update(cls.ormar_config.pk.fields)
        if exclude_through_models:
            exclude = exclude.union(cls.extract_through_names())
        return exclude

    @classmethod
    def get_names_to_exclude(cls, excludable: ExcludableItems, alias: str) -> set:
        """
        Returns a set of models field names that should be explicitly excluded
        during model initialization.

        Those fields will be set to None to avoid ormar/pydantic setting default
        values on them. They should be returned as None in any case.

        Used in parsing data from database rows that construct Models by initializing
        them with dicts constructed from those db rows.

        :param alias: alias of current relation
        :type alias: str
        :param excludable: structure of fields to include and exclude
        :type excludable: ExcludableItems
        :return: set of field names that should be excluded
        :rtype: set
        """
        model = cast(type["Model"], cls)
        model_excludable = excludable.get(model_cls=model, alias=alias)
        # through fields are not columns: they are never in a row
        fields_names = cls.extract_db_own_fields() - cls.extract_through_names()
        if model_excludable.include:
            fields_to_keep = model_excludable.include.intersection(fields_names)
        else:
            fields_to_keep = fields_names

        fields_to_exclude = fields_names - fields_to_keep

        if model_excludable.exclude:
            fields_to_exclude = fields_to_exclude.union(
                model_excludable.exclude.intersection(fields_names)
            )
        fields_to_exclude = fields_to_exclude - set(cls.ormar_config.pk.fields)

        return fields_to_exclude
