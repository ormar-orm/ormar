import copy
import sys
import warnings
from pathlib import Path
from typing import TYPE_CHECKING, Any, Callable, Optional, Sequence, Union, cast

import pydantic
import sqlalchemy
from pydantic import field_serializer
from pydantic._internal._generics import PydanticGenericMetadata
from pydantic.fields import ComputedFieldInfo, FieldInfo
from pydantic_core.core_schema import SerializerFunctionWrapHandler
from sqlalchemy.sql.schema import ColumnCollectionConstraint

import ormar  # noqa I100
import ormar.fields.constraints
from ormar import ModelDefinitionError  # noqa I100
from ormar.exceptions import ModelError
from ormar.fields import BaseField
from ormar.fields.constraints import (
    CheckColumns,
    IndexColumns,
    UniqueColumns,
    option_kwargs,
)
from ormar.fields.foreign_key import ForeignKeyField
from ormar.fields.key_only import is_placeholder
from ormar.fields.many_to_many import ManyToManyField
from ormar.models.descriptors import (
    JsonDescriptor,
    PkDescriptor,
    PydanticDescriptor,
    relation_descriptor,
)
from ormar.models.descriptors.descriptors import BytesDescriptor
from ormar.models.helpers import (
    apply_not_null_defaults,
    building_schemas,
    check_required_config_parameters,
    config_field_not_set,
    expand_reverse_relationships,
    extract_annotations_and_default_vals,
    get_namespace_annotations,
    get_potential_fields,
    merge_or_generate_pydantic_config,
    modify_schema_example,
    populate_config_sqlalchemy_table_if_required,
    populate_config_tablename_columns_and_pk,
    populate_default_options_values,
    sqlalchemy_columns_from_model_fields,
)
from ormar.models.helpers.relations import serialized_relation_value
from ormar.models.ormar_config import OrmarConfig
from ormar.models.quick_access_views import quick_access_set
from ormar.queryset import FieldAccessor, QuerySet
from ormar.queryset.field_accessor import key_accessor
from ormar.signals import Signal

if TYPE_CHECKING:  # pragma no cover
    from ormar import Model
    from ormar.models import T

CONFIG_KEY = "Config"
PARSED_FIELDS_KEY = "__parsed_fields__"


def add_cached_properties(new_model: type["Model"]) -> None:
    """
    Sets cached properties for both pydantic and ormar models.

    Quick access fields are fields grabbed in getattribute to skip all checks.

    Related fields and names are populated to None as they can change later.
    When children models are constructed they can modify parent to register itself.

    All properties here are used as "cache" to not recalculate them constantly.

    :param new_model: newly constructed Model
    :type new_model: Model class
    """
    new_model._quick_access_fields = quick_access_set
    new_model._related_names = None
    new_model._ordered_related_names = None
    new_model._through_names = None
    new_model._related_fields = None
    new_model._related_field_map = None
    new_model._referenced_fields = None
    new_model._json_fields = set()
    new_model._loaded_json_fields = set()
    new_model._bytes_fields = set()
    new_model._onupdate_fields = set()
    # Lazy-populated in NewBaseModel._process_kwargs on first init per class.
    # ormar_config.extra and ormar_config.model_fields are not finalized at
    # this point in class creation, so eager init would be premature.
    new_model._pydantic_field_names = None
    new_model._extra_is_ignore = None
    new_model._allowed_kwarg_names = None
    new_model._relation_field_names = None
    new_model._deferred_relation_names = None


def add_property_fields(new_model: type["Model"], attrs: dict) -> None:  # noqa: CCR001
    """
    Checks class namespace for properties or functions with computed_field.
    If attribute have decorator_info it was decorated with @computed_field.

    Functions like this are exposed in dict() (therefore also fastapi result).
    Names of property fields are cached for quicker access / extraction.

    :param new_model: newly constructed model
    :type new_model: Model class
    :param attrs:
    :type attrs: dict[str, str]
    """
    props = set()
    for var_name, value in attrs.items():
        if hasattr(value, "decorator_info") and isinstance(
            value.decorator_info, ComputedFieldInfo
        ):
            props.add(var_name)

    if config_field_not_set(model=new_model, field_name="property_fields"):
        new_model.ormar_config.property_fields = props
    else:
        new_model.ormar_config.property_fields = (
            new_model.ormar_config.property_fields.union(props)
        )


def register_signals(new_model: type["Model"]) -> None:  # noqa: CCR001
    """
    Registers on model's SignalEmmiter and sets pre-defined signals.
    Predefined signals are (pre/post) + (save/update/delete).

    Signals are emitted in both model own methods and in selected queryset ones.

    :param new_model: newly constructed model
    :type new_model: Model class
    """
    if config_field_not_set(model=new_model, field_name="signals"):
        signals = new_model.ormar_config.signals
        signals.pre_save = Signal()
        signals.pre_update = Signal()
        signals.pre_delete = Signal()
        signals.post_save = Signal()
        signals.post_update = Signal()
        signals.post_delete = Signal()
        signals.pre_relation_add = Signal()
        signals.post_relation_add = Signal()
        signals.pre_relation_remove = Signal()
        signals.post_relation_remove = Signal()
        signals.post_bulk_update = Signal()


def verify_constraint_names(
    base_class: "Model", model_fields: dict, parent_value: list
) -> None:
    """
    Verifies if redefined fields that are overwritten in subclasses did not remove
    any name of the column that is used in constraint as it will fail in sqlalchemy
    Table creation.

    :param base_class: one of the parent classes
    :type base_class: Model or model parent class
    :param model_fields: ormar fields in defined in current class
    :type model_fields: dict[str, BaseField]
    :param parent_value: list of base class constraints
    :type parent_value: list
    """
    new_aliases = {x.name: x.get_alias() for x in model_fields.values()}
    old_aliases = {
        x.name: x.get_alias() for x in base_class.ormar_config.model_fields.values()
    }
    old_aliases.update(new_aliases)
    constraints_columns = [
        constraint_column_names(columns=x._pending_colargs) for x in parent_value
    ]
    for column_set in constraints_columns:
        if any(x not in old_aliases.values() for x in column_set):
            raise ModelDefinitionError(
                f"Column constraints "
                f"{column_set} "
                f"has column names "
                f"that are not in the model fields."
                f"\n Check columns redefined in subclasses "
                f"to verify that they have proper 'name' set."
            )


def constraint_column_names(columns: Sequence[Any]) -> list[str]:
    """
    Return the names of the columns of a constraint, given as names or as the
    columns sqlalchemy found in its SQL expressions; raw SQL (``text()``) names
    no column it can be checked by. Used to check that the columns of a
    constraint are fields of the model.

    Example::

        constraint_column_names(columns=["child", column("title")])
        # ["child", "title"]

    :param columns: pending columns of the constraint
    :type columns: Sequence[Any]
    :return: column names
    :rtype: list[str]
    """
    return [
        constraint_column
        if isinstance(constraint_column, str)
        else constraint_column.name
        for constraint_column in columns
        if constraint_column is not None
    ]


def inherited_dialect_kwargs(
    *,
    constraint: Union[sqlalchemy.Index, sqlalchemy.UniqueConstraint],
    options: dict[str, Any],
) -> dict[str, Any]:
    """
    Dialect keywords of a parent constraint that a copy has to pass itself:
    all but the ones its ormar options set again, as passing both would be
    refused (see ``add_option_kwargs``).

    Example::

        index = IndexColumns(
            "created", method="brin", postgresql_with={"pages_per_range": 32}
        )
        inherited_dialect_kwargs(
            constraint=index,
            options={"where": None, "method": "brin", "nulls_not_distinct": False},
        )
        # {"postgresql_with": {"pages_per_range": 32}}, postgresql_using is
        # set again by method="brin"

    :param constraint: index or unique key of the parent model
    :type constraint: Union[sqlalchemy.Index, sqlalchemy.UniqueConstraint]
    :param options: ormar options of the constraint, passed to the copy
    :type options: dict[str, Any]
    :return: dialect keywords for the copy
    :rtype: dict[str, Any]
    """
    set_by_options = {
        key
        for dialect_kwargs in option_kwargs(**options).values()
        for key in dialect_kwargs
    }
    return {
        key: value
        for key, value in constraint.dialect_kwargs.items()
        if key not in set_by_options
    }


def index_copy(index: sqlalchemy.Index) -> IndexColumns:
    """
    Copy an index for a model inheriting it, with its uniqueness, condition,
    method, ``info`` and dialect keywords; its name is generated again for the
    new table.

    Example::

        # abstract BaseCode has constraints=[
        #     IndexColumns("code_hash", unique=True, where="used_at IS NULL")
        # ]
        class Code(BaseCode):
            ormar_config = base_ormar_config.copy(tablename="codes")


        # Code gets the copy of the index:
        # CREATE UNIQUE INDEX ix_codes_code_hash ON codes (code_hash)
        # WHERE used_at IS NULL

    :param index: index of the parent model
    :type index: sqlalchemy.Index
    :return: copy of the index
    :rtype: IndexColumns
    """
    options: dict[str, Any] = {
        "where": getattr(index, "where", None),
        "method": getattr(index, "method", None),
        "nulls_not_distinct": getattr(index, "nulls_not_distinct", False),
    }
    return IndexColumns(
        *index.expressions,
        unique=index.unique,
        info=dict(index.info),
        **options,
        **inherited_dialect_kwargs(constraint=index, options=options),
    )


def unique_copy(constraint: sqlalchemy.UniqueConstraint) -> UniqueColumns:
    """
    Copy a unique key for a model inheriting it, with ``nulls_not_distinct``,
    ``info``, comment, deferrability and dialect keywords; its name is generated again
    for the new table.

    Example::

        # abstract BasePage has constraints=[
        #     UniqueColumns("owner", "slug", nulls_not_distinct=True)
        # ]
        class Page(BasePage):
            ormar_config = base_ormar_config.copy(tablename="pages")


        # Page gets the copy of the unique key, on PostgreSQL:
        # CONSTRAINT uc_pages_owner_slug UNIQUE NULLS NOT DISTINCT (owner, slug)

    :param constraint: unique key of the parent model
    :type constraint: sqlalchemy.UniqueConstraint
    :return: copy of the unique key
    :rtype: UniqueColumns
    """
    options: dict[str, Any] = {
        "nulls_not_distinct": getattr(constraint, "nulls_not_distinct", False)
    }
    return UniqueColumns(
        *constraint._pending_colargs,
        info=dict(constraint.info),
        comment=constraint.comment,
        deferrable=constraint.deferrable,
        initially=constraint.initially,
        **options,
        **inherited_dialect_kwargs(constraint=constraint, options=options),
    )


def get_constraint_copy(
    constraint: Union[ColumnCollectionConstraint, sqlalchemy.Index],
) -> Union[UniqueColumns, IndexColumns, CheckColumns]:
    """
    Copy a constraint of a parent model for a model inheriting it, as the
    same ormar constraint class: a unique constraint with ``unique_copy``, an
    index with ``index_copy``, a check by its SQL.

    Example::

        get_constraint_copy(constraint=UniqueColumns("a", "b"))
        # UniqueColumns("a", "b")
        get_constraint_copy(constraint=UniqueColumns("a", "b", nulls_not_distinct=True))
        # UniqueColumns("a", "b", nulls_not_distinct=True)
        get_constraint_copy(constraint=CheckColumns("a > 1"))
        # CheckColumns("a > 1")
        get_constraint_copy(constraint="x")
        # ValueError: x must be a ColumnCollectionMixin!

    :raises ValueError: if non subclass of ColumnCollectionConstraint
    :param constraint: an instance of the ColumnCollectionConstraint class
    :type constraint: Union[ColumnCollectionConstraint, sqlalchemy.Index]
    :return: copy ColumnCollectionConstraint ormar constraints
    :rtype: Union[UniqueColumns, IndexColumns, CheckColumns]
    """
    if isinstance(constraint, sqlalchemy.UniqueConstraint):
        return unique_copy(constraint=constraint)
    if isinstance(constraint, sqlalchemy.Index):
        return index_copy(index=constraint)
    if isinstance(constraint, sqlalchemy.CheckConstraint):
        return CheckColumns(constraint.sqltext)
    raise ValueError(f"{constraint} must be a ColumnCollectionMixin!")


def update_attrs_from_base_config(  # noqa: CCR001
    base_class: "Model", attrs: dict, model_fields: dict
) -> None:
    """
    Updates OrmarConfig parameters in child from parent if needed.

    :param base_class: one of the parent classes
    :type base_class: Model or model parent class
    :param attrs: new namespace for class being constructed
    :type attrs: dict
    :param model_fields: ormar fields in defined in current class
    :type model_fields: dict[str, BaseField]
    """

    params_to_update = [
        "metadata",
        "database",
        "constraints",
        "property_fields",
        "view",
    ]
    for param in params_to_update:
        current_value = attrs.get("ormar_config", {}).__dict__.get(
            param, ormar.Undefined
        )
        parent_value = (
            base_class.ormar_config.__dict__.get(param)
            if hasattr(base_class, "ormar_config")
            else None
        )
        if parent_value:
            if param == "constraints":
                verify_constraint_names(
                    base_class=base_class,
                    model_fields=model_fields,
                    parent_value=parent_value,
                )
                parent_value = [get_constraint_copy(value) for value in parent_value]
            if isinstance(current_value, list):
                current_value.extend(parent_value)
            else:
                setattr(attrs["ormar_config"], param, parent_value)


def copy_and_replace_m2m_through_model(  # noqa: CFQ002
    field: ManyToManyField,
    field_name: str,
    table_name: str,
    parent_fields: dict,
    attrs: dict,
    base_class: type["Model"],
) -> None:
    """
    Clones class with Through model for m2m relations, appends child name to the name
    of the cloned class.

    Clones non foreign keys fields from parent model, the same with database columns.

    Modifies related_name with appending child table name after '_'

    For table name, the table name of child is appended after '_'.

    Removes the original sqlalchemy table from metadata if it was not removed.

    :param base_class: base class model
    :type base_class: type["Model"]
    :param field: field with relations definition
    :type field: ManyToManyField
    :param field_name: name of the relation field
    :type field_name: str
    :param table_name: name of the table
    :type table_name: str
    :param parent_fields: dictionary of fields to copy to new models from parent
    :type parent_fields: dict
    :param attrs: new namespace for class being constructed
    :type attrs: dict
    """
    if field.through and any(
        through_field.is_relation and not through_field.virtual
        for through_field in field.through.ormar_config.model_fields.values()
    ):
        raise ModelDefinitionError(
            f"Many to many relation {field_name} uses the link table "
            f"{field.through.get_name(lower=False)} that declares its own relations, "
            "it cannot be inherited from an abstract model yet; declare it on the "
            "concrete model."
        )
    Field: type[BaseField] = type(  # type: ignore
        field.__class__.__name__, (ManyToManyField, BaseField), {}
    )
    copy_field = Field(**dict(field.__dict__))
    related_name = field.related_name + "_" + table_name
    copy_field.related_name = related_name  # type: ignore

    through_class = field.through
    if not through_class:
        field.owner = base_class
        field.create_default_through_model()
        through_class = field.through
    new_config = ormar.OrmarConfig(
        tablename=through_class.ormar_config.tablename,
        metadata=through_class.ormar_config.metadata,
        database=through_class.ormar_config.database,
        abstract=through_class.ormar_config.abstract,
        queryset_class=through_class.ormar_config.queryset_class,
        extra=through_class.ormar_config.extra,
        constraints=through_class.ormar_config.constraints,
        order_by=through_class.ormar_config.orders_by,
        view=through_class.ormar_config.view,
        partial_updates=through_class.ormar_config.partial_updates,
        tablename_factory=through_class.ormar_config.tablename_factory,
    )
    # a set table keeps the copy from registering one in metadata on creation
    new_config.table = through_class.ormar_config.table
    new_config.signals = through_class.ormar_config.signals
    new_config.requires_ref_update = through_class.ormar_config.requires_ref_update
    new_config.model_fields = copy.deepcopy(through_class.ormar_config.model_fields)
    new_config.property_fields = copy.deepcopy(
        through_class.ormar_config.property_fields
    )
    copy_name = through_class.__name__ + attrs.get("__name__", "")
    copy_through = cast(
        type[ormar.Model], type(copy_name, (ormar.Model,), {"ormar_config": new_config})
    )
    # create new table with copied columns but remove foreign keys
    # they will be populated later in expanding reverse relation
    # if hasattr(new_config, "table"):
    new_config.tablename += "_" + table_name
    new_config.table = None  # type: ignore
    new_config.model_fields = {
        name: field
        for name, field in new_config.model_fields.items()
        if not field.is_relation
    }
    _, columns = sqlalchemy_columns_from_model_fields(
        new_config.model_fields, copy_through
    )  # type: ignore
    new_config.columns = columns
    populate_config_sqlalchemy_table_if_required(config=new_config)
    copy_field.through = copy_through

    parent_fields[field_name] = copy_field

    if through_class.ormar_config.table in through_class.ormar_config.metadata:
        through_class.ormar_config.metadata.remove(through_class.ormar_config.table)


def copy_data_from_parent_model(  # noqa: CCR001
    base_class: type["Model"],
    curr_class: type,
    attrs: dict,
    model_fields: dict[str, Union[BaseField, ForeignKeyField, ManyToManyField]],
) -> tuple[dict, dict]:
    """
    Copy the key parameters [database, metadata, property_fields and constraints]
    and fields from parent models. Overwrites them if needed.

    Only abstract classes can be subclassed.

    Since relation fields requires different related_name for different children


    :raises ModelDefinitionError: if non abstract model is subclassed
    :param base_class: one of the parent classes
    :type base_class: Model or model parent class
    :param curr_class: current constructed class
    :type curr_class: Model or model parent class
    :param attrs: new namespace for class being constructed
    :type attrs: dict
    :param model_fields: ormar fields in defined in current class
    :type model_fields: dict[str, BaseField]
    :return: updated attrs and model_fields
    :rtype: tuple[dict, dict]
    """
    if attrs.get("ormar_config"):
        child_config = attrs["ormar_config"]
        child_proxy = getattr(child_config, "proxy", False)
        base_abstract = base_class.ormar_config.abstract  # type: ignore

        if child_proxy:
            if base_abstract:
                raise ModelDefinitionError(
                    f"Proxy model {curr_class.__name__} cannot inherit from "
                    f"abstract class {base_class.__name__}; "
                    f"use concrete inheritance instead."
                )
            new_fields = set(model_fields) - set(
                base_class.ormar_config.model_fields  # type: ignore
            )
            if new_fields:
                raise ModelDefinitionError(
                    f"Proxy model {curr_class.__name__} cannot declare new ormar "
                    f"fields: {sorted(new_fields)}."
                )
            update_attrs_from_base_config(
                base_class=base_class,  # type: ignore
                attrs=attrs,
                model_fields=model_fields,
            )
            return attrs, dict(base_class.ormar_config.model_fields)

        if model_fields and not base_abstract:
            raise ModelDefinitionError(
                f"{curr_class.__name__} cannot inherit "
                f"from non abstract class {base_class.__name__}"
            )
        update_attrs_from_base_config(
            base_class=base_class,  # type: ignore
            attrs=attrs,
            model_fields=model_fields,
        )
        parent_fields: dict = dict()
        ormar_config = attrs.get("ormar_config")
        if not ormar_config:  # pragma: no cover
            raise ModelDefinitionError(
                f"Model {curr_class.__name__} declared without ormar_config"
            )
        table_name = ormar_config.resolve_tablename(
            class_name=attrs.get("__name__", "")
        )
        for field_name, field in base_class.ormar_config.model_fields.items():
            if field.is_multi:
                field = cast(ManyToManyField, field)
                copy_and_replace_m2m_through_model(
                    field=field,
                    field_name=field_name,
                    table_name=table_name,
                    parent_fields=parent_fields,
                    attrs=attrs,
                    base_class=base_class,  # type: ignore
                )

            elif field.is_relation:
                fk_field = cast(ForeignKeyField, field)
                Field = type(  # type: ignore
                    field.__class__.__name__, (ForeignKeyField, BaseField), {}
                )
                copy_field = Field(**dict(field.__dict__))
                if fk_field.related_name:
                    related_name = fk_field.related_name + "_" + table_name
                    copy_field.related_name = related_name  # type: ignore
                if fk_field.foreign_key_name:
                    new_fk_name = f"{fk_field.foreign_key_name}_{table_name}"
                    copy_field.foreign_key_name = new_fk_name  # type: ignore
                parent_fields[field_name] = copy_field
            else:
                parent_fields[field_name] = field

        parent_fields.update(model_fields)  # type: ignore
        model_fields = parent_fields
    return attrs, model_fields


def extract_from_parents_definition(  # noqa: CCR001
    base_class: type,
    curr_class: type,
    attrs: dict,
    model_fields: dict[str, Union[BaseField, ForeignKeyField, ManyToManyField]],
) -> tuple[dict, dict]:
    """
    Extracts fields from base classes if they have valid ormar fields.

    If model was already parsed -> fields definitions need to be removed from class
    cause pydantic complains about field re-definition so after first child
    we need to extract from __parsed_fields__ not the class itself.

    If the class is parsed first time annotations and field definition is parsed
    from the class.__dict__.

    If the class is a ormar.Model it is skipped.

    :param base_class: one of the parent classes
    :type base_class: Model or model parent class
    :param curr_class: current constructed class
    :type curr_class: Model or model parent class
    :param attrs: new namespace for class being constructed
    :type attrs: dict
    :param model_fields: ormar fields in defined in current class
    :type model_fields: dict[str, BaseField]
    :return: updated attrs and model_fields
    :rtype: tuple[dict, dict]
    """
    if hasattr(base_class, "ormar_config"):
        base_class = cast(type["Model"], base_class)
        return copy_data_from_parent_model(
            base_class=base_class,
            curr_class=curr_class,
            attrs=attrs,
            model_fields=model_fields,
        )

    key = "__annotations__"
    if hasattr(base_class, PARSED_FIELDS_KEY):
        # model was already parsed -> fields definitions need to be removed from class
        # cause pydantic complains about field re-definition so after first child
        # we need to extract from __parsed_fields__ not the class itself
        new_attrs, new_model_fields = getattr(base_class, PARSED_FIELDS_KEY)

        new_fields = set(new_model_fields.keys())
        model_fields = update_attrs_and_fields(
            attrs=attrs,
            new_attrs=new_attrs,
            model_fields=model_fields,
            new_model_fields=new_model_fields,
            new_fields=new_fields,
        )
        return attrs, model_fields

    potential_fields = get_potential_fields(base_class.__dict__)
    if potential_fields:
        # parent model has ormar fields defined and was not parsed before
        new_attrs = {
            key: dict(get_namespace_annotations(namespace=base_class.__dict__))
        }
        new_attrs.update(potential_fields)

        new_fields = set(potential_fields.keys())
        for name in new_fields:
            delattr(base_class, name)

        new_attrs, new_model_fields = extract_annotations_and_default_vals(new_attrs)
        setattr(base_class, PARSED_FIELDS_KEY, (new_attrs, new_model_fields))
        model_fields = update_attrs_and_fields(
            attrs=attrs,
            new_attrs=new_attrs,
            model_fields=model_fields,
            new_model_fields=new_model_fields,
            new_fields=new_fields,
        )
    return attrs, model_fields


def update_attrs_and_fields(
    attrs: dict,
    new_attrs: dict,
    model_fields: dict,
    new_model_fields: dict,
    new_fields: set,
) -> dict:
    """
    Updates __annotations__, values of model fields (so pydantic FieldInfos)
    as well as model.ormar_config.model_fields definitions from parents.

    :param attrs: new namespace for class being constructed
    :type attrs: dict
    :param new_attrs: related of the namespace extracted from parent class
    :type new_attrs: dict
    :param model_fields: ormar fields in defined in current class
    :type model_fields: dict[str, BaseField]
    :param new_model_fields: ormar fields defined in parent classes
    :type new_model_fields: dict[str, BaseField]
    :param new_fields: set of new fields names
    :type new_fields: set[str]
    """
    key = "__annotations__"
    attrs[key].update(new_attrs[key])
    attrs.update({name: new_attrs[name] for name in new_fields})
    updated_model_fields = {k: v for k, v in new_model_fields.items()}
    updated_model_fields.update(model_fields)
    return updated_model_fields


def wire_proxy_from_parent(new_model: type["Model"]) -> None:
    """
    Resolve the concrete ormar parent of a proxy model and share its table,
    columns, primary key, model_fields, metadata and database with the proxy.

    Proxy models do not own a SQLAlchemy table. They reuse the parent's table
    so that queries via the proxy class hit the same physical rows.

    :raises ModelDefinitionError: if the proxy has no concrete ormar parent or
        if it inherits from multiple concrete ormar models with different tables.
    :param new_model: the proxy model class being constructed
    :type new_model: type["Model"]
    """
    concrete_bases = [
        base
        for base in new_model.__mro__[1:]
        if hasattr(base, "ormar_config")
        and not base.ormar_config.abstract
        and base is not new_model
    ]
    if not concrete_bases:
        raise ModelDefinitionError(
            f"Proxy model {new_model.__name__} has no concrete ormar parent."
        )
    primary_table = concrete_bases[0].ormar_config.table
    for other in concrete_bases[1:]:
        if other.ormar_config.table is not primary_table:
            raise ModelDefinitionError(
                f"Proxy model {new_model.__name__} cannot inherit from multiple "
                f"concrete ormar models with different tables."
            )
    parent_cfg = concrete_bases[0].ormar_config
    cfg = new_model.ormar_config
    cfg.table = parent_cfg.table
    cfg.tablename = parent_cfg.tablename
    cfg.pk = parent_cfg.pk.rebind(owner=new_model)
    cfg.view = parent_cfg.view
    cfg.columns = parent_cfg.columns
    cfg.model_fields = parent_cfg.model_fields
    cfg.metadata = parent_cfg.metadata
    cfg.database = parent_cfg.database
    new_model.pk = PkDescriptor(key=cfg.pk)


def add_field_descriptor(
    name: str, field: "BaseField", new_model: type["Model"]
) -> None:
    """
    Sets appropriate descriptor for each model field.
    There are 5 main types of descriptors, for bytes, json, pure pydantic fields,
    and 2 ormar ones - one for relation and one for pk shortcut

    :param name: name of the field
    :type name: str
    :param field: model field to add descriptor for
    :type field: BaseField
    :param new_model: model with fields
    :type new_model: type["Model]
    """
    if field.is_relation:
        setattr(new_model, name, relation_descriptor(name=name, field=field))
    elif field.__type__ == pydantic.Json:
        setattr(new_model, name, JsonDescriptor(name=name))
    elif field.__type__ is bytes:
        setattr(new_model, name, BytesDescriptor(name=name))
    else:
        setattr(new_model, name, PydanticDescriptor(name=name))


def get_serializer(field_name: str) -> Callable:
    """
    Build the serializer of a relation field, used by pydantic-core
    (``TypeAdapter``, a FastAPI ``response_model``), which reads the value
    from the model's ``__dict__``.

    :param field_name: name of the relation field
    :type field_name: str
    :return: wrap serializer of the field
    :rtype: Callable
    """

    def serialize(
        self: "Model",
        value: Optional["Model"],
        handler: SerializerFunctionWrapHandler,
    ) -> Any:
        """
        Serialize the value resolved by ``serialized_relation_value``: a weak
        reference to a dropped parent gives the key-only parent the relation
        restores (see ``Relation.get``). The placeholder of a required relation
        of a key-only model is serialized as ``None``, as ``model_dump`` leaves
        it out.
        """
        value = serialized_relation_value(
            model=self, field_name=field_name, value=value
        )
        if self.__pk_only__ and is_placeholder(model=value):
            return None
        try:
            with warnings.catch_warnings():
                warnings.filterwarnings(
                    "ignore", message="Pydantic serializer warnings"
                )
                return handler(value)
        except ValueError as exc:
            if not str(exc).startswith("Circular reference"):
                raise exc
            # Pydantic >= 2.13 dispatches the wrap serializer with
            # broader value types (e.g. QuerysetProxy for M2M reverse
            # accessors) where 2.12 unwrapped to Model first. Earlier
            # pydantic versions never reach this branch with a non-
            # Model value, so the None return is uncovered on the
            # 2.11 floor pinned in CI.
            if value is None or not hasattr(value, "ormar_config"):
                return None  # pragma: no cover
            return value.reference_dict()

    return serialize


class ModelMetaclass(pydantic._internal._model_construction.ModelMetaclass):
    def __new__(  # type: ignore # noqa: CCR001
        mcs: "ModelMetaclass",
        name: str,
        bases: Any,
        attrs: dict,
        __pydantic_generic_metadata__: Union[PydanticGenericMetadata, None] = None,
        __pydantic_reset_parent_namespace__: bool = True,
        _create_model_module: Union[str, None] = None,
        **kwargs,
    ) -> type:
        """
        Metaclass used by ormar Models that performs configuration
        and build of ormar Models.


        Sets pydantic configuration.
        Extract model_fields and convert them to pydantic FieldInfo,
        updates class namespace.

        Extracts settings and fields from parent classes.
        Fetches methods decorated with @computed_field decorator
        to expose them later in dict().

        Construct parent pydantic Metaclass/ Model.

        If class has ormar_config declared (so actual ormar Models) it also:

        * populate sqlalchemy columns, primary key and tables from model_fields
        * register reverse relationships on related models
        * exposes alias manager on each Model
        * creates QuerySet for each model and exposes it on a class
        * sets custom serializers for relation models

        :param name: name of current class
        :type name: str
        :param bases: base classes
        :type bases: tuple
        :param attrs: class namespace
        :type attrs: dict
        """
        merge_or_generate_pydantic_config(attrs=attrs, name=name)
        attrs["__name__"] = name
        attrs, model_fields = extract_annotations_and_default_vals(attrs)
        for base in reversed(bases):
            mod = base.__module__
            if mod.startswith("ormar.models.") or mod.startswith("pydantic."):
                continue
            attrs, model_fields = extract_from_parents_definition(
                base_class=base, curr_class=mcs, attrs=attrs, model_fields=model_fields
            )
        if "ormar_config" in attrs:
            model_fields = apply_not_null_defaults(
                attrs=attrs, model_fields=model_fields, model_name=name
            )
            attrs["model_config"]["ignored_types"] = (OrmarConfig,)
            attrs["model_config"]["from_attributes"] = True
            for field_name, field in model_fields.items():
                if field.is_relation:
                    decorator = field_serializer(
                        field_name, mode="wrap", check_fields=False
                    )(get_serializer(field_name=field_name))
                    attrs[f"serialize_{field_name}"] = decorator

        with building_schemas():
            new_model = super().__new__(
                mcs,  # type: ignore
                name,
                bases,
                attrs,
                __pydantic_generic_metadata__=__pydantic_generic_metadata__,
                __pydantic_reset_parent_namespace__=__pydantic_reset_parent_namespace__,
                _create_model_module=_create_model_module,
                **kwargs,
            )

        add_cached_properties(new_model)

        if hasattr(new_model, "ormar_config"):
            populate_default_options_values(new_model, model_fields)
            check_required_config_parameters(new_model)
            add_property_fields(new_model, attrs)
            register_signals(new_model=new_model)
            modify_schema_example(model=new_model)

            if new_model.ormar_config.proxy:
                wire_proxy_from_parent(new_model)
            elif not new_model.ormar_config.abstract:
                new_model = populate_config_tablename_columns_and_pk(name, new_model)
                populate_config_sqlalchemy_table_if_required(new_model.ormar_config)
                expand_reverse_relationships(new_model)
                for field_name, field in new_model.ormar_config.model_fields.items():
                    add_field_descriptor(
                        name=field_name, field=field, new_model=new_model
                    )

                for field_name in new_model.ormar_config.pk.fields:
                    if (
                        field_name not in attrs["__annotations__"]
                        and field_name not in new_model.model_fields
                    ):
                        new_model.model_fields[field_name] = (
                            FieldInfo.from_annotated_attribute(
                                Optional[int],  # type: ignore
                                None,
                            )
                        )
                new_model.pk = PkDescriptor(key=new_model.ormar_config.pk)

            if not (
                new_model.ormar_config.abstract
                or new_model.ormar_config.proxy
                or new_model.ormar_config.requires_ref_update
            ):
                # Pydantic >= 2.13 changed how TypeAdapter(Annotated[T,
                # FieldInfo(...)]) resolves nested schemas — it now uses
                # the cached child snapshot instead of walking the live
                # model. Reverse-relation fields added by
                # expand_reverse_relationships above become invisible
                # from nested dumps unless we invalidate the cached
                # schema. Mark incomplete so the next access (or the
                # FastAPI-style TypeAdapter wrapper) recompiles afresh
                # without the stale snapshot.
                new_model.__pydantic_complete__ = False  # type: ignore[attr-defined]

        return new_model

    @property
    def objects(cls: type["T"]) -> "QuerySet[T]":  # type: ignore
        if cls.ormar_config.requires_ref_update:
            raise ModelError(
                f"Model {cls.get_name()} has not updated "
                f"ForwardRefs. \nBefore using the model you "
                f"need to call update_forward_refs()."
            )
        return cls.ormar_config.queryset_class(model_cls=cls)

    def __getattr__(self, item: str) -> Any:
        """
        Returns FieldAccessors on access to model fields from a class,
        that way it can be used in python style filters and order_by.

        :param item: name of the field
        :type item: str
        :return: FieldAccessor for given field
        :rtype: FieldAccessor
        """
        # Ugly workaround for name shadowing warnings in pydantic
        frame = sys._getframe(1)
        file_name = Path(frame.f_code.co_filename)
        if (
            frame.f_code.co_name == "collect_model_fields"
            and file_name.name == "_fields.py"
            and file_name.parent.parent.name == "pydantic"
        ):
            raise AttributeError()
        if item == "pk":
            return key_accessor(
                source_model=cast(type["Model"], self),
                model=cast(type["Model"], self),
                prefix="",
            )
        if item in object.__getattribute__(self, "ormar_config").model_fields:
            field = self.ormar_config.model_fields.get(item)
            if field.is_relation:
                return FieldAccessor(
                    source_model=cast(type["Model"], self),
                    model=field.to,
                    access_chain=item,
                )
            return FieldAccessor(
                source_model=cast(type["Model"], self), field=field, access_chain=item
            )
        return object.__getattribute__(self, item)
