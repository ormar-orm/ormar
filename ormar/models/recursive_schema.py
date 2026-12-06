"""
``get_pydantic()`` with named, reusable, recursive pydantic models.

A schema is built per variant of a model: the model itself (one nested model per
model, the default), or with the relation back to its parent left out
(``Book_without_author`` below ``Author.books`` with
``omit_back_relations=True``), plus the include/exclude/flatten selector still in
scope and the remaining depth. A relation points to the variant of its target by
a forward reference, so cycles become recursive models (``$ref`` in the JSON
schema) instead of a copy of the schema per path, and the number of models grows
with the models (or the (model, relation) pairs), not with the paths.

Names depend only on the variant, so the OpenAPI document does not depend on the
order of ``get_pydantic()`` calls::

    Book  # Book.get_pydantic()
    Book_nested  # Book below another model
    Book_depth2  # Book.get_pydantic(max_depth=2)
    Author_nested_depth1  # Author below it
    Book_1a2b3c  # Book.get_pydantic(include=...), hash of the selector
    Author_without_books  # omit_back_relations=True, below Book.author
"""

import copy
import hashlib
import sys
import types
from dataclasses import dataclass
from functools import partial
from typing import TYPE_CHECKING, Annotated, Any, ForwardRef, Optional, Union

import pydantic
from pydantic import BeforeValidator

from ormar.models.excludable import (
    FlattenMap,
    filter_not_excluded_fields,
    normalize_to_dict,
    skip_ellipsis,
)
from ormar.models.helpers.pydantic import extract_pk_value
from ormar.models.mixins.relation_mixin import RelationMixin
from ormar.models.relation_graph import RelationGraph

if TYPE_CHECKING:  # pragma: no cover
    from ormar.fields import ForeignKeyField
    from ormar.models.mixins.pydantic_mixin import PydanticMixin

# generated models live in one module, so their forward references resolve
# whenever pydantic builds them, also lazily long after ``get_pydantic``
SCHEMA_MODULE = types.ModuleType("ormar.generated_schemas")
sys.modules[SCHEMA_MODULE.__name__] = SCHEMA_MODULE
# building a schema walks the cycle of variants depth first in pydantic
BUILD_RECURSION_LIMIT = 20000


def canonical(value: Any) -> str:
    """
    Returns a text form of an include/exclude/flatten selector that does not
    depend on the order of sets and dicts, so equal selectors give equal
    variants and names in every process::

        canonical({"b": ..., "a": {"y", "x"}})  # -> "{a:{x:...,y:...},b:...}"

    :param value: selector in any accepted form
    :type value: Any
    :return: canonical text
    :rtype: str
    """
    if isinstance(value, FlattenMap):
        return f"{canonical(value.data)}|{value.flatten_all}"
    if isinstance(value, (set, frozenset, list, tuple)):
        value = dict.fromkeys(value, Ellipsis)
    if isinstance(value, dict):
        items = sorted((str(key), canonical(item)) for key, item in value.items())
        return "{" + ",".join(f"{key}:{item}" for key, item in items) + "}"
    return "..." if value is Ellipsis else str(value)


def dump_ormar_instance(cls: type, data: Any) -> Any:
    """
    Validates an ormar instance (e.g. returned from a FastAPI endpoint with a
    ``get_pydantic()`` response model) through its ``model_dump()``: the dump
    stops where a model is already on the path, while validating the loaded
    instances attribute by attribute would follow the relations back to the
    parent into a recursion error.

    :param cls: generated pydantic model
    :type cls: type
    :param data: input of the validation
    :type data: Any
    :return: dict of an ormar instance, other input unchanged
    :rtype: Any
    """
    if isinstance(data, RelationMixin) and isinstance(data, pydantic.BaseModel):
        return data.model_dump()
    return data


@dataclass(frozen=True)
class SchemaVariant:
    """
    Identifies one generated pydantic model.
    """

    model: type["PydanticMixin"]
    omitted_relation: Optional[str]
    include: str
    exclude: str
    flatten: str
    remaining_depth: Optional[int]
    nested: bool
    omit_back_relations: bool

    def name(self) -> str:
        """
        Returns the class name of the variant, built from the variant only.

        :return: class name
        :rtype: str
        """
        name = self.model.__name__
        if self.omitted_relation:
            name += f"_without_{self.omitted_relation}"
        elif self.omit_back_relations:
            name += "_without_back_relations"
        if self.nested:
            name += "_nested"
        if self.remaining_depth is not None:
            name += f"_depth{self.remaining_depth}"
        selector = (self.include, self.exclude, self.flatten)
        if selector != ("", "", ""):
            digest = hashlib.blake2s("|".join(selector).encode(), digest_size=3)
            name += f"_{digest.hexdigest()}"
        return name


class RecursiveSchemaBuilder:
    """
    Builds the pydantic models of ``get_pydantic()`` as recursive models::

        RecursiveSchemaBuilder().build(model=Author)  # -> Author model

    Generated models are kept per variant until the relation graph changes,
    and a variant keeps its class name when it is rebuilt.
    """

    built: dict[SchemaVariant, tuple[int, type[pydantic.BaseModel]]] = {}
    names: dict[SchemaVariant, str] = {}
    variants_by_name: dict[str, SchemaVariant] = {}

    def __init__(self, omit_back_relations: bool = False) -> None:
        """
        :param omit_back_relations: leave the relation back to the parent out
            of a nested model; False gives one nested model per model, with
            every relation optional
        :type omit_back_relations: bool
        """
        self.omit_back_relations = omit_back_relations
        self.in_progress: set[SchemaVariant] = set()
        self.created: list[type[pydantic.BaseModel]] = []

    def build(
        self,
        model: type["PydanticMixin"],
        include: Union[set, dict, None] = None,
        exclude: Union[set, dict, None] = None,
        flatten_map: Optional[FlattenMap] = None,
        max_depth: Optional[int] = None,
    ) -> type[pydantic.BaseModel]:
        """
        Returns the root pydantic model of a model, building every variant it
        needs that was not built before.

        :param model: ormar model to convert
        :type model: type[PydanticMixin]
        :param include: fields of own and nested models to include
        :type include: Union[set, dict, None]
        :param exclude: fields of own and nested models to exclude
        :type exclude: Union[set, dict, None]
        :param flatten_map: relations to represent as their primary key
        :type flatten_map: Optional[FlattenMap]
        :param max_depth: number of relation levels to nest at most
        :type max_depth: Optional[int]
        :return: pydantic model
        :rtype: type[pydantic.BaseModel]
        """
        root_name = self.variant_name(
            variant=self.variant(
                model=model,
                include=include,
                exclude=exclude,
                flatten_map=flatten_map,
                omitted_relation=None,
                remaining_depth=max_depth,
                nested=False,
            ),
            include=include,
            exclude=exclude,
            flatten_map=flatten_map,
        )
        root = getattr(SCHEMA_MODULE, root_name)
        # nested models are built right away too, so they can be introspected
        # (``model_fields``, ``model_computed_fields``) before first use
        pending = [root, *(schema for schema in self.created if schema is not root)]
        recursion_limit = sys.getrecursionlimit()
        sys.setrecursionlimit(max(recursion_limit, BUILD_RECURSION_LIMIT))
        try:
            for schema in pending:
                if not schema.__pydantic_complete__:
                    schema.model_rebuild(force=True)
        finally:
            sys.setrecursionlimit(recursion_limit)
        return root

    def variant(  # noqa: CFQ002
        self,
        model: type["PydanticMixin"],
        include: Union[set, dict, None],
        exclude: Union[set, dict, None],
        flatten_map: Optional[FlattenMap],
        omitted_relation: Optional[str],
        remaining_depth: Optional[int],
        nested: bool,
    ) -> SchemaVariant:
        """
        Returns the key of one generated model.

        :return: variant key
        :rtype: SchemaVariant
        """
        leaf = remaining_depth == 0
        return SchemaVariant(
            model=model,
            # without relations below it the omitted one makes no difference
            omitted_relation=omitted_relation if not leaf else None,
            include=canonical(include) if include else "",
            exclude=canonical(exclude) if exclude else "",
            flatten=canonical(flatten_map) if flatten_map else "",
            remaining_depth=remaining_depth,
            nested=nested,
            omit_back_relations=self.omit_back_relations and not leaf,
        )

    def variant_name(
        self,
        variant: SchemaVariant,
        include: Union[set, dict, None],
        exclude: Union[set, dict, None],
        flatten_map: Optional[FlattenMap],
    ) -> str:
        """
        Returns the class name of a variant, building the variant on first use
        and after the relation graph changed. A variant that is being built is
        referenced by its name only, which closes the cycle.

        :return: class name of the variant
        :rtype: str
        """
        name = self.unique_name(variant=variant)
        cached = self.built.get(variant)
        if variant in self.in_progress or (
            cached is not None and cached[0] == RelationGraph.version
        ):
            return name
        self.in_progress.add(variant)
        # a forward reference to a variant that is being rebuilt has to stay
        # unresolved until its new class is set: pydantic would resolve it to
        # the previous class right away, and every rebuild would nest the
        # schemas of all earlier ones
        SCHEMA_MODULE.__dict__.pop(name, None)
        created_model = self.create_model(
            variant=variant,
            name=name,
            include=normalize_to_dict(include),
            exclude=normalize_to_dict(exclude),
            flatten_map=flatten_map,
        )
        setattr(SCHEMA_MODULE, name, created_model)
        self.created.append(created_model)
        self.built[variant] = (RelationGraph.version, created_model)
        return name

    def unique_name(self, variant: SchemaVariant) -> str:
        """
        Returns the class name of a variant, the same for the life of the
        process. Two variants with the same name (models with the same class
        name in different modules) get a number suffix in the order they are
        first built.

        :param variant: variant to name
        :type variant: SchemaVariant
        :return: unique class name
        :rtype: str
        """
        name = self.names.get(variant)
        if name is not None:
            return name
        base_name = variant.name()
        name = base_name
        counter = 1
        while self.variants_by_name.setdefault(name, variant) != variant:
            counter += 1
            name = f"{base_name}_{counter}"
        self.names[variant] = name
        return name

    def create_model(
        self,
        variant: SchemaVariant,
        name: str,
        include: Optional[dict],
        exclude: Optional[dict],
        flatten_map: Optional[FlattenMap],
    ) -> type[pydantic.BaseModel]:
        """
        Creates the pydantic class of a variant with forward references to the
        variants of its relations.

        :return: pydantic model with a deferred build
        :rtype: type[pydantic.BaseModel]
        """
        model = variant.model
        fields_dict: dict[str, Any] = {}
        defaults: dict[str, Any] = {}
        field_order = list(model.ormar_config.model_fields.keys())
        names = filter_not_excluded_fields(
            fields=set(field_order), include=include, exclude=exclude
        )
        names.sort(key=field_order.index)
        for field_name in names:
            field = model.ormar_config.model_fields[field_name]
            if field.is_through or field.skip_field:
                continue
            if not field.is_relation:
                fields_dict[field_name] = self.non_relation_field_type(
                    model=model, name=field_name, defaults=defaults
                )
                continue
            target = self.relation_type(
                variant=variant,
                field=field,  # type: ignore[arg-type]
                include=include,
                exclude=exclude,
                flatten_map=flatten_map,
                defaults=defaults,
            )
            if target is not None:
                fields_dict[field_name] = target
        created = type(
            name,
            (pydantic.BaseModel,),
            {
                "__annotations__": fields_dict,
                "__module__": SCHEMA_MODULE.__name__,
                "model_config": pydantic.ConfigDict(defer_build=True),
                "dump_ormar_instance": pydantic.model_validator(mode="before")(
                    dump_ormar_instance
                ),
                **defaults,
            },
        )
        self.copy_computed_fields(
            model=model, schema=created, include=include, exclude=exclude
        )
        self.copy_field_validators(model=model, schema=created)
        return created

    @staticmethod
    def non_relation_field_type(
        model: type["PydanticMixin"], name: str, defaults: dict
    ) -> Any:
        """
        Returns the pydantic annotation of a non relation field and registers
        its default value in the defaults of the generated pydantic model.

        :param model: ormar model of the field
        :type model: type[PydanticMixin]
        :param name: name of the field
        :type name: str
        :param defaults: default values of the generated pydantic model
        :type defaults: dict
        :return: pydantic annotation of the field
        :rtype: Any
        """
        field = model.ormar_config.model_fields[name]
        defaults[name] = model.model_fields[name].default  # type: ignore
        target = field.__type__
        return Optional[target] if field.nullable else target

    @staticmethod
    def flattened_relation_type(field: "ForeignKeyField") -> Any:
        """
        Returns the pydantic type of one related item of a flattened relation:
        the related model's pk type with a before-validator that reduces nested
        dicts and model instances to their pk value.

        :param field: ormar relation field
        :type field: ForeignKeyField
        :return: annotated pk type
        :rtype: Any
        """
        return Annotated[
            field.flat_value_type(),  # type: ignore
            BeforeValidator(partial(extract_pk_value, fields=field.flat_fields())),
        ]

    @staticmethod
    def copy_computed_fields(
        model: type["PydanticMixin"],
        schema: type[pydantic.BaseModel],
        include: Optional[dict],
        exclude: Optional[dict],
    ) -> None:
        """
        Copy ``@pydantic.computed_field`` decorated methods from the ormar model
        onto the generated pydantic model so they are exposed in the schema and
        serialization output. Computed fields are filtered with the same
        include/exclude rules as regular fields.

        :param model: ormar model the schema is generated from
        :type model: type[PydanticMixin]
        :param schema: pydantic model generated from the ormar model
        :type schema: type[pydantic.BaseModel]
        :param include: fields of own and nested models to include
        :type include: Optional[dict]
        :param exclude: fields of own and nested models to exclude
        :type exclude: Optional[dict]
        """
        computed_fields = model.__pydantic_decorators__.computed_fields
        if not computed_fields:
            return
        names_to_copy = filter_not_excluded_fields(
            fields=set(computed_fields.keys()),
            include=include,
            exclude=exclude,
        )
        for name in names_to_copy:
            decorator = computed_fields[name]
            setattr(schema, name, decorator.info.wrapped_property)
            schema.__pydantic_decorators__.computed_fields[name] = copy.copy(decorator)

    @staticmethod
    def copy_field_validators(
        model: type["PydanticMixin"], schema: type[pydantic.BaseModel]
    ) -> None:
        """
        Copy field validators from ormar model to generated pydantic model.
        The model is rebuilt later, when its forward references are resolved.

        :param model: ormar model the schema is generated from
        :type model: type[PydanticMixin]
        :param schema: pydantic model generated from the ormar model
        :type schema: type[pydantic.BaseModel]
        """
        field_names = list(schema.model_fields.keys())
        model.copy_selected_validators_type(
            model=schema, fields=field_names, validator_type="field_validators"
        )
        model.copy_selected_validators_type(
            model=schema, fields=field_names, validator_type="validators"
        )
        schema.__pydantic_decorators__.root_validators.update(
            copy.deepcopy(model.__pydantic_decorators__.root_validators)
        )
        schema.__pydantic_decorators__.model_validators.update(
            copy.deepcopy(model.__pydantic_decorators__.model_validators)
        )

    def relation_type(  # noqa: CFQ002
        self,
        variant: SchemaVariant,
        field: "ForeignKeyField",
        include: Optional[dict],
        exclude: Optional[dict],
        flatten_map: Optional[FlattenMap],
        defaults: dict,
    ) -> Any:
        """
        Returns the annotation of a relation field: the pk type of a flattened
        relation or a forward reference to the variant of the target, left out
        for the relation back to the parent and beyond ``max_depth``. A list
        for multi and reverse relations. Optional with a ``None`` default when
        the relation is nullable or the model is nested, flattened or not, as
        a dump leaves out a relation whose target model is already on the path.

        :return: annotation or None when the relation is left out
        :rtype: Any
        """
        name = field.name
        if name == variant.omitted_relation or variant.remaining_depth == 0:
            return None
        if field.has_unresolved_forward_refs():
            return None
        target: Any
        if flatten_map is not None and flatten_map.is_field_flattened(name):
            target = self.flattened_relation_type(field=field)
        else:
            target = ForwardRef(
                self.nested_variant_name(
                    variant=variant,
                    field=field,
                    include=include,
                    exclude=exclude,
                    flatten_map=flatten_map,
                )
            )
        if field.kind.many:
            target = list[target]  # type: ignore[valid-type]
        if field.nullable or variant.nested:
            defaults[name] = None
            target = Optional[target]
        return target

    def nested_variant_name(
        self,
        variant: SchemaVariant,
        field: "ForeignKeyField",
        include: Optional[dict],
        exclude: Optional[dict],
        flatten_map: Optional[FlattenMap],
    ) -> str:
        """
        Returns the class name of the variant of a relation's target below the
        given variant, building it on first use.

        :return: class name of the nested variant
        :rtype: str
        """
        name = field.name
        nested_include = skip_ellipsis(include, name)
        nested_exclude = skip_ellipsis(exclude, name)
        nested_flatten = flatten_map.descend(name) if flatten_map else None
        return self.variant_name(
            variant=self.variant(
                model=field.to,
                include=nested_include,
                exclude=nested_exclude,
                flatten_map=nested_flatten,
                omitted_relation=(
                    field.get_related_name() if self.omit_back_relations else None
                ),
                remaining_depth=(
                    variant.remaining_depth - 1
                    if variant.remaining_depth is not None
                    else None
                ),
                nested=True,
            ),
            include=nested_include,
            exclude=nested_exclude,
            flatten_map=nested_flatten,
        )
