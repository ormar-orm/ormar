import copy
from typing import TYPE_CHECKING, Optional, Union, cast

import pydantic
from pydantic._internal._decorators import DecoratorInfos

from ormar.models.excludable import normalize_to_dict, resolve_flatten_map
from ormar.models.mixins.relation_mixin import RelationMixin  # noqa: I100, I202
from ormar.models.recursive_schema import RecursiveSchemaBuilder

if TYPE_CHECKING:  # pragma: no cover
    from ormar import Model
    from ormar.queryset.field_accessor import FieldAccessor


class PydanticMixin(RelationMixin):
    if TYPE_CHECKING:  # pragma: no cover
        __pydantic_decorators__: DecoratorInfos

    @classmethod
    def get_pydantic(
        cls,
        *,
        include: Union[set, dict, None] = None,
        exclude: Union[set, dict, None] = None,
        flatten_fields: Union[
            set, list, str, tuple, dict, "FieldAccessor", None
        ] = None,
        flatten_all: bool = False,
        max_depth: Optional[int] = None,
        omit_back_relations: Optional[bool] = None,
    ) -> type[pydantic.BaseModel]:
        """
        Returns a pydantic model out of ormar model.

        Converts also nested ormar models into pydantic models. Each related
        model is generated once as a named nested model and relations point to
        it, so cyclic relations give recursive models (``$ref`` in OpenAPI).
        Relation fields of nested models are optional, the root model keeps
        the required/optional rules of its own fields. Generated models are
        cached and their names do not depend on the order of calls
        (``Book``, ``Book_nested``, ``Book_depth2``, a selector hash suffix).

        Can be used to fully exclude certain fields in fastapi response and requests.

        Relations listed in ``flatten_fields`` (or all relations with
        ``flatten_all``) are represented by the related model's primary key
        (or a list of primary keys for many-to-many and reverse relations)
        instead of a nested pydantic model, matching the output of
        ``model_dump`` called with the same arguments.

        :param include: fields of own and nested models to include
        :type include: Union[set, dict, None]
        :param exclude: fields of own and nested models to exclude
        :type exclude: Union[set, dict, None]
        :param flatten_fields: relations to represent as their primary key
        :type flatten_fields: Union[set, list, str, tuple, dict, FieldAccessor, None]
        :param flatten_all: if True every relation is represented as its pk
        :type flatten_all: bool
        :param max_depth: number of relation levels to nest at most, None for
            no limit (cycles become recursive models)
        :type max_depth: Optional[int]
        :param omit_back_relations: leave the relation back to the parent out
            of nested models (one nested model per (model, relation) pair),
            None or False (the default) give one nested model per model
        :type omit_back_relations: Optional[bool]
        :raises QueryDefinitionError: on invalid flatten paths or when a
            flattened relation has sub-field include/exclude
        """
        flatten_map = resolve_flatten_map(
            model_cls=cast(type["Model"], cls),
            flatten_fields=flatten_fields,
            flatten_all=flatten_all,
        )
        if flatten_map is not None:
            flatten_map.check_vs_selector(normalize_to_dict(include), "include")
            flatten_map.check_vs_selector(normalize_to_dict(exclude), "exclude")

        return RecursiveSchemaBuilder(
            omit_back_relations=bool(omit_back_relations)
        ).build(
            model=cls,
            include=include,
            exclude=exclude,
            flatten_map=flatten_map,
            max_depth=max_depth,
        )

    @classmethod
    def copy_selected_validators_type(
        cls, model: type[pydantic.BaseModel], fields: list[str], validator_type: str
    ) -> None:
        """
        Copy field validators from ormar model to generated pydantic model.
        Used by ``RecursiveSchemaBuilder``, kept public for compatibility.

        :param model: pydantic model generated from the ormar model
        :type model: type[pydantic.BaseModel]
        :param fields: names of the fields of the generated model
        :type fields: list[str]
        :param validator_type: name of the validator group to copy
        :type validator_type: str
        """
        validators = getattr(cls.__pydantic_decorators__, validator_type)
        for name, decorator in validators.items():
            if any(field_name in decorator.info.fields for field_name in fields):
                copied_decorator = copy.deepcopy(decorator)
                copied_decorator.info.fields = [
                    field_name
                    for field_name in decorator.info.fields
                    if field_name in fields
                ]
                getattr(model.__pydantic_decorators__, validator_type)[name] = (
                    copied_decorator
                )
