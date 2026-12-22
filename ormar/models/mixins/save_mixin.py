import base64
from typing import (
    TYPE_CHECKING,
    Any,
    Collection,
    NamedTuple,
    Optional,
    TypeGuard,
    Union,
    cast,
)

from pydantic.plugin._schema_validator import (
    PluggableSchemaValidator,
    create_schema_validator,
)
from pydantic_core import CoreSchema, SchemaValidator

import ormar  # noqa: I100, I202
from ormar.exceptions import ModelPersistenceError, QueryDefinitionError
from ormar.fields.parsers import encode_json
from ormar.models.excludable import skip_ellipsis
from ormar.models.mixins import AliasMixin
from ormar.models.mixins.relation_mixin import RelationMixin

if TYPE_CHECKING:  # pragma: no cover
    from ormar import BaseField, ForeignKeyField, Model


class SaveLayout(NamedTuple):
    """
    Fields of a model the preparation of each saved row looks at, computed
    once per class (``SavePrepareMixin.save_layout``).

    :ivar default_fields: ``(name, field)`` of the fields with a python default
    :ivar server_default_fields: names of the fields with a server default
    :ivar base64_fields: names of the bytes fields represented as base64 str
    :ivar column_relations: names of the relations stored in columns of the
        model (foreign keys)
    :ivar columnless_relations: names of the relations without a column of
        the model (reverse and many to many relations)
    """

    default_fields: tuple[tuple[str, "BaseField"], ...]
    server_default_fields: tuple[str, ...]
    base64_fields: frozenset[str]
    column_relations: tuple[str, ...]
    columnless_relations: tuple[str, ...]


class SavePrepareMixin(RelationMixin, AliasMixin):
    """
    Used to prepare models to be saved in database
    """

    if TYPE_CHECKING:  # pragma: nocover
        _json_fields: set[str]
        _bytes_fields: set[str]
        _onupdate_fields: set[str]
        _save_layout: Optional[SaveLayout]
        __pydantic_core_schema__: CoreSchema
        __ormar_fields_validators__: Optional[
            dict[str, Union[SchemaValidator, PluggableSchemaValidator]]
        ]
        __ormar_dict_row_fields__: Optional[tuple[frozenset[str], tuple[str, ...]]]

    @classmethod
    def prepare_model_to_save(cls, new_kwargs: dict) -> dict:
        """
        Combines all preparation methods before saving.
        Removes primary key for if it's nullable or autoincrement pk field,
        and it's set to None.
        Substitute related models with their primary key values as fk column.
        Populates the default values for field with default set and no value.
        Translate columns into aliases (db names).

        :param new_kwargs: dictionary of model that is about to be saved
        :type new_kwargs: dict[str, str]
        :return: dictionary of model that is about to be saved
        :rtype: dict[str, str]
        """
        new_kwargs = cls._remove_pk_from_kwargs(new_kwargs)
        new_kwargs = cls._remove_not_ormar_fields(new_kwargs)
        new_kwargs = cls.substitute_models_with_pks(new_kwargs)
        return cls._prepare_column_values(new_kwargs=new_kwargs)

    @classmethod
    def prepare_dict_to_save(cls, values: dict) -> dict:
        """
        Validates a row passed to ``bulk_create`` as a dictionary of field names
        and returns it by column name, like ``prepare_model_to_save`` returns
        the row of a model, without building the model.

        The values are validated by their field validators and stored as they
        convert them (``update()`` keeps the passed values), foreign keys take
        the related model, a
        dictionary with its pk or the pk itself, and missing fields get their
        defaults. Model validators are not run::

            Book.prepare_dict_to_save(values={"title": "t", "author": 1})
            # -> {"title": "t", "author": 1, "year": None}

        :raises QueryDefinitionError: for a field the model does not store in
            its table (unknown, reverse or many to many relation)
        :raises ModelPersistenceError: for a missing required field or primary
            key part
        :raises ValidationError: for a value its field rejects
        :param values: values of the row by field name
        :type values: dict
        :return: values of the row by column name
        :rtype: dict
        """
        stored_fields, required_fields = cls._dict_row_fields()
        unknown = [name for name in values if name not in stored_fields]
        if unknown:
            raise QueryDefinitionError(
                f"bulk_create rows name fields {cls.__name__} does not store in "
                f"its table: {unknown}"
            )
        missing = [name for name in required_fields if name not in values]
        if missing:
            raise ModelPersistenceError(
                f"bulk_create rows miss required fields of {cls.__name__}: {missing}"
            )
        new_kwargs = cls.validate_update_values(values, use_validated=True)
        new_kwargs = cls._remove_pk_from_kwargs(new_kwargs)
        row = cls._prepare_column_values(new_kwargs=new_kwargs)
        cls._verify_key_parts_set(row=row)
        return row

    @classmethod
    def _dict_row_fields(cls) -> tuple[frozenset[str], tuple[str, ...]]:
        """
        Returns the names of the fields a ``bulk_create`` dictionary row may
        set (fields stored in the model's own table) and of the required ones
        among them, computed once per class.

        :return: names of the stored fields and of the required fields
        :rtype: tuple[frozenset[str], tuple[str, ...]]
        """
        if cls.__ormar_dict_row_fields__ is not None:
            return cls.__ormar_dict_row_fields__
        stored_fields = frozenset(
            (cls.extract_db_own_fields() - cls.extract_through_names())
            | cls._extract_db_related_names()
        )
        required_fields = tuple(
            name
            for name, info in cls.model_fields.items()  # type: ignore[attr-defined]
            if name in stored_fields and info.is_required()
        )
        cls.__ormar_dict_row_fields__ = (stored_fields, required_fields)
        return cls.__ormar_dict_row_fields__

    @classmethod
    def _prepare_column_values(cls, new_kwargs: dict) -> dict:
        """
        Populates the default values of a row about to be inserted, converts
        bytes represented as strings back and translates field names into
        column names.

        :param new_kwargs: values of the row by field name
        :type new_kwargs: dict
        :return: values of the row by column name
        :rtype: dict
        """
        new_kwargs = cls.populate_default_values(new_kwargs)
        new_kwargs = cls.reconvert_str_to_bytes(new_kwargs)
        return cls.translate_columns_to_aliases(new_kwargs)

    @classmethod
    def prepare_model_to_update(cls, new_kwargs: dict) -> dict:
        """
        Combines all preparation methods before updating.
        :param new_kwargs: dictionary of model that is about to be saved
        :type new_kwargs: dict[str, str]
        :return: dictionary of model that is about to be updated
        :rtype: dict[str, str]
        """
        new_kwargs = cls.substitute_models_with_pks(new_kwargs)
        new_kwargs = cls.reconvert_str_to_bytes(new_kwargs)
        new_kwargs = cls.translate_columns_to_aliases(new_kwargs)
        return new_kwargs

    @classmethod
    def _verify_key_parts_set(cls, row: dict[str, Any]) -> None:
        """
        Checks that every primary key column the database does not generate
        is set before an insert.

        :raises ModelPersistenceError: if a key part is missing
        :param row: values about to be inserted, by column name
        :type row: dict[str, Any]
        """
        key = cls.ormar_config.pk
        if key.autoincrement:
            return
        model_fields = cls.ormar_config.model_fields
        missing: list[str] = []
        for column in key.column_aliases():
            owners = [
                name
                for name in cls.get_field_names_of_column(column=column)
                if name in key.fields
            ]
            if row.get(column) is None and all(
                model_fields[name].server_default is None for name in owners
            ):
                missing.extend(name for name in owners if name not in missing)
        if missing:
            raise ModelPersistenceError(
                f"{cls.__name__} primary key parts must be set before saving: {missing}"
            )

    @classmethod
    def _remove_not_ormar_fields(cls, new_kwargs: dict) -> dict:
        """
        Removes primary key for if it's nullable or autoincrement pk field,
        and it's set to None.

        :param new_kwargs: dictionary of model that is about to be saved
        :type new_kwargs: dict[str, str]
        :return: dictionary of model that is about to be saved
        :rtype: dict[str, str]
        """
        try:
            ormar_fields = cls._ormar_fields_set  # type: ignore[attr-defined]
        except AttributeError:
            ormar_fields = set(cls.ormar_config.model_fields.keys())
            cls._ormar_fields_set = ormar_fields  # type: ignore[attr-defined]
        new_kwargs = {k: v for k, v in new_kwargs.items() if k in ormar_fields}
        return new_kwargs

    @classmethod
    def _remove_pk_from_kwargs(cls, new_kwargs: dict) -> dict:
        """
        Removes primary key for if it's nullable or autoincrement pk field,
        and it's set to None.

        :param new_kwargs: dictionary of model that is about to be saved
        :type new_kwargs: dict[str, str]
        :return: dictionary of model that is about to be saved
        :rtype: dict[str, str]
        """
        for field_name in cls.ormar_config.pk.fields:
            field = cls.ormar_config.model_fields[field_name]
            if new_kwargs.get(field_name, ormar.Undefined) is None and (
                field.nullable or cls.ormar_config.pk.autoincrement
            ):
                del new_kwargs[field_name]
        return new_kwargs

    @classmethod
    def substitute_models_with_pks(cls, model_dict: dict) -> dict:  # noqa  CCR001
        """
        Receives dictionary of model that is about to be saved and changes all related
        models that are stored as foreign keys to their fk value.

        The values of all foreign keys are collected first and merged into the
        dictionary afterwards (see ``merge_relation_values``), so columns the
        foreign keys share get the same result whatever order they come in.

        :param model_dict: dictionary of model that is about to be saved
        :type model_dict: dict
        :return: dictionary of model that is about to be saved
        :rtype: dict
        """
        if not cls.extract_related_names():
            return model_dict
        layout = cls.save_layout()
        # reverse and many to many relations have no column, like in save()
        for field in layout.columnless_relations:
            model_dict.pop(field, None)
        model_fields = cls.ormar_config.model_fields
        relation_values: dict[str, dict[str, Any]] = {}
        for field in layout.column_relations:
            target_field = cast("ForeignKeyField", model_fields[field])
            field_value = model_dict.get(field, None)
            if field_value is None and field in model_dict:
                # a missing foreign key sets all its columns to None (a column
                # it shares with other fields keeps their value)
                relation_values[field] = target_field.link.values_for(related=None)
            elif field_value is not None:
                if isinstance(field_value, ormar.Model):  # pragma: no cover
                    values = target_field.link.values_for(related=field_value)
                    if None in values.values():
                        raise ModelPersistenceError(
                            f"You cannot save {field_value.get_name()} "
                            f"model without pk set!"
                        )
                    relation_values[field] = values
                elif isinstance(field_value, dict) and field_value:
                    relation_values[field] = target_field.link.values_for(
                        related=field_value
                    )
                else:
                    model_dict.pop(field, None)
        cls.merge_relation_values(target=model_dict, relation_values=relation_values)
        return model_dict

    @classmethod
    def reconvert_str_to_bytes(cls, model_dict: dict) -> dict:
        """
        Receives dictionary of model that is about to be saved and changes
        all bytes fields that are represented as strings back into bytes.

        :param model_dict: dictionary of model that is about to be saved
        :type model_dict: dict
        :return: dictionary of model that is about to be saved
        :rtype: dict
        """
        if not cls._bytes_fields:
            return model_dict
        base64_fields = cls.save_layout().base64_fields
        for key in cls._bytes_fields:
            value = model_dict.get(key)
            if isinstance(value, str):
                model_dict[key] = (
                    base64.b64decode(value)
                    if key in base64_fields
                    else value.encode("utf-8")
                )
        return model_dict

    @classmethod
    def dump_all_json_fields_to_str(cls, model_dict: dict) -> dict:
        """
        Receives dictionary of model that is about to be saved and changes
        all json fields into strings

        :param model_dict: dictionary of model that is about to be saved
        :type model_dict: dict
        :return: dictionary of model that is about to be saved
        :rtype: dict
        """
        for key, value in model_dict.items():
            if key in cls._json_fields:
                model_dict[key] = encode_json(value)
        return model_dict

    @classmethod
    def serialize_nested_models_json_fields(
        cls, kwargs: dict
    ) -> list[tuple["Model", dict[str, Any]]]:
        """
        Serializes JSON fields of related model instances passed in kwargs to
        strings, as pydantic validation of the model validates them again
        against their JSON fields, which only accept strings.

        The related models keep the serialized values only for the validation:
        the decoded values are returned, so they can be restored with
        ``restore_nested_models_json_fields`` afterwards.

        :param kwargs: dictionary of keyword arguments
        :type kwargs: dict
        :return: related models with their decoded JSON field values
        :rtype: list[tuple[Model, dict[str, Any]]]
        """
        decoded = []
        for value in kwargs.values():
            # getattr first, as isinstance on pydantic model metaclass is slow
            json_fields = getattr(value, "_json_fields", None)
            if json_fields and isinstance(value, ormar.Model):
                values = value.__dict__
                decoded.append(
                    (
                        value,
                        {name: values[name] for name in json_fields if name in values},
                    )
                )
                value.dump_all_json_fields_to_str(values)
        return decoded

    @staticmethod
    def restore_nested_models_json_fields(
        decoded: list[tuple["Model", dict[str, Any]]],
    ) -> None:
        """
        Restores decoded JSON field values of related models serialized by
        ``serialize_nested_models_json_fields``.

        :param decoded: related models with their decoded JSON field values
        :type decoded: list[tuple[Model, dict[str, Any]]]
        """
        for model, values in decoded:
            model.__dict__.update(values)

    @classmethod
    def save_layout(cls) -> SaveLayout:
        """
        Returns the fields the preparation of each saved row looks at,
        computed once per class and kept in the class' own ``__dict__``, so a
        model inheriting the fields builds its own layout. Dropped with the
        column caches (``reset_column_caches``) and the relation caches
        (``reset_relation_caches``), when the fields of the model change::

            Book.save_layout().server_default_fields  # -> ("created",)

        :return: fields with defaults and bytes fields stored as base64
        :rtype: SaveLayout
        """
        layout = cls.__dict__.get("_save_layout")
        if layout is None:
            model_fields = cls.ormar_config.model_fields
            layout = SaveLayout(
                default_fields=tuple(
                    (field_name, field)
                    for field_name, field in model_fields.items()
                    if field.has_default(use_server=False)
                ),
                server_default_fields=tuple(
                    field_name
                    for field_name, field in model_fields.items()
                    if field.server_default is not None
                ),
                base64_fields=frozenset(
                    field_name
                    for field_name, field in model_fields.items()
                    if field.represent_as_base64_str
                ),
                column_relations=tuple(
                    field_name
                    for field_name in cls.extract_ordered_related_names()
                    if model_fields[field_name].kind.holds_columns
                ),
                columnless_relations=tuple(
                    field_name
                    for field_name in cls.extract_ordered_related_names()
                    if not model_fields[field_name].kind.holds_columns
                ),
            )
            type.__setattr__(cls, "_save_layout", layout)
        return cast(SaveLayout, layout)

    @classmethod
    def populate_default_values(cls, new_kwargs: dict) -> dict:
        """
        Receives dictionary of model that is about to be saved and populates the default
        value on the fields that have the default value set, but no actual value was
        passed by the user.

        :param new_kwargs: dictionary of model that is about to be saved
        :type new_kwargs: dict
        :return: dictionary of model that is about to be saved
        :rtype: dict
        """
        layout = cls.save_layout()
        for field_name, field in layout.default_fields:
            if field_name not in new_kwargs:
                new_kwargs[field_name] = field.get_default()
        # clear fields with server_default set as None
        for field_name in layout.server_default_fields:
            if new_kwargs.get(field_name) is None:
                new_kwargs.pop(field_name, None)
        return new_kwargs

    @classmethod
    def populate_onupdate_value(
        cls, new_kwargs: dict, explicit_fields: Optional[set[str]] = None
    ) -> dict:
        """
        Populates on_update values for fields that have on_update configured
        and were not provided explicitly.

        If ``explicit_fields`` is omitted the keys of ``new_kwargs`` are
        treated as explicitly provided. Callers pass the set explicitly when
        ``new_kwargs`` is a full ``model_dump`` (e.g. ``bulk_update``) so that
        fields the user actually mutated can be distinguished from values that
        are just present by virtue of the dump.

        :param new_kwargs: dictionary of values about to be used for the update
        :type new_kwargs: dict
        :param explicit_fields: fields that should be considered user-provided
        :type explicit_fields: Optional[set[str]]
        :return: new_kwargs with on_update values populated
        :rtype: dict
        """
        if explicit_fields is None:
            explicit_fields = set(new_kwargs.keys())
        for field_name in cls._onupdate_fields - explicit_fields:
            field = cls.ormar_config.model_fields[field_name]
            new_kwargs[field_name] = field.get_on_update()
        return new_kwargs

    @classmethod
    def validate_update_values(
        cls, new_kwargs: dict, use_validated: bool = False
    ) -> dict:
        """
        Receives dictionary of values about to be set by a queryset update,
        validates them and converts them into column values, the same way
        initializing a model would:

        * foreign keys accept the related model, a dictionary with its pk or the
          pk itself and are replaced with the validated pk value
        * json fields accept a json string or a value to be dumped and are
          replaced with the parsed value
        * other fields are validated with their own validators, and keep the
          passed value unless ``use_validated`` is set (bytes fields always keep
          it, ``reconvert_str_to_bytes`` converts them)

        :param new_kwargs: dictionary of values about to be used for the update
        :type new_kwargs: dict
        :param use_validated: replace other values with the validated ones,
            as a model holds them (``bulk_create`` dictionary rows)
        :type use_validated: bool
        :return: dictionary of column values about to be used for the update
        :rtype: dict
        """
        validators = cls._build_individual_schema_validator()
        foreign_keys = cls._extract_db_related_names()
        validated: dict = {}
        related_values: dict[str, dict[str, Any]] = {}
        for key, value in new_kwargs.items():
            if key in foreign_keys:
                related_values[key] = cls._related_values_for_update(
                    field_name=key, value=value
                )
            elif key in cls._json_fields:
                validated[key] = validators[key].validate_python(encode_json(value))
            else:
                converted = (
                    validators[key].validate_python(value)
                    if key in validators
                    else value
                )
                # bytes are converted by ``reconvert_str_to_bytes``, the validator
                # of a base64 field does not decode it
                validated[key] = (
                    converted
                    if use_validated and key not in cls._bytes_fields
                    else value
                )
        cls.merge_relation_values(target=validated, relation_values=related_values)
        return validated

    @classmethod
    def _related_values_for_update(cls, field_name: str, value: Any) -> dict:
        """
        Returns the validated pk value of a related model passed to a queryset
        update as a model, a dictionary with its pk or the pk itself.

        :param field_name: name of the foreign key field
        :type field_name: str
        :param value: related model, dictionary or pk value (None clears it)
        :type value: Any
        :raises ModelPersistenceError: if the related model has no pk set
        :return: pk value of the related model
        :rtype: Any
        """
        field = cast("ForeignKeyField", cls.ormar_config.model_fields[field_name])
        target = field.to
        is_model = isinstance(value, ormar.Model)
        values = field.link.values_for(related=value)
        if is_model and None in values.values():
            raise ModelPersistenceError(
                f"You cannot update {field_name} with {target.get_name()} "
                f"model without pk set!"
            )
        parts = tuple(values.values())
        if len(parts) > 1 and None in parts and any(part is not None for part in parts):
            raise QueryDefinitionError(
                f"{field_name} needs a value for each of its columns "
                f"{list(values)} (or None), got {value!r}."
            )
        if len(values) == 1:
            ((key, single),) = values.items()
            if single is not None:
                validators = target._build_individual_schema_validator()
                values[key] = validators[field.target_fields()[0]].validate_python(
                    single
                )
        return values

    @classmethod
    def _build_individual_schema_validator(cls) -> Any:
        if cls.__ormar_fields_validators__ is not None:
            return cls.__ormar_fields_validators__
        field_validators = {}
        for key, field in cls._extract_pydantic_fields().items():
            if cls.__pydantic_core_schema__["type"] == "definitions":
                schema = {
                    "type": "definitions",
                    "schema": field["schema"],
                    "definitions": cls.__pydantic_core_schema__["definitions"],
                }
            else:
                schema = field["schema"]
            field_validators[key] = create_schema_validator(
                schema, cls, cls.__module__, cls.__qualname__, "BaseModel"
            )
        cls.__ormar_fields_validators__ = field_validators
        return cls.__ormar_fields_validators__

    @classmethod
    def _extract_pydantic_fields(cls) -> Any:
        if cls.__pydantic_core_schema__["type"] == "model":
            return cls.__pydantic_core_schema__["schema"]["fields"]
        elif cls.__pydantic_core_schema__["type"] == "definitions":
            main_schema = cls.__pydantic_core_schema__["schema"]
            if "schema_ref" in main_schema:  # pragma: no cover
                reference_id = main_schema["schema_ref"]
                return next(
                    ref
                    for ref in cls.__pydantic_core_schema__["definitions"]
                    if ref["ref"] == reference_id
                )["schema"]["fields"]
            return main_schema["schema"]["fields"]

    @staticmethod
    def _saves_related_instance(instance: "Model", save_all: bool) -> bool:
        """
        Tells if ``save_related()`` writes the row of a related model: one not
        saved yet or without a key, or any under ``save_all=True``. A key-only
        model (given by its key or a dict with it) is never written.

        Example::

            category = await Category.objects.get(id=1)
            SavePrepareMixin._saves_related_instance(category, save_all=False)
            # -> False
            SavePrepareMixin._saves_related_instance(category, save_all=True)
            # -> True
            key_only = Post(categories=[1]).categories[0]
            SavePrepareMixin._saves_related_instance(key_only, save_all=True)
            # -> False

        :param instance: related model reached by ``save_related()``
        :type instance: Model
        :param save_all: flag if all models should be saved or only not saved ones
        :type save_all: bool
        :return: True if the row of ``instance`` is written
        :rtype: bool
        """
        if instance.__pk_only__:
            return False
        return save_all or not instance.pk or not instance.saved

    @staticmethod
    def _links_through_row(
        relation_field: Optional["ForeignKeyField"],
        instance: "Model",
        saves_instance: bool,
    ) -> TypeGuard["ForeignKeyField"]:
        """
        Tells if ``save_related()`` writes the through model row linking a many
        to many child: a child it writes, or a key-only child, which it links
        without writing the child itself.

        Example::

            key_only = Post(categories=[1]).categories[0]
            field = Post.ormar_config.model_fields["categories"]
            SavePrepareMixin._links_through_row(field, key_only, False)  # -> True
            category = await Category.objects.get(id=1)
            SavePrepareMixin._links_through_row(field, category, False)  # -> False
            author_field = Post.ormar_config.model_fields["author"]
            SavePrepareMixin._links_through_row(author_field, category, True)
            # -> False, not a many to many relation

        :param relation_field: field of the relation leading to ``instance``
        :type relation_field: Optional[ForeignKeyField]
        :param instance: related model reached by ``save_related()``
        :type instance: Model
        :param saves_instance: flag if the row of ``instance`` is written
        :type saves_instance: bool
        :return: True if the through model row is written, which also tells
            type checkers that ``relation_field`` is set
        :rtype: TypeGuard[ForeignKeyField]
        """
        if relation_field is None or not relation_field.is_multi:
            return False
        return saves_instance or instance.__pk_only__

    @staticmethod
    async def _upsert_model(
        instance: "Model",
        save_all: bool,
        previous_model: Optional["Model"],
        relation_field: Optional["ForeignKeyField"],
        update_count: int,
    ) -> int:
        """
        Method updates given instance if:

        * instance is not saved or
        * instance have no pk or
        * save_all=True flag is set

        and instance is not __pk_only__.

        If relation leading to instance is a ManyToMany also the through model is
        saved, also for a key-only instance (given by its key or a dict with
        it), which is linked with the through values it carries or the through
        model defaults; the key-only instance itself is never written.
        Called by ``save_related`` for every related model it walks.

        Example::

            post = Post(id=1, title="t", tags=[{"id": 1, "posttag": {"sort": 7}}, 2])
            await post.save()
            await post.save_related(save_all=True)  # -> 3
            # Tags 1 and 2 are key-only, so they are not written (names stay),
            # but PostTag rows link them: tag 1 with sort=7, tag 2 with defaults
            await post.save_related()  # -> 0, both rows hold their values

        :param instance: current model to upsert
        :type instance: Model
        :param save_all: flag if all models should be saved or only not saved ones
        :type save_all: bool
        :param relation_field: field with relation
        :type relation_field: Optional[ForeignKeyField]
        :param previous_model: previous model from which method came
        :type previous_model: Model
        :param update_count: no of updated models
        :type update_count: int
        :return: no of updated models; a key-only instance counts when its
            through row is inserted or its values change
        :rtype: int
        """
        saves_instance = instance._saves_related_instance(instance, save_all)
        if saves_instance and not instance.ormar_config.view:
            await instance.upsert(__force_save__=True)
        linked = False
        if instance._links_through_row(relation_field, instance, saves_instance):
            linked = await instance._upsert_through_model(
                instance=instance,
                relation_field=relation_field,
                previous_model=cast("Model", previous_model),
            )
        return update_count + int(saves_instance or linked)

    @staticmethod
    async def _upsert_through_model(
        instance: "Model", previous_model: "Model", relation_field: "ForeignKeyField"
    ) -> bool:
        """
        Writes the through model row linking ``instance`` to ``previous_model``
        in a many to many relation, with the through values the instance
        carries, unless the row exists and holds those values already.

        Example::

            post = await Post(title="t", tags=[{"id": 1}]).save()
            await Post._upsert_through_model(
                instance=post.tags[0], previous_model=post, relation_field=field
            )  # -> True, PostTag(post=post.id, tag=1) inserted
            await Post._upsert_through_model(...)  # -> False, nothing to write

        :param instance: current model to upsert
        :type instance: Model
        :param relation_field: field with relation
        :type relation_field: Optional[ForeignKeyField]
        :param previous_model: previous model from which method came
        :type previous_model: Model
        :return: whether the through row was written
        :rtype: bool
        """
        items = getattr(previous_model, relation_field.name)
        return await items.queryset_proxy.link_through_instance(
            child=instance, **items.through_values(item=instance)
        )

    async def _update_relation_list(
        self,
        fields_list: Collection["ForeignKeyField"],
        follow: bool,
        save_all: bool,
        relation_map: dict,
        update_count: int,
    ) -> int:
        """
        Internal method used in save_related to follow deeper from
        related models and update numbers of updated related instances.

        :type save_all: flag if all models should be saved
        :type save_all: bool
        :param fields_list: list of ormar fields to follow and save
        :type fields_list: Collection["ForeignKeyField"]
        :param relation_map: map of relations to follow
        :type relation_map: dict
        :param follow: flag to trigger deep save -
        by default only directly related models are saved
        with follow=True also related models of related models are saved
        :type follow: bool
        :param update_count: internal parameter for recursive calls -
        number of updated instances
        :type update_count: int
        :return: tuple of update count and visited
        :rtype: int
        """
        for field in fields_list:
            values = self._get_field_values(name=field.name)
            for value in values:
                if follow:
                    update_count = await value.save_related(
                        follow=follow,
                        save_all=save_all,
                        relation_map=skip_ellipsis(
                            relation_map, field.name, default={}
                        ),
                        update_count=update_count,
                        previous_model=self,
                        relation_field=field,
                    )
                else:
                    update_count = await value._upsert_model(
                        instance=value,
                        save_all=save_all,
                        previous_model=self,
                        relation_field=field,
                        update_count=update_count,
                    )
        return update_count

    def _get_field_values(self, name: str) -> list:
        """
        Extract field values and ensures it is a list.

        :param name: name of the field
        :type name: str
        :return: list of values
        :rtype: list
        """
        values = getattr(self, name) or []
        if not isinstance(values, list):
            values = [values]
        return values
