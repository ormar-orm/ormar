import base64
import builtins
import contextlib
import copy
import sys
from dataclasses import dataclass
from typing import (
    TYPE_CHECKING,
    AbstractSet,
    Any,
    Callable,
    Generator,
    Hashable,
    Iterable,
    Literal,
    Mapping,
    MutableSequence,
    Optional,
    TypedDict,
    TypeVar,
    Union,
    cast,
)

import pydantic
import typing_extensions
from pydantic._internal._model_construction import init_private_attributes
from pydantic_core import CoreSchema, PydanticUndefined, to_jsonable_python

import ormar  # noqa I100
from ormar.exceptions import (
    ModelError,
    ModelPersistenceError,
    QueryDefinitionError,
    ReadOnlyModelError,
)
from ormar.fields.foreign_key import ForeignKeyField
from ormar.fields.key_only import is_placeholder
from ormar.fields.parsers import (
    decode_bytes,
    deserialize_json_column,
    encode_json,
)
from ormar.models.excludable import (
    ExcludableItems,
    FlattenMap,
    convert_all,
    filter_not_excluded_fields,
    keep_related_var,
    normalize_to_dict,
    resolve_flatten_map,
    skip_ellipsis,
)
from ormar.models.helpers.pydantic import set_relation_pydantic_field
from ormar.models.helpers.rebuild import (
    building_schemas_var,
    rebuild_model,
    rebuild_pending_models,
    schema_snapshot,
)
from ormar.models.helpers.relations import (
    expand_reverse_relationship,
    reset_relation_caches,
    serialized_relation_value,
    verify_deferred_related_names,
)
from ormar.models.helpers.sqlalchemy import (
    populate_config_sqlalchemy_table_if_required,
    rebuild_primary_key,
    update_column_definition,
)
from ormar.models.metaclass import ModelMetaclass
from ormar.models.modelproxy import ModelTableProxy
from ormar.models.utils import Extra
from ormar.queryset.field_accessor import FieldAccessor
from ormar.relations.pickled_relation import (
    add_pickled_states,
    as_pickled_relation,
)
from ormar.relations.relation import (
    DROPPED_PARENT,
    UNREAD_KEY,
    ParentKey,
    Relation,
)
from ormar.relations.relation_manager import RelationsManager
from ormar.relations.relation_proxy import RelationProxy
from ormar.relations.utils import is_dead_proxy

# shared empty set of unloaded fields of models read with all their columns
NO_FIELDS: frozenset[str] = frozenset()

# pydantic model config keys that make validation change a value the column
# type already converted, so rows of such models must go through ``__init__``
VALUE_CHANGING_CONFIG = (
    "use_enum_values",
    "str_strip_whitespace",
    "str_to_lower",
    "str_to_upper",
    "coerce_numbers_to_str",
    "strict",
)

if TYPE_CHECKING:  # pragma no cover
    from ormar.models import Model, OrmarConfig
    from ormar.signals import SignalEmitter

    T = TypeVar("T", bound="NewBaseModel")

    IntStr = Union[int, str]
    DictStrAny = dict[str, Any]
    SetStr = set[str]
    AbstractSetIntStr = AbstractSet[IntStr]
    MappingIntStrAny = Mapping[IntStr, Any]


@dataclass(frozen=True)
class NestedDescent:
    """
    Per-field locals threaded into the recursive ``model_dump`` call when
    descending into a related field. Returned from ``_resolve_field_descent``
    only when the field is not handled inline (flattened or skipped).
    """

    flatten_map: Optional["FlattenMap"]
    relation_map: builtins.dict
    include: Union[set, builtins.dict, None]
    exclude: Union[set, builtins.dict, None]


# load state of a model as ``pickle`` keeps it, in builtins only, shortest for
# the most common models: ``True`` for a model whose row exists under its key
# and that was loaded with all its columns and has no related model to
# restore, ``(unloaded, nested)`` for a model whose row exists under its key,
# else ``(unloaded, nested, persisted, persisted_key)`` (tuples on purpose: a
# builtins-only pickle format, readable by any ormar version and not tied to
# ormar class names); ``nested`` is None or
# maps relation names to the states of the dumped related models, in the
# dump's order (None for a model with nothing to restore), or to one state
# when it is equal for all of them. A ``(relation, foreign key)`` name holds the
# keys of a foreign key the dumps of that relation leave out to break cycles,
# e.g. ``("reviews", "author")``, one per model (None for a model without one)
# or one key when it is equal for all of them
PickledLoadState = Union[Literal[True], tuple[Any, ...]]
NestedLoadStates = builtins.dict[
    Union[str, tuple[str, str]],
    Union[PickledLoadState, list[Optional[PickledLoadState]], Hashable, list[Hashable]],
]


def full_state(state: Optional[PickledLoadState]) -> tuple[Any, ...]:
    """
    Spells out the short load states of a full model, so they differ from those
    of a key-only model, which are None or start with None.

    Example::

        full_state(state=True)
        # -> (frozenset(), None)

        full_state(state=None)
        # -> (frozenset(), None, False, None)

    :param state: load state of a full model
    :type state: Optional[PickledLoadState]
    :return: the same state as a tuple
    :rtype: tuple[Any, ...]
    """
    if state is None:
        return (NO_FIELDS, None, False, None)
    return (NO_FIELDS, None) if state is True else state


class DumpOptions(TypedDict):
    """
    ``model_dump`` options that apply to the whole tree, so they are forwarded
    unchanged to every nested related and through model dump.
    """

    mode: str
    by_alias: bool
    exclude_unset: bool
    exclude_defaults: bool
    exclude_none: bool
    exclude_list: bool
    round_trip: bool


class NewBaseModel(pydantic.BaseModel, ModelTableProxy, metaclass=ModelMetaclass):
    """
    Main base class of ormar Model.
    Inherits from pydantic BaseModel and has all mixins combined in ModelTableProxy.
    Constructed with ModelMetaclass which in turn also inherits pydantic metaclass.

    Abstracts away all internals and helper functions, so final Model class has only
    the logic concerned with database connection and data persistence.
    """

    __slots__ = (
        "_orm_id",
        "_orm_saved",
        "_orm_persisted",
        "_orm_persisted_key",
        "_orm",
        "__pk_only__",
        "__ormar_excludable__",
        "__ormar_annotations__",
        "__cached_hash__",
        "__pydantic_extra__",
        "__pydantic_fields_set__",
        "__setattr_fields__",
        "__json_snapshot__",
        "__ormar_unloaded__",
    )

    if TYPE_CHECKING:  # pragma no cover
        pk: Any
        __cached_hash__: Optional[int]
        __setattr_fields__: set[str]
        __json_snapshot__: Optional[builtins.dict[str, Any]]
        __ormar_unloaded__: frozenset[str]
        _orm: RelationsManager
        _orm_id: int
        _orm_saved: bool
        _orm_persisted: bool
        _orm_persisted_key: Any
        _related_names: Optional[set]
        _ordered_related_names: Optional[tuple[str, ...]]
        _through_names: Optional[set]
        _related_names_hash: str
        _quick_access_fields: set
        _json_fields: set
        _loaded_json_fields: set
        _bytes_fields: set
        _onupdate_fields: set
        _pydantic_field_names: Optional[frozenset[str]]
        _extra_is_ignore: Optional[bool]
        _allowed_kwarg_names: Optional[frozenset[str]]
        _relation_field_names: Optional[frozenset[str]]
        _deferred_relation_names: Optional[frozenset[str]]
        _required_row_fields: frozenset[str]
        _not_null_row_fields: frozenset[str]
        _row_relation_names: tuple[str, ...]
        _row_through_names: tuple[str, ...]
        _row_field_order: tuple[str, ...]
        _trusted_rows: Optional[bool]
        _raw_dump: Optional[bool]
        ormar_config: OrmarConfig

    # noinspection PyMissingConstructor
    def __init__(self, *args: Any, **kwargs: Any) -> None:  # type: ignore
        """
        Initializer that creates a new ormar Model that is also pydantic Model at the
        same time.

        Passed keyword arguments can be only field names and their corresponding values
        as those will be passed to pydantic validation that will complain if extra
        params are passed.

        If relations are defined each relation is expanded and children models are also
        initialized and validated. Relation from both sides is registered so you can
        access related models from both sides.

        Json fields are automatically loaded/dumped if needed.

        Models marked as abstract=True in internal OrmarConfig cannot be initialized.

        :raises ModelError: if abstract model is initialized, model has ForwardRefs
         that has not been updated or unknown field is passed
        :param args: ignored args
        :type args: Any
        :param kwargs: keyword arguments - all fields values and some special params
        :type kwargs: Any
        """
        self._verify_model_can_be_initialized()
        self._initialize_internal_attributes()

        new_kwargs, deferred_relations = self._process_kwargs(kwargs)

        self.__pydantic_validator__.validate_python(
            new_kwargs,
            self_instance=self,  # type: ignore
        )
        self._register_related_models(new_kwargs, deferred_relations)

    @classmethod
    def _internal_construct(
        cls,
        _pk_only: bool = False,
        _excluded: Optional[set[str]] = None,
        **kwargs: Any,
    ) -> "NewBaseModel":
        """
        Internal-only factory for constructing model instances with pk_only or
        excluded support. Not reachable from user-supplied kwargs or JSON
        deserialization.

        :param _pk_only: if True, skip validation and set only pk field
        :type _pk_only: bool
        :param _excluded: set of field names to explicitly set to None
        :type _excluded: Optional[set[str]]
        :param kwargs: field values for the model
        :type kwargs: Any
        :return: constructed model instance
        :rtype: NewBaseModel
        """
        instance = cls.__new__(cls)
        instance._verify_model_can_be_initialized()
        instance._initialize_internal_attributes()
        object.__setattr__(instance, "__pk_only__", _pk_only)

        new_kwargs, deferred_relations = instance._process_kwargs(kwargs)

        if _excluded:
            for field_to_nullify in _excluded:
                new_kwargs[field_to_nullify] = None

        if not _pk_only:
            instance.__pydantic_validator__.validate_python(
                new_kwargs,
                self_instance=instance,  # type: ignore
            )
        else:
            related_names = instance.extract_related_names()
            fields_set = {
                name
                for name in kwargs
                if name in instance.ormar_config.model_fields
                and name not in related_names
            }
            object.__setattr__(instance, "__dict__", new_kwargs)
            object.__setattr__(instance, "__pydantic_fields_set__", fields_set)
            object.__setattr__(instance, "__pydantic_extra__", None)
            object.__setattr__(instance, "__pydantic_private__", None)
            if cls.__private_attributes__:
                # model_post_init() would also run the hook of the user, on a
                # model without its other fields
                init_private_attributes(instance, None)

        instance._register_related_models(new_kwargs, deferred_relations)
        return instance

    def _register_related_models(
        self, new_kwargs: dict[str, Any], deferred_relations: dict[str, Any]
    ) -> None:
        """
        Adds back deferred relations (through fields and reverse relations whose
        children require this model) and registers related models after
        initialization. Keys in the values were converted when the arguments
        were processed, or come from the database.

        :param new_kwargs: processed keyword arguments with field values
        :type new_kwargs: dict[str, Any]
        :param deferred_relations: relations extracted during processing
        :type deferred_relations: dict[str, Any]
        """
        new_kwargs.update(deferred_relations)
        for field in self.extract_related_fields():
            value = new_kwargs.get(field.name)
            if value is not None:
                field.expand_relationship(
                    value=value, child=self, to_register=True, typed_key=True
                )

    @classmethod
    def trusted_row_construction(cls) -> bool:
        """
        Return whether rows of this model can be turned into instances without
        running ``__init__``.

        A database row is already converted by the column types (an Integer
        column returns ``int``, a DateTime one ``datetime``), so pydantic's
        validation would hand back the same values. Skipping it is only safe
        when nothing on the model could change a value or has side effects,
        so the model must have none of:

        - a custom ``__init__``
        - validators of any kind, private attributes or ``model_post_init``
        - extra fields (``extra="allow"``)
        - fields whose pydantic type differs from the column type, encrypted
          fields or fields represented as base64 strings
        - value-changing model config (``VALUE_CHANGING_CONFIG``: enum values,
          string transformations, number coercion, strict mode)

        Computed once per class, together with the per-class lookups the
        trusted path uses (required fields, relation names and field order).
        Defining a related model later resets it (see
        ``reset_relation_caches``)::

            class Author(ormar.Model):
                ormar_config = base_ormar_config.copy(tablename="authors")

                id: int = ormar.Integer(primary_key=True)
                name: str = ormar.String(max_length=100)


            Author.trusted_row_construction()  # -> True

        :return: True when database rows can be trusted as field values
        :rtype: bool
        """
        cached = cls.__dict__.get("_trusted_rows")
        if cached is not None:
            return cast(bool, cached)
        model_fields = cls.ormar_config.model_fields
        through_names = cls.extract_through_names()
        trusted = (
            cls.__init__ is NewBaseModel.__init__
            and set(cls.model_fields) == set(model_fields).difference(through_names)
            and all(
                (field.is_relation or field.__pydantic_type__ is field.__type__)
                and not field.encrypt_secret
                and not field.represent_as_base64_str
                for field in model_fields.values()
            )
            and not cls._has_validators()
            and not cls.__private_attributes__
            and cls.__pydantic_post_init__ is None
            and cls.model_config.get("extra") != "allow"
            and not any(cls.model_config.get(key) for key in VALUE_CHANGING_CONFIG)
        )
        type.__setattr__(
            cls,
            "_required_row_fields",
            frozenset(
                name for name, info in cls.model_fields.items() if info.is_required()
            ),
        )
        type.__setattr__(cls, "_row_relation_names", tuple(cls.extract_related_names()))
        type.__setattr__(cls, "_row_through_names", tuple(through_names))
        type.__setattr__(cls, "_row_field_order", tuple(cls.model_fields))
        type.__setattr__(cls, "_trusted_rows", trusted)
        return trusted

    @classmethod
    def _has_validators(cls) -> bool:
        """
        :return: whether the class has validators of any kind
        :rtype: bool
        """
        decorators = cls.__pydantic_decorators__
        return bool(
            decorators.validators
            or decorators.field_validators
            or decorators.root_validators
            or decorators.model_validators
        )

    @classmethod
    def _has_own_serializer(cls, name: str) -> bool:
        """
        Tells if a ``field_serializer`` of the class gives the dumped value of a
        field. A string in the dump of such a JSON field is taken as JSON text,
        without one it is the value itself.

        Example::

            # @field_serializer("options") returning json.dumps(value)
            Album._has_own_serializer(name="options")
            # -> True

        :param name: name of the field
        :type name: str
        :return: whether the field has a serializer
        :rtype: bool
        """
        return any(
            name in serializer.info.fields or "*" in serializer.info.fields
            for serializer in cls.__pydantic_decorators__.field_serializers.values()
        )

    @classmethod
    def dumps_raw_values(cls) -> bool:
        """
        Return whether ``model_dump()`` holds the field values unchanged and an
        instance consists of nothing but them. ``pickle.loads()`` then takes the
        dump of a related model as it is, like the values of the pickled model
        itself: they were validated when the pickled models were built.

        The model must have none of: a custom ``__init__`` or ``model_dump()``,
        serializers of its own fields, computed or extra fields, fields that are
        not ormar fields, of a custom pydantic type or shown as base64 strings,
        private attributes together with validators, which may set them.
        Computed once per class.

        Example::

            class Author(ormar.Model):
                ormar_config = base_ormar_config.copy(tablename="authors")

                id: int = ormar.Integer(primary_key=True)
                name: str = ormar.String(max_length=100)


            Author.dumps_raw_values()
            # -> True

        :return: True when a dump can be taken as the field values
        :rtype: bool
        """
        cached = cls.__dict__.get("_raw_dump")
        if cached is not None:
            return cast(bool, cached)
        decorators = cls.__pydantic_decorators__
        related_names = cls.extract_related_names()
        raw = (
            cls.__init__ is NewBaseModel.__init__
            and cls.model_dump is NewBaseModel.model_dump
            and cls.model_config.get("extra") != "allow"
            and not decorators.model_serializers
            and not cls.model_computed_fields
            # a validator may set the private attributes
            and not (cls.__private_attributes__ and cls._has_validators())
            # fields declared for pydantic only, e.g. a nested pydantic model
            and cls.model_fields.keys() <= cls.ormar_config.model_fields.keys()
            # ormar adds serializers of the relations itself
            and all(
                related_names.issuperset(serializer.info.fields)
                for serializer in decorators.field_serializers.values()
            )
            and all(
                field.dumps_raw_value()
                for field in cls.ormar_config.model_fields.values()
            )
        )
        type.__setattr__(cls, "_raw_dump", raw)
        return raw

    @classmethod
    def flat_row_model(cls) -> bool:
        """
        Return whether the model has ``trusted_row_construction()``, no
        relations at all and no custom serialization (serializers or an
        overridden ``model_dump``), so its rows and its ``model_dump()`` hold
        plain column values only.

        For such models ``bulk_create`` copies each instance's ``__dict__``
        instead of calling ``model_dump()`` (see ``dump_for_save``).

        :return: True for trusted models without relations
        :rtype: bool
        """
        return (
            cls.trusted_row_construction()
            and not cls._row_relation_names
            and cls.dumps_raw_values()
        )

    @classmethod
    def _construct_from_row(
        cls, excluded: frozenset[str], values: dict[str, Any]
    ) -> typing_extensions.Self:
        """
        Build an instance straight from database row values, which the column
        types already converted, skipping ``__init__`` and validation. Only for
        models with ``trusted_row_construction()`` and rows holding every
        required field.

        The instance gets the state ``__init__`` would leave behind: internal
        ormar attributes, the values as pydantic's ``__dict__`` and the row's
        fields as ``model_fields_set``. Fields missing from the row or
        excluded are None, like after ``_construct_with_excluded``. When the
        row holds every field in field order, the row dict itself becomes the
        ``__dict__`` without a copy.

        Relation values (a related model, or the raw pk of a foreign key) are
        expanded to models and registered on both sides, like ``__init__``
        does after validation. An empty reverse relation becomes ``[]``.
        A through model of a many-to-many relation (in rows loaded through
        that relation, e.g. ``post.tags.all()``) is not a pydantic field: it
        is registered as a relation only, like ``__init__`` does.

        Example::

            book = Book._construct_from_row(
                excluded=frozenset(), values={"id": 1, "title": "t", "author": 2}
            )
            book.author  # -> pk-only Author(id=2), with book in author.books

            album = Album._construct_from_row(
                excluded=frozenset({"year"}), values={"id": 1, "name": "Rock"}
            )
            album  # Album(id=1, name="Rock", year=None)
            album._unloaded_fields()  # frozenset({"year"})

        :param excluded: field names the query did not read, the model
            remembers them as unloaded (see ``_unloaded_fields``)
        :type excluded: frozenset[str]
        :param values: field values of the row, used as the instance's
            ``__dict__`` when it holds every field in field order; relation
            values are replaced with their expanded models
        :type values: dict[str, Any]
        :return: model instance
        :rtype: Self
        """
        instance = cls.__new__(cls)
        instance._initialize_internal_attributes()
        relation_fields = cls.ormar_config.model_fields
        through = {
            name: values.pop(name) for name in cls._row_through_names if name in values
        }
        related = {
            name: relation_fields[name].expand_relationship(
                value=values[name], child=instance, to_register=False
            )
            for name in cls._row_relation_names
            if name in values
        }
        if related:
            values.update(related)
        field_order = cls._row_field_order
        if not excluded and tuple(values) == field_order:
            data = values
        else:
            data = {
                name: None if name in excluded else values.get(name)
                for name in field_order
            }
        object.__setattr__(instance, "__dict__", data)
        object.__setattr__(instance, "__pydantic_fields_set__", set(values))
        object.__setattr__(instance, "__pydantic_extra__", None)
        object.__setattr__(instance, "__pydantic_private__", None)
        for name, model in related.items():
            if model is not None and not isinstance(model, list):
                relation_fields[name].expand_relationship(
                    value=model, child=instance, to_register=True
                )
        for name, model in through.items():
            relation_fields[name].expand_relationship(
                value=model, child=instance, to_register=True
            )
        if excluded:
            object.__setattr__(instance, "__ormar_unloaded__", excluded)
        if cls._json_fields and cls.ormar_config.partial_updates:
            instance._snapshot_json_fields()
        return instance

    @classmethod
    def _construct_with_excluded(
        cls, excluded: frozenset[str], **kwargs: Any
    ) -> typing_extensions.Self:
        """
        Constructs model instance and nullifies excluded fields post-construction.
        Used when loading results from the database.

        Values of plain JSON fields are already decoded by the sqlalchemy column
        type, so they are kept aside during validation and assigned afterwards
        instead of being encoded back to a string only for pydantic to parse them
        again. JSON fields with an overwritten pydantic type or encryption still
        go through validation.

        Example::

            album = Album._construct_with_excluded(
                excluded=frozenset({"year"}), id=1, name="Rock", year=1990
            )
            album  # Album(id=1, name="Rock", year=None)
            album._unloaded_fields()  # frozenset({"year"})

        :param excluded: field names the query did not read, nullified after
            construction and remembered as unloaded (see ``_unloaded_fields``)
        :type excluded: frozenset[str]
        :param kwargs: field values for the model
        :type kwargs: Any
        :return: constructed model instance
        :rtype: Self
        """
        taken = {}
        not_null_fields = cls._not_null_row_fields
        if not_null_fields:
            for name, value in kwargs.items():
                if value is None and name in not_null_fields:
                    taken = cls._take_unexpected_nulls(values=kwargs)
                    break
        if cls._loaded_json_fields:
            for name in cls._loaded_json_fields & kwargs.keys():
                taken[name] = kwargs[name]
                kwargs[name] = None
        instance = cls(**kwargs)
        if taken:
            instance.__dict__.update(taken)
            instance.__pydantic_fields_set__.update(taken)
        if excluded:
            for field_to_nullify in excluded:
                instance.__dict__[field_to_nullify] = None
            object.__setattr__(instance, "__ormar_unloaded__", excluded)
        if cls._json_fields and cls.ormar_config.partial_updates:
            instance._snapshot_json_fields()
        return instance

    @classmethod
    def _take_unexpected_nulls(cls, values: dict[str, Any]) -> dict[str, Any]:
        """
        Takes the ``NULL`` values of not nullable fields out of the values of a
        row, so they are set as they are instead of failing validation. Such
        rows were written before the field became ``NOT NULL``, or its column
        is still nullable. Only fields with a default are looked at, a
        required one can't be left out of the validation.

        Example::

            # rank: int = ormar.Integer(default=0)
            values = {"id": 1, "rank": None}
            Album._take_unexpected_nulls(values=values)
            # -> {"rank": None}

            values
            # -> {"id": 1}

        :param values: field values of a row, changed in place
        :type values: dict[str, Any]
        :return: the values taken out
        :rtype: dict[str, Any]
        """
        nulls = {}
        for name in cls._not_null_row_fields:
            if values.get(name, name) is None:
                nulls[name] = values.pop(name)
        return nulls

    def _set_loaded_values(self, values: dict[str, Any]) -> None:
        """
        Sets own field values read from the database as they are, without
        validating them again, as rows loaded by a query are set. A key, or
        another field that foreign keys reference, is assigned when it differs,
        so the models that refer to this one learn it.

        Example::

            album._set_loaded_values(values={"id": 1, "name": "Rock", "rank": None})
            album.rank
            # -> None, also when rank is not nullable

        :param values: values of own fields, no relations
        :type values: dict[str, Any]
        :return: None
        :rtype: None
        """
        current = self.__dict__
        referenced = type(self)._referenced_fields or self.extract_referenced_fields()
        for name in referenced & values.keys():
            if values[name] != current.get(name):
                setattr(self, name, values[name])
        # read again, assigning a value replaces it
        self.__dict__.update(values)
        self.__pydantic_fields_set__.update(values)
        if self.__ormar_unloaded__:
            unloaded = self.__ormar_unloaded__.difference(values)
            object.__setattr__(self, "__ormar_unloaded__", unloaded)

    def __setattr__(self, name: str, value: Any) -> None:  # noqa CCR001
        """
        Overwrites setattr in pydantic parent as otherwise descriptors are not called.

        :param name: name of the attribute to set
        :type name: str
        :param value: value of the attribute to set
        :type value: Any
        :return: None
        :rtype: None
        """
        # a frozenset with at least ``pk`` in it, so ``or`` skips the call
        referenced = type(self)._referenced_fields or self.extract_referenced_fields()
        if name in referenced:
            self._set_referenced_field(name=name, value=value)
            return
        # other fields change the hash only while the key is not set
        prev_hash = hash(self) if self.pk is None else None
        if hasattr(self, name):
            object.__setattr__(self, name, value)
        else:
            # let pydantic handle errors for unknown fields
            super().__setattr__(name, value)
        if name in self.ormar_config.model_fields:
            self.__setattr_fields__.add(name)
        if prev_hash is not None:
            self._rehash(prev_hash=prev_hash)

    def _set_referenced_field(self, name: str, value: Any) -> None:
        """
        Sets a field foreign keys pointing at the model store (its key or a
        ``to_field`` target, see ``extract_referenced_fields``): updates the
        hash, and passes a changed key to the children that refer to this
        model weakly (see ``Relation.get``).

        :param name: name of the field
        :type name: str
        :param value: value of the field
        :type value: Any
        """
        key_fields = self.ormar_config.pk.fields
        is_key = name in key_fields or name == "pk"
        if name in key_fields:
            self.remember_persisted_key()
        previous = self.__dict__.get(name)
        # a ``to_field`` target is in the hash only while the key is not set
        prev_hash = hash(self) if is_key or self.pk is None else None

        # ``pk`` and the fields have descriptors
        object.__setattr__(self, name, value)
        if name in self.ormar_config.model_fields:
            self.__setattr_fields__.add(name)
        if value is not None and name in self.ormar_config.pk.relation_parts:
            # ``RelationsManager.add`` refreshed the key with the related model
            return

        # ``__dict__`` is read again, as ``validate_assignment`` replaces it;
        # ``pk`` itself is not in it, its change shows in the hash
        current = self.__dict__.get(name)
        # ``previous`` may be a related model that was freed: not compared
        changed = previous is not None if current is None else current != previous
        if name != "pk" and not changed and self.pk is not None:
            return
        key_changed = prev_hash is not None and self._rehash(prev_hash=prev_hash)
        if key_changed or changed:
            self._orm.refresh_children_keys()

    def _refresh_key(self) -> None:
        """
        Updates what depends on the primary key after a foreign key that is
        part of it was registered, or after the key of its related model
        changed: the hash, if it was computed before, and the keys the
        children keep (see ``RelationsManager.refresh_children_keys``).

        Example::

            # Ledger key: (user -> User, year)
            ledger = Ledger(user=User(id=1), year=7)
            other_user = User(id=2)
            other_user.ledgers = [ledger]  # calls ledger._refresh_key()
            hash(ledger) == hash(Ledger(user=2, year=7))
            # -> True
        """
        prev_hash = self.__cached_hash__
        if prev_hash is not None:
            self._rehash(prev_hash=prev_hash)
        self._orm.refresh_children_keys()

    def _rehash(self, prev_hash: int) -> bool:
        """
        Recomputes the hash after a change that may have changed it, and moves
        the entries of this model in the relation caches when it did.

        :param prev_hash: hash before the change
        :type prev_hash: int
        :return: whether the hash changed
        :rtype: bool
        """
        object.__setattr__(self, "__cached_hash__", None)
        new_hash = hash(self)
        if prev_hash == new_hash:
            return False
        self._update_relation_cache(prev_hash, new_hash)
        return True

    def __iter__(self) -> Generator[tuple[str, Any], None, None]:
        """
        Yields the fields as pydantic does, so ``dict(model)`` works, with each
        relation read as the attribute gives it: a parent that was freed is
        its key-only model and a list leaves out the children that were freed,
        instead of the dead weak references ``__dict__`` may still hold.

        :return: field names and values
        :rtype: Generator[tuple[str, Any], None, None]
        """
        return self._resolved_relation_items(items=super().__iter__())

    def __repr_args__(self) -> Generator[tuple[Optional[str], Any], None, None]:
        """
        Arguments of ``str(model)`` and of rich and devtools output, as pydantic
        gives them, with relations read as in ``__iter__``.

        :return: field names and values
        :rtype: Generator[tuple[Optional[str], Any], None, None]
        """
        return self._resolved_relation_items(items=list(super().__repr_args__()))

    def _resolved_relation_items(
        self, items: Iterable[tuple[Any, Any]]
    ) -> Generator[tuple[Any, Any], None, None]:
        """
        Pass the values of relations among ``items`` through
        ``serialized_relation_value``, other values as they are.

        :param items: field names and values
        :type items: Iterable[tuple[Any, Any]]
        :return: field names and values with relations resolved
        :rtype: Generator[tuple[Any, Any], None, None]
        """
        related_names = self.extract_related_names()
        for name, value in items:
            if name in related_names:
                value = serialized_relation_value(
                    model=cast("Model", self), field_name=name, value=value
                )
            yield name, value

    def __getattr__(self, item: str) -> Any:
        """
        Used for private attributes of pydantic v2.

        :param item: name of attribute
        :type item: str
        :return: Any
        :rtype: Any
        """
        return super().__getattr__(item)  # type: ignore

    def __getstate__(self) -> dict[Any, Any]:
        state = super().__getstate__()
        # the related models are kept also when model_dump() flattens them
        token = keep_related_var.set(True)
        try:
            self_dict = self.model_dump()
        finally:
            keep_related_var.reset(token)
        if self.__pk_only__:
            # a key-only model is pickled as it is dumped: with the relations
            # it dumps only, not its reverse relations or placeholders
            related_names = self.extract_related_names()
            state["__dict__"] = {
                name: value
                for name, value in state["__dict__"].items()
                if name not in related_names or name in self_dict
            }
        # a new dict, as pydantic gives the live __dict__ of the model
        state["__dict__"] = {**state["__dict__"], **self_dict}
        state["__ormar_persisted__"] = (self._orm_persisted, self._orm_persisted_key)
        state["__ormar_pk_only__"] = self.__pk_only__
        state["__ormar_unloaded__"] = self._unloaded_fields()
        nested = self._nested_load_states(dump=self_dict)
        if nested:
            state["__ormar_nested__"] = nested
        excludable = self.__ormar_excludable__
        if excludable is not None and excludable.flatten_paths:
            state["__ormar_flatten__"] = excludable.flatten_paths
        return state

    def __setstate__(self, state: dict[Any, Any]) -> None:
        related_names = self.extract_related_names()
        values, relations = {}, {}
        for name, value in state["__dict__"].items():
            if name in related_names:
                relations[name] = as_pickled_relation(value=value) if value else value
            else:
                values[name] = value
        state["__dict__"] = values
        persisted, persisted_key = state.pop("__ormar_persisted__", (False, None))
        pk_only = state.pop("__ormar_pk_only__", False)
        unloaded = state.pop("__ormar_unloaded__", NO_FIELDS)
        nested = state.pop("__ormar_nested__", None)
        flatten_paths = state.pop("__ormar_flatten__", None)
        if nested:
            add_pickled_states(relations=relations, nested=nested)
        super().__setstate__(state)
        self._initialize_internal_attributes()
        if flatten_paths:
            excludable = ExcludableItems.from_flatten_paths(flatten_paths=flatten_paths)
            object.__setattr__(self, "__ormar_excludable__", excludable)
        object.__setattr__(self, "__pk_only__", pk_only)
        for name, value in relations.items():
            setattr(self, name, value)
        # restored as loaded: the lists assigned back are no edits by hand
        self._orm.forget_hand_edits()
        # restored after the relation loop: assigning a relation marks its foreign
        # key as set, but restoring one the model was loaded without does not
        self.__setattr_fields__.difference_update(unloaded)
        self._restore_pickled(
            state=(unloaded, nested, persisted, persisted_key), left_out=None
        )

    def _load_state(self, dump: builtins.dict[str, Any]) -> Optional[PickledLoadState]:
        """
        Returns how the model was loaded, for ``pickle`` to restore it in the
        model rebuilt from ``dump`` (the model's part of the pickled dump):
        ``True``, ``(unloaded, nested)`` or ``(unloaded, nested, persisted,
        persisted_key)`` (see ``PickledLoadState``), or None for a model
        built in code that holds nothing to restore. Only builtins, so pickles
        do not refer to ormar internals.

        Example::

            author = await Author.objects.get(id=1)
            author._load_state(dump={"id": 1, "name": "Ann"})  # True
            author = await Author.objects.exclude_fields("bio").get(id=1)
            author._load_state(dump={"id": 1, "name": "Ann"})
            # (frozenset({"bio"}), None)
            Author(name="Ann")._load_state(dump={"name": "Ann"})  # None

        :param dump: the model's dict in the pickled dump
        :type dump: dict[str, Any]
        :return: load state of the model and the related models in its dump
        :rtype: Optional[PickledLoadState]
        """
        unloaded = self.__ormar_unloaded__
        if unloaded and self.__setattr_fields__:
            unloaded = self._unloaded_fields()
        nested = self._nested_load_states(dump=dump) or None
        persisted = self._orm_persisted
        if self.__pk_only__:
            holds_more = len(dump) > len(self.ormar_config.pk.fields)
            if nested or persisted or holds_more:
                # None tells it from a full model, also when a field was set on it
                return (None, nested, persisted, self._orm_persisted_key)
            return None
        if persisted and self._orm_persisted_key is None:
            return (unloaded, nested) if unloaded or nested else True
        if not (unloaded or nested or persisted):
            return None
        return (unloaded, nested, persisted, self._orm_persisted_key)

    def _nested_load_states(self, dump: builtins.dict[str, Any]) -> NestedLoadStates:
        """
        Collects the load states of the related and through models in
        ``dump`` by relation name, one per dumped model in the dump's order,
        as ``pickle`` rebuilds them from the dump, or one state when it is
        equal for all the models (e.g. loaded by one query). Only relations
        present in the dump are followed, and relations without a state to
        restore are left out. The keys of foreign keys the dump leaves out are
        collected too (see ``_add_left_out_keys``).

        Example::

            book = (
                await Book.objects.select_related("author")
                .exclude_fields("author__bio")
                .get(id=1)
            )
            book._nested_load_states(dump=book.model_dump())
            # {"author": (frozenset({"bio"}), None)}

        :param dump: the model's dict in the pickled dump
        :type dump: dict[str, Any]
        :return: load states of the dumped related models by relation name
        :rtype: NestedLoadStates
        """
        states: NestedLoadStates = {}
        for name, field in self.extract_related_field_map().items():
            value = dump.get(name)
            if not value:
                continue
            related = getattr(self, name)
            models = related if isinstance(related, list) else [related]
            # a dump holds one dict per related model, in the list's order
            dumps = value if isinstance(value, list) else [value]
            if not isinstance(dumps[0], dict):
                # keys, when an overridden model_dump() flattens the relation
                continue
            relation_states = [
                model._load_state(dump=model_dump)
                for model, model_dump in zip(models, dumps)
            ]
            if field.plain_field_name() is None and not field.is_through:
                # told apart from key-only models, whose dumps look the same
                relation_states = [
                    full_state(state=state) if not model.__pk_only__ else state
                    for model, state in zip(models, relation_states)
                ]
            first = relation_states[0]
            if first is not None and relation_states.count(first) == len(models):
                # one state equal for all the models, e.g. of one query
                states[name] = first
            elif any(relation_states):
                states[name] = relation_states
            if not field.is_through:
                self._add_left_out_keys(
                    states=states, field=field, models=models, dumps=dumps
                )
        return states

    @staticmethod
    def _add_left_out_keys(
        states: NestedLoadStates,
        field: ForeignKeyField,
        models: list,
        dumps: list[builtins.dict[str, Any]],
    ) -> None:
        """
        Adds to ``states`` the keys of the foreign keys that ``model_dump()``
        leaves out of the related models to break cycles, so they are not lost
        in a pickle. The foreign key back to the model holding the relation is
        not added, as the rebuild fills it.

        Example::

            # Ann (id 1) wrote the book, Bob (id 2) wrote its reviews
            ann = await Author.objects.select_related("books__reviews").get(id=1)
            book = ann.books[0]
            # a review is dumped as {"id": 5, "text": "r"}, without Bob
            states = {}
            book._add_left_out_keys(
                states=states, field=reviews_field, models=book.reviews, dumps=dumps
            )
            states
            # -> {("reviews", "author"): 2}, Bob wrote all the reviews
            # review.book is not added, the rebuild of book.reviews fills it

        :param states: load states of the related models, changed in place
        :type states: NestedLoadStates
        :param field: relation leading to the related models
        :type field: ForeignKeyField
        :param models: related models
        :type models: list
        :param dumps: dumps of the related models, in the same order
        :type dumps: list[dict[str, Any]]
        """
        back_name = field.get_related_name()
        for name, foreign_key in field.to.extract_related_field_map().items():
            if name == back_name or not foreign_key.kind.holds_columns:
                continue
            keys = [
                relation.stored_key(field=foreign_key)
                if name not in dump
                and (relation := model._orm._relations.get(name)) is not None
                else None
                for model, dump in zip(models, dumps)
            ]
            if keys.count(keys[0]) != len(keys):
                states[(field.name, name)] = keys
            elif keys[0] is not None:
                states[(field.name, name)] = keys[0]

    @classmethod
    def _wrap_related_dumps(
        cls, values: builtins.dict[str, Any], nested: Optional[NestedLoadStates]
    ) -> None:
        """
        Turns the dumps of related models into ``PickledRelation``, with their
        load states (see ``add_pickled_states``), so the relation fields restore
        the models instead of validating the dumps like dicts given by a user.

        Example::

            values = {"id": 1, "reviews": [{"id": 5, "text": "r"}]}  # of a book
            Book._wrap_related_dumps(values=values, nested={"reviews": True})
            values["reviews"], values["reviews"].states
            # -> (PickledRelation([{"id": 5, "text": "r"}]), True)

        :param values: dump of a model, its relations are changed in place
        :type values: dict[str, Any]
        :param nested: load states of the related models by relation name
        :type nested: Optional[NestedLoadStates]
        """
        for name, value in values.items():
            value_class = value.__class__
            if (
                value_class is dict or value_class is list
            ) and name in cls.extract_related_field_map():
                values[name] = as_pickled_relation(value=value)
        if nested:
            add_pickled_states(relations=values, nested=nested)

    @classmethod
    def _refused_unloaded(cls, state: Optional[PickledLoadState]) -> frozenset[str]:
        """
        Gives the unloaded fields an unpickled related model has to be built
        without, as a query builds it: validation or code of the class may
        refuse the None they hold. Models restored without either (see
        ``dumps_raw_values``) and nullable fields take the None.

        Example::

            # rank is not nullable, Author has a custom __init__
            Author._refused_unloaded(state=(frozenset({"rank"}), None))
            # -> frozenset({"rank"})

        :param state: pickled load state of the model
        :type state: Optional[PickledLoadState]
        :return: names of the unloaded fields or an empty set
        :rtype: frozenset[str]
        """
        unloaded = state[0] if isinstance(state, tuple) else None
        if not unloaded:
            return NO_FIELDS
        if cls.dumps_raw_values() and cls.__pydantic_post_init__ is None:
            return NO_FIELDS
        model_fields = cls.ormar_config.model_fields
        if cls._has_validators() or any(
            not model_fields[name].nullable for name in unloaded
        ):
            return unloaded
        return NO_FIELDS

    @classmethod
    def _holds_refused_values(cls, values: builtins.dict[str, Any]) -> bool:
        """
        Tells if ``__init__()`` would refuse or change a value of a pickled dump
        that a query takes as it is: a ``NULL`` in a not nullable field, or a
        string of a JSON field, which it reads as JSON text. The text a
        serializer made of a JSON field is decoded, in place.

        Example::

            # options: Any = ormar.JSON()
            Album._holds_refused_values(values={"id": 1, "options": "5"})
            # -> True, __init__() would make it 5

            Album._holds_refused_values(values={"id": 1, "options": {"a": 1}})
            # -> False

        :param values: dump of the model
        :type values: dict[str, Any]
        :return: whether the model has to be built as a query builds it
        :rtype: bool
        """
        refused = False
        for name in cls._loaded_json_fields:
            if isinstance(values.get(name), str):
                refused = True
                if cls._has_own_serializer(name=name):
                    values[name] = deserialize_json_column(value=values[name])
        for name in cls._not_null_row_fields:
            if values.get(name, name) is None:
                refused = True
        return refused

    @classmethod
    def _construct_validated_from_pickled(
        cls,
        values: builtins.dict[str, Any],
        state: Optional[PickledLoadState],
        left_out: Optional[builtins.dict[str, ParentKey]],
        refused: frozenset[str],
    ) -> typing_extensions.Self:
        """
        Rebuilds a related model of an unpickled model through ``__init__()``,
        when its dump can't be taken as it is (see ``dumps_raw_values``).

        Example::

            state = (frozenset({"rank"}), None)
            author = Author._construct_validated_from_pickled(
                values={"id": 1, "name": "Ann", "rank": None},
                state=state,
                left_out=None,
                refused=Author._refused_unloaded(state=state),
            )
            author.rank, author._unloaded_fields(), author.persisted
            # -> (None, frozenset({"rank"}), True)

        :param values: dump of the model, with the parent when it is required
        :type values: dict[str, Any]
        :param state: pickled load state of the model
        :type state: Optional[PickledLoadState]
        :param left_out: foreign keys the dump left out to break cycles
        :type left_out: Optional[dict[str, ParentKey]]
        :param refused: unloaded fields to build the model without (see
            ``_refused_unloaded``)
        :type refused: frozenset[str]
        :return: the rebuilt model
        :rtype: Self
        """
        nested = state[1] if state.__class__ is tuple else None  # type: ignore
        cls._wrap_related_dumps(values=values, nested=nested)
        if left_out:
            model_fields = cls.ormar_config.model_fields
            values = {
                **values,
                **{
                    name: key.value
                    for name, key in left_out.items()
                    if key.value is not UNREAD_KEY and not model_fields[name].nullable
                },
            }
        if refused:
            values = {
                name: value for name, value in values.items() if name not in refused
            }
        if refused or cls._holds_refused_values(values=values):
            instance = cls._construct_with_excluded(refused, **values)
        else:
            instance = cls(**values)
        if state is True and not left_out:
            # the most common state, restored without a call
            object.__setattr__(instance, "_orm_persisted", True)
        else:
            instance._restore_pickled(state=state, left_out=left_out)
        return instance

    @classmethod
    def _construct_key_only_from_pickled(
        cls,
        values: builtins.dict[str, Any],
        state: Optional[PickledLoadState],
        left_out: Optional[builtins.dict[str, ParentKey]],
    ) -> typing_extensions.Self:
        """
        Rebuilds a key-only related model of an unpickled model. It stays
        key-only with the fields set on it since, so ``save_related()`` does not
        write defaults over the other columns of its row.

        Example::

            author = Author._construct_key_only_from_pickled(
                values={"id": 1, "name": "Ann"},
                state=(None, None, False, None),
                left_out=None,
            )
            author.__pk_only__, author.name, author.__setattr_fields__
            # -> (True, "Ann", {"name"})

        :param values: dump of the model
        :type values: dict[str, Any]
        :param state: pickled load state of the model
        :type state: Optional[PickledLoadState]
        :param left_out: foreign keys the dump left out to break cycles
        :type left_out: Optional[dict[str, ParentKey]]
        :return: the rebuilt key-only model
        :rtype: Self
        """
        if state is None or state is True:
            # nothing but its key
            instance = cls._internal_construct(_pk_only=True, **values)
            instance._restore_pickled(state=state, left_out=left_out)
            return cast(typing_extensions.Self, instance)
        cls._wrap_related_dumps(values=values, nested=state[1])
        held_names = {*cls.ormar_config.pk.fields, *cls.extract_related_field_map()}
        held = {name: value for name, value in values.items() if name in held_names}
        instance = cls._internal_construct(_pk_only=True, **held)
        for name in values.keys() & cls.model_fields.keys() - held_names:
            if cls.dumps_raw_values():
                instance.__dict__[name] = values[name]
                instance.__pydantic_fields_set__.add(name)
            else:
                setattr(instance, name, values[name])
        instance.__setattr_fields__.update(
            values.keys() & cls.model_fields.keys() - set(cls.ormar_config.pk.fields)
        )
        instance._restore_pickled(state=state, left_out=left_out)
        return cast(typing_extensions.Self, instance)

    @classmethod
    def _construct_from_raw_dump(
        cls,
        values: builtins.dict[str, Any],
        state: Optional[PickledLoadState],
        left_out: Optional[builtins.dict[str, ParentKey]],
    ) -> Optional[typing_extensions.Self]:
        """
        Builds a model from a dump holding its field values unchanged (see
        ``dumps_raw_values``), as ``_construct_from_row`` does from a row.

        Example::

            Author._construct_from_raw_dump(
                values={"id": 1, "name": "Ann"}, state=True, left_out=None
            )
            # -> Author(id=1, name="Ann"), persisted

            Author._construct_from_raw_dump(
                values={"id": 1, "nick": "A"}, state=True, left_out=None
            )
            # -> None

        :param values: dump of the model, with the parent when it is required
        :type values: dict[str, Any]
        :param state: pickled load state of the model
        :type state: Optional[PickledLoadState]
        :param left_out: foreign keys the dump left out to break cycles
        :type left_out: Optional[dict[str, ParentKey]]
        :return: the rebuilt model, None when the dump has other fields than
            the model, e.g. pickled before the class was changed
        :rtype: Optional[Self]
        """
        relation_fields = cls.extract_related_field_map()
        data: builtins.dict[str, Any] = dict.fromkeys(cls.model_fields)
        missing = len(data) - len(cls.extract_related_names())
        related = {}
        for name, value in values.items():
            if name in relation_fields:
                if value is not None:
                    related[name] = as_pickled_relation(value=value)
            elif name in data:
                data[name] = value
                missing -= 1
            else:
                return None
        if missing:
            return None
        if isinstance(state, tuple) and state[1]:
            add_pickled_states(relations=related, nested=state[1])
        instance = cls.__new__(cls)
        instance._initialize_internal_attributes()
        for name, value in related.items():
            field = relation_fields[name]
            if not field.kind.many:
                related[name] = value = field.expand_relationship(
                    value=value, child=instance, to_register=False, typed_key=True
                )
            if not field.is_through:
                data[name] = value
        fields_set = set(values)
        object.__setattr__(instance, "__dict__", data)
        object.__setattr__(instance, "__pydantic_extra__", None)
        object.__setattr__(instance, "__pydantic_private__", None)
        object.__setattr__(instance, "__pydantic_fields_set__", fields_set)
        if cls.__pydantic_post_init__ is not None:
            # sets the private attributes too
            instance.model_post_init(None)
        instance._restore_pickled(state=state, left_out=left_out)
        if instance.__ormar_unloaded__:
            fields_set -= instance.__ormar_unloaded__
        for name, value in related.items():
            if value != []:
                relation_fields[name].expand_relationship(
                    value=value, child=instance, to_register=True
                )
        return instance

    def _restore_pickled(
        self,
        state: Optional[PickledLoadState],
        left_out: Optional[builtins.dict[str, ParentKey]],
    ) -> None:
        """
        Restores how an unpickled model was loaded and the foreign keys its dump
        left out. The related models of these keys are built on the first read
        (see ``Relation.refer_to_key``). A foreign key whose value was not
        loaded is marked as unloaded, so writes skip it.

        Example::

            field = Review.ormar_config.model_fields["author"]
            review._restore_pickled(
                state=True, left_out={"author": ParentKey(field=field, value=2)}
            )
            review.persisted, review.author
            # -> (True, Author(id=2)), the author is key-only

        :param state: pickled load state of the model
        :type state: Optional[PickledLoadState]
        :param left_out: foreign keys the dump left out to break cycles
        :type left_out: Optional[dict[str, ParentKey]]
        """
        if state is True:
            object.__setattr__(self, "_orm_persisted", True)
        elif state is not None:
            if state[0]:
                object.__setattr__(self, "__ormar_unloaded__", state[0])
            persisted, persisted_key = state[2:] or (True, None)
            self._restore_persisted_state(
                persisted=persisted, persisted_key=persisted_key
            )
        if not left_out:
            return
        for name, key in left_out.items():
            if key.value is UNREAD_KEY:
                unloaded = self.__ormar_unloaded__ | {name}
                object.__setattr__(self, "__ormar_unloaded__", unloaded)
            elif self.__dict__.get(name) is None:
                cast(Relation, self._orm._get(name)).refer_to_key(key=key)
                self.__dict__[name] = DROPPED_PARENT
                self.__pydantic_fields_set__.add(name)

    def _restore_persisted_state(self, persisted: bool, persisted_key: Any) -> None:
        """
        Restores whether a database row exists for the model and the key it is
        stored under, after ``_initialize_internal_attributes`` reset them (in
        an unpickled model or a copy).

        :param persisted: whether the row exists
        :type persisted: bool
        :param persisted_key: key of the row if it differs from the current one
        :type persisted_key: Any
        """
        object.__setattr__(self, "_orm_persisted", persisted)
        object.__setattr__(self, "_orm_persisted_key", persisted_key)

    def __copy__(self) -> typing_extensions.Self:
        """
        Returns a shallow copy of the model, used by ``copy.copy()`` and
        ``model_copy()``.

        The copy holds the same field values and the same related models as
        the original, but it is not registered on them, so the related models
        do not change: ``author.books`` does not gain a copy of a book.

        :return: shallow copy of the model
        :rtype: Self
        """
        copied = self.__class__.__new__(self.__class__)
        self._fill_copy(copied=copied, copy_value=lambda value: value)
        return copied

    def __deepcopy__(
        self, memo: Optional[builtins.dict[int, Any]] = None
    ) -> typing_extensions.Self:
        """
        Returns a deep copy of the model, used by ``copy.deepcopy()`` and
        ``model_copy(deep=True)``.

        Related models are copied too, each one once, and the copies are
        related to each other like the originals, so nothing in the copy
        refers to the original models. The copies hold each other directly,
        not through weak references, so the copied models stay related while
        any one of them is referenced.

        :param memo: objects already copied in this deep copy, by id
        :type memo: Optional[dict[int, Any]]
        :return: deep copy of the model
        :rtype: Self
        """
        if memo is None:
            memo = {}
        # a model reached again through a weak proxy is not found by copy.deepcopy
        copied = memo.get(id(self))
        if copied is None:
            copied = self.__class__.__new__(self.__class__)
            memo[id(self)] = copied
            self._fill_copy(
                copied=copied, copy_value=lambda value: copy.deepcopy(value, memo)
            )
        return copied

    def model_copy(
        self,
        *,
        update: Optional[Mapping[str, Any]] = None,
        deep: bool = False,
    ) -> typing_extensions.Self:
        """
        Returns a copy of the model, shallow (see ``__copy__``) or deep (see
        ``__deepcopy__``).

        The values in ``update`` are assigned to the copy like attributes, so
        they are validated and a related model given for a relation field is
        registered on both sides, like after ``copy.author = author``.

        :param update: values to assign to the copy, by field name
        :type update: Optional[Mapping[str, Any]]
        :param deep: whether to make a deep copy
        :type deep: bool
        :return: copy of the model
        :rtype: Self
        """
        copied = self.__deepcopy__() if deep else self.__copy__()
        if update:
            for name, value in update.items():
                setattr(copied, name, value)
            copied.__pydantic_fields_set__.update(update)
        return copied

    def copy(self, **kwargs: Any) -> typing_extensions.NoReturn:  # type: ignore
        """
        Not supported. The deprecated method of pydantic it replaces leaves out the
        relations and the save state, so its copy could not be changed or saved.

        Example::

            album.copy()
            # -> raises TypeError, use album.model_copy()

        :param kwargs: parameters of the method of pydantic
        :type kwargs: Any
        :raises TypeError: always
        """
        raise TypeError("copy() is not supported by ormar models, use model_copy()")

    def _fill_copy(
        self, copied: "NewBaseModel", copy_value: Callable[[Any], Any]
    ) -> None:
        """
        Gives an instance made with ``__new__`` the state of this model, with
        every value and related model replaced by ``copy_value(value)``. The
        copy keeps the save and persisted state of the original, so a copy of
        a loaded model updates the same row.

        :param copied: instance to fill
        :type copied: NewBaseModel
        :param copy_value: returns the value the copy holds for a value or a
            related model of the original
        :type copy_value: Callable[[Any], Any]
        """
        relation_fields = self.extract_related_field_map()

        def copy_mapping(values: Optional[Mapping[str, Any]]) -> Optional[dict]:
            """
            Copies a mapping of the model (extra values, private attributes,
            annotations) with each value replaced by ``copy_value(value)``.

            :param values: mapping to copy, or None when the model has none
            :type values: Optional[Mapping[str, Any]]
            :return: the copied mapping, without unset (undefined) values
            :rtype: Optional[dict]
            """
            if values is None:
                return None
            return {
                name: copy_value(value)
                for name, value in values.items()
                if value is not PydanticUndefined
            }

        # relation values stay in place to keep the field order of the dump,
        # ``RelationsManager.copy_to`` replaces them below
        object.__setattr__(
            copied,
            "__dict__",
            {
                name: value if name in relation_fields else copy_value(value)
                for name, value in self.__dict__.items()
            },
        )
        object.__setattr__(
            copied, "__pydantic_extra__", copy_mapping(values=self.__pydantic_extra__)
        )
        object.__setattr__(
            copied, "__pydantic_fields_set__", set(self.__pydantic_fields_set__)
        )
        object.__setattr__(
            copied,
            "__pydantic_private__",
            copy_mapping(values=getattr(self, "__pydantic_private__", None)),
        )
        object.__setattr__(
            copied,
            "__ormar_annotations__",
            copy_mapping(values=getattr(self, "__ormar_annotations__", None)),
        )
        copied._initialize_internal_attributes()
        copied._restore_persisted_state(
            persisted=self._orm_persisted, persisted_key=self._orm_persisted_key
        )
        object.__setattr__(copied, "_orm_saved", self._orm_saved)
        object.__setattr__(copied, "__setattr_fields__", set(self.__setattr_fields__))
        object.__setattr__(
            copied, "__json_snapshot__", copy_value(self.__json_snapshot__)
        )
        object.__setattr__(copied, "__pk_only__", self.__pk_only__)
        object.__setattr__(copied, "__ormar_excludable__", self.__ormar_excludable__)
        object.__setattr__(copied, "__ormar_unloaded__", self.__ormar_unloaded__)
        self._orm.copy_to(target=copied._orm, copy_value=copy_value)

    def _update_relation_cache(self, prev_hash: int, new_hash: int) -> None:
        """
        Update all relation proxy caches with different hash if we have changed

        :param prev_hash: The previous hash to update
        :type prev_hash: int
        :param new_hash: The hash to update to
        :type new_hash: int
        """
        self._update_cache_of_relations(
            relations=list(self._orm._relations.values()),
            prev_hash=prev_hash,
            new_hash=new_hash,
            recurse=True,
        )

    def _update_cache_of_relations(
        self,
        relations: Iterable[Relation],
        prev_hash: int,
        new_hash: int,
        recurse: bool,
    ) -> None:
        """
        Moves the cache entry of this model from ``prev_hash`` to ``new_hash``
        in every relation proxy of ``relations`` and, with ``recurse``, in the
        relation proxies of the related models: the related model of a
        relation to one model, or each model of a many to many list and each
        model removed from it by hand, as those list this model back.

        A method and not a recursive closure: a closure calling itself is a
        reference cycle that would keep this model alive until the cyclic gc.

        Example::

            post = Post(id=1, title="t", tags=[Tag(id=1, name="a")])
            tag = post.tags[0]
            post.id = 10  # calls _update_relation_cache, which calls this
            hash(post) in tag.posts._relation_cache  # True, re-keyed

        :param relations: relations to update
        :type relations: Iterable[Relation]
        :param prev_hash: The previous hash to update
        :type prev_hash: int
        :param new_hash: The hash to update to
        :type new_hash: int
        :param recurse: whether to update the relations of related models too
        :type recurse: bool
        :return: None
        :rtype: None
        """
        for relation in relations:
            # Read ``related_models`` directly (rather than calling
            # ``relation.get()``) so an un-materialized reverse/m2m
            # proxy stays un-materialized — there is nothing in an
            # empty proxy to migrate hashes for.
            relation_proxy = relation.related_models
            if relation_proxy is None or is_dead_proxy(relation_proxy):
                continue
            # a type check: ``hasattr`` for a missing name is slow on a model
            if isinstance(relation_proxy, RelationProxy):
                relation_proxy.update_cache(
                    prev_hash=prev_hash, new_hash=new_hash, item=self
                )
                if recurse and relation.is_many_to_many:
                    # the listed models, and the models removed from the list
                    # by hand, list this model back, so their lists are
                    # re-keyed too; reverse foreign key children hold a single
                    # model and keep no key
                    for related in relation.live_models():
                        self._update_cache_of_relations(
                            relations=related._orm._relations.values(),
                            prev_hash=prev_hash,
                            new_hash=new_hash,
                            recurse=False,
                        )
            elif recurse:
                self._update_cache_of_relations(
                    relations=relation_proxy._orm._relations.values(),
                    prev_hash=prev_hash,
                    new_hash=new_hash,
                    recurse=False,
                )

    def _snapshot_json_fields(self) -> None:
        """
        Remembers a copy of the json field values as they are in the database,
        so that partial updates can detect values mutated in place
        (``model.data["key"] = 1``), which do not go through ``__setattr__``.

        Called only for models with ``partial_updates=True`` and json fields;
        the copy is the price of loading such a row.
        """
        object.__setattr__(
            self,
            "__json_snapshot__",
            {
                name: copy.deepcopy(self.__dict__.get(name))
                for name in self._json_fields
            },
        )

    def _reset_change_tracking(self) -> None:
        """
        Marks the model as in sync with its database row: forgets the fields
        assigned since the last load or save and snapshots json fields again.
        Fields the model was loaded without stop being unloaded once assigned,
        their value is now the one in the row. Called after ``update()``,
        ``bulk_update()`` and other writes of the row.

        Example::

            album = await Album.objects.fields(["id", "name"]).get(id=1)
            album.year = 2000
            album.__setattr_fields__  # {"year"}
            album._reset_change_tracking()
            album.__setattr_fields__  # set()
            album._unloaded_fields()  # frozenset(), year is now in sync

        :return: None
        :rtype: None
        """
        if self.__ormar_unloaded__:
            object.__setattr__(self, "__ormar_unloaded__", self._unloaded_fields())
        self.__setattr_fields__.clear()
        if self._json_fields and self.ormar_config.partial_updates:
            self._snapshot_json_fields()

    def _unloaded_fields(self) -> frozenset[str]:
        """
        Returns the fields the query that built the model did not read
        (``fields()``, ``exclude_fields()``) and that were not assigned since:
        they hold ``None`` instead of the row's value, so writes skip them.

        Example::

            album = await Album.objects.fields(["id", "name"]).get(id=1)
            album._unloaded_fields()  # frozenset({"year"})
            album.year = 2000
            album._unloaded_fields()  # frozenset()

        :return: names of unloaded fields
        :rtype: frozenset[str]
        """
        unloaded = self.__ormar_unloaded__
        if not unloaded or not self.__setattr_fields__:
            return unloaded
        return unloaded - self.__setattr_fields__

    def _mark_loaded(self, name: str) -> None:
        """
        Marks a field the model was loaded without as holding a set value,
        e.g. a foreign key set from the other side of the relation
        (``author.books = [book]``), so writes do not skip it.

        Example::

            track = await Track.objects.fields(["id", "title"]).get(id=1)
            track._unloaded_fields()  # frozenset({"album"})
            track._mark_loaded(name="album")
            track._unloaded_fields()  # frozenset()

        :param name: name of the field
        :type name: str
        :return: None
        :rtype: None
        """
        unloaded = self.__ormar_unloaded__
        if name in unloaded:
            object.__setattr__(self, "__ormar_unloaded__", unloaded - {name})

    def _changed_fields(self) -> set[str]:
        """
        Returns the fields changed since the model was last loaded or saved:
        the ones assigned through ``__setattr__`` and json fields whose value
        differs from the snapshot taken at load.

        :return: names of changed fields
        :rtype: set[str]
        """
        changed = set(self.__setattr_fields__)
        snapshot = self.__json_snapshot__
        if snapshot:
            changed.update(
                name
                for name, value in snapshot.items()
                if self.__dict__.get(name) != value
            )
        return changed

    def _internal_set(self, name: str, value: Any) -> None:
        """
        Delegates call to pydantic.

        :param name: name of param
        :type name: str
        :param value: value to set
        :type value: Any
        """
        super().__setattr__(name, value)

    def _verify_model_can_be_initialized(self) -> None:
        """
        Raises exception if model is abstract or has ForwardRefs in relation fields.

        :return: None
        :rtype: None
        """
        if self.ormar_config.abstract:
            raise ModelError(f"You cannot initialize abstract model {self.get_name()}")
        if self.ormar_config.requires_ref_update:
            raise ModelError(
                f"Model {self.get_name()} has not updated "
                f"ForwardRefs. \nBefore using the model you "
                f"need to call update_forward_refs()."
            )

    def _process_kwargs(self, kwargs: dict) -> tuple[dict, dict]:  # noqa: CCR001
        """
        Initializes nested models.

        Removes property_fields

        Checks if field is in the model fields or pydantic fields.

        Extracts through models and deferred reverse relations from kwargs into
        temporary dict.

        :param kwargs: passed to init keyword arguments
        :type kwargs: dict
        :return: modified kwargs
        :rtype: tuple[dict, dict]
        """
        cls = type(self)
        config = cls.ormar_config
        model_fields = config.model_fields

        pydantic_fields = cls._pydantic_field_names
        if pydantic_fields is None:
            pydantic_fields = frozenset(cls.model_fields.keys())
            cls._pydantic_field_names = pydantic_fields

        # remove property fields
        for prop_field in config.property_fields:
            kwargs.pop(prop_field, None)

        if "pk" in kwargs:
            kwargs = config.pk.expand_pk_kwarg(kwargs=kwargs)

        # extract through fields
        deferred_relations = {
            field_name: kwargs.pop(field_name, None)
            for field_name in self.extract_through_names()
        }

        extra_is_ignore = cls._extra_is_ignore
        if extra_is_ignore is None:
            extra_is_ignore = config.extra == Extra.ignore
            cls._extra_is_ignore = extra_is_ignore

        allowed = cls._allowed_kwarg_names
        if allowed is None:
            allowed = frozenset(model_fields.keys()) | pydantic_fields
            cls._allowed_kwarg_names = allowed

        if extra_is_ignore:
            kwargs = {k: v for k, v in kwargs.items() if k in allowed}

        json_fields = cls._json_fields
        bytes_fields = cls._bytes_fields

        # ``relation_field_names`` is the disjoint set of fields that need
        # ``expand_relationship``; everything else can skip that call. Cached
        # on the class on first access — same pattern as ``_pydantic_field_names``.
        relation_field_names = cls._relation_field_names
        if relation_field_names is None:
            relation_field_names = frozenset(
                name for name, f in model_fields.items() if f.is_relation
            )
            cls._relation_field_names = relation_field_names

        has_json = bool(json_fields)
        has_bytes = bool(bytes_fields)
        has_relations = bool(relation_field_names)

        # Validate unknown kwargs up front so the dispatch loop doesn't need
        # a per-iteration check. ``extra=ignore`` already filtered above, so
        # in that branch no unknowns can remain.
        if not extra_is_ignore and not allowed.issuperset(kwargs):
            unknown = next(name for name in kwargs if name not in allowed)
            raise ModelError(
                f"Unknown field '{unknown}' for model {self.get_name(lower=False)}"
            )

        if not has_json and not has_bytes and not has_relations:
            # Fast path — plain model with no relations/json/bytes. The
            # validation pass above is the only per-key cost; the value
            # copy is a single C-level dict construction.
            return dict(kwargs), deferred_relations

        new_kwargs: dict[str, Any] = {}
        for k, v in kwargs.items():
            if k in relation_field_names:
                # read only when a relation is passed: no cost for other inits
                deferred_names = cls._deferred_relation_names
                if deferred_names is None:
                    deferred_names = cls.extract_deferred_relation_names()
                if (
                    k in deferred_names
                    and v is not None
                    and cast(ForeignKeyField, model_fields[k]).lacks_back_reference(
                        value=v
                    )
                ):
                    # dicts of children that require this model but do not name
                    # it are built after validation, when this model has its own
                    # values (e.g. its pk); the field is validated empty, so it
                    # still counts as set
                    deferred_relations[k] = v
                    v = None
                v = cast(ForeignKeyField, model_fields[k]).value_to_validate(
                    value=v, child=self
                )
            if has_json and k in json_fields:
                v = encode_json(v)
            if has_bytes and k in bytes_fields and v is not None:
                v = decode_bytes(
                    value=v,
                    represent_as_string=model_fields[k].represent_as_base64_str,
                )
            new_kwargs[k] = v
        if has_relations:
            cls.fill_shared_plain_fields(kwargs=new_kwargs)
        return new_kwargs, deferred_relations

    def _initialize_internal_attributes(self) -> None:
        """
        Initializes the internal attributes every instance needs, in each way
        an instance is built: ``__init__()``, ``model_construct()``, rows
        loaded from the database, unpickling and copies.

        :rtype: None
        """
        # object.__setattr__(self, "_orm_id", uuid.uuid4().hex)
        set_attribute = object.__setattr__
        set_attribute(self, "_orm_saved", False)
        set_attribute(self, "_orm_persisted", False)
        set_attribute(self, "_orm_persisted_key", None)
        set_attribute(self, "__cached_hash__", None)
        set_attribute(self, "__setattr_fields__", set())
        set_attribute(self, "__json_snapshot__", None)
        set_attribute(self, "__ormar_unloaded__", NO_FIELDS)
        set_attribute(self, "__pk_only__", False)
        set_attribute(self, "__ormar_excludable__", None)
        set_attribute(
            self,
            "_orm",
            RelationsManager(
                field_map=self.extract_related_field_map(),
                owner=self,  # type: ignore[arg-type]
            ),
        )

    def __eq__(self, other: object) -> bool:
        """
        Compares other model to this model. when == is called.
        :param other: other model to compare
        :type other: object
        :return: result of comparison
        :rtype: bool
        """
        if isinstance(other, NewBaseModel):
            return self.__same__(other)
        return super().__eq__(other)  # pragma no cover

    def __hash__(self) -> int:
        cached = getattr(self, "__cached_hash__", None)
        if cached is not None:
            return cached

        pk = self.pk
        cls = type(self)
        if pk is not None:
            # ``type(self)`` hashes by identity in CPython, so ``hash((pk, cls))``
            # is uniqueness-equivalent to the original ``str(pk) + cls.__name__``
            # without two string allocations per call. This is the hot path —
            # everything that goes through ``_relation_cache`` is keyed on
            # saved-pk Models.
            ret = hash((pk, cls))
        else:
            # Unsaved models can hold list/dict values in ``__dict__`` (json
            # fields, reverse-relation slots), so we still ``str(vals)`` to
            # keep the result hashable. Cold path; not perf-critical.
            related = self.extract_related_names()
            vals = {k: v for k, v in self.__dict__.items() if k not in related}
            ret = hash((str(vals), cls))

        object.__setattr__(self, "__cached_hash__", ret)
        return ret

    def __same__(self, other: "NewBaseModel") -> bool:
        """
        Used by __eq__, compares other model to this model.

        Saved models (both with pk) compare directly by ``(pk, type)`` to
        skip the hash-cache fill on the *other* side. Unsaved/mixed states
        fall through to the original hash-equality semantics.

        :param other: model to compare to
        :type other: NewBaseModel
        :return: result of comparison
        :rtype: bool
        """
        if type(self) is not type(other):
            return False  # pragma: no cover
        self_pk = self.pk
        other_pk = other.pk
        if self_pk is not None and other_pk is not None:
            return self_pk == other_pk
        if (self_pk is None) != (other_pk is None):
            return False
        else:
            return hash(self) == other.__hash__()

    @classmethod
    def get_name(cls, lower: bool = True) -> str:
        """
        Returns name of the Model class, by default lowercase.

        :param lower: flag if name should be set to lowercase
        :type lower: bool
        :return: name of the model
        :rtype: str
        """
        if lower:
            try:
                return cls._lower_name  # type: ignore[attr-defined]
            except AttributeError:
                cls._lower_name = cls.__name__.lower()  # type: ignore[attr-defined]
                return cls._lower_name  # type: ignore[attr-defined]
        return cls.__name__

    @property
    def saved(self) -> bool:
        """Saved status of the model. Changed by setattr and loading from db"""
        return self._orm_saved

    @property
    def signals(self) -> "SignalEmitter":
        """Exposes signals from model OrmarConfig"""
        return self.ormar_config.signals

    @classmethod
    def db_backend_name(cls) -> str:
        """Shortcut to database dialect,
        cause some dialect require different treatment"""
        return cls.ormar_config.database.dialect.name

    def remove(self, parent: "Model", name: str) -> None:
        """Removes child from relation with given name in RelationshipManager"""
        self._orm.remove_parent(self, parent, name)

    def set_save_status(self, status: bool) -> None:
        """
        Sets value of the save status. A saved model matches its database row,
        so it is also marked as persisted under its current key.

        :param status: whether the model matches its database row
        :type status: bool
        """
        object.__setattr__(self, "_orm_saved", status)
        if status:
            self.set_persisted(persisted=self.pk is not None)

    def set_persisted(self, persisted: bool) -> None:
        """
        Marks whether a database row exists for the model under its current key.

        :param persisted: whether the row exists
        :type persisted: bool
        """
        object.__setattr__(self, "_orm_persisted", persisted)
        object.__setattr__(self, "_orm_persisted_key", None)

    def _mark_deleted(self) -> None:
        """
        Marks a model whose row was deleted: it matches no database row, so a
        later ``save()`` inserts it again.
        """
        self.set_save_status(status=False)
        self.set_persisted(persisted=False)

    def remember_persisted_key(self) -> None:
        """
        Called before a key field changes: keeps the key the database row is
        stored under, so ``update()``, ``delete()`` and ``load()`` still target
        that row.
        """
        if self._orm_persisted and self._orm_persisted_key is None:
            object.__setattr__(self, "_orm_persisted_key", self.pk)

    @classmethod
    def verify_writable(cls) -> None:
        """
        Refuse writes to read-only models, such as models mapped to database
        views (``OrmarConfig(view=True)``).

        :raises ReadOnlyModelError: if the model is read-only
        """
        if cls.ormar_config.view:
            raise ReadOnlyModelError(
                f"{cls.__name__} is mapped to a database view and is read-only."
            )

    def reference_dict(self) -> dict[str, Any]:
        """
        Identify the model by the values it is referenced by, used where a
        related model cannot be serialized in full (circular references): its
        primary key fields, or for a model loaded only by a unique non-pk field
        (``ForeignKey(to_field=...)``) the own fields it holds.

        :return: identifying field values by field name
        :rtype: dict[str, Any]
        """
        if self.pk is not None:
            return self.ormar_config.pk.to_dict(value=self.pk)
        own_fields = self.extract_db_own_fields()
        return {
            name: value
            for name, value in self.__dict__.items()
            if name in own_fields and value is not None
        }

    @property
    def persisted(self) -> bool:
        """
        :return: whether a database row exists for the model
        :rtype: bool
        """
        return self._orm_persisted

    @property
    def persisted_key(self) -> Any:
        """
        :return: key of the model's database row: the key it was loaded or
            last saved with, or the current key if it was not changed since
        :rtype: Any
        """
        if self._orm_persisted_key is not None:
            return self._orm_persisted_key
        return self.pk

    @classmethod
    def update_forward_refs(cls, **localns: Any) -> None:
        """
        Processes fields that are ForwardRef and need to be evaluated into actual
        models.

        Expands relationships, register relation in alias manager and substitutes
        sqlalchemy columns with new ones with proper column type (null before).

        Populates OrmarConfig table of the Model which is left empty before.

        Sets self_reference flag on models that links to themselves.

        Calls the pydantic method to evaluate pydantic fields.

        :param localns: local namespace
        :type localns: Any
        :return: None
        :rtype: None
        """
        globalns = sys.modules[cls.__module__].__dict__.copy()
        globalns.setdefault(cls.__name__, cls)
        fields_to_check = cls.ormar_config.model_fields.copy()
        for field in fields_to_check.values():
            if field.has_unresolved_forward_refs():
                field = cast(ForeignKeyField, field)
                field.evaluate_forward_ref(globalns=globalns, localns=localns)
                field.set_self_reference_flag()
                if field.is_multi and not field.through:
                    field = cast(ormar.ManyToManyField, field)
                    field.create_default_through_model()
                set_relation_pydantic_field(model=cast(type["Model"], cls), field=field)
                verify_deferred_related_names(model_field=field)
                expand_reverse_relationship(model_field=field)
                update_column_definition(model=cls, field=field)
        populate_config_sqlalchemy_table_if_required(config=cls.ormar_config)
        cls.reset_column_caches()
        # resolved relations add fields (e.g. through shortcuts) to the model
        reset_relation_caches(model=cast(type["Model"], cls))
        rebuild_primary_key(model=cls)
        rebuild_model(model=cast(type["Model"], cls))
        cls.ormar_config.requires_ref_update = False

    @classmethod
    def __get_pydantic_core_schema__(
        cls, source: Any, handler: pydantic.GetCoreSchemaHandler
    ) -> CoreSchema:
        """
        Called by pydantic whenever it generates a schema that contains the
        model: TypeAdapters (i.e. FastAPI request and response fields), other
        pydantic models or the model itself.

        Outside of ormar's own model building it first rebuilds pending models
        connected to this one, so the schema is complete. While ormar builds
        its models a pending model is embedded as its schema snapshot.

        :param source: type for which the schema is generated
        :type source: Any
        :param handler: pydantic schema handler
        :type handler: pydantic.GetCoreSchemaHandler
        :return: core schema of the model
        :rtype: CoreSchema
        """
        model = cast(type["Model"], cls)
        if not building_schemas_var.get():
            rebuild_pending_models(model=model)
        snapshot = schema_snapshot(model=model)
        return snapshot if snapshot is not None else handler(source)

    @staticmethod
    def _extract_nested_models_from_list(  # noqa: CFQ002
        relation_map: builtins.dict,
        models: MutableSequence,
        include: Union[set, builtins.dict, None],
        exclude: Union[set, builtins.dict, None],
        exclude_primary_keys: bool,
        exclude_through_models: bool,
        dump_options: DumpOptions,
        flatten_map: Optional[FlattenMap] = None,
    ) -> list:
        """
        Converts list of models into list of dictionaries.

        :param models: list of models
        :type models: list
        :param include: fields to include
        :type include: Union[set, dict, None]
        :param exclude: fields to exclude
        :type exclude: Union[set, dict, None]
        :param dump_options: model_dump options forwarded to nested dumps
        :type dump_options: DumpOptions
        :param flatten_map: FlattenMap of relations to render as pk values
        :type flatten_map: Optional[FlattenMap]
        :return: list of models converted to dictionaries
        :rtype: list[dict]
        """
        result = []
        for model in models:
            try:
                model_dict = model.model_dump(
                    relation_map=relation_map,
                    include=include,
                    exclude=exclude,
                    exclude_primary_keys=exclude_primary_keys,
                    exclude_through_models=exclude_through_models,
                    flatten_fields=flatten_map,
                    **dump_options,
                )
                if not exclude_through_models:
                    model.populate_through_models(
                        model=model,
                        model_dict=model_dict,
                        include=include,
                        exclude=exclude,
                        relation_map=relation_map,
                        dump_options=dump_options,
                    )
                result.append(model_dict)
            except ReferenceError:  # pragma no cover
                continue
        return result

    @staticmethod
    def populate_through_models(
        model: "Model",
        model_dict: builtins.dict,
        include: Union[set, builtins.dict],
        exclude: Union[set, builtins.dict],
        relation_map: builtins.dict,
        dump_options: DumpOptions,
    ) -> None:
        """
        Populates through models with values from dict representation.

        :param model: model to populate through models
        :type model: Model
        :param model_dict: dict representation of the model
        :type model_dict: dict
        :param include: fields to include
        :type include: dict
        :param exclude: fields to exclude
        :type exclude: dict
        :param relation_map: map of relations to follow to avoid circular refs
        :type relation_map: dict
        :param dump_options: model_dump options forwarded to the through model dump
        :type dump_options: DumpOptions
        :return: None
        :rtype: None
        """

        models_to_populate = filter_not_excluded_fields(
            fields=model.extract_through_names(),
            include=normalize_to_dict(include),
            exclude=normalize_to_dict(exclude),
        )
        through_fields_to_populate = [
            model.ormar_config.model_fields[through_model]
            for through_model in models_to_populate
            if model.ormar_config.model_fields[through_model].related_name
            not in relation_map
        ]
        for through_field in through_fields_to_populate:
            through_instance = getattr(model, through_field.name)
            if through_instance:
                model_dict[through_field.name] = through_instance.model_dump(
                    **dump_options
                )

    @staticmethod
    def _resolve_field_descent(  # noqa: CFQ002
        field: str,
        relation_field: ForeignKeyField,
        nested_model: Union["Model", MutableSequence["Model"]],
        flatten_map: Optional[FlattenMap],
        relation_map: builtins.dict,
        include: Optional[builtins.dict],
        exclude: Optional[builtins.dict],
        dict_instance: builtins.dict,
        dump_options: DumpOptions,
    ) -> Optional[NestedDescent]:
        """
        Decide how to dump a related field. When the field is flattened, write
        its primary-key representation directly into ``dict_instance`` and
        return ``None`` so the caller skips further descent. When the field is
        an excluded list, also return ``None``. Otherwise return a
        ``NestedDescent`` carrying the per-field locals the caller threads
        into the recursive dump.

        :param field: relation field name being processed
        :type field: str
        :param relation_field: the relation field being processed
        :type relation_field: ForeignKeyField
        :param nested_model: value of the relation on the current instance,
            null relations are handled by the caller
        :type nested_model: Union[Model, MutableSequence[Model]]
        :param flatten_map: current flatten directive scope, or ``None``
        :type flatten_map: Optional[FlattenMap]
        :param relation_map: relation traversal map for the current scope
        :type relation_map: dict
        :param include: include selector for the current scope
        :type include: Optional[dict]
        :param exclude: exclude selector for the current scope
        :type exclude: Optional[dict]
        :param dict_instance: dict being built for the current model
        :type dict_instance: dict
        :param dump_options: model_dump options; ``exclude_list`` skips list
            relations and ``mode`` is applied to flattened primary-key values
        :type dump_options: DumpOptions
        :return: per-field locals, or ``None`` if the field was handled inline
            (flattened or skipped)
        :rtype: Optional[NestedDescent]
        """
        if isinstance(nested_model, MutableSequence) and dump_options["exclude_list"]:
            return None
        if flatten_map is not None and flatten_map.is_field_flattened(field):
            value = (
                [relation_field.flat_value(related=m) for m in nested_model]
                if isinstance(nested_model, MutableSequence)
                else relation_field.flat_value(related=nested_model)
            )
            if dump_options["mode"] == "json":
                value = to_jsonable_python(value)
            dict_instance[field] = value
            return None
        return NestedDescent(
            flatten_map=flatten_map.descend(field) if flatten_map is not None else None,
            relation_map=cast(
                builtins.dict, skip_ellipsis(relation_map, field, default=dict())
            ),
            include=convert_all(skip_ellipsis(include, field)),
            exclude=convert_all(skip_ellipsis(exclude, field)),
        )

    def _extract_nested_models(  # noqa: CCR001, CFQ002
        self,
        relation_map: builtins.dict,
        dict_instance: builtins.dict,
        include: Optional[builtins.dict],
        exclude: Optional[builtins.dict],
        exclude_primary_keys: bool,
        exclude_through_models: bool,
        dump_options: DumpOptions,
        flatten_map: Optional[FlattenMap] = None,
    ) -> builtins.dict:
        """
        Traverse nested models and converts them into dictionaries.
        Calls itself recursively if needed.

        :param relation_map: map of the relations to follow to avoid circular deps
        :type relation_map: dict
        :param dict_instance: current instance dict
        :type dict_instance: dict
        :param include: fields to include
        :type include: Optional[dict]
        :param exclude: fields to exclude
        :type exclude: Optional[dict]
        :param dump_options: model_dump options forwarded to nested dumps
        :type dump_options: DumpOptions
        :param flatten_map: FlattenMap directing relations to render as pk values
        :type flatten_map: Optional[FlattenMap]
        :return: current model dict with child models converted to dictionaries
        :rtype: dict
        """
        fields = filter_not_excluded_fields(
            fields=self.extract_ordered_related_names(),
            include=include,
            exclude=exclude,
        )

        for field in fields:
            if not relation_map or field not in relation_map:
                continue
            try:
                nested_model = getattr(self, field)
                if nested_model is None:
                    if not self._is_null_relation_excluded(field, dump_options):
                        dict_instance[field] = None
                    continue
                descent = self._resolve_field_descent(
                    field=field,
                    relation_field=cast(
                        ForeignKeyField, self.ormar_config.model_fields[field]
                    ),
                    nested_model=nested_model,
                    flatten_map=flatten_map,
                    relation_map=relation_map,
                    include=include,
                    exclude=exclude,
                    dict_instance=dict_instance,
                    dump_options=dump_options,
                )
                if descent is None:
                    continue
                if isinstance(nested_model, MutableSequence):
                    dict_instance[field] = self._extract_nested_models_from_list(
                        relation_map=descent.relation_map,
                        models=nested_model,
                        include=descent.include,
                        exclude=descent.exclude,
                        exclude_primary_keys=exclude_primary_keys,
                        exclude_through_models=exclude_through_models,
                        flatten_map=descent.flatten_map,
                        dump_options=dump_options,
                    )
                else:
                    model_dict = nested_model.model_dump(
                        relation_map=descent.relation_map,
                        include=descent.include,
                        exclude=descent.exclude,
                        exclude_primary_keys=exclude_primary_keys,
                        exclude_through_models=exclude_through_models,
                        flatten_fields=descent.flatten_map,
                        **dump_options,
                    )
                    if not exclude_through_models:
                        nested_model.populate_through_models(
                            model=nested_model,
                            model_dict=model_dict,
                            include=descent.include,
                            exclude=descent.exclude,
                            relation_map=descent.relation_map,
                            dump_options=dump_options,
                        )
                    dict_instance[field] = model_dict
            except ReferenceError:  # pragma: no cover
                if not self._is_null_relation_excluded(field, dump_options):
                    dict_instance[field] = None
        return dict_instance

    def _is_null_relation_excluded(self, field: str, dump_options: DumpOptions) -> bool:
        """
        Check if a relation without a value should be left out of the dump.
        Relation fields cannot declare a default, so a null relation always
        equals its default and is excluded by ``exclude_none``,
        ``exclude_defaults`` and, when it was never set explicitly,
        by ``exclude_unset``.

        :param field: name of the relation field
        :type field: str
        :param dump_options: model_dump options of the current dump
        :type dump_options: DumpOptions
        :return: True if the null relation should be skipped
        :rtype: bool
        """
        return (
            dump_options["exclude_none"]
            or dump_options["exclude_defaults"]
            or (dump_options["exclude_unset"] and field not in self.model_fields_set)
        )

    def model_dump(  # type: ignore # noqa A003, CFQ002
        self,
        *,
        mode: Union[Literal["json", "python"], str] = "python",
        include: Union[set, builtins.dict, None] = None,
        exclude: Union[set, builtins.dict, None] = None,
        by_alias: bool = False,
        exclude_unset: bool = False,
        exclude_defaults: bool = False,
        exclude_none: bool = False,
        exclude_primary_keys: bool = False,
        exclude_through_models: bool = False,
        exclude_list: bool = False,
        relation_map: Optional[builtins.dict] = None,
        flatten_fields: Union[
            set, list, str, tuple, builtins.dict, "FieldAccessor", FlattenMap, None
        ] = None,
        flatten_all: bool = False,
        round_trip: bool = False,
        warnings: bool = True,
    ) -> "DictStrAny":  # noqa: A003
        """

        Generate a dictionary representation of the model,
        optionally specifying which fields to include or exclude.

        Nested models are also parsed to dictionaries.

        Additionally, fields decorated with @property_field are also added.

        :param exclude_through_models: flag to exclude through models from dict
        :type exclude_through_models: bool
        :param exclude_primary_keys: flag to exclude primary keys from dict
        :type exclude_primary_keys: bool
        :param include: fields to include
        :type include: Union[set, dict, None]
        :param exclude: fields to exclude
        :type exclude: Union[set, dict, None]
        :param by_alias: flag to get values by alias - passed to pydantic
        :type by_alias: bool
        :param exclude_unset: flag to exclude not set values - passed to pydantic
        :type exclude_unset: bool
        :param exclude_defaults: flag to exclude default values - passed to pydantic
        :type exclude_defaults: bool
        :param exclude_none: flag to exclude None values - passed to pydantic
        :type exclude_none: bool
        :param exclude_list: flag to exclude lists of nested values models from dict
        :type exclude_list: bool
        :param relation_map: map of the relations to follow to avoid circular deps
        :type relation_map: dict
        :param flatten_fields: relations to render as their primary-key value.
            Accepts dunder-strings, list/set/tuple, nested dict (with Ellipsis),
            or ``FieldAccessor`` / list of accessors. Resolves to a nested-dict
            spec used during traversal.
        :type flatten_fields: Union[set, list, str, tuple, dict, FieldAccessor, None]
        :param flatten_all: if True every nested relation is collapsed to its pk
        :type flatten_all: bool
        :param mode: The mode in which `to_python` should run.
            If mode is 'json', the dictionary will only contain JSON serializable types.
            If mode is 'python', the dictionary may contain any Python objects.
        :type mode: str
        :param round_trip: flag to enable serialization round-trip support
        :type round_trip: bool
        :param warnings: flag to log warnings for invalid fields
        :type warnings: bool
        :return:
        :rtype:
        """
        flatten_map = self._resolve_flatten_map(
            flatten_fields=flatten_fields, flatten_all=flatten_all
        )
        if exclude_primary_keys and flatten_map:
            raise QueryDefinitionError(
                "flatten_fields / flatten_all cannot be combined with "
                "exclude_primary_keys=True: flattening renders primary keys, "
                "excluding removes them."
            )
        include_dict = normalize_to_dict(include)
        exclude_dict = normalize_to_dict(exclude)
        if flatten_map is not None:
            flatten_map.check_vs_selector(include_dict, "include")
            flatten_map.check_vs_selector(exclude_dict, "exclude")

        pydantic_exclude = self._update_excluded_with_related(exclude)
        pydantic_exclude = self._update_excluded_with_pks_and_through(
            exclude=pydantic_exclude,
            exclude_primary_keys=exclude_primary_keys,
            exclude_through_models=exclude_through_models,
        )
        dict_instance = super().model_dump(
            mode=mode,
            include=include,
            exclude=pydantic_exclude,
            by_alias=by_alias,
            exclude_defaults=exclude_defaults,
            exclude_unset=exclude_unset,
            exclude_none=exclude_none,
            round_trip=round_trip,
            warnings=False,
        )

        dict_instance = {
            k: self._convert_bytes_to_str(column_name=k, value=v)
            for k, v in dict_instance.items()
        }

        relation_map = (
            relation_map if relation_map is not None else self._default_relation_map()
        )
        if relation_map and getattr(self, "__pk_only__", False):
            relation_map = self._key_only_relation_map(relation_map=relation_map)
        if relation_map:
            dict_instance = self._extract_nested_models(
                relation_map=relation_map,
                dict_instance=dict_instance,
                include=include_dict,
                exclude=exclude_dict,
                exclude_primary_keys=exclude_primary_keys,
                exclude_through_models=exclude_through_models,
                flatten_map=flatten_map,
                dump_options=DumpOptions(
                    mode=mode,
                    by_alias=by_alias,
                    exclude_unset=exclude_unset,
                    exclude_defaults=exclude_defaults,
                    exclude_none=exclude_none,
                    exclude_list=exclude_list,
                    round_trip=round_trip,
                ),
            )

        return dict_instance

    def _key_only_relation_map(
        self, relation_map: builtins.dict
    ) -> builtins.dict[str, Any]:
        """
        Narrow the relation map of a key-only model to the relations it holds:
        the relations of its key and its foreign keys set to a related model,
        such as the parent of a child given to it as a key
        (``Author(id=1, books=[{"id": 2}]).books[0]``). Reverse relations and
        the placeholders of required relations are left out.

        :param relation_map: map of the relations to follow
        :type relation_map: dict
        :return: the relations of the map the key-only model dumps
        :rtype: dict
        """
        key_relations = self.ormar_config.pk.relation_parts
        model_fields = self.ormar_config.model_fields
        return {
            name: nested
            for name, nested in relation_map.items()
            if name in key_relations
            or (
                model_fields[name].is_valid_uni_relation()
                and (related := getattr(self, name)) is not None
                and not is_placeholder(model=related)
            )
        }

    def _resolve_flatten_map(
        self,
        flatten_fields: Union[
            set, list, str, tuple, builtins.dict, "FieldAccessor", FlattenMap, None
        ],
        flatten_all: bool,
    ) -> Optional[FlattenMap]:
        """
        Produce a :class:`FlattenMap` from the various input forms accepted by
        ``model_dump``. Resolves dunder strings / lists / sets / nested dicts /
        ``FieldAccessor`` chains; an already-resolved ``FlattenMap`` (passed
        during recursion) is returned as-is.

        :param flatten_fields: user spec, nested dict, or FlattenMap from recursion
        :type flatten_fields: Union[set, list, str, tuple, dict, FieldAccessor,
            FlattenMap, None]
        :param flatten_all: if True every relation flattens regardless of spec
        :type flatten_all: bool
        :return: resolved FlattenMap, or None when nothing should flatten
        :rtype: Optional[FlattenMap]
        """
        if flatten_fields is None and not flatten_all:
            excludable = getattr(self, "__ormar_excludable__", None)
            if excludable is None or keep_related_var.get():
                return None
            return excludable.flatten_map()
        return resolve_flatten_map(
            model_cls=cast(type["Model"], type(self)),
            flatten_fields=flatten_fields,
            flatten_all=flatten_all,
        )

    def model_dump_json(  # type: ignore # noqa A003
        self,
        *,
        include: Union[set, builtins.dict, None] = None,
        exclude: Union[set, builtins.dict, None] = None,
        by_alias: bool = False,
        exclude_unset: bool = False,
        exclude_defaults: bool = False,
        exclude_none: bool = False,
        exclude_primary_keys: bool = False,
        exclude_through_models: bool = False,
        flatten_fields: Union[
            set, list, str, tuple, builtins.dict, "FieldAccessor", FlattenMap, None
        ] = None,
        flatten_all: bool = False,
        **dumps_kwargs: Any,
    ) -> str:
        """
        Generate a JSON representation of the model, `include` and `exclude`
        arguments as per `model_dump()`.

        `encoder` is an optional function to supply as `default` to json.dumps(),
        other arguments as per `json.dumps()`.
        """
        data = self.model_dump(
            include=include,
            exclude=exclude,
            by_alias=by_alias,
            exclude_unset=exclude_unset,
            exclude_defaults=exclude_defaults,
            exclude_none=exclude_none,
            exclude_primary_keys=exclude_primary_keys,
            exclude_through_models=exclude_through_models,
            flatten_fields=flatten_fields,
            flatten_all=flatten_all,
        )
        return self.__pydantic_serializer__.to_json(data, warnings=False).decode()

    @classmethod
    def model_construct(
        cls: type["T"], _fields_set: Optional["SetStr"] = None, **values: Any
    ) -> "T":
        own_values = {
            k: v for k, v in values.items() if k not in cls.extract_related_names()
        }
        model = cls.__new__(cls)
        fields_values: dict[str, Any] = {}
        for name, field in cls.model_fields.items():
            if name in own_values:
                fields_values[name] = own_values[name]
            elif not field.is_required():
                fields_values[name] = field.get_default()
        fields_values.update(own_values)

        if _fields_set is None:
            _fields_set = set(values.keys())

        extra_allowed = cls.model_config.get("extra") == "allow"
        if not extra_allowed:
            fields_values.update(values)
        with contextlib.suppress(QueryDefinitionError):
            # a value that is no key is refused with its relation below
            cls.fill_shared_plain_fields(kwargs=fields_values)
        # relations are set by registration below; a raw value left in the slot
        # (a dict of a key made of foreign keys) would break the model's hash
        for name in cls.extract_related_names() & values.keys():
            fields_values[name] = None
        object.__setattr__(model, "__dict__", fields_values)
        model._initialize_internal_attributes()
        for name, field in cls.ormar_config.pk.relation_parts.items():
            if name in values:
                # the key is complete before registration reads or hashes it
                fields_values[name] = values[name] = field.expand_relationship(
                    value=values[name], child=model, to_register=False
                )
        cls._construct_relations(model=model, values=values)
        object.__setattr__(model, "__pydantic_fields_set__", _fields_set)
        return cls._pydantic_model_construct_finalizer(
            model=model, extra_allowed=extra_allowed, values=values
        )

    @classmethod
    def _pydantic_model_construct_finalizer(
        cls: type["T"], model: "T", extra_allowed: bool, **values: Any
    ) -> "T":
        """
        Recreate pydantic model_construct logic here as we do not call super method.
        """
        _extra: Union[builtins.dict[str, Any], None] = None
        if extra_allowed:  # pragma: no cover
            _extra = {}
            for k, v in values.items():
                _extra[k] = v

        if not cls.__pydantic_root_model__:
            object.__setattr__(model, "__pydantic_extra__", _extra)
            object.__setattr__(model, "__pydantic_private__", None)

        if cls.__pydantic_post_init__:
            # sets the private attributes too, when the class has any
            model.model_post_init(None)

        return model

    @classmethod
    def _construct_relations(cls: type["T"], model: "T", values: builtins.dict) -> None:
        """
        Builds and registers the related models passed to ``model_construct``,
        as ``__init__`` does: a model, a key or a dict of one (a dict holding
        only the key gives a key-only model).

        Example::

            track = Track.model_construct(id=9, title="x", album={"id": 1})
            track.album  # -> Album(id=1), key-only
            track.album.tracks  # -> [track], registered on both sides
            track = Track.model_construct(id=9, title="x", album=1)
            track.album  # -> Album(id=1), key-only

        :param model: model being constructed
        :type model: T
        :param values: values passed to ``model_construct``
        :type values: dict
        """
        present_relations = [
            relation for relation in cls.extract_related_names() if relation in values
        ]
        for relation in present_relations:
            value_to_set = values[relation]
            if not isinstance(value_to_set, list):
                value_to_set = [value_to_set]
            relation_field = cls.ormar_config.model_fields[relation]
            for value in value_to_set:
                if value is not None:
                    relation_field.expand_relationship(
                        value=value, child=model, to_register=True
                    )

    def update_from_dict(self, value_dict: builtins.dict) -> "NewBaseModel":
        """
        Updates self with values of fields passed in the dictionary.

        :param value_dict: dictionary of fields names and values
        :type value_dict: dict
        :return: self
        :rtype: NewBaseModel
        """
        for key, value in value_dict.items():
            setattr(self, key, value)
        return self

    def _convert_bytes_to_str(
        self, column_name: str, value: Any
    ) -> Union[str, builtins.dict]:
        """
        Converts value to str from bytes for represent_as_base64_str columns.

        :param column_name: name of the field
        :type column_name: str
        :param value: value fo the field
        :type value: Any
        :return: converted value if needed, else original value
        :rtype: Any
        """
        if column_name not in self._bytes_fields:
            return value
        field = self.ormar_config.model_fields[column_name]
        if (
            value is not None
            and not isinstance(value, str)
            and field.represent_as_base64_str
        ):
            return base64.b64encode(value).decode()
        return value

    def _extract_own_model_fields(self) -> builtins.dict:
        """
        Returns a dictionary with field names and values for fields that are not
        relations fields (ForeignKey, ManyToMany etc.)

        :return: dictionary of fields names and values.
        :rtype: dict
        """
        related_names = self.extract_related_names()
        self_fields = {k: v for k, v in self.__dict__.items() if k not in related_names}
        return self_fields

    def _extract_model_db_fields(self) -> builtins.dict:
        """
        Returns a dictionary with field names and values for fields that are stored in
        current model's table.

        That includes own non-relational fields ang foreign key fields.

        :return: dictionary of fields names and values.
        :rtype: dict
        """
        self_fields = self._extract_own_model_fields()
        self_fields = {
            k: v
            for k, v in self_fields.items()
            if self.get_column_alias(field_name=k) in self.ormar_config.table.columns
        }
        relation_values: dict[str, dict[str, Any]] = {}
        for field in self._extract_db_related_names():
            relation_field = cast(
                "ForeignKeyField", self.ormar_config.model_fields[field]
            )
            related = getattr(self, field)
            values = relation_field.link.values_for(related=related)
            if None in values.values() and (
                related is not None or not relation_field.nullable
            ):
                model, names = (
                    (self, (field,))
                    if related is None
                    else (relation_field.to, relation_field.target_fields())
                )
                raise ModelPersistenceError(
                    f"You cannot save {model.get_name()} "
                    f"model without {', '.join(names)} set!"
                )
            relation_values[field] = values
        self.merge_relation_values(target=self_fields, relation_values=relation_values)
        return self_fields
