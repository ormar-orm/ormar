import decimal
import math
import weakref
from types import NoneType, UnionType
from typing import (
    TYPE_CHECKING,
    Any,
    Collection,
    ForwardRef,
    Literal,
    Optional,
    TypeVar,
    Union,
    cast,
    get_args,
    get_origin,
    overload,
)

import sqlalchemy
from pydantic import BaseModel
from pydantic.fields import FieldInfo, _Unset
from sqlalchemy.sql.naming import conv

import ormar  # noqa I101
from ormar import ModelDefinitionError
from ormar.fields.relation_kind import NOT_A_RELATION, RelationKind
from ormar.fields.sqlalchemy_encrypted import (
    EncryptBackend,
    EncryptBackends,
    EncryptedString,
)

if TYPE_CHECKING:  # pragma no cover
    from ormar.models import Model, NewBaseModel


def is_model_type(value_type: type) -> bool:
    """
    Tells if values of a type are models, given as such or as weak proxies.

    Example::

        is_model_type(Album)  # -> True
        is_model_type(int)  # -> False

    :param value_type: type of a value
    :type value_type: type
    :return: whether it is a type of models
    :rtype: bool
    """
    return value_type in weakref.ProxyTypes or issubclass(value_type, BaseModel)


# types of numbers, each holding the values of the ones before it
NUMBER_TYPES: tuple[type, ...] = (bool, int, float, decimal.Decimal)


def number_of_type(value: Any, number_type: type) -> Any:
    """
    Convert a number, a float to the decimal it is written as.

    Example::

        number_of_type(value=2, number_type=float)  # -> 2.0
        number_of_type(value=0.1, number_type=Decimal)  # -> Decimal("0.1")

    :param value: number
    :type value: Any
    :param number_type: one of ``NUMBER_TYPES``, not before the type of the value
    :type number_type: type
    :return: number of the type
    :rtype: Any
    """
    from_float = isinstance(value, float) and number_type is decimal.Decimal
    return number_type(repr(value) if from_float else value)


def values_of_one_type(values: list, value_types: set[type]) -> list:
    """
    Prepare a list of values of several types for ``IN``, which binds all of
    them with the type of the first one. Mixed numbers get the widest of their
    types and ``None``, which has no type, goes last.

    Example::

        values_of_one_type(values=[2, 1.5], value_types={int, float})
        # -> [2.0, 1.5], PostgreSQL would read 1.5 as the integer 1
        values_of_one_type(values=[None, 1], value_types={NoneType, int})
        # -> [1, None]
        values_of_one_type(values=["a", 1], value_types={str, int})  # -> ["a", 1]

    :param values: values to bind
    :type values: list
    :param value_types: types of the values
    :type value_types: set[type]
    :return: values to bind, the first one of the type of all numbers
    :rtype: list
    """
    missing = [None] if NoneType in value_types else []
    known = [value for value in values if value is not None]
    known_types = value_types - {NoneType}
    if len(known_types) > 1 and known_types.issubset(NUMBER_TYPES):
        widest = max(known_types, key=NUMBER_TYPES.index)
        known = [number_of_type(value=value, number_type=widest) for value in known]
    return [*known, *missing]


def holds_model(values: Collection[Any]) -> bool:
    """
    Tells if one of the values is a model, checking each distinct type once, so
    a long list of plain keys costs one pass. Relation lists hold their models
    as weak proxies, which count as models.

    Example::

        holds_model(values=[1, 2, 3])  # -> False
        holds_model(values=[1, Album(id=2)])  # -> True
        holds_model(values=list(artist.albums))  # -> True

    :param values: values of an ``in`` filter
    :type values: Collection[Any]
    :raises QueryDefinitionError: if a value cannot be bound (see
        ``bindable_types``)
    :return: whether one of the values is a pydantic model (an ormar model)
    :rtype: bool
    """
    return any(
        map(is_model_type, ormar.queryset.expressions.bindable_types(values=values))
    )


class BaseField(FieldInfo):  # type: ignore[misc]
    """
    BaseField serves as a parent class for all basic Fields in ormar.
    It keeps all common parameters available for all fields as well as
    set of useful functions.

    All values are kept as class variables, ormar Fields are never instantiated.
    Subclasses pydantic.FieldInfo to keep the fields related
    to pydantic field types like ConstrainedStr
    """

    def __init__(self, **kwargs: Any) -> None:
        self.__type__: type = kwargs.pop("__type__", None)
        self.__pydantic_type__: type = kwargs.pop("__pydantic_type__", None)
        self.__sample__: type = kwargs.pop("__sample__", None)
        self.related_name = kwargs.pop("related_name", None)

        self.column_type: sqlalchemy.Column = kwargs.pop("column_type", None)
        self.name: str = kwargs.pop("name", None)
        self.db_alias: str = kwargs.pop("alias", None)

        self.primary_key: bool = kwargs.pop("primary_key", False)
        self.autoincrement: bool = kwargs.pop("autoincrement", False)
        self.autoincrement_explicit: bool = kwargs.pop("autoincrement_explicit", False)
        self.nullable: bool = kwargs.pop("nullable", False)
        self.sql_nullable: bool = kwargs.pop("sql_nullable", False)
        self.nullable_explicit: bool = kwargs.pop("nullable_explicit", False)
        self.sql_nullable_explicit: bool = kwargs.pop("sql_nullable_explicit", False)
        self.pydantic_type_explicit: bool = kwargs.pop("pydantic_type_explicit", False)
        self.index: bool = kwargs.pop("index", False)
        self.unique: bool = kwargs.pop("unique", False)

        self.one_to_one: bool = kwargs.pop("one_to_one", False)
        self.virtual: bool = kwargs.pop(
            "virtual", None
        )  # ManyToManyFields and reverse ForeignKeyFields
        self.is_multi: bool = kwargs.pop("is_multi", None)  # ManyToManyField
        self.is_relation: bool = kwargs.pop(
            "is_relation", None
        )  # ForeignKeyField + subclasses
        self.is_through: bool = kwargs.pop("is_through", False)  # ThroughFields
        # annotation written on the model class
        self.declared_annotation: Any = None
        # the only values the column takes, limited by a CHECK constraint: of a
        # Literal annotation, or of an int enum stored by value
        self.checked_values: tuple = kwargs.pop("checked_values", ())
        # reverse relations: name of the not nullable foreign key on the related
        # model that leads back here, set when the reverse field is registered
        self.required_back_reference: Optional[str] = kwargs.pop(
            "required_back_reference", None
        )

        self.through_relation_name = kwargs.pop("through_relation_name", None)
        self.through_reverse_relation_name = kwargs.pop(
            "through_reverse_relation_name", None
        )
        self.through_foreign_key_name: Optional[str] = kwargs.pop(
            "through_foreign_key_name", None
        )
        self.through_reverse_foreign_key_name: Optional[str] = kwargs.pop(
            "through_reverse_foreign_key_name", None
        )
        self.through_relation_nullable: bool = kwargs.pop(
            "through_relation_nullable", True
        )
        self.through_reverse_relation_nullable: bool = kwargs.pop(
            "through_reverse_relation_nullable", True
        )

        self.skip_reverse: bool = kwargs.pop("skip_reverse", False)
        self.skip_field: bool = kwargs.pop("skip_field", False)

        self.owner: type["Model"] = kwargs.pop("owner", None)
        self.to: type["Model"] = kwargs.pop("to", None)
        self.to_key_only: type["Model"] = kwargs.pop("to_key_only", None)
        self.through: type["Model"] = kwargs.pop("through", None)
        self.self_reference: bool = kwargs.pop("self_reference", False)
        self.self_reference_primary: Optional[str] = kwargs.pop(
            "self_reference_primary", None
        )
        self.orders_by: Optional[list[str]] = kwargs.pop("orders_by", None)
        self.related_orders_by: Optional[list[str]] = kwargs.pop(
            "related_orders_by", None
        )

        self.encrypt_secret: str = kwargs.pop("encrypt_secret", None)
        self.encrypt_backend: EncryptBackends = kwargs.pop(
            "encrypt_backend", EncryptBackends.NONE
        )
        self.encrypt_custom_backend: Optional[type[EncryptBackend]] = kwargs.pop(
            "encrypt_custom_backend", None
        )

        self.ormar_default: Any = kwargs.pop("default", None)
        self.server_default: Any = kwargs.pop("server_default", None)
        self.on_update: Any = kwargs.pop("on_update", None)

        self.comment: str = kwargs.pop("comment", None)

        self.represent_as_base64_str: bool = kwargs.pop(
            "represent_as_base64_str", False
        )

        for name, value in kwargs.items():
            setattr(self, name, value)

        kwargs.update(self.get_pydantic_default())
        super().__init__(**kwargs)

    def is_valid_uni_relation(self) -> bool:
        """
        Checks if field is a relation definition but only for ForeignKey relation,
        so excludes ManyToMany fields, as well as virtual ForeignKey
        (second side of FK relation).

        Is used to define if a field is a db ForeignKey column that
        should be saved/populated when dealing with internal/own
        Model columns only.

        :return: result of the check
        :rtype: bool
        """
        return not self.is_multi and not self.virtual

    @property
    def kind(self) -> RelationKind:
        """
        Relation fields override it with the kind they declare.

        :return: ``NOT_A_RELATION`` for plain fields
        :rtype: RelationKind
        """
        return NOT_A_RELATION

    def get_alias(self) -> str:
        """
        Used to translate Model column names to database column names during db queries.

        :return: returns custom database column name if defined by user,
        otherwise field name in ormar/pydantic
        :rtype: str
        """
        return self.db_alias if self.db_alias else self.name

    def get_pydantic_default(self) -> dict:
        """
        Generates base pydantic.FieldInfo with only default and optionally
        required to fix pydantic Json field being set to required=False.
        Used in an ormar Model Metaclass.

        :return: instance of base pydantic.FieldInfo
        :rtype: pydantic.FieldInfo
        """
        base = self.default_value()
        if base is None:
            base = dict(default=None) if self.nullable else dict(default=_Unset)
        return base

    def default_value(self, use_server: bool = False) -> Optional[dict]:
        """
        Returns a FieldInfo instance with populated default
        (static) or default_factory (function).
        If the field is a autoincrement primary key the default is None.
        Otherwise field have to has either default, or default_factory populated.

        If all default conditions fail None is returned.

        Used in converting to pydantic FieldInfo.

        :param use_server: flag marking if server_default should be
        treated as default value, default False
        :type use_server: bool
        :return: returns a call to pydantic.Field
        which is returning a FieldInfo instance
        :rtype: Optional[pydantic.FieldInfo]
        """
        if self.is_auto_primary_key():
            return dict(default=None)
        if self.has_default(use_server=use_server):
            default = (
                self.ormar_default
                if self.ormar_default is not None
                else self.server_default
            )
            if callable(default):
                return dict(default_factory=default)
            return dict(default=default)
        return None

    @overload
    def get_default(
        self,
        *,
        call_default_factory: Literal[True],
        validated_data: Union[dict[str, Any], None] = None,
    ) -> Any: ...

    @overload
    def get_default(self, *, call_default_factory: Literal[False] = ...) -> Any: ...

    def get_default(
        self,
        *,
        call_default_factory: bool = True,
        validated_data: Union[dict[str, Any], None] = None,
        use_server: bool = False,
    ) -> Any:  # noqa CCR001
        """
        Return default value for a field.
        If the field is Callable the function is called and actual result is returned.
        Used to populate default_values for pydantic Model in ormar Model Metaclass.

        :param use_server: flag marking if server_default should be
        treated as default value, default False
        :type use_server: bool
        :return: default value for the field if set, otherwise implicit None
        :rtype: Any
        """
        if self.has_default():
            default = (
                self.ormar_default
                if self.ormar_default is not None
                else self._get_default_server_value(use_server=use_server)
            )
            return self._get_default_callable_value(
                default=default,
                call_default_factory=call_default_factory,
            )

    def _get_default_server_value(self, use_server: bool) -> Any:  # pragma: no cover
        """
        Return default value for a server side if use_server is True
        """
        return self.server_default if use_server else None

    @staticmethod
    def _get_default_callable_value(default: Any, call_default_factory: bool) -> Any:
        """
        Return default factory value if call_default_factory is True
        and default is a callable.
        """
        return default() if (callable(default) and call_default_factory) else default

    def has_default(self, use_server: bool = True) -> bool:
        """
        Checks if the field has default value set.

        :param use_server: flag marking if server_default should be
        treated as default value, default False
        :type use_server: bool
        :return: result of the check if default value is set
        :rtype: bool
        """
        return self.ormar_default is not None or (
            self.server_default is not None and use_server
        )

    def nullable_by_server_default(self) -> bool:
        """
        Checks if the field is nullable only because of its ``server_default``.

        :return: result of the check
        :rtype: bool
        """
        return (
            self.server_default is not None
            and self.ormar_default is None
            and not self.nullable_explicit
        )

    def has_comparable_annotation(self) -> bool:
        """
        Checks if the annotation written on the model can be compared with
        ``nullable``: not for primary keys, many to many and reverse relations,
        nor when it does not tell, e.g. ``Any`` or one written as a string.

        :return: result of the check
        :rtype: bool
        """
        annotation = self.declared_annotation
        return (
            not self.primary_key
            and self.is_valid_uni_relation()
            and annotation not in (None, Any)
            and not isinstance(annotation, (str, ForwardRef, TypeVar))
        )

    def annotation_allows_none(self) -> bool:
        """
        Checks if the annotation written on the model allows None.

        :return: result of the check
        :rtype: bool
        """
        # pydantic takes the type out of ``Annotated``
        info = FieldInfo.from_annotation(self.declared_annotation)
        members = get_args(info.annotation)
        return type(None) in members or None in members

    def annotation_disagrees(self) -> bool:
        """
        Checks if the field is annotated ``Optional`` but NOT NULL, or without
        None but nullable.

        Example::

            # year: int = ormar.Integer(nullable=True)
            Album.ormar_config.model_fields["year"].annotation_disagrees()
            # -> True

        :return: result of the check
        :rtype: bool
        """
        if not self.has_comparable_annotation() or self.nullable_by_server_default():
            return False
        return self.annotation_allows_none() != self.nullable

    def literal_values(self) -> tuple:
        """
        Gives the values of a ``Literal`` annotation, ``Optional`` or not.

        Example::

            # status: Optional[Literal["draft", "done"]] = ormar.String(...)
            Album.ormar_config.model_fields["status"].literal_values()
            # -> ("draft", "done")

        :return: the values without None, empty for any other annotation
        :rtype: tuple
        """
        # pydantic takes the type out of ``Annotated``
        inner = FieldInfo.from_annotation(self.declared_annotation).annotation
        if get_origin(inner) in (Union, UnionType):
            members = [member for member in get_args(inner) if member is not type(None)]
            inner = members[0] if len(members) == 1 else None
        if get_origin(inner) is not Literal:
            return ()
        return tuple(value for value in get_args(inner) if value is not None)

    def keeps_literal(self) -> bool:
        """
        Checks if a ``Literal`` annotation becomes the type of the field: of a
        string or integer field without an explicit ``overwrite_pydantic_type``.

        :return: result of the check
        :rtype: bool
        """
        return (
            self.__type__ in (str, int)
            and not self.is_relation
            and not self.pydantic_type_explicit
        )

    def can_store(self, value: Any) -> bool:
        """
        Checks if a string or integer field can store a ``Literal`` value.

        :param value: value of the ``Literal`` annotation
        :type value: Any
        :return: whether the value has the type and the length of the field
        :rtype: bool
        """
        if isinstance(value, bool) or not isinstance(value, self.__type__):
            return False
        max_length = getattr(self, "max_length", None)
        return max_length is None or len(cast(str, value)) <= max_length

    def default_outside(self, values: tuple) -> bool:
        """
        Checks if the default written in the field is none of the given values.
        Functions and SQL expressions are not known in advance, so they pass.

        :param values: values the field takes
        :type values: tuple
        :return: whether the default, or the ``server_default``, is another value
        :rtype: bool
        """
        default = self.ormar_default
        if default is not None and not callable(default):
            return default not in values
        server_default = self.server_default
        return isinstance(server_default, str) and server_default not in map(
            str, values
        )

    def apply_literal_annotation(self) -> None:
        """
        Keeps a ``Literal`` annotation of a string or integer field as its
        pydantic type, and its values for the CHECK constraint of the column.
        Enum members among the values count as the strings or integers they are.

        Example::

            # status: Literal["draft", "published"] = ormar.String(max_length=10)
            Album.ormar_config.model_fields["status"].checked_values
            # -> ("draft", "published")
            Album(status="archived")
            # -> ValidationError

        :raises ModelDefinitionError: if a value does not fit the field, or the
            default is none of the values
        :return: None
        :rtype: None
        """
        given = self.literal_values()
        if not given or not self.keeps_literal():
            return
        if not all(self.can_store(value=value) for value in given):
            raise ModelDefinitionError(
                f"Literal annotation of field {self.name} has values {given!r} that "
                f"do not fit the field: a string field takes str values up to its "
                f"max_length, an integer field takes int values."
            )
        # enum members become the strings or integers they are stored as
        values = tuple(
            str.__str__(value) if isinstance(value, str) else int(value)
            for value in given
        )
        if self.default_outside(values=values):
            raise ModelDefinitionError(
                f"The default of field {self.name} is not one of the values of its "
                f"Literal annotation: {values!r}."
            )
        self.checked_values = values
        self.__pydantic_type__ = Literal[values]  # type: ignore[assignment]

    def has_on_update(self) -> bool:
        """
        Checks if the field has an on_update value or callable configured.

        :return: result of the check if on_update value is set
        :rtype: bool
        """
        return self.on_update is not None

    def get_on_update(self) -> Any:
        """
        Resolves the on_update value, calling it if it is a callable.

        :return: resolved on_update value
        :rtype: Any
        """
        return self.on_update() if callable(self.on_update) else self.on_update

    def is_auto_primary_key(self) -> bool:
        """
        Checks if field is first a primary key and if it,
        it's than check if it's set to autoincrement.
        Autoincrement primary_key is nullable/optional.

        :return: result of the check for primary key and autoincrement
        :rtype: bool
        """
        if self.primary_key:
            return self.autoincrement
        return False

    def construct_constraints(self) -> list:
        """
        Builds the sqlalchemy ForeignKeys of the field's column. Plain fields
        have none, relation fields build them from their link.

        :return: list of sqlalchemy foreign keys
        :rtype: list[sqlalchemy.schema.ForeignKey]
        """
        return []

    def get_columns(self) -> list[sqlalchemy.Column]:
        """
        :return: the table columns of the field, one for plain fields
        :rtype: list[sqlalchemy.Column]
        """
        return [self.get_column(self.get_alias())]

    def column_aliases(self) -> tuple[str, ...]:
        """
        :return: names of the table columns of the field
        :rtype: tuple[str, ...]
        """
        return (self.get_alias(),)

    def dumps_raw_value(self) -> bool:
        """
        Tells if ``model_dump()`` gives the value of the field as the model holds
        it. A ``Literal`` pydantic type changes no value. Used by
        ``Model.dumps_raw_values()``.

        Example::

            # name: str = ormar.String(max_length=100)
            Album.ormar_config.model_fields["name"].dumps_raw_value()
            # -> True

            # cover: bytes = ormar.LargeBinary(represent_as_base64_str=True, ...)
            Album.ormar_config.model_fields["cover"].dumps_raw_value()
            # -> False

        :return: whether the dumped value is the value of the field
        :rtype: bool
        """
        if self.is_relation:
            return True
        if self.represent_as_base64_str:
            return False
        pydantic_type = self.__pydantic_type__
        return pydantic_type is self.__type__ or get_origin(pydantic_type) is Literal

    def takes_row_values(self) -> bool:
        """
        Tells if the values the column type gives for a database row are set
        on the model as they are. A ``Literal`` annotation changes no value, so
        such a field takes them too, also a value outside of the ``Literal``.
        Used by ``trusted_row_construction()``.

        Example::

            # status: Literal["draft", "published"] = ormar.String(max_length=10)
            Album.ormar_config.model_fields["status"].takes_row_values()
            # -> True

            # secret: str = ormar.String(max_length=100, encrypt_secret="x", ...)
            Album.ormar_config.model_fields["secret"].takes_row_values()
            # -> False

        :return: whether rows need no validation of the field
        :rtype: bool
        """
        validated = self.encrypt_secret or self.pydantic_type_explicit
        return self.dumps_raw_value() and not validated

    def filter_value(self, value: Any) -> Any:
        """
        Convert a value a filter compares the field with into the value the
        column stores. A model is replaced by its primary key, other values
        are bound as given. Fields storing something else override it.

        Example::

            title = Book.ormar_config.model_fields["title"]
            title.filter_value(value="abc")  # -> "abc"
            # Book.id, filter(id=book)
            Book.ormar_config.model_fields["id"].filter_value(value=Book(id=1))
            # -> 1

        :param value: compared value
        :type value: Any
        :return: value to bind
        :rtype: Any
        """
        return value.pk if isinstance(value, ormar.Model) else value

    def filter_values(self, values: list) -> list:
        """
        Convert the values of an ``in`` or ``not_in`` filter, each like
        ``filter_value``. The values are checked by their types, so a long list
        of keys costs one pass.

        Example::

            author = Book.ormar_config.model_fields["author"]
            author.filter_values(values=[1, 2])  # -> the same list
            author.filter_values(values=[Author(id=1), 2])  # -> [1, 2]

        :param values: compared values
        :type values: list
        :return: values to bind
        :rtype: list
        """
        value_types = ormar.queryset.expressions.bindable_types(values=values)
        return self.converted_values(values=values, value_types=value_types)

    def converted_values(self, values: list, value_types: set[type]) -> list:
        """
        Convert the values of a list. One without models whose values have one
        type is returned as it is (see ``values_of_one_type``).
        A boolean field keeps the numbers, as it does not compare with them on
        PostgreSQL.

        Example::

            score = Book.ormar_config.model_fields["score"]
            score.converted_values(values=[1, 2], value_types={int})
            # -> the same list
            score.converted_values(values=[1, 2.5], value_types={int, float})
            # -> [1.0, 2.5]

        :param values: compared values
        :type values: list
        :param value_types: types of the values
        :type value_types: set[type]
        :return: values to bind
        :rtype: list
        """
        if any(map(is_model_type, value_types)):
            values = [self.filter_value(value=value) for value in values]
            value_types = set(map(type, values))
        if len(value_types) < 2 or self.__type__ is bool:
            return values
        return values_of_one_type(values=values, value_types=value_types)

    def construct_table_constraints(self, table_name: str) -> list:
        """
        Builds the table-level constraints a field adds to its table. For a
        plain field that is the CHECK limiting a ``Literal`` annotated column,
        or an int enum stored by value, to its values; subclasses add their
        own (unsigned integers, foreign keys of several columns). Called when
        the model's table is built.

        Example::

            # status: Literal["draft", "published"] = ormar.String(max_length=10)
            field = Album.ormar_config.model_fields["status"]
            field.construct_table_constraints(table_name="albums")
            # [CheckConstraint named "ck_albums_status_in"], in DDL:
            # CONSTRAINT ck_albums_status_in CHECK (status IN ('draft', 'published'))
            # name: str = ormar.String(max_length=10)
            name_field = Album.ormar_config.model_fields["name"]
            name_field.construct_table_constraints(table_name="albums")  # []

        :param table_name: name of the table of the field, which named
            constraints include as MySQL needs their names unique per schema
        :type table_name: str
        :return: table-level constraints of the field: the CHECK limiting a
            column to its ``checked_values`` (not for encrypted columns, which
            store ciphertext), none otherwise
        :rtype: list
        """
        if not self.checked_values or self.encrypt_secret:
            return []
        column: sqlalchemy.ColumnClause = sqlalchemy.column(self.get_alias())
        return [
            sqlalchemy.CheckConstraint(
                column.in_(self.checked_values),
                name=conv(f"ck_{table_name}_{self.get_alias()}_in"),
            )
        ]

    def get_column(self, name: str) -> sqlalchemy.Column:
        """
        Returns definition of sqlalchemy.Column used in creation of sqlalchemy.Table.
        Populates name, column type constraints, as well as a number of parameters like
        primary_key, index, unique, nullable, default and server_default.

        :param name: name of the db column - used if alias is not set
        :type name: str
        :return: actual definition of the database column as sqlalchemy requires.
        :rtype: sqlalchemy.Column
        """
        if self.encrypt_backend == EncryptBackends.NONE:
            column: sqlalchemy.Column = sqlalchemy.Column(
                self.db_alias or name,
                self.column_type,
                *self.construct_constraints(),
                primary_key=self.primary_key,
                autoincrement=self.autoincrement,
                nullable=self.sql_nullable,
                index=self.index,
                unique=self.unique,
                default=self.ormar_default,
                server_default=self.get_column_server_default(),
                comment=self.comment,
            )
        else:
            column = self._get_encrypted_column(name=name)
        return column

    def get_column_server_default(self) -> Any:
        """
        Returns the server default of the database column: the explicit
        server_default when set, otherwise the one derived from a simple literal
        default (see get_literal_server_default) so that rows added outside
        ormar, and existing rows when the column is added, get the default too.
        The field's own server_default stays unchanged.

        :return: server default passed to sqlalchemy.Column
        :rtype: Any
        """
        if self.server_default is not None:
            return self.server_default
        return self.get_literal_server_default()

    def get_literal_server_default(self) -> Any:
        """
        Derives a server default from a simple literal default: bool, int,
        float, Decimal, or str on a String (not Text) column. Primary keys,
        relations and encrypted fields never get one.

        :return: derived server default or None if the default is not a literal
        :rtype: Any
        """
        default = self.ormar_default
        if (
            default is None
            or self.primary_key
            or self.is_relation
            or self.encrypt_secret
        ):
            return None
        field_type = self.__type__
        if field_type is bool and type(default) is bool:
            return sqlalchemy.text("true" if default else "false")
        if field_type is int and type(default) is int:
            return sqlalchemy.text(str(default))
        if field_type is float and type(default) in (int, float):
            try:
                number = float(default)
            except OverflowError:
                return None
            return sqlalchemy.text(repr(number)) if math.isfinite(number) else None
        if field_type is decimal.Decimal and type(default) in (int, decimal.Decimal):
            literal = decimal.Decimal(default)
            return (
                sqlalchemy.text(format(literal, "f")) if literal.is_finite() else None
            )
        if (
            field_type is str
            and type(default) is str
            and not isinstance(self.column_type, sqlalchemy.Text)
        ):
            return default
        return None

    def _get_encrypted_column(self, name: str) -> sqlalchemy.Column:
        """
        Returns EncryptedString column type instead of actual column.

        :param name: column name
        :type name: str
        :return: newly defined column
        :rtype:  sqlalchemy.Column
        """
        if self.primary_key or self.is_relation:
            raise ModelDefinitionError(
                "Primary key field and relations fields cannot be encrypted!"
            )
        column: sqlalchemy.Column = sqlalchemy.Column(
            self.db_alias or name,
            EncryptedString(
                _field_type=self,
                encrypt_secret=self.encrypt_secret,
                encrypt_backend=self.encrypt_backend,
                encrypt_custom_backend=self.encrypt_custom_backend,
            ),
            nullable=self.sql_nullable,
            index=self.index,
            unique=self.unique,
            default=self.ormar_default,
            server_default=self.server_default,
        )
        return column

    def expand_relationship(
        self,
        value: Any,
        child: Union["Model", "NewBaseModel"],
        to_register: bool = True,
    ) -> Any:
        """
        Function overwritten for relations, in basic field the value is returned as is.
        For relations the child model is first constructed (if needed),
        registered in relation and returned.
        For relation fields the value can be a pk value (Any type of field),
        dict (from Model) or actual instance/list of a "Model".

        :param value: a Model field value, returned untouched for non relation fields.
        :type value: Any
        :param child: a child Model to register
        :type child: Union["Model", "NewBaseModel"]
        :param to_register: flag if the relation should be set in RelationshipManager
        :type to_register: bool
        :return: returns untouched value for normal fields, expands only for relations
        :rtype: Any
        """
        return value  # pragma: no cover

    def set_self_reference_flag(self) -> None:
        """
        Sets `self_reference` to True if field to and owner are same model.
        :return: None
        :rtype: None
        """
        if self.owner is not None and (
            self.owner == self.to or self.owner.ormar_config == self.to.ormar_config
        ):
            self.self_reference = True
            self.self_reference_primary = self.name

    def has_unresolved_forward_refs(self) -> bool:
        """
        Verifies if the filed has any ForwardRefs that require updating before the
        model can be used.

        :return: result of the check
        :rtype: bool
        """
        return False

    def evaluate_forward_ref(self, globalns: Any, localns: Any) -> None:
        """
        Evaluates the ForwardRef to actual Field based on global and local namespaces

        :param globalns: global namespace
        :type globalns: Any
        :param localns: local namespace
        :type localns: Any
        :return: None
        :rtype: None
        """

    def get_related_name(self) -> str:
        """
        Returns name to use for reverse relation.
        It's either set as `related_name` or by default it's owner model. get_name + 's'
        :return: name of the related_name or default related name.
        :rtype: str
        """
        return ""  # pragma: no cover
