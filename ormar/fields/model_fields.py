import datetime
import decimal
import uuid
from enum import Enum as E
from enum import EnumMeta
from functools import cached_property
from typing import Any, Optional

import pydantic
import sqlalchemy
from sqlalchemy.dialects import mysql
from sqlalchemy.sql.naming import conv

import ormar  # noqa I101
from ormar import ModelDefinitionError  # noqa I101
from ormar.fields import sqlalchemy_uuid
from ormar.fields.base import BaseField  # noqa I101
from ormar.fields.sqlalchemy_encrypted import EncryptBackends

try:
    from typing import Self  # type: ignore
except ImportError:  # pragma: no cover
    from typing_extensions import Self  # type: ignore


def is_field_nullable(
    nullable: Optional[bool],
    default: Any,
    server_default: Any,
) -> bool:
    """
    Checks if the given field should be nullable/ optional based on parameters given.

    :param nullable: flag explicit setting a column as nullable
    :type nullable: Optional[bool]
    :param default: value or function to be called as default in python
    :type default: Any
    :param server_default: function to be called as default by sql server
    :type server_default: Any
    :return: result of the check
    :rtype: bool
    """
    if nullable is None:
        return default is not None or server_default is not None
    return nullable


def is_auto_primary_key(primary_key: bool, autoincrement: bool) -> bool:
    """
    Checks if field is an autoincrement pk -> if yes it's optional.

    :param primary_key: flag if field is a pk field
    :type primary_key: bool
    :param autoincrement: flag if field should be autoincrement
    :type autoincrement: bool
    :return: result of the check
    :rtype: bool
    """
    return primary_key and autoincrement


class ModelFieldFactory:
    """
    Default field factory that construct Field classes and populated their values.
    """

    _bases: Any = (BaseField,)
    _type: Any = None
    _sample: Any = None

    def __new__(cls, *args: Any, **kwargs: Any) -> Self:  # type: ignore
        cls.validate(**kwargs)

        default = kwargs.pop("default", None)
        server_default = kwargs.pop("server_default", None)
        nullable = kwargs.pop("nullable", None)
        sql_nullable = kwargs.pop("sql_nullable", None)

        primary_key = kwargs.pop("primary_key", False)
        autoincrement_explicit = kwargs.pop(
            "autoincrement_explicit", "autoincrement" in kwargs
        )
        autoincrement = kwargs.pop("autoincrement", False)

        encrypt_secret = kwargs.pop("encrypt_secret", None)
        encrypt_backend = kwargs.pop("encrypt_backend", EncryptBackends.NONE)
        encrypt_custom_backend = kwargs.pop("encrypt_custom_backend", None)

        overwrite_pydantic_type = kwargs.pop("overwrite_pydantic_type", None)
        pydantic_type_explicit = overwrite_pydantic_type is not None

        nullable_explicit = nullable is not None
        sql_nullable_explicit = sql_nullable is not None
        nullable = is_field_nullable(
            nullable, default, server_default
        ) or is_auto_primary_key(primary_key, autoincrement)
        sql_nullable = (
            False
            if primary_key
            else (nullable if sql_nullable is None else sql_nullable)
        )

        enum_class = kwargs.pop("enum_class", None)
        field_type = cls._type if enum_class is None else enum_class

        namespace = dict(
            __type__=field_type,
            __pydantic_type__=(
                overwrite_pydantic_type
                if overwrite_pydantic_type is not None
                else field_type
            ),
            __sample__=cls._sample,
            alias=kwargs.pop("name", None),
            name=None,
            primary_key=primary_key,
            default=default,
            server_default=server_default,
            nullable=nullable,
            annotation=field_type,
            sql_nullable=sql_nullable,
            nullable_explicit=nullable_explicit,
            sql_nullable_explicit=sql_nullable_explicit,
            pydantic_type_explicit=pydantic_type_explicit,
            index=kwargs.pop("index", False),
            unique=kwargs.pop("unique", False),
            autoincrement=autoincrement,
            autoincrement_explicit=autoincrement_explicit,
            column_type=cls.get_column_type(
                **kwargs, sql_nullable=sql_nullable, enum_class=enum_class
            ),
            encrypt_secret=encrypt_secret,
            encrypt_backend=encrypt_backend,
            encrypt_custom_backend=encrypt_custom_backend,
            **kwargs,
        )
        Field = type(cls.__name__, cls._bases, {})
        return Field(**namespace)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:  # pragma no cover
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return None

    @classmethod
    def validate(cls, **kwargs: Any) -> None:  # pragma no cover
        """
        Used to validate if all required parameters on a given field type are set.
        :param kwargs: all params passed during construction
        :type kwargs: Any
        """


class String(ModelFieldFactory, str):
    """
    String field factory that construct Field classes and populated their values.
    """

    _type = str
    _sample = "string"

    def __new__(  # type: ignore # noqa CFQ002
        cls,
        *,
        max_length: int,
        min_length: Optional[int] = None,
        regex: Optional[str] = None,
        **kwargs: Any,
    ) -> Self:  # type: ignore
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return sqlalchemy.String(length=kwargs.get("max_length"))

    @classmethod
    def validate(cls, **kwargs: Any) -> None:
        """
        Used to validate if all required parameters on a given field type are set.
        :param kwargs: all params passed during construction
        :type kwargs: Any
        """
        max_length = kwargs.get("max_length", -1)
        if max_length <= 0:
            raise ModelDefinitionError(
                "Parameter max_length is required for field String"
            )


# MySQL and MariaDB: UNSIGNED integer columns, fractional seconds only when
# DATETIME / TIME are given a precision
MYSQL_DIALECTS = ("mysql", "mariadb")

# microseconds, the precision of python datetime and time
FRACTIONAL_SECONDS_PRECISION = 6


def unsigned_on_mysql(column_type: Any, mysql_type: Any, unsigned: bool) -> Any:
    """
    Return the integer column type, made ``UNSIGNED`` on MySQL and MariaDB when
    ``unsigned`` is set. Other databases have no unsigned integers and keep the
    plain type::

        unsigned_on_mysql(sqlalchemy.Integer(), mysql.INTEGER, True)
        # MySQL: INTEGER UNSIGNED, PostgreSQL / SQLite: INTEGER

    :param column_type: integer column type
    :type column_type: Any
    :param mysql_type: MySQL integer type of the same size
    :type mysql_type: Any
    :param unsigned: whether the column is unsigned
    :type unsigned: bool
    :return: column type
    :rtype: Any
    """
    if not unsigned:
        return column_type
    return column_type.with_variant(mysql_type(unsigned=True), *MYSQL_DIALECTS)


def creates_unsigned_check(ddl: Any, target: Any, bind: Any, **kwargs: Any) -> bool:
    """
    Return whether the ``>= 0`` check of an unsigned column is created: on
    MySQL and MariaDB the column is ``UNSIGNED`` and needs no check.

    :param ddl: DDL element being created
    :type ddl: Any
    :param target: table of the constraint
    :type target: Any
    :param bind: connection the DDL runs on
    :type bind: Any
    :param kwargs: ``dialect`` and other details of the DDL run
    :type kwargs: Any
    :return: True on databases without unsigned integers
    :rtype: bool
    """
    return kwargs["dialect"].name not in MYSQL_DIALECTS


class IntegerField(BaseField):
    """
    Field of an integer column. An unsigned one gets a check on databases
    without unsigned integers::

        CHECK (id >= 0)  -- PostgreSQL, SQLite; MySQL uses INTEGER UNSIGNED
    """

    unsigned: bool = False

    def construct_table_constraints(self, table_name: str) -> list:
        """
        Adds the ``>= 0`` CHECK of an unsigned integer column to the
        constraints of the field. The check is created only on databases
        without unsigned integers (MySQL uses ``INTEGER UNSIGNED`` instead).

        Example::

            # plays: int = ormar.Integer(unsigned=True, default=0)
            field = Album.ormar_config.model_fields["plays"]
            field.construct_table_constraints(table_name="albums")
            # [CheckConstraint "ck_albums_plays_unsigned"], in SQLite DDL:
            # CONSTRAINT ck_albums_plays_unsigned CHECK (plays >= 0)

        :param table_name: name of the table of the field, used in the names
        :type table_name: str
        :return: the constraints of the field plus the ``>= 0`` check of an
            unsigned column
        :rtype: list
        """
        constraints = super().construct_table_constraints(table_name=table_name)
        if not self.unsigned:
            return constraints
        check = sqlalchemy.CheckConstraint(
            sqlalchemy.column(self.get_alias()) >= 0,
            name=conv(f"ck_{table_name}_{self.get_alias()}_unsigned"),
        )
        return [*constraints, check.ddl_if(callable_=creates_unsigned_check)]


class Integer(ModelFieldFactory, int):
    """
    Integer field factory that construct Field classes and populated their values.
    """

    _bases = (IntegerField,)
    _type = int
    _sample = 0

    def __new__(  # type: ignore
        cls,
        *,
        minimum: Optional[int] = None,
        maximum: Optional[int] = None,
        multiple_of: Optional[int] = None,
        unsigned: bool = False,
        **kwargs: Any,
    ) -> Self:
        if unsigned and minimum is None:
            minimum = 0
        autoincrement = kwargs.pop("autoincrement", None)
        autoincrement_explicit = autoincrement is not None
        autoincrement = (
            autoincrement
            if autoincrement is not None
            else kwargs.get("primary_key", False)
        )
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        kwargs["ge"] = kwargs["minimum"]
        kwargs["le"] = kwargs["maximum"]
        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return unsigned_on_mysql(
            sqlalchemy.Integer(), mysql.INTEGER, kwargs.get("unsigned", False)
        )


class Text(ModelFieldFactory, str):
    """
    Text field factory that construct Field classes and populated their values.
    """

    _type = str
    _sample = "text"

    def __new__(cls, **kwargs: Any) -> Self:  # type: ignore
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return sqlalchemy.Text()


class Float(ModelFieldFactory, float):
    """
    Float field factory that construct Field classes and populated their values.
    """

    _type = float
    _sample = 0.0

    def __new__(  # type: ignore
        cls,
        *,
        minimum: Optional[float] = None,
        maximum: Optional[float] = None,
        multiple_of: Optional[int] = None,
        **kwargs: Any,
    ) -> Self:
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        kwargs["ge"] = kwargs["minimum"]
        kwargs["le"] = kwargs["maximum"]
        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return sqlalchemy.Float()


class Boolean(ModelFieldFactory, int):
    """
    Boolean field factory that construct Field classes and populated their values.
    """

    _type = bool
    _sample = True

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return sqlalchemy.Boolean()


class DateTime(ModelFieldFactory, datetime.datetime):
    """
    DateTime field factory that construct Field classes and populated their values.
    On MySQL and MariaDB the column is ``DATETIME(6)``, so microseconds are kept.

    Example::

        class Event(ormar.Model):
            ormar_config = base_ormar_config.copy(tablename="events")

            id: int = ormar.Integer(primary_key=True)
            starts: datetime.datetime = ormar.DateTime(timezone=True)


        # MySQL:      starts DATETIME(6) NOT NULL
        # PostgreSQL: starts TIMESTAMP WITH TIME ZONE NOT NULL
        # SQLite:     starts DATETIME NOT NULL
    """

    _type = datetime.datetime
    _sample = "datetime"

    def __new__(  # type: ignore # noqa CFQ002
        cls, *, timezone: bool = False, **kwargs: Any
    ) -> Self:  # type: ignore
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        timezone = kwargs.get("timezone", False)
        return sqlalchemy.DateTime(timezone=timezone).with_variant(
            mysql.DATETIME(timezone=timezone, fsp=FRACTIONAL_SECONDS_PRECISION),
            *MYSQL_DIALECTS,
        )


class Date(ModelFieldFactory, datetime.date):
    """
    Date field factory that construct Field classes and populated their values.
    """

    _type = datetime.date
    _sample = "date"

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return sqlalchemy.Date()


class Time(ModelFieldFactory, datetime.time):
    """
    Time field factory that construct Field classes and populated their values.
    On MySQL and MariaDB the column is ``TIME(6)``, so microseconds are kept.

    Example::

        class Event(ormar.Model):
            ormar_config = base_ormar_config.copy(tablename="events")

            id: int = ormar.Integer(primary_key=True)
            at: datetime.time = ormar.Time()


        # MySQL:      at TIME(6) NOT NULL
        # PostgreSQL: at TIME WITHOUT TIME ZONE NOT NULL
        # SQLite:     at TIME NOT NULL
    """

    _type = datetime.time
    _sample = "time"

    def __new__(  # type: ignore # noqa CFQ002
        cls, *, timezone: bool = False, **kwargs: Any
    ) -> Self:  # type: ignore
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        timezone = kwargs.get("timezone", False)
        return sqlalchemy.Time(timezone=timezone).with_variant(
            mysql.TIME(timezone=timezone, fsp=FRACTIONAL_SECONDS_PRECISION),
            *MYSQL_DIALECTS,
        )


class JSON(ModelFieldFactory, pydantic.Json):
    """
    JSON field factory that construct Field classes and populated their values.
    """

    _type = pydantic.Json
    _sample = '{"json": "json"}'

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return sqlalchemy.JSON(none_as_null=kwargs.get("sql_nullable", False))


class LargeBinary(ModelFieldFactory, bytes):
    """
    LargeBinary field factory that construct Field classes
    and populated their values.
    """

    _type = bytes
    _sample = "bytes"

    def __new__(  # type: ignore # noqa CFQ002
        cls, *, max_length: int, represent_as_base64_str: bool = False, **kwargs: Any
    ) -> Self:  # type: ignore
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return sqlalchemy.LargeBinary(length=kwargs.get("max_length"))

    @classmethod
    def validate(cls, **kwargs: Any) -> None:
        """
        Used to validate if all required parameters on a given field type are set.
        :param kwargs: all params passed during construction
        :type kwargs: Any
        """
        max_length = kwargs.get("max_length", None)
        if max_length <= 0:
            raise ModelDefinitionError(
                "Parameter max_length is required for field LargeBinary"
            )


class BigInteger(Integer, int):
    """
    BigInteger field factory that construct Field classes and populated their values.
    """

    _type = int
    _sample = 0

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return unsigned_on_mysql(
            sqlalchemy.BigInteger(), mysql.BIGINT, kwargs.get("unsigned", False)
        )


class SmallInteger(Integer, int):
    """
    SmallInteger field factory that construct Field classes and populated their values.
    """

    _type = int
    _sample = 0

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        return unsigned_on_mysql(
            sqlalchemy.SmallInteger(), mysql.SMALLINT, kwargs.get("unsigned", False)
        )


class Decimal(ModelFieldFactory, decimal.Decimal):
    """
    Decimal field factory that construct Field classes and populated their values.
    """

    _type = decimal.Decimal
    _sample = 0.0

    def __new__(  # type: ignore # noqa CFQ002
        cls,
        *,
        minimum: Optional[float] = None,
        maximum: Optional[float] = None,
        multiple_of: Optional[int] = None,
        precision: Optional[int] = None,
        scale: Optional[int] = None,
        max_digits: Optional[int] = None,
        decimal_places: Optional[int] = None,
        **kwargs: Any,
    ) -> Self:
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        kwargs["ge"] = kwargs["minimum"]
        kwargs["le"] = kwargs["maximum"]

        if kwargs.get("max_digits"):
            kwargs["precision"] = kwargs["max_digits"]
        elif kwargs.get("precision"):
            kwargs["max_digits"] = kwargs["precision"]

        if kwargs.get("decimal_places"):
            kwargs["scale"] = kwargs["decimal_places"]
        elif kwargs.get("scale"):
            kwargs["decimal_places"] = kwargs["scale"]

        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        precision = kwargs.get("precision")
        scale = kwargs.get("scale")
        return sqlalchemy.DECIMAL(precision=precision, scale=scale)

    @classmethod
    def validate(cls, **kwargs: Any) -> None:
        """
        Used to validate if all required parameters on a given field type are set.
        :param kwargs: all params passed during construction
        :type kwargs: Any
        """
        precision = kwargs.get("precision")
        scale = kwargs.get("scale")
        if precision is None or precision < 0 or scale is None or scale < 0:
            raise ModelDefinitionError(
                "Parameters scale and precision are required for field Decimal"
            )


class UUID(ModelFieldFactory, uuid.UUID):
    """
    UUID field factory that construct Field classes and populated their values.
    """

    _type = uuid.UUID
    _sample = "uuid"

    def __new__(  # type: ignore # noqa CFQ002
        cls, *, uuid_format: str = "hex", **kwargs: Any
    ) -> Self:
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }

        return super().__new__(cls, **kwargs)

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return proper type of db column for given field type.
        Accepts required and optional parameters that each column type accepts.

        :param kwargs: key, value pairs of sqlalchemy options
        :type kwargs: Any
        :return: initialized column with proper options
        :rtype: sqlalchemy Column
        """
        uuid_format = kwargs.get("uuid_format", "hex")
        return sqlalchemy_uuid.UUID(uuid_format=uuid_format)


# ``name`` is not forwarded: ormar uses it for the column name
_SQLALCHEMY_ENUM_KWARGS = frozenset(
    {
        "native_enum",
        "create_constraint",
        "values_callable",
        "validate_strings",
        "length",
        "schema",
        "metadata",
        "inherit_schema",
        "quote",
    }
)


def stores_integers(enum_class: Any, store_values: bool) -> bool:
    """
    Tells if an ``Enum`` field is an ``int`` enum stored by value: its column is
    an ``IntegerEnum`` with a CHECK of the values.

    Example::

        # class Priority(enum.IntEnum)
        stores_integers(enum_class=Priority, store_values=True)
        # -> True

        stores_integers(enum_class=Priority, store_values=False)
        # -> False

    :param enum_class: enum of the field, not checked yet
    :type enum_class: Any
    :param store_values: whether the field stores the values of the members
    :type store_values: bool
    :return: whether the column holds the integers of the members
    :rtype: bool
    """
    return (
        store_values
        and isinstance(enum_class, EnumMeta)
        and issubclass(enum_class, int)
    )


class IntegerEnum(sqlalchemy.types.TypeDecorator):
    """
    Integer column of an ``int`` enum: stores the member's value and loads it
    back as the member. The CHECK limiting the column to the enum's values is
    a constraint of the table (see ``BaseField.construct_table_constraints``)::

        country INTEGER CHECK (country IN (1, 2))
    """

    impl = sqlalchemy.Integer
    cache_ok = True

    def __init__(self, enum_class: Optional[type[E]] = None) -> None:
        """
        :param enum_class: enum of the column; left out in Alembic migrations,
            which render the type without it and only need the integer column
        :type enum_class: Optional[type[E]]
        """
        super().__init__()
        self.enum_class = enum_class

    def process_bind_param(self, value: Any, dialect: Any) -> Optional[int]:
        return None if value is None else int(value)

    def process_result_value(self, value: Any, dialect: Any) -> Any:
        if value is None or self.enum_class is None:
            return value
        return self.enum_class(value)


def is_hashable(value: Any) -> bool:
    """
    Tells if a value can be a dictionary key. The value is hashed, as a tuple
    has a hash only when its items have one.

    Example::

        is_hashable(value=(1, 2))  # -> True
        is_hashable(value=([1], 2))  # -> False

    :param value: checked value
    :type value: Any
    :return: whether the value has a hash
    :rtype: bool
    """
    try:
        hash(value)
    except TypeError:
        return False
    return True


class EnumField(BaseField):
    """
    Field of an enum column. Filters take a member, its name or its value::

        Book.objects.filter(kind=Kind.POEM)  # the same as kind="POEM"
    """

    @cached_property
    def members_by_value(self) -> dict[Any, E]:
        """
        Members by everything a filter may name them with. One key can mean two
        members: the form the column stores wins, then the name, then the value.

        Example::

            # class Kind(enum.Enum): POEM = "poem"
            Book.ormar_config.model_fields["kind"].members_by_value
            # -> {"poem": Kind.POEM, "POEM": Kind.POEM}

        :return: members by value, name and stored form; a value with no hash
            is left out
        :rtype: dict[Any, E]
        """
        named = self.__type__.__members__
        by_value = {
            member.value: member
            for member in named.values()
            if is_hashable(value=member.value)
        }
        return {**by_value, **named, **self.members_by_stored()}

    def members_by_stored(self) -> dict[Any, E]:
        """
        Members by the strings a ``sqlalchemy.Enum`` column stores for them,
        which are names, or values with ``store_values`` and
        ``values_callable``.

        Example::

            # ormar.Enum(enum_class=Kind, store_values=True), Kind.POEM = "poem"
            Book.ormar_config.model_fields["kind"].members_by_stored()
            # -> {"poem": Kind.POEM}

        :return: members by stored string, empty for an integer column
        :rtype: dict[Any, E]
        """
        if isinstance(self.column_type, IntegerEnum):
            return {}
        named = self.__type__.__members__
        members = [member for name, member in named.items() if member.name == name]
        return dict(zip(self.column_type.enums, members))

    def filter_value(self, value: Any) -> Any:
        """
        Replace a model by its key, then the name, the value or the stored form
        of a member by the member. A number no member has is bound as text, as the
        column stores text, so it matches no row (PostgreSQL reports it, as it
        does for any value its enum type lacks). Other values are bound as given,
        so the column type refuses what is no value of the enum.

        Example::

            # class Size(enum.IntEnum): SMALL = 1
            size = Book.ormar_config.model_fields["size"]
            size.filter_value(value=1)  # -> Size.SMALL
            size.filter_value(value="SMALL")  # -> Size.SMALL
            size.filter_value(value=7)  # -> "7"
            size.filter_value(value=Color.RED)  # -> Color.RED, refused

        :param value: compared value
        :type value: Any
        :return: value to bind
        :rtype: Any
        """
        value = super().filter_value(value=value)
        if value is None or isinstance(value, self.__type__):
            return value
        try:
            member = self.members_by_value.get(value)
        except TypeError:  # a value with no hash, e.g. a list
            member = next((kind for kind in self.__type__ if kind.value == value), None)
        if member is not None:
            return member
        return str(value) if self.is_unknown_number(value=value) else value

    def is_unknown_number(self, value: Any) -> bool:
        """
        :param value: value no member has
        :type value: Any
        :return: whether it is a number, compared with a column storing text
        :rtype: bool
        """
        stores_text = not isinstance(self.column_type, IntegerEnum)
        return stores_text and type(value) in (int, float, bool)

    def filter_values(self, values: list) -> list:
        """
        Convert the values of an ``in`` filter, each like ``filter_value``. A
        list of members only is returned as it is.

        Example::

            size = Book.ormar_config.model_fields["size"]
            size.filter_values(values=[Size.SMALL])  # -> the same list
            size.filter_values(values=[1, "LARGE"])  # -> [Size.SMALL, Size.LARGE]

        :param values: compared values
        :type values: list
        :return: values to bind
        :rtype: list
        """
        value_types = ormar.queryset.expressions.bindable_types(values=values)
        if value_types == {self.__type__}:
            return values
        return [self.filter_value(value=value) for value in values]


class Enum(ModelFieldFactory):
    """
    Enum field factory that construct Field classes and populated their values.
    """

    _bases = (EnumField,)
    _type = E
    _sample = None

    def __new__(  # type: ignore # noqa CFQ002
        cls,
        *,
        enum_class: type[E],
        store_values: bool = False,
        enum_name: Optional[str] = None,
        **kwargs: Any,
    ) -> Self:
        kwargs = {
            **kwargs,
            **{
                k: v
                for k, v in locals().items()
                if k not in ["cls", "__class__", "kwargs"]
            },
        }
        if stores_integers(enum_class=enum_class, store_values=store_values):
            kwargs["checked_values"] = tuple(int(member) for member in enum_class)
        return super().__new__(cls, **kwargs)

    @classmethod
    def validate(cls, **kwargs: Any) -> None:
        enum_class = kwargs.get("enum_class")
        if enum_class is None or not isinstance(enum_class, EnumMeta):
            raise ModelDefinitionError("Enum Field choices must be EnumType")
        if kwargs.get("store_values") and kwargs.get("values_callable"):
            raise ModelDefinitionError(
                "Enum Field accepts store_values or values_callable, not both"
            )

    @classmethod
    def get_column_type(cls, **kwargs: Any) -> Any:
        """
        Return the column type of the enum.

        SQLAlchemy Enum options, such as ``values_callable``, are forwarded
        so callers can store enum values instead of enum names.

        With ``store_values=True`` the column stores member values: an ``int``
        enum gets an ``INTEGER`` column (see ``IntegerEnum``), any other enum
        a ``sqlalchemy.Enum`` of its values as strings.

        ``enum_name`` names the database enum type (PostgreSQL), which is the
        lowercased enum class name by default.

        Example::

            class Color(enum.Enum):
                RED = "r"
                GREEN = "g"


            Enum.get_column_type(enum_class=Color)
            # sqlalchemy Enum("RED", "GREEN", name="color")
            Enum.get_column_type(enum_class=Color, store_values=True).enums
            # ["r", "g"]
            Enum.get_column_type(enum_class=Color, enum_name="paint").name
            # "paint"
            Enum.get_column_type(enum_class=Priority, store_values=True)
            # IntegerEnum(), for class Priority(enum.IntEnum)

        :param kwargs: key, value pairs of the field parameters
            (``enum_class``, ``store_values``, ``enum_name`` and the forwarded
            SQLAlchemy Enum options)
        :type kwargs: Any
        :return: column type of the enum
        :rtype: Any
        """
        enum_cls = kwargs.get("enum_class")
        store_values = kwargs.get("store_values", False)
        if stores_integers(enum_class=enum_cls, store_values=store_values):
            return IntegerEnum(enum_cls)
        enum_kwargs = {
            key: value
            for key, value in kwargs.items()
            if key in _SQLALCHEMY_ENUM_KWARGS
        }
        if kwargs.get("enum_name"):
            enum_kwargs["name"] = kwargs["enum_name"]
        if kwargs.get("store_values"):
            enum_kwargs["values_callable"] = lambda enum: [
                str(member.value) for member in enum
            ]
        return sqlalchemy.Enum(enum_cls, **enum_kwargs)
