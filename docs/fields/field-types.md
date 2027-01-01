# Fields


There are 12 basic model field types and a special `ForeignKey` and `ManyToMany` fields to establish relationships between models.

!!!tip
    For explanation of `ForeignKey` and `ManyToMany` fields check [relations][relations].


Each of the `Fields` has assigned both `sqlalchemy` column class and python type that is used to create `pydantic` model.


## Fields Types

### String

`String(max_length: int, 
        min_length: int = None,
        regex: str = None,)` has a required `max_length` parameter.  

* Sqlalchemy column: `sqlalchemy.String`  
* Type (used for pydantic): `str`, or the `Literal` of the annotation (see below)

!!!tip
    For explanation of other parameters check [pydantic](https://pydantic-docs.helpmanual.io/usage/schema/#field-customisation) documentation.

#### Literal values

Annotate a `String` or `Text` field with a `Literal` of strings, or an `Integer`, `SmallInteger` or
`BigInteger` field with a `Literal` of ints, to limit it to those values. The model validates the
value and the column gets a `CHECK` constraint, so rows written outside ormar are limited too.

```python
class Account(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    mode: Literal["user", "admin"] = ormar.String(max_length=10)
    # mode VARCHAR(10) NOT NULL, CHECK (mode IN ('user', 'admin'))
    level: Optional[Literal[1, 2, 3]] = ormar.SmallInteger(nullable=True)
    # level SMALLINT, CHECK (level IN (1, 2, 3))


Account(mode="guest")  # ValidationError
```

* The OpenAPI schema of the field lists the values as an `enum`.
* Unlike `ormar.Enum`, the column stays a `VARCHAR` / integer, so adding a value only changes the
  `CHECK`. Alembic autogenerate does not detect `CHECK` changes: add
  `op.drop_constraint(...)` and `op.create_check_constraint(...)` to the migration yourself.
* Values that do not fit the field (`Literal[1]` on a `String`, `Literal[True]` on an `Integer`, a
  value longer than `max_length`), and a default that is none of the values, raise
  `ModelDefinitionError`. A `Literal` on other field types is ignored, as any other annotation.
* An annotation written as a string is ignored too, so `Literal` does nothing in a module with
  `from __future__ import annotations`.
* Members of a `str` or `int` enum count as the plain values they are: `Literal[Priority.HIGH]` is
  `Literal[2]`. Use `ormar.Enum` to get members back.
* Rows of the database are read as they are, also with a value outside of the `Literal` that was
  stored before the `CHECK` existed. A model with validators refuses such a row.
* An explicit `overwrite_pydantic_type` wins over the annotation and adds no `CHECK`; an encrypted
  field validates the values but gets no `CHECK`.
* The `CHECK` is named `ck_<table>_<column>_in`. The name is final: a `ck` naming convention does
  not reformat it, and a name longer than the database's identifier limit is truncated with a hash.
* Type checkers accept the `Literal` annotation: `String`, `Text` and the integer fields are typed
  to return the annotated type.

### Text

`Text()` has no required parameters.  

* Sqlalchemy column: `sqlalchemy.Text`  
* Type (used for pydantic): `str` 

!!!tip
    For explanation of other parameters check [pydantic][pydantic] documentation.

### Boolean

`Boolean()` has no required parameters.  

* Sqlalchemy column: `sqlalchemy.Boolean`  
* Type (used for pydantic): `bool` 

### Integer

`Integer(minimum: int = None,
        maximum: int = None,
        multiple_of: int = None,
        unsigned: bool = False)` has no required parameters.  

* Sqlalchemy column: `sqlalchemy.Integer`  
* Type (used for pydantic): `int` 

!!!tip
    For explanation of other parameters check [pydantic][pydantic] documentation.

### BigInteger

`BigInteger(minimum: int = None,
        maximum: int = None,
        multiple_of: int = None,
        unsigned: bool = False)` has no required parameters.  

* Sqlalchemy column: `sqlalchemy.BigInteger`  
* Type (used for pydantic): `int` 

!!!tip
    For explanation of other parameters check [pydantic][pydantic] documentation.

### SmallInteger

`SmallInteger(minimum: int = None,
        maximum: int = None,
        multiple_of: int = None,
        unsigned: bool = False)` has no required parameters.  

* Sqlalchemy column: `sqlalchemy.SmallInteger`  
* Type (used for pydantic): `int` 

!!!tip
    For explanation of other parameters check [pydantic][pydantic] documentation.

#### Unsigned integers

`unsigned=True` on `Integer`, `BigInteger` and `SmallInteger` makes the column `UNSIGNED` on MySQL and MariaDB, and sets `minimum` to `0` if you did not set it. A foreign key to an unsigned primary key gets an unsigned column too. PostgreSQL and SQLite have no unsigned integers, so there the column keeps its type and gets a `CHECK (column >= 0)` instead.

```python
class Owner(ormar.Model):
    id: int = ormar.Integer(primary_key=True, unsigned=True)
    # MySQL: id INTEGER UNSIGNED NOT NULL AUTO_INCREMENT
    # PostgreSQL: id SERIAL NOT NULL, ... CHECK (id >= 0)
```

The database only guards against negative values. A `minimum` above `0` is checked by pydantic, as on other fields.

!!!note
    An unsigned column on MySQL holds values up to twice as large as the same type on PostgreSQL and SQLite (`INTEGER UNSIGNED` up to 4294967295, `INTEGER` up to 2147483647). If you need that range everywhere use `BigInteger`.


### Float

`Float(minimum: float = None,
        maximum: float = None,
        multiple_of: int = None)` has no required parameters.  

* Sqlalchemy column: `sqlalchemy.Float`  
* Type (used for pydantic): `float` 

!!!tip
    For explanation of other parameters check [pydantic][pydantic] documentation.

### Decimal

`Decimal(minimum: float = None,
        maximum: float = None,
        multiple_of: int = None,
        precision: int = None,
        scale: int = None,
        max_digits: int = None,
        decimal_places: int = None)` has no required parameters
        
You can use either `length` and `precision` parameters or `max_digits` and `decimal_places`.  

* Sqlalchemy column: `sqlalchemy.DECIMAL`  
* Type (used for pydantic): `decimal.Decimal` 

!!!tip
    For explanation of other parameters check [pydantic][pydantic] documentation.

### Date

`Date()` has no required parameters.  

* Sqlalchemy column: `sqlalchemy.Date`  
* Type (used for pydantic): `datetime.date` 

### Time

`Time(timezone: bool = False)` has no required parameters.  

You can pass `timezone=True` for timezone aware database column.

* Sqlalchemy column: `sqlalchemy.Time`, `TIME(6)` on MySQL and MariaDB  
* Type (used for pydantic): `datetime.time` 

### DateTime

`DateTime(timezone: bool = False)` has no required parameters.  

You can pass `timezone=True` for timezone aware database column.

* Sqlalchemy column: `sqlalchemy.DateTime`, `DATETIME(6)` on MySQL and MariaDB  
* Type (used for pydantic): `datetime.datetime` 

`DateTime` and `Time` keep microseconds on every database.
MySQL and MariaDB need the precision in the column type (`DATETIME(6)`), without it they round the value to whole seconds.
For a server default of the current time:

* `func.now()` works on every database (MySQL from 8.0.13), but on MySQL and SQLite the default value has no microseconds.
* `text("CURRENT_TIMESTAMP(6)")` keeps microseconds on MySQL, MariaDB and PostgreSQL; SQLite rejects it. `func.now(6)` does the same on MySQL and MariaDB only.
* `text("CURRENT_TIMESTAMP")` fails to create the table on MySQL (MariaDB accepts it).

MySQL and SQLite store no time zone, so `timezone=True` gives back a naive datetime there.

### JSON

`JSON()` has no required parameters.  

* Sqlalchemy column: `sqlalchemy.JSON`  
* Type (used for pydantic): `pydantic.Json` 

Values inside a JSON field can be filtered on and read in `update()` values with
`F("field")["key"].as_string()` and the other casts, see
[filtering on JSON fields](../queries/filter-and-sort.md#filtering-on-json-fields).
Whole values are compared by JSON containment, e.g. `filter(info__contains={"genre": "rock"})`, see
[JSON containment](../queries/filter-and-sort.md#json-containment).

### LargeBinary

`LargeBinary(max_length)` has a required `max_length` parameter.  

* Sqlalchemy column: `sqlalchemy.LargeBinary`  
* Type (used for pydantic): `bytes`

LargeBinary length is used in some backend (i.e. mysql) to determine the size of the field,
in other backends it's simply ignored yet in ormar it's always required. It should be max
size of the file/bytes in bytes.

`LargeBinary` has also optional `represent_as_base64_str: bool = False` flag. 
When set to `True` `ormar` will auto-convert bytes value to base64 decoded string, 
you can also set value by passing a base64 encoded string. 

That way you can i.e. set the value by API, even if value is not `utf-8` compatible and would otherwise fail during json conversion.

```python
import base64
... # other imports skipped for brevity 


base_ormar_config = ormar.OrmarConfig(
    metadata=metadata
    database=database
)


class LargeBinaryStr(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="my_str_blobs")

    id: int = ormar.Integer(primary_key=True)
    test_binary: str = ormar.LargeBinary(
        max_length=100000, represent_as_base64_str=True
    )

# set non utf-8 compliant value - note this can be passed by api (i.e. fastapi) in json
item = LargeBinaryStr(test_binary=base64.b64encode(b"\xc3\x28").decode())

assert item.test_binary == base64.b64encode(b"\xc3\x28").decode()

# technical note that underlying value is still bytes and will be saved as so
assert item.__dict__["test_binary"] == b"\xc3\x28"
```

### UUID

`UUID(uuid_format: str = 'hex')` has no required parameters.  

* Sqlalchemy column: `ormar.UUID` based on `sqlalchemy.CHAR(36)` or `sqlalchemy.CHAR(32)` field (for string or hex format respectively)  
* Type (used for pydantic): `uuid.UUID` 

`uuid_format` parameters allow 'hex'(default) or 'string' values.

Depending on the format either 32 or 36 char is used in the database.

Sample:

*  'hex' format value = `c616ab438cce49dbbf4380d109251dce` (CHAR(32))
*  'string' value = `c616ab43-8cce-49db-bf43-80d109251dce` (CHAR(36))  

When loaded it's always python UUID so you can compare it and compare two formats values between each other.

### Enum

There are two ways to use enums in ormar -> one is a dedicated `Enum` field that uses `sqlalchemy.Enum` column type, while the other is setting `choices` on any field in ormar.

The Enum field uses the database dialect specific Enum column type if it's available, but fallback to varchar if this field type is not available.

The `choices` option always respect the database field type selected.

So which one to use depends on the backend you use and on the column/ data type you want in your Enum field.

#### Enum - Field

`Enum(enum_class=type[Enum])` has a required `enum_class` parameter.  

* Sqlalchemy column: `sqlalchemy.Enum`  
* Type (used for pydantic): `type[Enum]`

By default the column stores member names. Options of `sqlalchemy.Enum` are passed through, so `values_callable` stores the values instead (`name` is not passed, ormar uses it for the column name):

```python
class Country(int, Enum):
    UK = 1
    US = 2

country: Country = ormar.Enum(
    enum_class=Country,
    values_callable=lambda enum: [str(member.value) for member in enum],
)
```

The column holds `"1"` and `"2"` and loads back `Country.UK` and `Country.US`. Database enum types hold strings, so the values are stored as strings.

To store the values themselves pass `store_values=True`:

```python
class Country(IntEnum):
    UK = 1
    US = 2

country: Country = ormar.Enum(enum_class=Country, store_values=True)
```

* An `int` enum gets an `INTEGER` column with a check constraint on its values: `country INTEGER CHECK (country IN (1, 2))`. Filters with `>`/`<` and sorting work on the numbers.
* Any other enum gets `sqlalchemy.Enum` of its values as strings, the same as `values_callable` above.

`store_values` and `values_callable` can't be used together.

On PostgreSQL the column is a database enum type named after the enum class (`Color` gets the type `color`), and all columns of the type share it.
Columns of one metadata that store other values under one type name raise `ModelDefinitionError` when the model is defined.
That happens when one enum class is stored by names in one column and by values in another, or when two enum classes have the same name.
Pass `enum_name` to give a column its own type:

```python
class Color(str, Enum):
    RED = "r"
    BLUE = "b"

by_name: Color = ormar.Enum(enum_class=Color)  # type color: RED, BLUE
by_value: Color = ormar.Enum(
    enum_class=Color, store_values=True, enum_name="color_values"
)  # type color_values: r, b
```

MySQL and SQLite have no named enum types and ignore `enum_name`.

!!!note
    Alembic autogenerate does not detect changes in check constraints, so adding a member to an `int` enum stored with `store_values=True` needs a hand-written migration that replaces the constraint.


[relations]: ../relations/index.md
[queries]: ../queries.md
[pydantic]: https://pydantic-docs.helpmanual.io/usage/schema/#field-customisation
[server default]: https://docs.sqlalchemy.org/en/13/core/defaults.html#server-invoked-ddl-explicit-default-expressions
