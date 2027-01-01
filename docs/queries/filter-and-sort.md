# Filtering and sorting data

You can use following methods to filter the data (sql where clause).

* `filter(*args, **kwargs) -> QuerySet`
* `exclude(*args, **kwargs) -> QuerySet`
* `get(*args, **kwargs) -> Model`
* `get_or_none(*args, **kwargs) -> Optional[Model]`
* `get_or_create(_defaults: Optional[dict[str, Any]] = None, *args, **kwargs) -> tuple[Model, bool]`
* `all(*args, **kwargs) -> list[Optional[Model]]`


* `QuerysetProxy`
    * `QuerysetProxy.filter(*args, **kwargs)` method
    * `QuerysetProxy.exclude(*args, **kwargs)` method
    * `QuerysetProxy.get(*args, **kwargs)` method
    * `QuerysetProxy.get_or_none(*args, **kwargs)` method
    * `QuerysetProxy.get_or_create(_defaults: Optional[dict[str, Any]] = None, *args, **kwargs)` method
    * `QuerysetProxy.all(*args, **kwargs)` method

And following methods to sort the data (sql order by clause).

* `order_by(columns:Union[list, str, OrderAction, RandomOrder, Random]) -> QuerySet`
* `QuerysetProxy`
    * `QuerysetProxy.order_by(columns:Union[list, str, OrderAction, RandomOrder, Random])` method

## Filtering

### filter

`filter(*args, **kwargs) -> QuerySet`

Allows you to filter by any `Model` attribute/field as well as to fetch instances, with
a filter across an FK relationship.

```python
class Album(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    is_best_seller: bool = ormar.Boolean(default=False)

class Track(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    album: Optional[Album] = ormar.ForeignKey(Album)
    name: str = ormar.String(max_length=100)
    position: int = ormar.Integer()
    play_count: Optional[int] = ormar.Integer(nullable=True)
```

```python
track = Track.objects.filter(name="The Bird").get()
# will return a track with name equal to 'The Bird'

tracks = Track.objects.filter(album__name="Fantasies").all()
# will return all tracks where the columns album name = 'Fantasies'
```

### Django style filters

You can use special filter suffix to change the filter operands:

A trailing operator name is always the operator, filter a field named like one
(e.g. `gt`) with an explicit operator: `gt__exact=1`.

*  **exact** - exact match to value, sql `column = <VALUE>` 
       * can be written as`album__name__exact='Malibu'`
*  **ne** - not equal, sql `column != <VALUE>` (`column IS NOT NULL` for `None`)
       * can be written as`album__name__ne='Malibu'`
       * rows with `NULL` in the column never match, include them with
         `ormar.or_(x__ne=v, x__isnull=True)`
*  **iexact** - exact match sql `column = <VALUE>` (case insensitive)
      * can be written as`album__name__iexact='malibu'`
*  **contains** - sql `column LIKE '%<VALUE>%'`
       * can be written as`album__name__contains='Mal'`
       * on an `ormar.JSON` field JSON containment, see [JSON containment](#json-containment)
*  **contained_by** - JSON containment of an `ormar.JSON` field in the value
       * can be written as`info__contained_by={'genre': 'rock', 'year': 1990}`
*  **icontains** - sql `column LIKE '%<VALUE>%'` (case insensitive)
       * can be written as`album__name__icontains='mal'`
*  **in** - sql ` column IN (<VALUE1>, <VALUE2>, ...)`
       * can be written as`album__name__in=['Malibu', 'Barclay']`
       * `None` in the list matches no row, filter `NULL` with `isnull`; `exclude()` with a `None` in the list finds no rows, as `x NOT IN (1, NULL)` is never true
       * or with a queryset, `album__in=Album.objects.filter(year=1990)`, see [subqueries](#subqueries)
*  **not_in** - sql ` column NOT IN (<VALUE1>, <VALUE2>, ...)`
       * can be written as`album__name__not_in=['Malibu', 'Barclay']`, or with a queryset
       * rows with `NULL` in the column never match, like with `ne`
       * `None` or an unsaved model in the list raises `QueryDefinitionError`, filter `NULL` with `isnull`
       * an empty list matches every row, `NULL` ones too, like `exclude(album__name__in=[])`; check the list first when you `delete()` with it
       * a composite key takes no `not_in`, use `exclude(pk__in=[(1, 7)])`
       * a subquery that selects a `NULL` makes `NOT IN` match no row at all, filter the `NULL`s out of the queryset
*  **range** - sql `column >= <LOW> AND column <= <HIGH>`, both ends included, like `BETWEEN`
       * can be written as`position__range=(1, 3)`
       * reversed ends, `(3, 1)`, match nothing; `None` or an unsaved model as an end raises `QueryDefinitionError`
       * on a datetime field date ends stop at midnight of the last day, use `played_at__date__range=(start, end)` for whole days
*  **regex** - the column matches a regular expression, sql `column ~ <PATTERN>`
       * can be written as`album__name__regex=r'^Mal'`, see [regular expressions](#regular-expressions)
*  **iregex** - like `regex`, ignoring case
       * can be written as`album__name__iregex=r'^mal'`
*  **isnull** - sql `column IS NULL` (and sql `column IS NOT NULL`) 
      * can be written as`album__name__isnull=True` (isnotnull `album__name__isnull=False`)
*  **gt** - sql `column > <VALUE>` (greater than)
       * can be written as`position__gt=3`
*  **gte** - sql `column >= <VALUE>` (greater or equal than)
       * can be written as`position__gte=3`
*  **lt** - sql `column < <VALUE>` (lower than)
       * can be written as`position__lt=3`
*  **lte** - sql `column <= <VALUE>` (lower equal than)
       * can be written as`position__lte=3` 
*  **startswith** - sql `column LIKE '<VALUE>%'` (exact start match)
       * can be written as`album__name__startswith='Mal'`
*  **istartswith** - sql `column LIKE '<VALUE>%'` (case insensitive)
       * can be written as`album__name__istartswith='mal'`
*  **endswith** - sql `column LIKE '%<VALUE>'` (exact end match)
       * can be written as`album__name__endswith='ibu'`
*  **iendswith** - sql `column LIKE '%<VALUE>'` (case insensitive)
       * can be written as`album__name__iendswith='IBU'` 
*  **year**, **month**, **day**, **week_day**, **iso_week_day**, **hour**, **minute**, **second**, **date** -
   a part of a date, time or datetime field, compared like a field of its own
       * can be written as`released__year=1990` or with another operator `released__year__gte=1990`,
         see [date parts](#date-parts)
    
A value is compared the way the field stores it. A model given for a relation is
replaced by the key the relation stores, also in `in` lists and in `When()`
conditions. An enum field takes a member, its name or its value:

```python
# sql: tracks.album IN (1, 2)
await Track.objects.filter(album__in=[malibu, barclay]).all()

class Genre(enum.IntEnum):
    ROCK = 1
    JAZZ = 2

# all three bind Genre.ROCK, stored as the enum column stores it
await Album.objects.filter(genre=Genre.ROCK).all()
await Album.objects.filter(genre=1).all()
await Album.objects.filter(genre__in=["ROCK", 2]).all()
```

A name or a value no member has matches no row, or raises an error where the column
cannot be compared with it: an enum type of PostgreSQL, an integer column of an `int`
enum given a text, a field with `validate_strings=True`.

`gt`, `lt` and the other comparisons of an enum column compare what it stores: the
names, or with `store_values=True` the values as text. PostgreSQL uses the order of
the members. Only an `int` enum with `store_values=True` is compared as numbers, so
use one for an enum you filter by range.

`in` takes a list, a tuple, a set or a generator, and keeps the values it was given.
A single value, e.g. `name__in="Malibu"` or `name__in=None`, raises
`QueryDefinitionError`.

Give `in` and `not_in` numbers of one type: PostgreSQL reads the whole list as the type
of its first value, so `price__in=[2, 1.5]` looks for 2 and 1, `[2.0, 1.5]` for 2 and 1.5.

Some samples:

```python
# sql: ( product.name = 'Test'  AND  product.rating >= 3.0 ) 
Product.objects.filter(name='Test', rating__gte=3.0).get()

# sql: ( product.name = 'Test' AND product.rating >= 3.0 ) 
#       OR (categories.name IN ('Toys', 'Books'))
Product.objects.filter(
    ormar.or_(
        ormar.and_(name='Test', rating__gte=3.0), 
        categories__name__in=['Toys', 'Books'])
    ).get()
# note: to read more about and_ and or_ read complex filters section below
```

### Python style filters

*  **exact** - exact match to value, sql `column = <VALUE>` 
      * can be written as `Track.album.name == 'Malibu`
*  **ne** - not equal, sql `column != <VALUE>` (`column IS NOT NULL` for `None`)
      * can be written as `Track.album.name != 'Malibu'`
      * rows with `NULL` in the column never match, include them with
        `ormar.or_(Track.album.name != 'Malibu', Track.album.name.isnull(True))`
*  **iexact** - exact match sql `column = <VALUE>` (case insensitive)
      * can be written as `Track.album.name.iexact('malibu')`
*  **contains** - sql `column LIKE '%<VALUE>%'`
       * can be written as `Track.album.name % 'Mal')`
       * can be written as `Track.album.name.contains('Mal')`
       * on an `ormar.JSON` field [JSON containment](#json-containment): `Album.info.contains({'genre': 'rock'})`
*  **contained_by** - JSON containment of an `ormar.JSON` field in the value
       * can be written as `Album.info.contained_by({'genre': 'rock', 'year': 1990})`
*  **icontains** - sql `column LIKE '%<VALUE>%'` (case insensitive)
       * can be written as `Track.album.name.icontains('mal')`
*  **in** - sql ` column IN (<VALUE1>, <VALUE2>, ...)`
       * can be written as `Track.album.name << ['Malibu', 'Barclay']`
       * can be written as `Track.album.name.in_(['Malibu', 'Barclay'])`
*  **not_in** - sql ` column NOT IN (<VALUE1>, <VALUE2>, ...)`
       * can be written as `Track.album.name.not_in(['Malibu', 'Barclay'])`
*  **range** - sql `column >= <LOW> AND column <= <HIGH>`
       * can be written as `Track.position.range(1, 3)`
*  **regex** / **iregex** - the column matches a regular expression
       * can be written as `Track.album.name.regex(r'^Mal')` or `.iregex(r'^mal')`
*  **isnull** - sql `column IS NULL` (and sql `column IS NOT NULL`) 
       * can be written as `Track.album.name >> None`
       * can be written as `Track.album.name.isnull(True)`
       * not null can be written as `Track.album.name.isnull(False)`
       * not null can be written as `~(Track.album.name >> None)`
       * not null can be written as `~(Track.album.name.isnull(True))`
*  **gt** - sql `column > <VALUE>` (greater than)
       * can be written as `Track.album.name > 3`
*  **gte** - sql `column >= <VALUE>` (greater or equal than)
       * can be written as `Track.album.name >= 3`
*  **lt** - sql `column < <VALUE>` (lower than)
       * can be written as `Track.album.name < 3`
*  **lte** - sql `column <= <VALUE>` (lower equal than)
       * can be written as `Track.album.name <= 3`
*  **startswith** - sql `column LIKE '<VALUE>%'` (exact start match)
       * can be written as `Track.album.name.startswith('Mal')`
*  **istartswith** - sql `column LIKE '<VALUE>%'` (case insensitive)
       * can be written as `Track.album.name.istartswith('mal')`
*  **endswith** - sql `column LIKE '%<VALUE>'` (exact end match)
       * can be written as `Track.album.name.endswith('ibu')`
*  **iendswith** - sql `column LIKE '%<VALUE>'` (case insensitive)
       * can be written as `Track.album.name.iendswith('IBU')`

Some samples:

```python
# sql: ( product.name = 'Test'  AND  product.rating >= 3.0 ) 
Product.objects.filter(
    (Product.name == 'Test') & (Product.rating >= 3.0)
).get()

# sql: ( product.name = 'Test' AND product.rating >= 3.0 ) 
#       OR (categories.name IN ('Toys', 'Books'))
Product.objects.filter(
        ((Product.name == 'Test') & (Product.rating >= 3.0)) | 
        (Product.categories.name << ['Toys', 'Books'])
    ).get()
```

!!!note
    A foreign-key accessor can also be compared directly to a primary-key value
    or a model instance, which is equivalent to the kwargs form and stays a
    single-table filter (no JOIN is added):

    ```python
    # both produce: WHERE books.author = 5
    Book.objects.filter(author=5)
    Book.objects.filter(Book.author == 5)

    # with an instance - the PK is extracted for you
    Book.objects.filter(Book.author == tolkien)
    ```

    This only applies to own FK columns. Many-to-many and reverse relations
    still require targeting a concrete column, e.g. `Category.products.name`.

!!!note 
    All methods that do not return the rows explicitly returns a QuerySet instance so
    you can chain them together

    So operations like `filter()`, `select_related()`, `limit()` and `offset()` etc. can be chained.
    
    Something like `Track.object.select_related("album").filter(album__name="Malibu").offset(1).limit(1).all()`

!!!warning 
    Note that you do not have to specify the `%` wildcard in contains and other
    filters, it's added for you. If you include `%` in your search value it will be escaped
    and treated as literal percentage sign inside the text.

### Comparing columns

A filter value can be another column of the row, with a field accessor
(`Model.field`) or `ormar.F("field")`, optionally combined with `+`, `-` and `*`.
Expressions work with the `exact`, `ne`, `gt`, `gte`, `lt` and `lte` operators, in
`filter()`, `exclude()`, `or_()` / `and_()` and the methods taking filters (`get()`,
`count()`, `exists()`, `values()` and others).

```python
# WHERE tracks.play_count > tracks.position * 10
await Track.objects.filter(play_count__gt=F("position") * 10).all()
await Track.objects.filter(Track.play_count > Track.position * 10).all()

# fields of related models, joined like in filter(album__name="Malibu")
await Track.objects.filter(name=F("album__name")).all()
await Track.objects.filter(Track.name == Track.album.name).all()

# through a reverse relation, compared per track
await Album.objects.filter(id__lt=F("tracks__position")).all()
```

A field of a related model is joined automatically, like in a filter on that
relation. Through a reverse foreign key or a many-to-many relation the
expression is compared per related row, as in `filter(tracks__position=1)`.

Expressions can also use the functions `ormar.Greatest`, `ormar.Least`,
`ormar.Coalesce`, `ormar.Random` and any SQL function through `ormar.Func`, see
[update](update.md#functions):

```python
await Track.objects.filter(play_count__gt=Greatest(F("position"), 10)).all()
```

### Filtering on expressions

`F()`, arithmetic and functions can also be the filtered side. Compare them with
`==`, `!=`, `<`, `<=`, `>`, `>=` or the lookup methods `in_()`, `not_in()`,
`iexact()`, `contains()`, `icontains()`, `startswith()`, `istartswith()`,
`endswith()`, `iendswith()` and `isnull()`. Each comparison is a filter group, like
`ormar.and_()`: pass it to `filter()`, `exclude()`, `get()` and the other
methods taking filters, or combine it with `ormar.or_()`, `&`, `|` and `~`.

```python
from ormar import F, Func, Greatest

# WHERE lower(tracks.name) = 'the bird'
await Track.objects.filter(Func("lower", F("name")) == "the bird").all()

# fields of related models are joined like in filter(album__name="Malibu")
await Track.objects.filter(Func("lower", F("album__name")).icontains("mali")).all()

# arithmetic and functions on both sides
await Track.objects.filter((F("play_count") - F("skips")) > 10).all()
await Track.objects.filter(Greatest(F("position"), F("play_count")) >= F("album__rank")).all()

# combined with other filters
await Track.objects.exclude(
    ormar.or_(Func("lower", F("name")).startswith("intro"), position=1)
).all()
```

Aggregates of related rows (`ormar.Count`, `Sum`, `Avg`, `Min`, `Max`) are compared
the same way, e.g. `filter(Count("tracks").filter(play_count__gt=0) > 10)`; see
[aggregates of related rows](aggregations.md#aggregates-of-related-rows).

The comparison operators and the lookups `iexact()`, `contains()`,
`startswith()`, `endswith()` and their `i` variants take a literal or another
expression as the value. A string is escaped and wrapped in `%` like in
`filter(name__icontains=...)`. The value of an expression is escaped and
wrapped in `%` in SQL (`'%' || value || '%'`, `concat()` on MySQL), in the
expression form as well as in keyword filters:

```python
# WHERE lower(tracks.name) LIKE '%' || <escaped lower(albums.name)> || '%' ESCAPE '!'
await Track.objects.filter(
    Func("lower", F("name")).contains(Func("lower", F("album__name")))
).all()
await Track.objects.filter(name__icontains=F("album__name")).all()
```

The value of an expression matches literally: `%`, `_` and `!` in it are
escaped in SQL (`replace(value, '%', '!%')` and so on, with `ESCAPE '!'`), so
`name__contains=F("code")` with a code `a_c` matches `xa_cx` but not `abc`. A
value that is not text (e.g. an integer column) is cast to text first.

`in_()` and `not_in()` take a list of literals and `isnull()` a bool, none takes an
expression.

A literal value is bound with the type of the filtered expression. A `Func`
without `type_` is the exception: it is bound with the type of its own value,
so `Func("upper", F("uid")) == "AB12"` compares text even though `uid` is a UUID
column. Pass `type_` when the value needs the column's conversion.

#### Accent-insensitive search

PostgreSQL removes accents with the `unaccent` function of the extension of the
same name, shipped with the official images and most hosted databases. Enable it
once per database (it needs the privilege to create extensions):

```sql
CREATE EXTENSION IF NOT EXISTS unaccent;
CREATE EXTENSION IF NOT EXISTS pg_trgm;  -- only for the index below
```

Then apply it to both sides of a like lookup:

```python
from ormar import F, Func

# matches "Kraków" and "KRAKOW"
await City.objects.filter(
    Func("unaccent", F("name")).icontains(Func("unaccent", "krakow"))
).all()
```

Some hosted PostgreSQL services install extensions into an `extensions`
schema that is not on the search path; call the function by its qualified
name there: `Func("extensions.unaccent", F("name"))`.

An index can speed the search up, but `unaccent` is `STABLE` and indexes need
`IMMUTABLE` functions. Index an immutable wrapper instead, e.g. with a trigram
index of the `pg_trgm` extension, which serves `LIKE '%...%'`, and filter on the
wrapper. Qualify the function and its dictionary with the schema the
extension lives in (`public` below, `extensions` on some hosted services), as
an immutable function must not depend on the search path:

```sql
CREATE FUNCTION immutable_unaccent(text) RETURNS text
    LANGUAGE sql IMMUTABLE PARALLEL SAFE STRICT
    AS $$ SELECT public.unaccent('public.unaccent'::regdictionary, $1) $$;
CREATE INDEX cities_name_unaccent
    ON cities USING gin (immutable_unaccent(name) gin_trgm_ops);
```

```python
await City.objects.filter(
    Func("immutable_unaccent", F("name")).icontains(Func("unaccent", "krakow"))
).all()
```

On MySQL the default collations already ignore case and accents, so a plain
`filter(name__icontains="krakow")` matches `Kraków`.

The comparisons work on `F()`, arithmetic and functions only. A field accessor
(`Model.field`) has comparisons of its own (see Python style filters), so wrap
it in a function to filter on an expression of it: `Func("lower", Track.name) == "a"`.

### Conditional expressions

`ormar.Case` and `ormar.When` (see
[conditional expressions in updates](update.md#conditional-expressions)) work as a
filter value and as the filtered side. Their conditions take the arguments of
`filter()`, fields of models reached through foreign keys are joined:

```python
from ormar import Case, F, When

level = Case(When(score__gte=100, then="gold"), default="bronze")
# WHERE players.level = CASE WHEN (players.score >= 100) THEN 'gold' ELSE 'bronze' END
await Player.objects.filter(level=level).all()

await Player.objects.filter(level.in_(["gold", "silver"])).all()
await Player.objects.filter(
    Case(When(team__name="red", then=F("score") * 2), default=F("score")) > 50
).all()
```

A literal value of a branch is bound with the type of the filtered field, else of
the first expression among the values.

### Filtering on JSON fields

Index an `ormar.JSON` field with object keys and array indexes, `F("info")["city"]`
or `Publisher.info["city"]`, nested as `["address"]["street"]` or `["tags"][0]`,
and cast the value to the type it is compared as: `as_string()`, `as_integer()`,
`as_float()` or `as_boolean()`. The cast is required, as the dialects disagree on
how an uncast JSON value compares. The path is read with the native JSON operators
(`->>` / `#>>` on PostgreSQL, `JSON_EXTRACT` on SQLite and MySQL) and then cast, so
`["staff"].as_string()` of a number `12` is `"12"` on every database:

```python
from ormar import F

# WHERE CAST(publishers.info ->> 'city' AS VARCHAR) = 'Warsaw'
await Publisher.objects.filter(F("info")["city"].as_string() == "Warsaw").all()
await Publisher.objects.filter(Publisher.info["staff"].as_integer() > 10).all()
await Publisher.objects.filter(F("info")["tags"][0].as_string().in_(["sea", "sky"])).all()

# fields of related models are joined like in filter(publisher__name="alpha")
await Author.objects.filter(F("publisher__info")["active"].as_boolean() == True).all()

# a JSON path is an expression: a filter value and a value of update()
await Publisher.objects.filter(city=F("info")["city"].as_string()).all()
await Publisher.objects.update(each=True, staff=F("info")["staff"].as_integer())
```

The comparisons and lookups are the ones of [filtering on expressions](#filtering-on-expressions).
A JSON path also works in the `update_values` of upserts (`create()` and
`bulk_create()` with `on_conflict="update"`), where it reads the existing row.

A missing key and a JSON `null` read as `NULL`, so `isnull(True)` matches both and
`!=` matches neither. Some values read differently per database, so cast to the
type the path stores (`as_float()` reads integers too):

* a value that does not fit the cast: `as_integer()` of `"abc"` raises an error on
  PostgreSQL and reads as `0` on SQLite and MySQL, of `4.7` it raises, gives `4`
  on SQLite and `5` on MySQL;
* booleans: `as_string()` of `true` is `"true"` on PostgreSQL and MySQL but `"1"`
  on SQLite, and `as_boolean()` of the string `"true"` is true on PostgreSQL only;
* MySQL reads a value that is not an array as an array of itself, so `[0]` of an
  object or a string is the value itself there and `NULL` elsewhere (in a path of
  two or more keys PostgreSQL reads `[0]` of an object as its key `"0"`, see below);
* a key of digits is an object key in `["tags"]["0"]` and an array index in
  `["tags"][0]` on SQLite and MySQL, while PostgreSQL reads both as either in a
  path of two or more keys.

Keys are non-negative array indexes or strings without `"`, `\`, `{`, `}`, commas or
control characters, without surrounding whitespace and other than `null`, which the
JSON path syntax of some database does not read literally. A JSON path is read
only: it cannot be the target of `update()`, which writes whole columns.

### JSON containment

On an `ormar.JSON` field `contains` matches when the stored JSON contains the value, and `contained_by` when the value contains the stored JSON:

```python
# malibu: {"genre": "rock", "tags": ["live", "remaster"]}
# barclay: {"genre": "jazz", "tags": []}

# PostgreSQL: WHERE CAST(albums.info AS JSONB) @> CAST('{"genre": "rock"}' AS JSONB)
await Album.objects.filter(info__contains={"genre": "rock"}).all()
# -> [malibu]
await Album.objects.filter(Album.info.contains({"tags": ["live"]})).all()
# -> [malibu]
await Album.objects.filter(
    info__contained_by={"genre": "jazz", "tags": [], "year": 1990}
).all()
# -> [barclay]
```

An object contains another one when it has its keys, with values that contain its values.
An array contains another one when each item of the other one is contained in some item. The order and the number of equal items do not matter.
Scalars have to be equal and of the same JSON type: `1` matches `1.0`, but neither `true` nor `"1"`.

A scalar is also contained in an array holding it:

```python
# Album.labels holds ["live", "remaster"]
await Album.objects.filter(labels__contains="live").all()
```

A text is a JSON string, not JSON to parse: `labels__contains='["live"]'` looks for that text. Give a list or a dict.

Rows with `NULL` in the column never match, neither in `filter()` nor in `exclude()`. `None` as the value raises `QueryDefinitionError`, filter missing values with `isnull` and a JSON `null` in an array with `[None]`.
An encrypted field raises `QueryDefinitionError` too, as the database cannot read it. So does a value that cannot be written as JSON, like a set, `NaN` or infinity.

| | PostgreSQL | MySQL | SQLite |
|---|---|---|---|
| `contains` | `CAST(x AS JSONB) @> CAST(v AS JSONB)` | `JSON_CONTAINS(x, v)` | `ormar_json_contains(x, v)` |
| `contained_by` | `CAST(v AS JSONB) @> CAST(x AS JSONB)` | `JSON_CONTAINS(v, x)` | `ormar_json_contains(v, x)` |

SQLite has no JSON containment, so ormar registers the function `ormar_json_contains`, written in Python, on its connections. It finds the same rows as PostgreSQL and compares numbers exactly too. Only a bare number, not inside an object or an array, with more digits than a float holds is kept by SQLite as a float. It reads every row, and two kinds of rows make the query raise an error: a text that is no valid JSON, written past ormar, and JSON nested too deep for Python's recursion limit. That is about 1,000 levels to read it, and about 150 levels shared with the value to compare it.

!!!warning
    MySQL searches arrays at any depth, so it finds more rows. There `[1, [2, 3]]` contains `3` and `[3]`, `{"a": ["x", "y"]}` contains `{"a": "x"}`, and `[{"a": 1}]` contains `{"a": 1}`. PostgreSQL and SQLite find none of these. To search for an object in an array on every database give a list: `[{"a": 1}]`.

PostgreSQL cannot convert JSON text with `\u0000` to `jsonb`, so a null character in a stored text or in the value of the filter makes the query raise an error.

On PostgreSQL `contains` uses a GIN index on the column as `jsonb`. `contained_by` uses none:

```sql
CREATE INDEX albums_info ON albums USING gin ((info::jsonb) jsonb_path_ops);
```

`icontains`, `startswith`, `endswith` and their case-insensitive forms are still `LIKE` on the JSON text, on SQLite and MySQL (PostgreSQL has no `LIKE` for `json`). For `contains` on the text filter an expression: `F("info").contains("liv")`.

### Date parts

A filter on a date, time or datetime field can read a part of it, compared with `=`, `ne`, `gt`, `gte`, `lt`, `lte`, `in`, `not_in`, `range` or `isnull`:

```python
# WHERE albums.released >= '1990-01-01' AND albums.released < '1991-01-01'
await Album.objects.filter(released__year=1990).all()

# WHERE EXTRACT(month FROM albums.released) IN (6, 7, 8)
await Album.objects.filter(released__month__in=[6, 7, 8]).all()
await Album.objects.filter(released__year__range=(1990, 1999)).all()
await Track.objects.filter(album__released__week_day=1).all()

# the date of a datetime, compared with a date
await Play.objects.filter(played_at__date=datetime.date(2024, 5, 1)).all()
```

The parts are integers and compared with numbers, `date` is a date and compared with dates; a text like `"1990"` raises `QueryDefinitionError`:

* a date field has `year`, `month`, `day`, `week_day` and `iso_week_day`;
* a time field has `hour`, `minute` and `second`;
* a datetime field has all of them and `date`.

`week_day` counts from 1 for Sunday to 7 for Saturday on every database,
`iso_week_day` from 1 for Monday to 7 for Sunday (ISO 8601).
`second` drops the fraction of a second.
PostgreSQL reads the parts of a datetime with a time zone in the time zone of the session.
SQLite and MySQL store the wall-clock time without its offset, so the parts are those of the stored time.
The parts of an encrypted field cannot be read, filtering them raises `QueryDefinitionError`.

PostgreSQL stores the last and the first day there are, 9999-12-31 and 0001-01-01, as `infinity` and `-infinity`, which have no parts: `released__year=9999` does not find them.
Some time zones put the clocks back at midnight, so one midnight comes twice. There `date` compared with `=` on a PostgreSQL column with a time zone may miss the first of the two hours after midnight; `date__in=[day]` reads the date itself and finds them.

`year` compared with `=`, `gt`, `gte`, `lt` or `lte`, and `date` compared with `=`, are written as bounds of the column itself, so an index on the column serves them.
The other parts and operators read the part with a function, which an index on the column cannot serve; index the expression when such a filter has to be fast.

### Regular expressions

`regex` and `iregex` match when a regular expression finds a match anywhere in the value, anchor it with `^` and `$` to match the whole value:

```python
# PostgreSQL: WHERE albums.name ~ '^The '
await Album.objects.filter(name__regex=r"^The ").all()
await Album.objects.filter(Album.name.iregex(r"live|unplugged")).all()
```

The expression is in the syntax of the database: ARE (advanced regular expressions) on PostgreSQL, ICU on MySQL 8 and Python's `re` on SQLite.
Simple expressions read the same on all three, these do not:

| | PostgreSQL | MySQL | SQLite |
|---|---|---|---|
| `[[:upper:]]` class | yes | yes | no, `[A-Z]` |
| word boundary | `\y` (`\b` is a backspace) | `\b` | `\b` |
| `.` matches a newline | yes | no | no |
| `$` matches before a last newline | no | yes | yes |
| `\Z` | the very end | the end or before a last newline (`\z` is the very end) | the very end |
| empty pattern | matches every text | error | matches every text |
| invalid pattern | error | error | error ("user-defined function raised exception") |

On SQLite the `regexp()` function comes from SQLAlchemy, which registers it on every connection.
MySQL needs version 8 (`REGEXP_LIKE`); MariaDB is not supported for these lookups.
The fields are `String`, `Text` and `UUID` ones, which are matched as they are stored; a filter on another or an encrypted field raises `QueryDefinitionError`.
The pattern is a string, anything else, like `None` or an expression, raises `QueryDefinitionError`.
Filter missing values with `isnull`.

!!!warning
    Do not pass patterns written by your users. On SQLite they run in Python's `re`, where a pattern like `^(a+)+$` can take seconds or hours, and no other task of the event loop runs meanwhile.

| | PostgreSQL | MySQL | SQLite |
|---|---|---|---|
| `regex` | `x ~ p` | `REGEXP_LIKE(x, p, 'c')` | `x REGEXP p` |
| `iregex` | `x ~* p` | `REGEXP_LIKE(x, p, 'i')` | `x REGEXP '(?i)' \|\| p` |

### Subqueries

An `__in` or `__not_in` filter takes a queryset, read as a subquery in the same statement.
A foreign key is compared with the column it references, so the queryset is one of the related model:

```python
# WHERE tracks.album IN (SELECT albums_1.id FROM albums AS albums_1
#                        WHERE albums_1.year = 1990)
await Track.objects.filter(album__in=Album.objects.filter(year=1990)).all()
```

A queryset narrowed to a foreign key to the same column is taken too:

```python
# tracks of the albums that have a hit
# WHERE tracks.album IN (SELECT tracks_1.album FROM tracks AS tracks_1
#                        WHERE tracks_1.hit = true)
await Track.objects.filter(album__in=Track.objects.filter(hit=True).fields("album")).all()
```

Any other field is compared with the primary key of the queryset's model, or with the one field `fields()` and `exclude_fields()` keep.
It is the lazy form of `values_list("name", flatten=True)`, which runs its query when awaited:

```python
# WHERE tracks.name IN (SELECT albums_1.name FROM albums AS albums_1)
await Track.objects.filter(name__in=Album.objects.fields("name")).all()
```

`ormar.Exists(queryset)` holds when the queryset finds a row.
`ormar.OuterRef("field")` in the queryset's filters reads a field of the query around it, so the subquery is computed per row:

```python
from ormar import Exists, OuterRef

# albums with a track longer than 300 seconds
# WHERE EXISTS (SELECT tracks_1.id FROM tracks AS tracks_1
#               WHERE tracks_1.album = albums.id AND tracks_1.length > 300)
await Album.objects.filter(
    Exists(Track.objects.filter(album=OuterRef("id"), length__gt=300))
).all()

# albums without tracks: NOT EXISTS
await Album.objects.exclude(Exists(Track.objects.filter(album=OuterRef("id")))).all()
await Album.objects.filter(~Exists(Track.objects.filter(album=OuterRef("id")))).all()

# combined like other conditions, also in When()
await Album.objects.filter(
    ormar.or_(Exists(Track.objects.filter(album=OuterRef("id"))), year=1990)
).all()
```

`OuterRef` names a field or a foreign key of the enclosing query's model, also of a related model (`OuterRef("band__name")`), which is joined there; `pk` names the primary key (`OuterRef("pk")`).
A reverse relation of an instance is a queryset too once it is filtered: `Exists(album.tracks.filter(length__gt=300))`.
Without `filter()` the relation is a plain list of the models loaded so far, which may be none.
`track__in=album.tracks` compares with those, `track__in=album.tracks.filter()` with all tracks of the album in the database.
A many to many relation of an instance is no queryset, as it is read through another table.
A subquery nested in a subquery reads the query one level up.
Subqueries work in `filter()`, `exclude()`, `get()`, `count()`, `exists()`, `delete()`, the filters of `update()` and in `When()` conditions and aggregate filters of reads.

Some limits keep the SQL portable:

* the queryset's filters read related models through foreign keys only; for a reverse or many to many relation, nest another `Exists()`;
* the queryset takes no `limit()`, `offset()` or `select_for_update()`, and its ordering is not used;
* the queryset's model is in the same database;
* a subquery selects one column of the queryset's own model, so `fields(["id", "name"])` raises `QueryDefinitionError`;
* a composite primary key is compared part by part, e.g. `tenant_id__in=Order.objects.fields("tenant_id")`;
* `update()` values and upserts take no subqueries in their `When()` conditions; filter the updated rows instead.

On MySQL a subquery reads the enclosing query's table from a derived table, as MySQL rejects a `delete()` or `update()` reading the table it writes (error 1093).
MySQL merges it back into the query of a read, so reads pay nothing; a `delete()` or `update()` materializes it.
MySQL may still refuse (error 1093, nothing is written) an `update()` or `delete()` which joins a related model, reads the written table in a subquery and has a condition that is always false, such as an empty `in` list.

`exclude(album__in=queryset)` and `filter(album__not_in=queryset)` are `NOT IN`: when the queryset selects a `NULL`, no row matches, as `x NOT IN (1, NULL)` is never true.
Exclude the `NULL`s in the queryset, e.g. `Album.objects.filter(label__isnull=False).fields("label")`, or use `exclude(Exists(...))`.

### exclude

`exclude(*args, **kwargs) -> QuerySet`

Works exactly the same as filter and all modifiers (suffixes) are the same, but returns
a not condition.

So if you use `filter(name='John')` which equals to `where name = 'John'` in SQL,
the `exclude(name='John')` equals to `where name <> 'John'`

Note that all conditions are joined so if you pass multiple values it becomes a union of
conditions.

`exclude(name='John', age>=35)` will become `where not (name='John' and age>=35)`

Each chained `exclude()` call adds its own condition, so all of them apply.

`exclude(name='John').exclude(age>=35)` will become `where not name='John' and not age>=35`

```python
class Album(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    is_best_seller: bool = ormar.Boolean(default=False)

class Track(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    album: Optional[Album] = ormar.ForeignKey(Album)
    name: str = ormar.String(max_length=100)
    position: int = ormar.Integer()
    play_count: Optional[int] = ormar.Integer(nullable=True)
```

```python
notes = await Track.objects.exclude(position_gt=3).all()
# returns all tracks with position < 3
```

## Complex filters (including OR)

By default both `filter()` and `exclude()` methods combine provided filter options with
`AND` condition so `filter(name="John", age__gt=30)` translates into `WHERE name = 'John' AND age > 30`.

Sometimes it's useful to query the database with conditions that should not be applied 
jointly like `WHERE name = 'John' OR age > 30`, or build a complex where query that you would
like to have bigger control over. After all `WHERE (name = 'John' OR age > 30) and city='New York'` is
completely different than `WHERE name = 'John' OR (age > 30 and city='New York')`.

In order to build `OR` and nested conditions ormar provides two functions that can be used in 
`filter()` and `exclude()` in `QuerySet` and `QuerysetProxy`. 

!!!note
    Note that you can provide those methods in any other method like `get()` or `all()` that accepts `*args`. 

Call to `or_` and `and_` can be nested in each other, as well as combined with keyword arguments.
Since it sounds more complicated than it is, let's look at some examples.

Given a sample models like this:
```python
base_ormar_config = ormar.OrmarConfig(
    database=DatabaseConnection(DATABASE_URL),
    metadata=sqlalchemy.MetaData(),
)


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    author: Optional[Author] = ormar.ForeignKey(Author)
    title: str = ormar.String(max_length=100)
    year: Optional[int] = ormar.Integer(nullable=True)
```

Let's create some sample data:

```python
tolkien = await Author(name="J.R.R. Tolkien").save()
await Book(author=tolkien, title="The Hobbit", year=1933).save()
await Book(author=tolkien, title="The Lord of the Rings", year=1955).save()
await Book(author=tolkien, title="The Silmarillion", year=1977).save()
sapkowski = await Author(name="Andrzej Sapkowski").save()
await Book(author=sapkowski, title="The Witcher", year=1990).save()
await Book(author=sapkowski, title="The Tower of Fools", year=2002).save()
```

We can construct some sample complex queries:

Let's select books of Tolkien **OR** books written after 1970

sql:
`WHERE ( authors.name = 'J.R.R. Tolkien' OR books.year > 1970 )`

#### Django style
```python
books = (
    await Book.objects.select_related("author")
    .filter(ormar.or_(author__name="J.R.R. Tolkien", year__gt=1970))
    .all()
)
assert len(books) == 5
```

#### Python style
```python
books = (
    await Book.objects.select_related("author")
    .filter((Book.author.name=="J.R.R. Tolkien") | (Book.year > 1970))
    .all()
)
assert len(books) == 5
```

Now let's select books written after 1960 or before 1940 which were written by Tolkien.

sql:
`WHERE ( books.year > 1960 OR books.year < 1940 ) AND authors.name = 'J.R.R. Tolkien'`

#### Django style
```python
# OPTION 1 - split and into separate call
books = (
    await Book.objects.select_related("author")
    .filter(ormar.or_(year__gt=1960, year__lt=1940))
    .filter(author__name="J.R.R. Tolkien")
    .all()
)
assert len(books) == 2

# OPTION 2 - all in one
books = (
    await Book.objects.select_related("author")
    .filter(
        ormar.and_(
            ormar.or_(year__gt=1960, year__lt=1940),
            author__name="J.R.R. Tolkien",
        )
    )
    .all()
)

assert len(books) == 2
assert books[0].title == "The Hobbit"
assert books[1].title == "The Silmarillion"
```

#### Python style
```python
books = (
    await Book.objects.select_related("author")
    .filter((Book.year > 1960) | (Book.year < 1940))
    .filter(Book.author.name == "J.R.R. Tolkien")
    .all()
)
assert len(books) == 2

# OPTION 2 - all in one
books = (
    await Book.objects.select_related("author")
    .filter(
        (
            (Book.year > 1960) | (Book.year < 1940)
        ) & (Book.author.name == "J.R.R. Tolkien")
    )
    .all()
)

assert len(books) == 2
assert books[0].title == "The Hobbit"
assert books[1].title == "The Silmarillion"
```

Books of Sapkowski from before 2000 or books of Tolkien written after 1960

sql:
`WHERE ( ( books.year > 1960 AND authors.name = 'J.R.R. Tolkien' ) OR ( books.year < 2000 AND authors.name = 'Andrzej Sapkowski' ) ) `

#### Django style
```python
books = (
    await Book.objects.select_related("author")
    .filter(
        ormar.or_(
            ormar.and_(year__gt=1960, author__name="J.R.R. Tolkien"),
            ormar.and_(year__lt=2000, author__name="Andrzej Sapkowski"),
        )
    )
    .all()
)
assert len(books) == 2
```

#### Python style
```python
books = (
    await Book.objects.select_related("author")
    .filter(    
        ((Book.year > 1960) & (Book.author.name == "J.R.R. Tolkien")) |
        ((Book.year < 2000) & (Book.author.name == "Andrzej Sapkowski"))
    )
    .all()
)
assert len(books) == 2
```

Of course those functions can have more than 2 conditions, so if we for example want 
books that contains 'hobbit':

sql:
`WHERE ( ( books.year > 1960 AND authors.name = 'J.R.R. Tolkien' ) OR 
( books.year < 2000 AND os0cec_authors.name = 'Andrzej Sapkowski' ) OR 
books.title LIKE '%hobbit%' )`

#### Django style
```python
books = (
    await Book.objects.select_related("author")
    .filter(
        ormar.or_(
            ormar.and_(year__gt=1960, author__name="J.R.R. Tolkien"),
            ormar.and_(year__lt=2000, author__name="Andrzej Sapkowski"),
            title__icontains="hobbit",
        )
    )
    .all()
)
```

#### Python style
```python
books = (
    await Book.objects.select_related("author")
    .filter(    
        ((Book.year > 1960) & (Book.author.name == "J.R.R. Tolkien")) |
        ((Book.year < 2000) & (Book.author.name == "Andrzej Sapkowski")) |
        (Book.title.icontains("hobbit"))
    )
    .all()
)
```

If you want or need to you can nest deeper conditions as deep as you want, in example to
achieve a query like this:

sql:
```
WHERE ( ( ( books.year > 1960 OR books.year < 1940 ) 
AND authors.name = 'J.R.R. Tolkien' ) OR 
( books.year < 2000 AND authors.name = 'Andrzej Sapkowski' ) )
```

You can construct a query as follows:

#### Django style
```python
books = (
    await Book.objects.select_related("author")
    .filter(
        ormar.or_(
            ormar.and_(
                ormar.or_(year__gt=1960, year__lt=1940),
                author__name="J.R.R. Tolkien",
            ),
            ormar.and_(year__lt=2000, author__name="Andrzej Sapkowski"),
        )
    )
    .all()
)
assert len(books) == 3
assert books[0].title == "The Hobbit"
assert books[1].title == "The Silmarillion"
assert books[2].title == "The Witcher"
```

#### Python style
```python
books = (
    await Book.objects.select_related("author")
    .filter(        
        (
            (
            (Book.year > 1960) |
            (Book.year < 1940)
            ) &
            (Book.author.name == "J.R.R. Tolkien")
        ) |
        (
            (Book.year < 2000) & 
            (Book.author.name == "Andrzej Sapkowski")
        )
    )
    .all()
)
assert len(books) == 3
assert books[0].title == "The Hobbit"
assert books[1].title == "The Silmarillion"
assert books[2].title == "The Witcher"
```

By now you should already have an idea how `ormar.or_` and `ormar.and_` works.
Of course, you could chain them in any other methods of queryset, so in example a perfectly
valid query can look like follows:

```python
books = (
    await Book.objects.select_related("author")
    .filter(ormar.or_(year__gt=1980, author__name="Andrzej Sapkowski"))
    .filter(title__startswith="The")
    .limit(1)
    .offset(1)
    .order_by("-id")
    .all()
)
assert len(books) == 1
assert books[0].title == "The Witcher"
```

Same applies to python style chaining and nesting.

#### Django style

Note that with django style you cannot provide the same keyword argument several times so queries like `filter(ormar.or_(name='Jack', name='John'))` are not allowed. If you want to check the same
column for several values simply use `in` operator: `filter(name__in=['Jack','John'])`.

If you pass only one parameter to `or_` or `and_` functions it's simply wrapped in parenthesis and
has no effect on actual query, so in the end all 3 queries are identical:

```python
await Book.objects.filter(title='The Hobbit').get()
await Book.objects.filter(ormar.or_(title='The Hobbit')).get()
await Book.objects.filter(ormar.and_(title='The Hobbit')).get()
```

!!!note
    Note that `or_` and `and_` queries will have `WHERE (title='The Hobbit')` but the parenthesis is redundant and has no real effect.

This feature can be used if you **really** need to use the same field name twice.
Remember that you cannot pass the same keyword arguments twice to the function, so
how you can query in example `WHERE (authors.name LIKE '%tolkien%') OR (authors.name LIKE '%sapkowski%'))`?

You cannot do:
```python
books = (
    await Book.objects.select_related("author")
        .filter(ormar.or_(
        author__name__icontains="tolkien",
        author__name__icontains="sapkowski" # you cannot use same keyword twice in or_!
    ))                                      # python syntax error
        .all()
)
```

But you can do this:

```python
books = (
    await Book.objects.select_related("author")
        .filter(ormar.or_(
        ormar.and_(author__name__icontains="tolkien"), # one argument == just wrapped in ()
        ormar.and_(author__name__icontains="sapkowski")
    ))
        .all()
)
assert len(books) == 5
```

#### Python style

Note that with python style you can perfectly use the same fields as many times as you want.

```python
books = (
    await Book.objects.select_related("author")
        .filter(
        (Book.author.name.icontains("tolkien")) |
        (Book.author.name.icontains("sapkowski"))
    ))                                      
        .all()
)
```

## get

`get(*args, **kwargs) -> Model`

Gets the first row from the db meeting the criteria set by kwargs.

When any args and/or kwargs are passed it's a shortcut equivalent to calling `filter(*args, **kwargs).get()`

!!!tip
    To read more about `filter` go to [filter](#filter).
    
    To read more about `get` go to [read/get](read.md#get)

## get_or_none

Exact equivalent of get described above but instead of raising the exception returns `None` if no db record matching the criteria is found.

## get_or_create

`get_or_create(_defaults: Optional[dict[str, Any]] = None, *args, **kwargs) -> tuple[Model, bool]`

Combination of create and get methods.

When any args and/or kwargs are passed it's a shortcut equivalent to calling `filter(*args, **kwargs).get_or_create()`

!!!tip
    To read more about `filter` go to [filter](#filter).
    
    To read more about `get_or_create` go to [read/get_or_create](read.md#get_or_create)

!!!warning
    When given item does not exist you need to pass kwargs for all required fields of the
    model, including but not limited to primary_key column (unless it's autoincrement).

## all

`all(*args, **kwargs) -> list[Optional["Model"]]`

Returns all rows from a database for given model for set filter options.

When any kwargs are passed it's a shortcut equivalent to calling `filter(*args, **kwargs).all()`

!!!tip
    To read more about `filter` go to [filter](#filter).
    
    To read more about `all` go to [read/all](read.md#all)

### QuerysetProxy methods

When access directly the related `ManyToMany` field as well as `ReverseForeignKey`
returns the list of related models.

But at the same time it exposes subset of QuerySet API, so you can filter, create,
select related etc related models directly from parent model.

#### filter

Works exactly the same as [filter](#filter) function above but allows you to filter related
objects from other side of the relation.

!!!tip 
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section


#### exclude

Works exactly the same as [exclude](#exclude) function above but allows you to filter related
objects from other side of the relation.

!!!tip 
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section


#### get

Works exactly the same as [get](#get) function above but allows you to filter related
objects from other side of the relation.

!!!tip 
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section

#### get_or_none

Exact equivalent of get described above but instead of raising the exception returns `None` if no db record matching the criteria is found.


#### get_or_create

Works exactly the same as [get_or_create](#get_or_create) function above but allows
you to filter related objects from other side of the relation.

!!!tip 
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section

#### all

Works exactly the same as [all](#all) function above but allows you to filter related
objects from other side of the relation.

!!!tip 
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section

## Sorting

### order_by

`order_by(columns: Union[list, str, OrderAction, RandomOrder, Random]) -> QuerySet`

With `order_by()` you can order the results from database based on your choice of
fields.

You can provide a string with field name or list of strings with different fields.

Ordering in sql will be applied in order of names you provide in order_by.

!!!tip 
    By default if you do not provide ordering `ormar` explicitly orders by all
    primary keys

!!!warning 
    If you are sorting by nested models that causes that the result rows are
    unsorted by the main model
    `ormar` will combine those children rows into one main model.

    Sample raw database rows result (sort by child model desc):
    ```
    MODEL: 1 - Child Model - 3
    MODEL: 2 - Child Model - 2
    MODEL: 1 - Child Model - 1
    ```
    
    will result in 2 rows of result:
    ```
    MODEL: 1 - Child Models: [3, 1] # encountered first in result, all children rows combined
    MODEL: 2 - Child Models: [2]
    ```
    
    The main model will never duplicate in the result

Given sample Models like following:

```python
--8<-- "../docs_src/queries/docs007.py"
```

To order by main model field just provide a field name

#### Django style
```python
toys = await Toy.objects.select_related("owner").order_by("name").all()
assert [x.name.replace("Toy ", "") for x in toys] == [
    str(x + 1) for x in range(6)
]
assert toys[0].owner == zeus
assert toys[1].owner == aphrodite
```

#### Python style
```python
toys = await Toy.objects.select_related("owner").order_by(Toy.name.asc()).all()
assert [x.name.replace("Toy ", "") for x in toys] == [
    str(x + 1) for x in range(6)
]
assert toys[0].owner == zeus
assert toys[1].owner == aphrodite
```


To sort on nested models separate field names with dunder '__'.

You can sort this way across all relation types -> `ForeignKey`, reverse virtual FK
and `ManyToMany` fields.

#### Django style
```python
toys = await Toy.objects.select_related("owner").order_by("owner__name").all()
assert toys[0].owner.name == toys[1].owner.name == "Aphrodite"
assert toys[2].owner.name == toys[3].owner.name == "Hermes"
assert toys[4].owner.name == toys[5].owner.name == "Zeus"
```

#### Python style
```python
toys = await Toy.objects.select_related("owner").order_by(Toy.owner.name.asc()).all()
assert toys[0].owner.name == toys[1].owner.name == "Aphrodite"
assert toys[2].owner.name == toys[3].owner.name == "Hermes"
assert toys[4].owner.name == toys[5].owner.name == "Zeus"
```

To sort in descending order provide a hyphen in front of the field name

#### Django style
```python
owner = (
    await Owner.objects.select_related("toys")
        .order_by("-toys__name")
        .filter(name="Zeus")
        .get()
)
assert owner.toys[0].name == "Toy 4"
assert owner.toys[1].name == "Toy 1"
```

#### Python style
```python
owner = (
    await Owner.objects.select_related("toys")
        .order_by(Owner.toys.name.desc())
        .filter(Owner.name == "Zeus")
        .get()
)
assert owner.toys[0].name == "Toy 4"
assert owner.toys[1].name == "Toy 1"
```

!!!note 
    All methods that do not return the rows explicitly returns a QuerySet instance so
    you can chain them together

    So operations like `filter()`, `select_related()`, `limit()` and `offset()` etc. can be chained.
    
    Something like `Track.objects.select_related("album").filter(album__name="Malibu").offset(1).limit(1).all()`

#### Random order

`"?"`, `ormar.random()` or `ormar.Random()` orders the rows randomly, with
`random()` (`rand()` on MySQL and MariaDB):

```python
# three random users
users = await User.objects.order_by("?").limit(3).all()
users = await User.objects.order_by(ormar.random()).limit(3).all()

# random order within the same name
users = await User.objects.order_by(["name", "?"]).all()
```

It replaces the default primary key order of the queried model, so `first()` and
`get()` return a random row. With `select_related()` and `limit()` the limit
picks random main models and each keeps all its related rows.

!!!note
    The random key comes first in the whole query, so related rows loaded with
    `select_related()` of a reverse foreign key or many to many relation come in
    random order too. Load them with `prefetch_related()` to keep their order.

!!!note
    The database sorts the whole filtered table to pick the rows, so on large
    tables filter the rows first.

#### Ordering by annotations

Order by an annotation added with [annotate()](aggregations.md#annotations) using
its name. Call `order_by()` after the `annotate()` that adds the name:

```python
users = (
    await User.objects.annotate(active=ormar.Count("bookings"))
    .order_by(["-active", "name"])
    .all()
)
# SELECT users.id, users.name,
#        coalesce((SELECT count(*) FROM bookings AS bookings_1
#                  WHERE bookings_1.user = users.id), 0) AS active
# FROM users ORDER BY active DESC, users.name
```

Like ordering by a field, this replaces the default `ORDER BY users.id`.

`limit()` together with `select_related()` limits users, not joined rows, so
`.order_by("-active").limit(10)` returns the 10 users with the most bookings, each
with all its related rows. `first()`, `last()` and negative slices also follow
the annotation.

An annotation can be `NULL`, e.g. `Max` for a user without bookings (`Count`
never is). Ascending order puts such rows first on SQLite and MySQL but last on
PostgreSQL. For the same order everywhere, give them a value with `Coalesce`:

```python
users = (
    await User.objects.annotate(
        most_seats=ormar.Coalesce(ormar.Max("bookings__seats"), 0)
    )
    .order_by("-most_seats")
    .all()
)
```

!!!note
    Since 0.31.0 `order_by()` checks names right away: a name without relations
    (`"-active"`) that is not a field, column or annotation of the queried model
    raises `QueryDefinitionError`. Before, the query failed only when it ran.

#### Controlling NULL placement with `nulls_ordering`

Both `.asc()` and `.desc()` accept an optional `nulls_ordering` argument so you can
decide whether `NULL` values come first or last in the result:

```python
import ormar

# nulls go to the end
await Song.objects.order_by(
    Song.sort_order.asc(nulls_ordering=ormar.NullsOrdering.LAST)
).all()

# nulls come first
await Owner.objects.order_by(
    Owner.toys.name.desc(nulls_ordering=ormar.NullsOrdering.FIRST)
).all()
```

!!!note
    On PostgreSQL and SQLite (3.30+) this emits the standard `NULLS FIRST` /
    `NULLS LAST` clause. MySQL and MariaDB do not support that syntax, so `ormar`
    emulates it by prepending an `IS NULL` / `IS NOT NULL` sort key — the
    result set is unchanged, only the ordering.

### Default sorting in ormar

Since order of rows in a database is not guaranteed, `ormar` **always** issues an `order by` sql clause to each (part of) query even if you do not provide order yourself. 

When querying the database with given model by default the `Model` is ordered by the `primary_key`
column ascending. If you wish to change the default behaviour you can do it by providing `orders_by`
parameter to `ormar_config`.

!!!tip
    To read more about models sort order visit [models](../models/index.md#model-sort-order) section of documentation

By default the relations follow the same ordering, but you can modify the order in which related models are loaded during query by providing `orders_by` and `related_orders_by`
parameters to relations.

!!!tip
    To read more about models sort order visit [relations](../relations/index.md#relationship-default-sort-order) section of documentation

Order in which order_by clauses are applied is as follows:

  * Explicitly passed `order_by()` calls in query
  * Relation passed `orders_by` and `related_orders_by` if exists
  * Model's `ormar_config` object `orders_by`
  * Model's `primary_key` column ascending (fallback, used if none of above provided)

Every source accepts `pk`, also after relations (`"-pk"`, `"author__pk"`). On a
[composite primary key](../models/primary-keys.md) it orders by each key field.

**Order from only one source is applied to each `Model` (so that you can always overwrite it in a single query).**

That means that if you provide explicit `order_by` for a model in a query, the `Relation` and `Model` sort orders are skipped.

If you provide a `Relation` one, the `Model` sort is skipped.

Finally, if you provide one for `Model` the default one by `primary_key` is skipped.

### QuerysetProxy methods

When access directly the related `ManyToMany` field as well as `ReverseForeignKey`
returns the list of related models.

But at the same time it exposes subset of QuerySet API, so you can filter, create,
select related etc related models directly from parent model.

#### order_by

Works exactly the same as [order_by](#order_by) function above but allows you to sort related
objects from other side of the relation.

!!!tip 
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section


[querysetproxy]: ../relations/queryset-proxy.md
