# Aggregation functions

Currently 6 aggregation functions are supported.


* `count(distinct: bool = True) -> int`
* `exists() -> bool`
* `sum(columns) -> Any`
* `avg(columns) -> Any`
* `min(columns) -> Any`
* `max(columns) -> Any`


* `QuerysetProxy`
    * `QuerysetProxy.count(distinct=True)` method
    * `QuerysetProxy.exists()` method
    * `QuerysetProxy.sum(columns)` method
    * `QuerysetProxy.avg(columns)` method
    * `QuerysetProxy.min(column)` method
    * `QuerysetProxy.max(columns)` method


## count

`count(distinct: bool = True) -> int`

Returns number of rows matching the given criteria (i.e. applied with `filter` and `exclude`).
If `distinct` is `True` (the default), this will return the number of primary rows selected. If `False`,
the count will be the total number of rows returned
(including extra rows for `one-to-many` or `many-to-many` left `select_related` table joins).
`False` is the legacy (buggy) behavior for workflows that depend on it.

```python
class Book(ormar.Model):
    ormar_config = ormar.OrmarConfig(
        database=DatabaseConnection(DATABASE_URL),
        metadata=sqlalchemy.MetaData(),
        tablename="book"
    )

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=200)
    author: str = ormar.String(max_length=100)
    genre: str = ormar.String(
        max_length=100,
        default="Fiction",
        choices=["Fiction", "Adventure", "Historic", "Fantasy"],
    )
```

```python
# returns count of rows in db for Books model
no_of_books = await Book.objects.count()
```

## exists

`exists() -> bool`

Returns a bool value to confirm if there are rows matching the given criteria (applied with `filter` and `exclude`)

```python
class Book(ormar.Model):
    ormar_config = ormar.OrmarConfig(
        database=DatabaseConnection(DATABASE_URL),
        metadata=sqlalchemy.MetaData(),
        tablename="book"
    )

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=200)
    author: str = ormar.String(max_length=100)
    genre: str = ormar.String(
        max_length=100,
        default="Fiction",
        choices=["Fiction", "Adventure", "Historic", "Fantasy"],
    )
```

```python
# returns a boolean value if given row exists
has_sample = await Book.objects.filter(title='Sample').exists()
```

## sum

`sum(columns) -> Any`

Returns sum value of columns for rows matching the given criteria (applied with `filter` and `exclude` if set before).

You can pass one or many column names including related columns.

As of now each column passed is aggregated separately (so `sum(col1+col2)` is not possible,
you can have `sum(col1, col2)` and later add 2 returned sums in python)

You cannot `sum` non numeric columns.

If you aggregate on one column, the single value is directly returned as a result
If you aggregate on multiple columns a dictionary with column: result pairs is returned

Given models like follows

```Python
--8<-- "../docs_src/aggregations/docs001.py"
```

A sample usage might look like following

```python
author = await Author(name="Author 1").save()
await Book(title="Book 1", year=1920, ranking=3, author=author).save()
await Book(title="Book 2", year=1930, ranking=1, author=author).save()
await Book(title="Book 3", year=1923, ranking=5, author=author).save()

assert await Book.objects.sum("year") == 5773
result = await Book.objects.sum(["year", "ranking"])
assert result == dict(year=5773, ranking=9)

try:
    # cannot sum string column
    await Book.objects.sum("title")
except ormar.QueryDefinitionError:
    pass

assert await Author.objects.select_related("books").sum("books__year") == 5773
result = await Author.objects.select_related("books").sum(
    ["books__year", "books__ranking"]
)
assert result == dict(books__year=5773, books__ranking=9)

assert (
    await Author.objects.select_related("books")
    .filter(books__year__lt=1925)
    .sum("books__year")
    == 3843
)
```

## avg

`avg(columns) -> Any`

Returns avg value of columns for rows matching the given criteria (applied with `filter` and `exclude` if set before).

You can pass one or many column names including related columns.

As of now each column passed is aggregated separately (so `sum(col1+col2)` is not possible,
you can have `sum(col1, col2)` and later add 2 returned sums in python)

You cannot `avg` non numeric columns.

If you aggregate on one column, the single value is directly returned as a result
If you aggregate on multiple columns a dictionary with column: result pairs is returned

```Python
--8<-- "../docs_src/aggregations/docs001.py"
```

A sample usage might look like following

```python
author = await Author(name="Author 1").save()
await Book(title="Book 1", year=1920, ranking=3, author=author).save()
await Book(title="Book 2", year=1930, ranking=1, author=author).save()
await Book(title="Book 3", year=1923, ranking=5, author=author).save()

assert round(float(await Book.objects.avg("year")), 2) == 1924.33
result = await Book.objects.avg(["year", "ranking"])
assert round(float(result.get("year")), 2) == 1924.33
assert result.get("ranking") == 3.0

try:
    # cannot avg string column
    await Book.objects.avg("title")
except ormar.QueryDefinitionError:
    pass

result = await Author.objects.select_related("books").avg("books__year")
assert round(float(result), 2) == 1924.33
result = await Author.objects.select_related("books").avg(
    ["books__year", "books__ranking"]
)
assert round(float(result.get("books__year")), 2) == 1924.33
assert result.get("books__ranking") == 3.0

assert (
    await Author.objects.select_related("books")
    .filter(books__year__lt=1925)
    .avg("books__year")
    == 1921.5
)
```

## min

`min(columns) -> Any`

Returns min value of columns for rows matching the given criteria (applied with `filter` and `exclude` if set before).

You can pass one or many column names including related columns.

As of now each column passed is aggregated separately (so `sum(col1+col2)` is not possible,
you can have `sum(col1, col2)` and later add 2 returned sums in python)

If you aggregate on one column, the single value is directly returned as a result
If you aggregate on multiple columns a dictionary with column: result pairs is returned

```Python
--8<-- "../docs_src/aggregations/docs001.py"
```

A sample usage might look like following

```python
author = await Author(name="Author 1").save()
await Book(title="Book 1", year=1920, ranking=3, author=author).save()
await Book(title="Book 2", year=1930, ranking=1, author=author).save()
await Book(title="Book 3", year=1923, ranking=5, author=author).save()

assert await Book.objects.min("year") == 1920
result = await Book.objects.min(["year", "ranking"])
assert result == dict(year=1920, ranking=1)

assert await Book.objects.min("title") == "Book 1"

assert await Author.objects.select_related("books").min("books__year") == 1920
result = await Author.objects.select_related("books").min(
    ["books__year", "books__ranking"]
)
assert result == dict(books__year=1920, books__ranking=1)

assert (
    await Author.objects.select_related("books")
    .filter(books__year__gt=1925)
    .min("books__year")
    == 1930
)
```

## max

`max(columns) -> Any`

Returns max value of columns for rows matching the given criteria (applied with `filter` and `exclude` if set before).

Returns min value of columns for rows matching the given criteria (applied with `filter` and `exclude` if set before).

You can pass one or many column names including related columns.

As of now each column passed is aggregated separately (so `sum(col1+col2)` is not possible,
you can have `sum(col1, col2)` and later add 2 returned sums in python)

If you aggregate on one column, the single value is directly returned as a result
If you aggregate on multiple columns a dictionary with column: result pairs is returned

```Python
--8<-- "../docs_src/aggregations/docs001.py"
```

A sample usage might look like following

```python
author = await Author(name="Author 1").save()
await Book(title="Book 1", year=1920, ranking=3, author=author).save()
await Book(title="Book 2", year=1930, ranking=1, author=author).save()
await Book(title="Book 3", year=1923, ranking=5, author=author).save()

assert await Book.objects.max("year") == 1930
result = await Book.objects.max(["year", "ranking"])
assert result == dict(year=1930, ranking=5)

assert await Book.objects.max("title") == "Book 3"

assert await Author.objects.select_related("books").max("books__year") == 1930
result = await Author.objects.select_related("books").max(
    ["books__year", "books__ranking"]
)
assert result == dict(books__year=1930, books__ranking=5)

assert (
    await Author.objects.select_related("books")
    .filter(books__year__lt=1925)
    .max("books__year")
    == 1923
)
```

## Aggregates of related rows

The functions above aggregate the rows of the queryset into one value.
`ormar.Count`, `ormar.Sum`, `ormar.Avg`, `ormar.Min` and `ormar.Max` compute one value
per row instead, over the rows related to it, e.g. members ordered by the number of
their active bookings. Each one is a correlated subquery and works wherever
[expressions](update.md#column-expressions) do: compared with `==`, `<`, `>`... in
`filter()` / `exclude()`, as a filter value, as an `update()` value and inside
`Case`, `Func` and arithmetic.

The examples use these models:

```python
from typing import Optional

import ormar
import sqlalchemy
from ormar import DatabaseConnection

base_ormar_config = ormar.OrmarConfig(
    database=DatabaseConnection(DATABASE_URL),
    metadata=sqlalchemy.MetaData(),
)


class Training(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="trainings")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    price: int = ormar.Integer(default=0)


class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="members")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    booked: int = ormar.Integer(default=0)
    spent: Optional[int] = ormar.Integer(nullable=True)


class Booking(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="bookings")

    id: int = ormar.Integer(primary_key=True)
    member: Optional[Member] = ormar.ForeignKey(Member, related_name="bookings")
    training: Optional[Training] = ormar.ForeignKey(Training, related_name="bookings")
    status: str = ormar.String(max_length=20)
    paid: bool = ormar.Boolean(default=False)
    seats: int = ormar.Integer(default=1)
```

```python
from ormar import Avg, Count, Max, Sum

# members with more than 3 active bookings
await Member.objects.filter(
    Count("bookings").filter(status="active") > 3
).all()

# store the number of bookings on each member
await Member.objects.update(each=True, booked=Count("bookings"))

# members whose booked trainings cost more than 500 in total
await Member.objects.filter(Sum("bookings__training__price") > 500).all()

# total paid for active bookings, leaving out yoga trainings
await Member.objects.update(
    each=True,
    spent=Sum("bookings__training__price")
    .filter(Booking.paid == True, status="active")
    .exclude(training__name="yoga"),
)

# members whose largest active or paid booking has more than 2 seats
await Member.objects.filter(
    Max("bookings__seats").filter(ormar.or_(status="active", paid=True)) > 2
).all()

# average seats of non-cancelled bookings, distinct trainings booked
Avg("bookings__seats").exclude(status="cancelled")
Count("bookings__training", distinct=True).filter(status="active")
```

* The path starts with a reverse foreign key or a many to many relation of the
  queried model and may continue through foreign keys to the aggregated field
  (`"bookings__training__price"`). To aggregate a field of the queried rows
  themselves use `queryset.sum()` and the other functions above.
* `.filter(*groups, **kwargs)` and `.exclude(*groups, **kwargs)` restrict the
  aggregated rows of any aggregate (`Count`, `Sum`, `Avg`, `Min`, `Max`). They take
  the same arguments as `QuerySet.filter()` and `QuerySet.exclude()`: keyword filters
  and filter groups (`ormar.and_()`, `ormar.or_()`, `Booking.status == "active"`),
  written from the related model, reading its fields and fields reached from it
  through foreign keys. Like on a queryset, `exclude(a=1, b=2)` leaves out the rows
  where `a = 1 AND b = 2` both hold, and chained calls are joined with `AND`. Each
  call returns a new aggregate of the same kind and leaves the original (and the
  groups passed in) unchanged, so a base aggregate can be reused in several chains.
* `Count(path, distinct=False)` counts the related rows, `0` when there
  are none. A path ending in a field counts its non-null values, a path ending in
  a relation counts the related models (`Count("bookings__training",
  distinct=True)` counts distinct trainings).
* `Sum`, `Avg`, `Min` and `Max` take a path ending in a field and give `NULL` when
  there are no related rows. `Min` and `Max` keep the type of the field, `Avg` is a
  decimal. The type of `Sum` depends on the database: the sum of an integer field
  is a decimal on MySQL and a numeric on PostgreSQL for `bigint` fields
  ([annotations](#annotations) return it as an `int`).
* Aggregates are not allowed in `update_values` of upserts.
* On SQLite `update()` rejects an aggregate reading a column the same update sets
  from other rows of the updated table (a relation of a model to itself, e.g.
  `Category.objects.update(each=True, total=Sum("children__total"))`, or another
  foreign key back to the updated model): SQLite evaluates the subquery row by row
  and would read rows already updated. Reading the updated row itself
  (`Sum("bookings__member__booked")`) and columns the update does not set is
  allowed; PostgreSQL and MySQL read the rows as they were before the update.

## Annotations

`annotate(**expressions)` adds values computed by the database to each returned
row, by name, e.g. users ordered by the number of their active bookings. Any
expression works: aggregates of related rows, `Func`, `Case`, and arithmetic of
fields of the model and of models reached through foreign keys (joined like
`select_related()`).

```python
import ormar
from ormar import Count

users = (
    await User.objects.annotate(
        active=Count("bookings").filter(status="active")
    )
    .order_by(["-active", "id"])
    .limit(20)
    .all()
)
ormar.annotations_of(users[0])["active"]  # -> 3

await User.objects.annotate(active=Count("bookings")).values(["name", "active"])
# -> [{"name": "Alice", "active": 3}, ...]
```

* `ormar.annotations_of(model)` returns a read-only mapping of the annotations of a
  model loaded by an annotated queryset (empty for other models). Annotations are
  not fields: `model_dump()` does not return them and `save()` / `update()` do not
  write them. They are not kept by `copy()`, `pickle` or `model_copy()` and
  `load()` does not refresh them; query the model again to read new values.
* `values()` and `values_list()` return annotations too. Called without
  arguments they return every field and every annotation. Called with field
  names they return only what you name, annotations included:
  `values(["name", "active"])`, `values_list("active", flatten=True)`.
  Annotations always come after the fields in the result.
* `order_by("-active")` orders by an annotation; call it after the `annotate()`
  adding the name. With `select_related()` and `limit()` the annotation also
  picks the limited main models; `first()`, `last()` and negative slices work
  like with fields. Where `NULL` values go depends on the database: first in
  ascending order on SQLite and MySQL, last on PostgreSQL. `Count` is never
  `NULL`; wrap other expressions in `Coalesce` to choose.
* Annotation names are not filter keys: to filter by the value compare the
  expression itself, `filter(Count("bookings") > 3)`.
* An annotation name cannot be a field, relation or column name of the model or
  another annotation, and cannot contain `__`.
* `count()`, `exists()` and `sum()` / `avg()` / `min()` / `max()` ignore the
  annotations and the orders by them.
* With `select_related()` of a reverse relation the rows of a model repeat, each
  with the same value; the model keeps one.
* Annotations belong to the queried model only: `prefetch_related()` models get
  none and a `Prefetch` queryset cannot be annotated.
* Types: `Count` is an `int`, `Avg` a `Decimal`, `Sum` of an integer field an
  `int`, `Min`, `Max` and `Sum` of other fields the type of the field. Other
  expressions are returned as the database driver returns them, e.g. a `Sum`
  inside arithmetic is a decimal on MySQL.

## QuerysetProxy methods

When access directly the related `ManyToMany` field as well as `ReverseForeignKey`
returns the list of related models.

But at the same time it exposes a subset of QuerySet API, so you can filter, create,
select related etc related models directly from parent model.

### annotate

Works exactly the same as [annotate](#annotations) above but annotates the related
models: `await club.users.annotate(active=Count("bookings")).all()`.

### count

Works exactly the same as [count](#count) function above but allows you to select columns from related
objects from other side of the relation.

!!!tip
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section

### exists

Works exactly the same as [exists](#exists) function above but allows you to select columns from related
objects from other side of the relation.

### sum

Works exactly the same as [sum](#sum) function above but allows you to sum columns from related
objects from other side of the relation.

### avg

Works exactly the same as [avg](#avg) function above but allows you to average columns from related
objects from other side of the relation.

### min

Works exactly the same as [min](#min) function above but allows you to select minimum of columns from related
objects from other side of the relation.

### max

Works exactly the same as [max](#max) function above but allows you to select maximum of columns from related
objects from other side of the relation.

!!!tip
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section

[querysetproxy]: ../relations/queryset-proxy.md
