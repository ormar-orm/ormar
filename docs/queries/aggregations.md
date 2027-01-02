# Aggregation functions

Currently 6 aggregation functions are supported.


* `count(distinct: bool = True) -> int`
* `exists() -> bool`
* `sum(columns) -> int | float | Decimal`
* `avg(columns) -> float | Decimal | None`
* `min(columns) -> Any`
* `max(columns) -> Any`
* `group_by(columns) -> QuerySet` and `having(**conditions) -> QuerySet`, see [grouping](#grouping)


* `QuerysetProxy`
    * `QuerysetProxy.count(distinct=True)` method
    * `QuerysetProxy.exists()` method
    * `QuerysetProxy.sum(columns)` method
    * `QuerysetProxy.avg(columns)` method
    * `QuerysetProxy.min(column)` method
    * `QuerysetProxy.max(columns)` method

`sum`, `avg`, `min` and `max` join the relations of related columns they aggregate, like filters do,
so `select_related` is not needed.

A one-to-many or many-to-many join returns one row per related model,
so the columns of the other tables repeat for each related row.
`sum` and `avg` still count each row once.
Own fields of the queried model count once per queried row.
Related fields count once per row of their relation path, and for a many-to-many relation once per link.
Fields reached through foreign keys only count once per row of the queried model.

```python
# an author rated 5 with books from 2000 and 2010, an author rated 3 without books,
# a tag of priority 2 linked to both books
await Author.objects.max("books__year")  # 2010
await Author.objects.select_related("books").sum("rating")  # 8, once per author
await Author.objects.sum(["rating", "books__year"])  # {"rating": 8, "books__year": 4010}
await Book.objects.sum("tags__priority")  # 4, once per link
await Book.objects.sum("author__rating")  # 10, once per book
```

### Value types

Each value has the type of its field, the same on every database.
A `sum` of an `Integer` field is an `int`, of a `Float` field a `float` and of a `Decimal` field a `Decimal`.
An `avg` of an `Integer` or `Float` field is a `float`, of a `Decimal` field a `Decimal`.
As a float, the average of a `BigInteger` field beyond 2**53 loses precision.
The database computes it, so its precision is the database's: MySQL averages integers to 4 decimal places and a `Decimal` field to 4 places more than the field has.
A `min` and a `max` have the type of the field, e.g. a `date` for a `Date` field.

A `sum` of no rows is zero, of the field's type.
An `avg`, a `min` and a `max` of no rows are `None`.

```python
await Book.objects.filter(year__gt=3000).sum("year")  # 0
await Book.objects.filter(year__gt=3000).max("year")  # None
```

Only a field accessor passed instead of the name gives the value the type of the field for mypy and pyright.

```python
total = await Book.objects.sum(Book.year)  # typed int
latest = await Book.objects.max(Book.published)  # typed Optional[date]
```

A name is a string, so its result is typed `Any`.
So is a `min` or `max` of an accessor of a required `str` field, which the type checkers cannot tell from a name.
A list of columns is typed `Any` too.

The fields chosen with `fields()` and `exclude_fields()` do not limit the aggregated columns.

```python
await Book.objects.exclude_fields("year").sum("year")  # 5773
```

### On a relation

An aggregate on a relation, like `author.books.sum("year")`, filters the related models by the relation.
A related field of the same relation then reads only the rows that match that filter, as in `filter()`:

```python
# tag "a" lists books 1 and 2, tag "b" books 1 and 3
await book1.tags.sum("books__year")  # the year of book 1 for each of its tags
```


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

`sum(columns) -> int | float | Decimal`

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

`avg(columns) -> float | Decimal | None`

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
  `float`, a `Decimal` for a decimal field. The type of `Sum` depends on the database: the sum of an integer field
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

`annotate(name=expression)` adds a value computed by the database to each returned
row, e.g. the number of active bookings of each user. Any expression works:
aggregates of related rows, `Func`, `Case`, and arithmetic of fields (fields of
models reached through foreign keys are joined like in `select_related()`).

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
# SELECT users.id, users.name,
#        coalesce((SELECT count(*) FROM bookings AS bookings_1
#                  WHERE bookings_1.status = 'active'
#                    AND bookings_1.user = users.id), 0) AS active
# FROM users ORDER BY active DESC, users.id LIMIT 20

ormar.annotations_of(users[0])["active"]  # -> 3
```

### Reading the values

`ormar.annotations_of(model)` returns the annotations of a model as a read-only
mapping. It is empty for a model loaded without `annotate()`.

Annotations are not fields of the model:

* `model_dump()` does not include them and `save()` / `update()` do not write them.
* `model_copy()`, `copy.copy()` and `copy.deepcopy()` keep them.
* `pickle` drops them, and `load()` does not refresh them. To get fresh values,
  query the model again.

`values()` and `values_list()` return annotations as well:

```python
# no arguments: all fields, then all annotations
await User.objects.annotate(active=Count("bookings")).values()
# -> [{"id": 1, "name": "Alice", "active": 3}, ...]

# with names: only what you name, annotations included
await User.objects.annotate(active=Count("bookings")).values(["name", "active"])
# -> [{"name": "Alice", "active": 3}, ...]

await User.objects.annotate(active=Count("bookings")).values_list(
    "active", flatten=True
)
# -> [3, 0, ...]
```

With names, annotations come in the order you name them, like the fields:

```python
await User.objects.annotate(active=Count("bookings")).values_list(["active", "name"])
# -> [(3, "Alice"), ...]
```

### Value types

* `Count` is an `int`.
* `Sum` of an integer field is an `int`; `Sum` of other fields, `Min` and `Max`
  have the type of the field.
* `Avg` of an integer or float field is a `float`, of a decimal field a `Decimal`.
* Other expressions come back as the database driver returns them, e.g. a `Sum`
  inside arithmetic is a `Decimal` on MySQL.

### Ordering

Order by an annotation with its name, after the `annotate()` call that adds it:
`order_by("-active")`. See [ordering by annotations](filter-and-sort.md#ordering-by-annotations).

### Filtering

An annotation name is not a filter key. Compare the expression itself instead:

```python
await User.objects.filter(Count("bookings") > 3).all()
# SELECT users.id, users.name FROM users
# WHERE coalesce((SELECT count(*) FROM bookings AS bookings_1
#                 WHERE bookings_1.user = users.id), 0) > 3
# ORDER BY users.id
```

### Limitations

* A name cannot repeat a field, relation or column name of the model or another
  annotation, and cannot contain `__`.
* `count()`, `exists()`, `sum()`, `avg()`, `min()` and `max()` ignore
  annotations and orders by them.
* Only the queried model is annotated: models loaded with `prefetch_related()` get
  no annotations, and a `Prefetch` queryset cannot be annotated.
* With `select_related()` of a reverse relation each model appears in several
  rows, all with the same value; the model keeps it once.

## Grouping

`group_by(columns: Union[str, FieldAccessor, list]) -> QuerySet`

`having(**conditions) -> QuerySet`

`group_by()` groups the rows by fields of the model and of models reached through foreign keys.
Aggregates given to `annotate()` after it aggregate the rows of each group.
`values()` and `values_list()` return one row per group.

```python
await (
    Book.objects.group_by("author__name")
    .annotate(books=Count("id"), newest=Max("year"))
    .order_by("-books")
    .values()
)
# [{"author__name": "Ann", "books": 3, "newest": 2010},
#  {"author__name": "Bob", "books": 2, "newest": 2005},
#  {"author__name": "Cid", "books": 1, "newest": 1991}]

# SELECT ormar_values.t_name, ormar_values.books, ormar_values.newest FROM (
#     SELECT t_authors.name AS t_name, count(books.id) AS books,
#            max(books.year) AS newest
#     FROM books LEFT OUTER JOIN authors AS t_authors ON t_authors.id = books.author
#     GROUP BY 1
# ) AS ormar_values ORDER BY ormar_values.books DESC
```

After `group_by()` the path of an aggregate names a field of the queried rows, also through foreign keys.
`Count("id")` counts the rows of the group, `Count("author__id", distinct=True)` the distinct authors, `Sum("author__fee")` adds up a field of the author.
The values have the same types as [in annotations](#annotations); the sum, average, minimum and maximum of a group without values are `None`.

These raise `QueryDefinitionError`:

* an aggregate of a reverse or many to many relation; group the related model's queryset instead,
* an aggregate with `filter()` or `exclude()`; filter the queryset,
* `Sum` and `Avg` of a field that is not a number,
* `Min` and `Max` of a `Boolean` or `JSON` field,
* `Sum`, `Avg`, `Min` and `Max` of an encrypted field.

Aggregates can be combined in expressions, like `Count("id") * 2`, or with `Case` on grouping fields: `group_by("year").annotate(recent=Case(When(year__gt=2000, then=Count("id")), default=0))`.
Fields read outside of an aggregate, also in `When` conditions, have to be grouping fields and not `JSON` ones.

`having()` keeps the groups matching its conditions, on grouping fields and annotations.
It takes the operators `exact`, `ne`, `gt`, `gte`, `lt`, `lte`, `in` and `isnull`.
Values are compared like in `filter()`: `having(author=None)` keeps the group without an author, `having(author=ann)` compares the author's key.
A `JSON` grouping field can only be tested with `isnull`.

```python
await (
    Book.objects.group_by("author__name")
    .annotate(books=Count("id"))
    .having(books__gt=1)
    .values_list("author__name", flatten=True)
)
# ["Ann", "Bob"]
```

An annotation added before `group_by()` groups the rows when `group_by()` names it.

```python
await (
    Book.objects.annotate(decade=Func("floor", F("year") * 0.1))
    .group_by("decade")
    .annotate(books=Count("id"))
    .values()
)
# one row per decade: [{"decade": 199.0, "books": 1}, {"decade": 200.0, "books": 3}, ...]
```

Without names `values()` returns the grouping fields, in the order of `group_by()`, and all annotations.
With names it returns only them, and the names can only be grouping fields and annotations.

`order_by()` takes grouping fields and annotations; without it the groups come in no particular order.
`count()` returns the number of groups and `exists()` checks if there is one.
`limit()`, `offset()` and `paginate()` apply to the groups, wherever they stand in the chain, and not to the rows before they are grouped.
`fields()`, `exclude_fields()`, `flatten_fields()` and `prefetch_related()` do not change the groups.

Rows without a value in a grouping field form one group, with `None`.

`filter()` and `exclude()` select the rows before they are grouped, wherever they stand in the chain; use `having()` to filter the groups.
Each row is aggregated once, also when a filter or `select_related()` on a reverse or many to many relation matches several related rows.

```python
await (
    Author.objects.filter(books__year__gt=2000)
    .group_by("country__code")
    .annotate(authors=Count("id"), fees=Sum("fee"))
    .values()
)
# an author with three books after 2000 is counted once and the fee added once
```

`group_by()` is called once per queryset and cannot be combined with `distinct()`: name all grouping fields in one call.

The database decides which values are equal, see [distinct](./raw-data.md#distinct).
Fields encrypted with `FERNET` raise `QueryDefinitionError`, unless the primary key of their model is grouped too.

Grouped querysets return no models: `all()`, `get()`, `iterate()`, the aggregate methods, `update()` and `delete()` raise `QueryDefinitionError`.

## QuerysetProxy methods

When access directly the related `ManyToMany` field as well as `ReverseForeignKey`
returns the list of related models.

But at the same time it exposes a subset of QuerySet API, so you can filter, create,
select related etc related models directly from parent model.

### annotate

Works exactly the same as [annotate](#annotations) above but annotates the related
models: `await club.users.annotate(active=Count("bookings")).all()`.

### group_by and having

Work exactly the same as [group_by and having](#grouping) above but group the
related models: `await author.books.group_by("year").annotate(books=Count("id")).values()`.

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
