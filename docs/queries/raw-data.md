# Return raw data

Following methods allow you to execute a query but instead of returning ormar models those will return list of dicts or tuples.

* `values(fields = None, exclude_through = False) -> list[dict]`
* `values_list(fields = None, exclude_through = False, flatten = False) -> list`
* `distinct(on = None) -> QuerySet`


* `QuerysetProxy`
    * `QuerysetProxy.values(fields = None, exclude_through = False)` method
    * `QuerysetProxy.values_list(fields = None, exclude_through= False, flatten = False)` method

!!!tip
    To run your own SQLAlchemy core statements on ormar's connection see
    [SQLAlchemy core statements](./sqlalchemy-core.md).

!!!danger
    Note that `values` and `values_list` skips parsing the result to ormar models so skips also the validation of the result!

!!!warning
    Note that each entry in a result list is one to one reflection of a query result row. 
    Since rows are not parsed if you have one-to-many or many-to-many relation expect 
    duplicated columns values in result entries if one parent row have multiple related rows. 
    Call [distinct()](#distinct) to get each combination of values once.


## values

`values(fields: Union[list, str, set, dict] = None, exclude_through: bool = False) -> list[dict]`

Return a list of dictionaries representing the values of the columns coming from the database.

You can select a subset of fields with fields parameter, that accepts the same set of parameters as `fields()` method.

Note that passing fields to `values(fields)` is actually a shortcut for calling `fields(fields).values()`.
The keys come in the order of `fields`, as in [values_list](#values_list).

Related fields in `fields` (like `category__name`) join their relations automatically, so
you do not need to call `select_related()` for them. The same applies to related fields
selected earlier with `fields()`, while `exclude_fields()` never joins. A field naming
only the relation (like `category`) stays the foreign key value.

```python
await Post.objects.values(["name", "category__name"])
```

!!!warning
    Joining a reverse or many-to-many relation (like `posts__name` from `Category`) returns
    one row per related model, just like `select_related()` does.

!!!tip
    To read more about what you can pass to fields and how to select nested models fields read [selecting columns](./select-columns.md#fields) docs

You can limit the number of rows by providing conditions in `filter()` and `exclude()`, but note that even if only one row (or no rows!) match your criteria you will return a list in response.

Example:

```python
# declared models

class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=40)
    sort_order: Optional[int] = ormar.Integer(nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=200)
    category: Optional[Category] = ormar.ForeignKey(Category)

# sample data
news = await Category(name="News", sort_order=0).save()
await Post(name="Ormar strikes again!", category=news).save()
await Post(name="Why don't you use ormar yet?", category=news).save()
await Post(name="Check this out, ormar now for free", category=news).save()
```

Access Post models:

```python
posts = await Post.objects.values()
assert posts == [
    {"id": 1, "name": "Ormar strikes again!", "category": 1},
    {"id": 2, "name": "Why don't you use ormar yet?", "category": 1},
    {"id": 3, "name": "Check this out, ormar now for free", "category": 1},
]
```

To select also related models use `select_related` or `prefetch_related`.

Note how nested models columns will be prefixed with full relation path coming from the main model (the one used in a query).


```python
# declare models

class User(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Role(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    users: list[User] = ormar.ManyToMany(User)

# sample data
creator = await User(name="Anonymous").save()
admin = await Role(name="admin").save()
editor = await Role(name="editor").save()
await creator.roles.add(admin)
await creator.roles.add(editor)
```

Select user with roles

```python
user = await User.objects.select_related("roles").values()
# note nested prefixes: roleuser and roles
assert user == [
    {
        "id": 1,
        "name": "Anonymous",
        "roleuser__id": 1,
        "roleuser__role": 1,
        "roleuser__user": 1,
        "roles__id": 1,
        "roles__name": "admin",
    },
    {
        "id": 1,
        "name": "Anonymous",
        "roleuser__id": 2,
        "roleuser__role": 2,
        "roleuser__user": 1,
        "roles__id": 2,
        "roles__name": "editor",
    },
]
```

!!!note
    Note how role to users relation is a `ManyToMany` relation so by default you also get through model columns.

Combine select related and fields to select only 3 fields.

!!!note
    `values()` and `values_list()` project only the columns referenced in
    `fields()`. Related models pulled into the query (either via
    `select_related()` directly, or implicitly by a filter like
    `filter(category__id=1)`) but never named in `fields()` are dropped
    from the result - including their through models for many-to-many
    relations.

    This differs from `fields()` on a regular ORM-loading query (`get`,
    `all`, etc.), where unmentioned related models in `select_related()`
    are still loaded in full so model construction does not lose
    mandatory columns.

!!!note
    Note that in contrary to other queryset methods here you can exclude the
    in-between models but keep the end columns, which does not make sense
    when parsing the raw data into models.

    So in relation category -> category_x_post -> post -> user you can exclude
    category_x_post and post models but can keep the user one. (in ormar model
    context that is not possible as if you would exclude through and post model
    there would be no way to reach user model from category model).

```python
user = (
        await Role.objects.select_related("users__categories")
        .filter(name="admin")
        .fields({"name": ..., "users": {"name": ..., "categories": {"name"}}})
        .exclude_fields("roleuser")
        .values()
    )
assert user == [
    {
        "name": "admin",
        "users__name": "Anonymous",
        "users__categories__name": "News",
    }
]
```

If you have multiple ManyToMany models in your query you would have to exclude each through model manually.

To avoid this burden `ormar` provides you with `exclude_through=False` parameter. 
If you set this flag to True **all through models will be fully excluded**.


```python
# equivalent to query above, note lack of exclude_fields call
user = (
    await Role.objects.select_related("users__categories")
    .filter(name="admin")
    .fields({"name": ..., "users": {"name": ..., "categories": {"name"}}})
    .values(exclude_through=True)
)
assert user == [
    {
        "name": "admin",
        "users__name": "Anonymous",
        "users__categories__name": "News",
    }
]
```

## values_list

`values_list(fields: Union[list, str, set, dict] = None, flatten: bool = False, exclude_through: bool = False) -> list`

Return a list of tuples representing the values of the columns coming from the database.

You can select a subset of fields with fields parameter, that accepts the same set of parameters as `fields()` method.

Note that passing fields to `values_list(fields)` is actually a shortcut for calling `fields(fields).values_list()`.

The values of each tuple come in the order of `fields`, so you can unpack them in that order.
`pk` names the primary key, also after a relation (`category__pk`).

```python
await Post.objects.values_list(["category__name", "name"])
# -> [("News", "Ormar strikes again!"), ...]
```

A relation name (like `category` when its fields are selected) keeps its columns together at its place, in the order the model declares them.
A dict of fields gives the order of its keys.
A set has no order, so its fields come in the order the model declares them.
Columns you did not name, like the through model columns of a many-to-many path or fields selected by an earlier `fields()` call, come after the named ones, the latter in the order of those calls.
Without `fields` the values follow the `fields()` calls of the queryset in the same way, in the order of the calls.
Without either the values come in the order the model declares the fields, followed by the annotations.

Related fields in `fields` (like `category__name`) join their relations automatically, so
you do not need to call `select_related()` for them. The same applies to related fields
selected earlier with `fields()`, while `exclude_fields()` never joins. A field naming
only the relation (like `category`) stays the foreign key value.

```python
await Post.objects.values_list(["name", "category__name"])
```

!!!warning
    Joining a reverse or many-to-many relation (like `posts__name` from `Category`) returns
    one row per related model, just like `select_related()` does.

!!!tip
    To read more about what you can pass to fields and how to select nested models fields read [selecting columns](./select-columns.md#fields) docs

If you select only one column/field you can pass `flatten=True` which will return you a list of values instead of list of one element tuples.

!!!warning
    Setting `flatten=True` when more than one field is returned will raise `QueryDefinitionError` exception.
    Without `fields` all fields of the model are returned, so it works only when one field is left (e.g. after `exclude_fields()`).
    A many-to-many path (like `tags__name`) also returns the through model columns, so pass `exclude_through=True` to flatten it.

You can limit the number of rows by providing conditions in `filter()` and `exclude()`, but note that even if only one row (or no rows!) match your criteria you will return a list in response.

Example:

```python
# declared models

class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=40)
    sort_order: Optional[int] = ormar.Integer(nullable=True)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=200)
    category: Optional[Category] = ormar.ForeignKey(Category)

# sample data
news = await Category(name="News", sort_order=0).save()
await Post(name="Ormar strikes again!", category=news).save()
await Post(name="Why don't you use ormar yet?", category=news).save()
await Post(name="Check this out, ormar now for free", category=news).save()
```

Access Post models:

```python
posts = await Post.objects.values_list()
# note how columns refer to id, name and category (fk)
assert posts == [
    (1, "Ormar strikes again!", 1),
    (2, "Why don't you use ormar yet?", 1),
    (3, "Check this out, ormar now for free", 1),
]
```

To select also related models use `select_related` or `prefetch_related`.

Let's complicate the relation and modify the previously mentioned Category model to refer to User model.

```python
class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=40)
    sort_order: Optional[int] = ormar.Integer(nullable=True)
    # new column below
    created_by: Optional[User] = ormar.ForeignKey(User, related_name="categories")

```

Now create the sample data with link to user.

```python
creator = await User(name="Anonymous").save()
admin = await Role(name="admin").save()
editor = await Role(name="editor").save()
await creator.roles.add(admin)
await creator.roles.add(editor)
news = await Category(name="News", sort_order=0, created_by=creator).save()
```

Combine select related and fields to select only 3 fields.

!!!note
    `values()` and `values_list()` project only the columns referenced in
    `fields()`. Related models pulled into the query (either via
    `select_related()` directly, or implicitly by a filter like
    `filter(category__id=1)`) but never named in `fields()` are dropped
    from the result - including their through models for many-to-many
    relations.

    This differs from `fields()` on a regular ORM-loading query (`get`,
    `all`, etc.), where unmentioned related models in `select_related()`
    are still loaded in full so model construction does not lose
    mandatory columns.

!!!note
    Note that in contrary to other queryset methods here you can exclude the
    in-between models but keep the end columns, which does not make sense
    when parsing the raw data into models.

    So in relation category -> category_x_post -> post -> user you can exclude
    category_x_post and post models but can keep the user one. (in ormar model
    context that is not possible as if you would exclude through and post model
    there would be no way to reach user model from category model).

```python
user = (
        await Role.objects.select_related("users__categories")
        .filter(name="admin")
        .fields({"name": ..., "users": {"name": ..., "categories": {"name"}}})
        .exclude_fields("roleuser")
        .values_list()
    )
assert user == [("admin", "Anonymous", "News")]
```

If you have multiple ManyToMany models in your query you would have to exclude each through model manually.

To avoid this burden `ormar` provides you with `exclude_through=False` parameter. 
If you set this flag to True **all through models will be fully excluded**.

```python
# equivalent to query above, note lack of exclude_fields call
user = (
        await Role.objects.select_related("users__categories")
        .filter(name="admin")
        .fields({"name": ..., "users": {"name": ..., "categories": {"name"}}})
        .values_list(exclude_through=True)
    )
assert user == [("admin", "Anonymous", "News")]
```

Use flatten to get list of values.

```python
# using flatten with more than one field will raise exception!
await Role.objects.fields({"name", "id"}).values_list(flatten=True)

# proper usage
roles = await Role.objects.fields("name").values_list(flatten=True)
assert roles == ["admin", "editor"]
```

## distinct

`distinct(on: Union[str, list[str], None] = None) -> QuerySet`

Call `distinct()` before `values()` or `values_list()` to get each combination of the returned values once.

```python
await Author.objects.filter(books__year__gt=2000).values_list("name", flatten=True)
# ["Ann", "Bob", "Bob"]

await Author.objects.filter(books__year__gt=2000).distinct().values_list(
    "name", flatten=True
)
# ["Ann", "Bob"]
```

The database removes the duplicates before the rows are ordered and limited.

```python
await Author.objects.distinct().order_by("-city").limit(10).values("city")
# SELECT ormar_values.city FROM (
#     SELECT DISTINCT authors.city AS city FROM authors
# ) AS ormar_values ORDER BY ormar_values.city DESC LIMIT 10
```

Without `order_by()` the rows come in no particular order.
The default order by primary key is not applied, as the key is not returned.

`order_by()` can name only returned fields and annotations, other names raise `QueryDefinitionError`.

```python
await Author.objects.distinct().order_by("name").values("city")
# QueryDefinitionError: distinct() values are ordered by the returned fields only
```

Values of a many to many relation include the columns of the through model, which differ in every row.
Pass `exclude_through=True` to compare only the related model's fields.

The database decides which values are equal:

* MySQL compares text without regard to case by default, so `"Ann"` and `"ann"` are one value.
* PostgreSQL cannot compare `json`, so `JSON` fields are compared as `jsonb`.
* MySQL compares `JSON` fields by the text it stores, with the keys sorted, and orders them by it.
* SQLite compares `JSON` fields as text, so the same keys in another order are another value.
* Fields encrypted with `FERNET` are stored differently each time, so they raise `QueryDefinitionError` unless the primary key of their model is returned too.

`select_for_update()` with the values of `distinct()` raises `QueryDefinitionError`, as they belong to no single row.

Models are always returned once, so `distinct()` does not change `all()`, `get()`, `count()` or the aggregates.

To keep one row per group, e.g. the newest book of each author, use `distinct(on=...)`, see [filtering and sorting](./filter-and-sort.md#distinct-on).

## QuerysetProxy methods

When access directly the related `ManyToMany` field as well as `ReverseForeignKey`
returns the list of related models.

But at the same time it exposes subset of QuerySet API, so you can filter, create,
select related etc related models directly from parent model.

!!!warning
    Because using `values` and `values_list` skips parsing of the models and validation, in contrast to all other read methods in querysetproxy those 2 **does not clear currently loaded related models** and **does not overwrite the currently loaded models** with result of own call!

### values

Works exactly the same as [values](#values) function above but allows you to fetch related
objects from other side of the relation.

!!!tip 
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section

### values_list

Works exactly the same as [values_list](#values_list) function above but allows
you to query or create related objects from other side of the relation.

!!!tip 
    To read more about `QuerysetProxy` visit [querysetproxy][querysetproxy] section

[querysetproxy]: ../relations/queryset-proxy.md
