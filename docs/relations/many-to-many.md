# ManyToMany

`ManyToMany(to, through)` has required parameters `to` and optional `through` that takes target and relation `Model` classes.  

Sqlalchemy column and Type are automatically taken from target `Model`.

* Sqlalchemy column: class of a target `Model` primary key column  
* Type (used for pydantic): type of a target `Model` 

## Defining Models

```Python hl_lines="35"
--8<-- "../docs_src/relations/docs002.py"
```

Create sample data:
```Python
guido = await Author.objects.create(first_name="Guido", last_name="Van Rossum")
post = await Post.objects.create(title="Hello, M2M", author=guido)
news = await Category.objects.create(name="News")
```

## Reverse relation

`ForeignKey` fields are automatically registering reverse side of the relation.

By default it's child (source) `Model` name + s, like `posts` in snippet below: 

```python hl_lines="25-26"
class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=40)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=200)
    categories: Optional[list[Category]] = ormar.ManyToMany(Category)

# create some sample data
post = await Post.objects.create(title="Hello, M2M")
news = await Category.objects.create(name="News")
await post.categories.add(news)
# a saved category can also be given by its key or a dict holding it
# await post.categories.add(news.id) or await post.categories.add({"id": news.id})
# through model fields go as keyword arguments, not inside the dict
    
# now you can query and access from both sides:
post_check = Post.objects.select_related("categories").get()
assert post_check.categories[0] == news

# query through auto registered reverse side
category_check = Category.objects.select_related("posts").get()
assert category_check.posts[0] == post
```

Reverse relation exposes API to manage related objects also from parent side.

After `category.posts = [post]`, `category` holds `post`, and `post.categories` lists `category` weakly, so it does not keep `category` alive. Once `category` is freed, `post.categories` and the serialized `post` leave it out.

```python
category.posts = [post]
del category
post.categories  # -> []
```

As for a foreign key, a list object taken before the category was freed (`categories = post.categories`) keeps its entry, and once `post.categories` is read again it is a detached copy whose later edits do not reach `post.categories`; read `post.categories` again instead of keeping the list.

A category put into another post's list by hand leaves that list too once it is freed.

!!!note "Known limitation"
    As for a foreign key, `post.categories` lists each category row once. If two separate
    objects for the same category row are both linked to the post, freeing the listed one
    removes the category from `post.categories`, although the other object still lists `post`.

### related_name

By default, the related_name is generated in the same way as for the `ForeignKey` relation (class.name.lower()+'s'), 
but in the same way you can overwrite this name by providing `related_name` parameter like below:

```Python
categories: Optional[Union[Category, list[Category]]] = ormar.ManyToMany(
        Category, through=PostCategory, related_name="new_categories"
    )
```

!!!warning
    When you provide multiple relations to the same model `ormar` can no longer auto generate
    the `related_name` for you. Therefore, in that situation you **have to** provide `related_name`
    for all but one (one can be default and generated) or all related fields.

The `related_name` has to be free on the related model, see [names that are taken](foreign-key.md#names-that-are-taken).

A `ManyToMany` relation always needs its own reverse relation.
So its `related_name` cannot be the name of a relation declared on the related model, even if that one leads back.

```python
class Post(ormar.Model):
    ...
    users = ormar.ManyToMany(ForwardRef("User"))


class User(ormar.Model):
    ...
    posts = ormar.ManyToMany(Post, related_name="users")
# ModelDefinitionError: related_name 'users' of relation User.posts collides
# with the relation 'users' on model Post, set another related_name.
```

Declare the relation on one of the models only, or give each relation another `related_name`.


### Skipping reverse relation

If you are sure you don't want the reverse relation you can use `skip_reverse=True` 
flag of the `ManyToMany`.

If you set `skip_reverse` flag internally the field is still registered on the other 
side of the relationship so you can:

  * `filter` by related models fields from reverse model
  * `order_by` by related models fields from reverse model 
  
But you cannot:

  * access the related field from reverse model with `related_name`
  * even if you `select_related` from reverse side of the model the returned models won't be populated in reversed instance (the join is not prevented so you still can `filter` and `order_by` over the relation)
  * the relation won't be populated in `model_dump()` and `json()`
  * you cannot pass the nested related objects when populating from dictionary or json (also through `fastapi`). It will be either ignored or error will be raised depending on `extra` setting in pydantic `Config`.

Example:

```python
class Category(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="categories")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=40)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=200)
    categories: Optional[list[Category]] = ormar.ManyToMany(Category, skip_reverse=True)

# create some sample data
post = await Post.objects.create(title="Hello, M2M")
news = await Category.objects.create(name="News")
await post.categories.add(news)

assert post.categories[0] == news  # ok
assert news.posts  # Attribute error!

# but still can use in order_by
categories = (
    await Category.objects.select_related("posts").order_by("posts__title").all()
)
assert categories[0].first_name == "Test"

# note that posts are not populated for author even if explicitly
# included in select_related - note no posts in model_dump()
assert news.model_dump(exclude={"id"}) == {"name": "News"}

# still can filter through fields of related model
categories = await Category.objects.filter(posts__title="Hello, M2M").all()
assert categories[0].name == "News"
assert len(categories) == 1
```


### Editing the list by hand

As for a [foreign key][editing-the-list-by-hand], editing the list in place is discouraged; use `add()` and `remove()`.
As a safety net, `save_related()` saves such edits, without relation signals.
A category removed from `post.categories` loses its through model row, and `category.posts` no longer lists the post.
A category put into the list gets a through model row, also when it is saved already.
The row gets the [through fields][through-fields] the category carries, e.g. `category.postcategory = {"sort_order": 1}`.
A through field the category was loaded without (`exclude_fields("postcategory__sort_order")`) gets its default in a new row, and `save_related(save_all=True)` leaves it as it is in a stored one.

```python
del post.categories[0]
post.categories.append(await Category.objects.get(name="News"))
await post.save_related()
```

Until `save_related()`, a category removed by hand still lists the post in `category.posts`.
A new primary key of the post reaches that list as well.
A category instance the post no longer reaches does not learn the new key, e.g. one that `load_all()` replaced in `post.categories`.
In its list, `post in category.posts` is then `False` and `category.posts.index(post)` raises.

Assigning the relation puts the categories into the list the same way, on either side.
The assignment adds: the categories listed before stay in the list and in the database.
`save_related()` of the model the list was assigned on writes the through model rows.
A saved category is not saved again, and no relation signals are sent.

```python
post.categories = [await Category.objects.get(name="News")]
await post.save_related()  # one through model row, for the post and News
```

Building a new post with categories (`Post(categories=[news])`) is not an assignment: link them with `add()` once the post is saved.

## Through Model

Optionally if you want to add additional fields you can explicitly create and pass
the through model class.

```Python hl_lines="20-25 33"
--8<-- "../docs_src/relations/docs004.py"
```

!!!warning
    Note that even of you do not provide through model it's going to be created for you automatically and 
    still has to be included in example in `alembic` migrations. 

!!!tip
      Note that you need to provide `through` model if you want to 
      customize the `Through` model name or the database table name of this model.

If you do not provide the Through field it will be generated for you. 

The default naming convention is:

*  for class name it's union of both classes name (parent+other) so in example above 
   it would be `PostCategory`
*  for table name it similar but with underscore in between and s in the end of class 
   lowercase name, in example above would be `posts_categorys`
*  if the owner model's config sets a `tablename_factory`, the table name is both class
   names passed through it and joined with an underscore, i.e. `posts_categorys` with
   the default factory, see [table names](../models/index.md#table-names)
 
### Customizing Through relation names

By default `Through` model relation names default to related model name in lowercase.

So in example like this:
```python
... # course declaration omitted
class Student(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    courses = ormar.ManyToMany(Course)

# will produce default Through model like follows (example simplified)
class StudentCourse(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="students_courses")

    id: int = ormar.Integer(primary_key=True)
    student = ormar.ForeignKey(Student) # default name
    course = ormar.ForeignKey(Course)  # default name
```

To customize the names of fields/relation in Through model now you can use new parameters to `ManyToMany`:

* `through_relation_name` - name of the field leading to the model in which `ManyToMany` is declared
* `through_reverse_relation_name` - name of the field leading to the model to which `ManyToMany` leads to

Example:

```python
... # course declaration omitted
base_ormar_config = ormar.OrmarConfig(
    database=DatabaseConnection("sqlite+aiosqlite:///db.sqlite"),
    metadata=sqlalchemy.MetaData(),
)


class Student(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    courses = ormar.ManyToMany(Course,
                               through_relation_name="student_id",
                               through_reverse_relation_name="course_id")

# will produce Through model like follows (example simplified)
class StudentCourse(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="student_courses")

    id: int = ormar.Integer(primary_key=True)
    student_id = ormar.ForeignKey(Student) # set by through_relation_name
    course_id = ormar.ForeignKey(Course)  # set by through_reverse_relation_name
```    

!!!note
    Note that explicitly declaring relations in Through model is forbidden, so even if you
    provide your own custom Through model you cannot change the names there and you need to use
    same `through_relation_name` and `through_reverse_relation_name` parameters.

### Using an existing link table

A `through` model can declare the foreign keys to both sides itself, for example
a legacy link table whose primary key is made of them. ormar then uses those fields
(their names, database columns and primary key) instead of adding its own:

```python
class Course(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="courses")

    id: int = ormar.Integer(primary_key=True)
    students = ormar.ManyToMany(
        Student, through=ForwardRef("Enrollment"), related_name="courses"
    )


class Enrollment(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="student_course")

    student: Student = ormar.ForeignKey(Student, primary_key=True, name="student_id")
    course: Course = ormar.ForeignKey(Course, primary_key=True, name="course_id")
    grade: Optional[int] = ormar.Integer(nullable=True)


Course.update_forward_refs()

await course.students.add(student, grade=5)  # inserts into student_course
await course.students.filter(enrollment__grade__gte=4).all()
await Enrollment.objects.get(pk=(student.id, course.id))
```

* The through model may only have relations to the two models of the relation.
* When several foreign keys lead to the same model (e.g. a self-referencing
  relation), pass `through_relation_name` (the field leading to the model declaring
  the `ManyToMany`) and `through_reverse_relation_name` (the field leading to the
  related model) to tell them apart.
* Foreign keys the through model doesn't declare are added as usual.
* A many-to-many relation using such a link table can't be declared on an abstract
  model yet; declare it on the concrete model.
* ormar's generated foreign keys use `ondelete="CASCADE"`; foreign keys you declare
  keep the options you give them, so set `ondelete="CASCADE"` on them if deleting a
  side should delete its link rows.
* If the link table declares its foreign keys with forward references, call its
  `update_forward_refs()` before the model declaring the `ManyToMany` is completed
  (or declare the `ManyToMany` with `through=ForwardRef("LinkTable")` as above).

### Models with a composite primary key

Either side of a many-to-many relation can have a composite primary key. The
generated through table then stores that key in one column per part, named
`<through field>_<key column>`, under one composite `FOREIGN KEY` constraint:

```python
class Document(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="documents")

    tenant_id: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True)
    tags = ormar.ManyToMany(Tag)
    # documents_tags: id, tag, document_tenant_id, document_number


class Project(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="projects")

    id: int = ormar.Integer(primary_key=True)
    documents = ormar.ManyToMany(Document)


await document.tags.add(tag)
await Tag.objects.prefetch_related("documents").get(name="red")
await Project.objects.filter(documents__pk=(1, 7)).all()
Project(documents=[[1, 7]])  # keys as JSON lists, tuples, dicts or models
Project(documents=[("1", "7")]).documents[0].pk  # (1, 7), converted
```

A link table you declare yourself can reference such a model with a foreign key to
several columns (`ormar.ForeignKey(Document, columns={...})`, see
[foreign keys to several columns](foreign-key.md#foreign-keys-to-several-columns)).
Those foreign keys can form the link table's primary key and share columns, like the
tenant of a multi-tenant schema
(see [link tables keyed by foreign keys to several columns](foreign-key.md#link-tables-keyed-by-foreign-keys-to-several-columns)):

```python
class Team(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="teams")

    tenant_id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=10, primary_key=True)
    members = ormar.ManyToMany(Member, through=ForwardRef("Membership"))


class Membership(ormar.Model):  # PRIMARY KEY (tenant_id, member_login, team_code)
    ormar_config = base_ormar_config.copy(tablename="memberships")

    member: Member = ormar.ForeignKey(
        Member,
        primary_key=True,
        columns={"tenant_id": "tenant_id", "login": "member_login"},
    )
    team: Team = ormar.ForeignKey(
        Team,
        primary_key=True,
        columns={"tenant_id": "tenant_id", "code": "team_code"},
    )


Team.update_forward_refs()

await core.members.add(alice)  # tenant_id stored once
await core.members.add(carol)  # carol from another tenant: ModelPersistenceError
```

Such a link table can also be the target of a `ManyToMany`, or declare one itself
(e.g. `tags = ormar.ManyToMany(Tag)` on `Membership`): the generated through table
stores its key in one column per key column (see
[relations to link tables](foreign-key.md#relations-to-link-tables)).

## Overriding foreign key constraint names on the through model

Auto-generated foreign key constraint names on the through model can be
overridden with:

* `through_foreign_key_name` - name of the FK constraint on the column that
  references the model where `ManyToMany` is declared (the owner side).
* `through_reverse_foreign_key_name` - name of the FK constraint on the column
  that references the target model.

This is primarily useful for databases with short identifier limits (for
example MySQL's 64 character limit) where the auto-generated name would be
truncated.

```python
class Student(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    courses = ormar.ManyToMany(
        Course,
        through_foreign_key_name="fk_sc_student",
        through_reverse_foreign_key_name="fk_sc_course",
    )
```

## Making through relation columns non-nullable

By default the auto-generated foreign key columns on the through table are
nullable (matching SQLAlchemy's default for non primary-key columns). This can
be overridden per column with:

* `through_relation_nullable` - controls nullability of the column pointing to
  the model where `ManyToMany` is declared (the owner side). Defaults to `True`.
* `through_reverse_relation_nullable` - controls nullability of the column
  pointing to the target model. Defaults to `True`.

Set either (or both) to `False` when you want the database to enforce that a
through row always references both sides.

```python
class Student(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)
    courses = ormar.ManyToMany(
        Course,
        through_relation_nullable=False,
        through_reverse_relation_nullable=False,
    )
```

## Through Fields

The through field is auto added to the reverse side of the relation. 

The exposed field is named as lowercase `Through` class name.

The exposed field **explicitly has no relations loaded** as the relation is already populated in `ManyToMany` field,
so it's useful only when additional fields are provided on `Through` model.

In a sample model setup as following:

```Python hl_lines="20-25 33"
--8<-- "../docs_src/relations/docs004.py"
```

the through field can be used as a normal model field in most of the QuerySet operations.

Note that through field is attached only to related side of the query so:

```python
post = await Post.objects.select_related("categories").get()
# source model has no through field
assert post.postcategory is None
# related models have through field
assert post.categories[0].postcategory is not None

# same is applicable for reversed query
category = await Category.objects.select_related("posts").get()
assert category.postcategory is None
assert category.posts[0].postcategory is not None
```

A key of a related model, or a dict holding only the key, links the model by its key.
The through model gets the values the dict gives in its through field, or its defaults.
The other columns of the related row are not written:

```python
post = await Post(
    title="a", categories=[{"id": 1, "postcategory": {"sort_order": 2}}, 2]
).save()
await post.save_related()  # -> 2
# links category 1 with sort_order=2 and category 2 with the defaults,
# leaves the rows of both categories as they are
await post.save_related()  # -> 0, both links hold their values already
```

A key with no row raises `IntegrityError`, and a through model with a required field without a default raises `ValidationError` when the dict does not give it.

A through model dumped with its key, e.g. from `model_dump()` of a loaded post, links a new post without that key, so the link gets a key of its own.

Through field can be used for filtering the data.
```python
post = (
        await Post.objects.select_related("categories")
        .filter(postcategory__sort_order__gt=1)
        .get()
        )
```

!!!tip
    Note that despite that the actual instance is not populated on source model,
    in queries, order by statements etc you can access through model from both sides.
    So below query has exactly the same effect (note access through `categories`)
    
    ```python
    post = (
        await Post.objects.select_related("categories")
        .filter(categories__postcategory__sort_order__gt=1)
        .get()
        )
    ```

Through model can be used in order by queries.
```python
post = (
        await Post.objects.select_related("categories")
        .order_by("-postcategory__sort_order")
        .get()
    )
```

You can also select subset of the columns in a normal `QuerySet` way with `fields` 
and `exclude_fields`.

```python
post2 = (
        await Post.objects.select_related("categories")
        .exclude_fields("postcategory__param_name")
        .get()
        )
```

!!!warning
    Note that because through fields explicitly nullifies all relation fields, as relation
    is populated in ManyToMany field, you should not use the standard model methods like
    `save()` and `update()` before re-loading the field from database.

If you want to modify the through field in place remember to reload it from database.
Otherwise you will set relations to None so effectively make the field useless!

```python
# always reload the field before modification
await post2.categories[0].postcategory.load()
# only then update the field
await post2.categories[0].postcategory.update(sort_order=3)
```
Note that reloading the model effectively reloads the relations as `pk_only` models 
(only primary key is set) so they are not fully populated, but it's enough to preserve 
the relation on update.

!!!warning
    If you use i.e. `fastapi` the partially loaded related models on through field might cause
    `pydantic` validation errors (that's the primary reason why they are not populated by default).
    So either you need to exclude the related fields in your response, or fully load the related
    models. In example above it would mean:
    ```python
    await post2.categories[0].postcategory.post.load()
    await post2.categories[0].postcategory.category.load()
    ```
    Alternatively you can use `load_all()`:
    ```python
    await post2.categories[0].postcategory.load_all()
    ```

**Preferred way of update is through queryset proxy `update()` method**

```python
# filter the desired related model with through field and update only through field params
await post2.categories.filter(name='Test category').update(postcategory={"sort_order": 3})
```


## Relation methods

### add

`add(item: Model, **kwargs)`

Allows you to add model to ManyToMany relation. 

```python
# Add a category to a post.
await post.categories.add(news)
# or from the other end:
await news.posts.add(post)
```

!!!warning
    In all not `None` cases the primary key value for related model **has to exist in database**.
    
    Otherwise an IntegrityError will be raised by your database driver library.

If you declare your models with a Through model with additional fields, you can populate them
during adding child model to relation.

In order to do so, pass keyword arguments with field names and values to `add()` call.

Note that this works only for `ManyToMany` relations.

```python
post = await Post(title="Test post").save()
category = await Category(name="Test category").save()
# apart from model pass arguments referencing through model fields
await post.categories.add(category, sort_order=1, param_name='test')
```

!!!note
    Adding a child that is already linked does not create a second link - if you pass through
    model fields, the existing through model is updated with them, otherwise the call does nothing.

### remove

Removal of the related model one by one.

Removes also the relation in the database.

```python
await news.posts.remove(post)
```

### clear

Removal of all related models in one call.

Removes also the relation in the database.

```python
await news.posts.clear()
```

### QuerysetProxy

Reverse relation exposes QuerysetProxy API that allows you to query related model like you would issue a normal Query.

To read which methods of QuerySet are available read below [querysetproxy][querysetproxy]


[queries]: ./queries.md
[querysetproxy]: ./queryset-proxy.md
[get]: ./queries.md#get
[all]: ./queries.md#all
[create]: ./queries.md#create
[get_or_create]: ./queries.md#get_or_create
[update_or_create]: ./queries.md#update_or_create
[filter]: ./queries.md#filter
[exclude]: ./queries.md#exclude
[select_related]: ./queries.md#select_related
[prefetch_related]: ./queries.md#prefetch_related
[limit]: ./queries.md#limit
[offset]: ./queries.md#offset
[count]: ./queries.md#count
[exists]: ./queries.md#exists
[fields]: ./queries.md#fields
[exclude_fields]: ./queries.md#exclude_fields
[order_by]: ./queries.md#order_by
[editing-the-list-by-hand]: ./foreign-key.md#editing-the-list-by-hand
[through-fields]: #through-fields
