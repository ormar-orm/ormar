# ForeignKey

`ForeignKey(to: Model, *, name: str = None, unique: bool = False, nullable: bool = True,
related_name: str = None, virtual: bool = False, onupdate: Union[ReferentialAction, str] = None,
ondelete: Union[ReferentialAction, str] = None, foreign_key_name: str = None, **kwargs: Any)`
has required parameters `to` that takes target `Model` class.  

Sqlalchemy column and type are automatically taken from target `Model`.

* Sqlalchemy column: class of a target `Model` primary key column  
* Type (used for pydantic): type of a target `Model` 

## Defining Models

To define a relation add `ForeignKey` field that points to related `Model`.

```Python hl_lines="31"
--8<-- "../docs_src/fields/docs003.py"
```

## Reverse Relation

`ForeignKey` fields are automatically registering reverse side of the relation.

By default it's child (source) `Model` name + s, like courses in snippet below: 

```Python hl_lines="34 41"
--8<-- "../docs_src/fields/docs001.py"
```

Reverse relation exposes API to manage related objects also from parent side.

Setting the foreign key of a child to another parent or to `None` removes it from the previous parent's list, e.g. `course.department = None` from `department.courses`. Reading `department.courses` and serializing the department (`model_dump()`, `model_dump_json()`, a FastAPI `response_model`) leave the course out.

The list object taken before, e.g. `courses = department.courses` or the list in `dict(department)`, may still show the course until `department.courses` is read again, and is a detached copy from then on: later edits to it do not reach `department.courses`. A course that moved out and is put back into that list with a list method, e.g. `courses.insert(0, course)`, leaves with it; set `course.department = department` instead.

Serializing or pickling the department (`model_dump()`, `model_dump_json()`, `TypeAdapter`, a FastAPI `response_model`, `pickle.dumps(department)`) counts as a read of `department.courses` too, so a list taken before a course moved is a detached copy afterwards.

A course set with `course.department = department` is listed by the department weakly, so the department does not keep the course alive. Once the course is freed, reading `department.courses` or serializing the department leaves it out.

```python
course.department = department
del course
department.courses  # -> []
```

A list object taken before the course was freed, e.g. `courses = department.courses`, keeps its entry, which raises `ReferenceError` when read, as it keeps a course that moved out. Once `department.courses` is read again, that list is a detached copy, as for a moved course: later edits to it, e.g. `courses.append(other_course)`, do not reach `department.courses`. Read `department.courses` again instead of keeping the list.

A course put into another department's list by hand, e.g. `other.courses.append(department.courses[0])`, leaves that list too once it is freed.

!!!note "Known limitation"
    `department.courses` lists each course row once, by primary key. If two separate objects
    stand for the same course row and both are linked to the department, the list keeps only
    the first one. Once that object is freed, the course is gone from `department.courses`,
    although the other object still points at the department:

    ```python
    course = await Course.objects.get(id=1)
    same_course = await Course.objects.get(id=1)  # a second object for the same row
    course.department = department
    same_course.department = department
    del course
    department.courses  # [] - same_course.department is still department
    ```

    Link one object per row, or load the list again with `await department.courses.all()`.

A course the department lists, e.g. after `Department(courses=[course])` or `select_related("courses")`, refers back to the department weakly, so holding only the course does not keep the department alive. Once the department is gone, `course.department` reads a pk-only `Department` with the key the department had last, like a course loaded without `select_related()`, and `update()` keeps the foreign key. A course taken out of `department.courses` by hand, e.g. with `pop()` or `del`, keeps that key too. A copy of the course made with `copy.copy()` or `model_copy()` holds the department itself.

Setting `course.department = department` again for a course the department lists keeps it that way: the department holds the course, and `course.department` refers back weakly. Only a different department makes the course hold its department.

A course set with `course.department = department` and then put into `department.courses` by hand (`append()`, `insert()`, `extend()`, `+=`, item assignment), or added with `await department.courses.add(course)`, is held by the department from then on, and `course.department` refers back weakly. A course the department lists already is not listed twice by `append()`, `insert()`, `extend()` or `+=`.

```python
course.department = department
department.courses.append(course)
len(department.courses)  # -> 1
del course
len(department.courses)  # -> 1, the department holds the course
```

Dropping the department instead turns `course.department` into a pk-only `Department`, as for a course the department lists from the start.

```python
course.department = department
department.courses.append(course)
del department
course.department  # -> Department(id=1), pk-only
```

A course given to the department by its key, e.g. `Department(courses=[{"id": 2}])` or `Department(courses=[2])`, is a pk-only `Course` that refers to the department. While the department is alive, dumping and pickling the course keep it, nested as a full course dumps it:

```python
department = Department(id=1, name="Science", courses=[{"id": 2}])
department.courses[0].model_dump()
# {"id": 2, "department": {"id": 1, "name": "Science"}}
```

Once the department is freed, only its key is kept: `{"id": 2, "department": {"id": 1}}`.

A required relation of a pk-only model that was not given holds a placeholder keyed with `-1`. The placeholder is left out of `model_dump()`, `model_dump_json()` and pickling, and is `null` in `TypeAdapter` and a FastAPI `response_model`.

A related model holding only its key is serialized by `TypeAdapter` and a FastAPI `response_model` as `model_dump()` shows it: by its key, without its own relations.

```python
department.model_dump()
# {"id": 1, "name": "Science", "courses": [{"id": 2}]}
TypeAdapter(Department).dump_python(department)
# {"id": 1, "name": "Science", "courses": [{"id": 2}]}
```

### Skipping reverse relation

If you are sure you don't want the reverse relation you can use `skip_reverse=True`
flag of the `ForeignKey`.

If you set `skip_reverse` flag internally the field is still registered on the other
side of the relationship so you can:

* `filter` by related models fields from reverse model
* `order_by` by related models fields from reverse model
  
But you cannot:

* Access the related field from reverse model with `related_name`
* Even if you `select_related` from reverse side of the model the returned models won't be populated in reversed instance (the join is not prevented so you still can `filter` and `order_by` over the relation)
* The relation won't be populated in `model_dump()` and `model_dump_json()`
* You cannot pass the nested related objects when populating from dictionary or json (also through `fastapi`). It will be either ignored or error will be raised depending on `extra` setting in pydantic `Config`.

Example:

```python
class Author(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    first_name: str = ormar.String(max_length=80)
    last_name: str = ormar.String(max_length=80)


class Post(ormar.Model):
    ormar_config = base_ormar_config.copy()

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=200)
    author: Optional[Author] = ormar.ForeignKey(Author, skip_reverse=True)

# create sample data
author = Author(first_name="Test", last_name="Author")
post = Post(title="Test Post", author=author)

assert post.author == author  # ok
assert author.posts  # Attribute error!

# but still can use in order_by
authors = (
    await Author.objects.select_related("posts").order_by("posts__title").all()
)
assert authors[0].first_name == "Test"

# note that posts are not populated for author even if explicitly
# included in select_related - note no posts in model_dump()
assert author.model_dump(exclude={"id"}) == {"first_name": "Test", "last_name": "Author"}

# still can filter through fields of related model
authors = await Author.objects.filter(posts__title="Test Post").all()
assert authors[0].first_name == "Test"
assert len(authors) == 1
```


### add

Adding child model from parent side causes adding related model to currently loaded parent relation, 
as well as sets child's model foreign key value and updates the model.

```python
department = await Department(name="Science").save()
course = Course(name="Math", completed=False) # note - not saved

await department.courses.add(course)
assert course.pk is not None # child model was saved
# relation on child model is set and FK column saved in db
assert course.department == department
# relation on parent model is also set
assert department.courses[0] == course 
```

A child that is already saved can be given by its key or a dict holding it, without loading it first.
Only the foreign key column of the child is written then, also when the list holds the child with unsaved edits:

```python
await department.courses.add(2)  # the course with id 2
await department.courses.add({"id": 3})
await department.courses.remove(2)
```

!!!warning
    If you want to add child model on related model the primary key value for parent model **has to exist in database**.
    
    Otherwise ormar will raise `RelationshipInstanceError` as it cannot set child's ForeignKey column value 
    if parent model has no primary key value.
    
    That means that in example above the department has to be saved before you can call `department.courses.add()`.

!!!note
    If the child already has a primary key value (i.e. a `uuid` pk with a default or an explicitly passed id
    on a non-autoincrement pk), `ormar` checks if the row exists in the database - if not the child is inserted,
    otherwise it's updated.

!!!warning
    This method will not work on `ManyToMany` relations - there, both sides of the relation have to be saved before adding to relation.
    

### remove

Removal of the related model one by one.

In reverse relation calling `remove()` does not remove the child model, but instead nulls it ForeignKey value.

```python
# continuing from above
await department.courses.remove(course)
assert len(department.courses) == 0
# course still exists and was saved in remove
assert course.pk is not None
assert course.department is None

# to remove child from db
await course.delete()
```

But if you want to clear the relation and delete the child at the same time you can issue:

```python
# this will not only clear the relation 
# but also delete related course from db
await department.courses.remove(course, keep_reversed=False)
course.department  # None
course.saved  # False
```

### clear

Removal of all related models in one call.

Like with remove, by default, `clear()` nulls the ForeigKey column on child model (all, not matter if they are loaded or not).

```python
# nulls department column on all courses related to this department
await department.courses.clear()
```

The courses already loaded in `department.courses` no longer point at the department.

```python
await department.courses.clear()
course.department  # None
```

If you want to remove the children altogether from the database, set `keep_reversed=False`

```python
# deletes from db all courses related to this department 
await department.courses.clear(keep_reversed=False)
course.department  # None
course.saved  # False
```

### Editing the list by hand

The list of related models is a python list, so you can edit it in place.
Editing it by hand is discouraged: use `add()` and `remove()` to change the relation, as they write it at once and send the relation signals.
An edit by hand changes only the list in memory: it does not link or unlink a child right away.

```python
del department.courses[0]  # the course keeps its department
department.courses.insert(0, course)  # course.department is not set
department.courses.sort(key=lambda course: course.name)
department.courses += [course]
```

As a safety net, `save_related()` saves these edits.
A course removed from the list is unlinked: its row stays, with the department set to `NULL`.
A course put into the list is linked to the department, and a new course is inserted with it.

```python
removed = department.courses[0]
del department.courses[0]
department.courses.append(Course(course_name="new"))
await department.save_related()
removed.department  # None, and NULL in the database
department.courses[-1].department  # department, also in the database
```

The order of the list is not saved, so `sort()` and `reverse()` write nothing.
A department given to a course since the edit wins: a removed course given another department, or an added course given another department, keeps that department.
Loading an added course again, with `await course.load()` or `load_all()`, counts as giving it a department too: it keeps the department the database holds, as a load drops unsaved edits.
A removed course set to no department in memory, `course.department = None`, is stored without one.
A removed course dropped before the save is unlinked by its key.

!!!warning
    Edits by hand send no relation signals: `pre_relation_add`, `post_relation_add`, `pre_relation_remove` and `post_relation_remove` are sent only by `add()` and `remove()`.
    The `pre_save` and `pre_update` signals of the courses `save_related()` writes are sent as for any save, except for a removed course dropped before the save: its row is unlinked by its key, without its update signals.

A removed course whose foreign key is required makes `save_related()` raise `ModelPersistenceError` before anything is written; delete it with `remove(course, keep_reversed=False)` or move it to another department instead.
To move such a course by hand from one department's list to another's, save the department that gets it first: `save_related()` of the other one then finds the course moved and leaves it.

!!!tip
    To show a filtered list without changing the relation, filter a copy of it: `copy.copy(department.courses)` is a plain list.

Membership checks and relation changes follow the edited list.

```python
department.courses.reverse()
course in department.courses  # -> True
await department.courses.remove(course)  # removes this course
```

Loading the relation again, e.g. with `await department.courses.all()`, replaces the edited list with the models from the database, and the edits not saved yet are dropped.
Use `add()`, `remove()` or the foreign key of the child to change the relation in the database at once.
`remove()` also takes a course removed from the list by hand and not saved since.

!!!warning
    A model put into the list by hand, and not linked to its owner, does not tell the list when its primary key changes.
    The list then keeps finding it under its old key: linking it afterwards lists it twice, and a model with the old key may be taken for it.
    Load the relation again, or link the model instead of listing it by hand, before changing its primary key.

## QuerysetProxy

Reverse relation exposes QuerysetProxy API that allows you to query related model like you would issue a normal Query.

To read which methods of QuerySet are available read below [querysetproxy][querysetproxy]

## related_name

You can overwrite related model field name by providing `related_name` parameter like below:

```Python hl_lines="28-30 36"
--8<-- "../docs_src/fields/docs002.py"
```

!!!tip
    The reverse relation on access returns list of `wekref.proxy` to avoid circular references.

!!!warning
    When you provide multiple relations to the same model `ormar` can no longer auto generate
    the `related_name` for you. Therefore, in that situation you **have to** provide `related_name`
    for all but one (one can be default and generated) or all related fields.

### Names that are taken

The `related_name` has to be free on the related model, also when ormar generates it from the model name.
A relation with a taken name raises `ModelDefinitionError` when the model is defined.
If the relation uses a `ForwardRef`, `update_forward_refs()` raises it.

```python
class Author(ormar.Model):
    ...
    name: str = ormar.String(max_length=100)


class Book(ormar.Model):
    ...
    author = ormar.ForeignKey(Author, related_name="name")
# ModelDefinitionError: related_name 'name' of relation Book.author collides
# with the field 'name' on model Author, set another related_name.
```

A name is taken by a column, a pydantic field of plain data, another relation, a method, a property or any other
attribute of the related model, also one that comes from ormar, like `save` or `signals`.

These do not take a name:

* an empty class attribute, like `None` or `[]`
* a deprecated method of pydantic, like `json`, `dict`, `copy` or `schema`, unless the model defines its own
* a pydantic field, unless its annotation is plain data, like `str`, `Optional[int]` or `list[str]`
* with `skip_reverse=True`, any attribute that is not a field, as the reverse relation is not set on the model

So you can annotate the reverse relation on the related model for editors and type checkers.
The reverse relation replaces such a field.

```python
class Author(ormar.Model):
    ...
    books: Optional[list["Book"]] = None


class Book(ormar.Model):
    ...
    author = ormar.ForeignKey(Author, related_name="books")
```

A foreign key declared on the related model that leads back is taken as the other side of the relation.
Each foreign key is stored in its own column, but setting one also sets the other on the related instance.
If the two foreign keys mean different things, give each one a distinct `related_name`.

```python
class User(ormar.Model):
    ...
    profile = ormar.OneToOne(ForwardRef("Profile"), related_name="user")


class Profile(ormar.Model):
    ...
    user = ormar.OneToOne(User, related_name="profile")


User.update_forward_refs(Profile=Profile)
```

## Referential Actions

When an object referenced by a ForeignKey is changed (deleted or updated),
ormar will set the SQL constraint specified by the `ondelete` and `onupdate` argument.

The possible values for `ondelete` and `onupdate` are found in `ormar.ReferentialAction`:

!!!note
    Instead of `ormar.ReferentialAction`, you can directly pass string values to these two arguments, but this is not recommended because it will break the integrity.

### CASCADE

Whenever rows in the parent (referenced) table are deleted (or updated), the respective rows of the child (referencing) table with a matching foreign key column will be deleted (or updated) as well. This is called a cascade delete (or update).

### RESTRICT

A value cannot be updated or deleted when a row exists in a referencing or child table that references the value in the referenced table.

Similarly, a row cannot be deleted as long as there is a reference to it from a referencing or child table.

### SET_NULL

Set the ForeignKey to `None`; this is only possible if `nullable` is True.

### SET_DEFAULT

Set the ForeignKey to its default value; a `server_default` for the ForeignKey must be set.

!!!note
      Note that the `default` value is not allowed and you must do this through `server_default`, which you can read about in [this section][server_default].

### DO_NOTHING

Take `NO ACTION`; NO ACTION and RESTRICT are very much alike. The main difference between NO ACTION and RESTRICT is that with NO ACTION the referential integrity check is done after trying to alter the table. RESTRICT does the check before trying to execute the UPDATE or DELETE statement. Both referential actions act the same if the referential integrity check fails: the UPDATE or DELETE statement will result in an error.

## Overriding the foreign key constraint name

By default ormar generates the foreign key constraint name as
`fk_{source_table}_{target_table}_{target_pk}_{field_name}`. On databases with a
short identifier length limit (for example MySQL's 64 character limit) the
auto-generated name can be truncated or rejected. Pass `foreign_key_name` to use
a custom name instead:

```python
class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="books")

    id: int = ormar.Integer(primary_key=True)
    author = ormar.ForeignKey(
        Author,
        foreign_key_name="fk_books_author",
    )
```

When used on an abstract base class, each subclass suffixes the name with its
own tablename to avoid constraint name collisions across sibling tables.

## Referencing a unique column (`to_field`)

By default a foreign key stores the related model's primary key. Legacy schemas often
reference another unique column instead; pass its field name as `to_field`. The field
must be the primary key, have `unique=True`, or be the only column of a
`UniqueColumns` constraint.

```python
class Country(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="countries")

    id: int = ormar.Integer(primary_key=True)
    iso_code: str = ormar.String(max_length=2, unique=True)


class Address(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="addresses")

    id: int = ormar.Integer(primary_key=True)
    country: Optional[Country] = ormar.ForeignKey(
        Country, to_field="iso_code", name="country_iso"
    )


await Address.objects.create(country="PL")  # by the iso_code value
address = await Address.objects.get()
address.country.iso_code  # "PL" - not loaded yet, pk unknown
await address.country.load()  # loads the country by iso_code
```

## Relations without a database constraint (`db_constraint`)

`db_constraint=False` creates the column without a `FOREIGN KEY` constraint (for
tables in another database, partitioned tables or schemas that don't declare their
foreign keys). Joins, filters and prefetching work the same. `ondelete`/`onupdate`
need a constraint, so they can't be combined with it.

```python
class Event(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="events")

    id: int = ormar.Integer(primary_key=True)
    user: Optional[User] = ormar.ForeignKey(User, db_constraint=False)
```

## Foreign keys in the primary key

A foreign key can be (part of) the primary key: link tables keyed by their foreign
keys, or a table sharing its primary key with another one. The key value holds the
referenced values, not the related models.

```python
class Enrollment(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="student_course")

    student: Student = ormar.ForeignKey(Student, primary_key=True, name="student_id")
    course: Course = ormar.ForeignKey(Course, primary_key=True, name="course_id")
    grade: Optional[int] = ormar.Integer(nullable=True)


enrollment = await Enrollment.objects.create(student=ann, course=math)
enrollment.pk  # (ann.id, math.id)
await Enrollment.objects.get(pk=(ann.id, math.id))
await Enrollment.objects.get(student=ann, course=math)  # the same row
```

Foreign keys in the primary key are not nullable. A foreign key stored in several
columns can be part of the key too (see
[link tables keyed by foreign keys to several columns](#link-tables-keyed-by-foreign-keys-to-several-columns)).

A primary key can't hold itself. A foreign key to the model itself in its primary key, or
primary keys of two models referencing each other, raise `ModelDefinitionError`: the key
would take its own columns. A foreign key to the model itself with `to_field=` a unique field
can be part of the key, as it references a plain column:

```python
class Folder(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="folders")

    parent: "Folder" = ormar.ForeignKey(ForwardRef("Folder"), primary_key=True)
    name: str = ormar.String(max_length=10, primary_key=True)


Folder.update_forward_refs()
# ModelDefinitionError: The primary key of Folder holds itself through
# Folder.parent -> Folder. ...

class Folder(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="folders")

    parent: "Folder" = ormar.ForeignKey(
        ForwardRef("Folder"), primary_key=True, to_field="code"
    )
    name: str = ormar.String(max_length=10, primary_key=True)
    code: str = ormar.String(max_length=10, unique=True)


Folder.update_forward_refs()
# PRIMARY KEY (parent, name), parent REFERENCES folders (code): names unique per parent
```

Such a key has no root: the first row references itself (`Folder(parent="r", name="root", code="r")`).
MySQL refuses that row with a foreign key error unless the foreign key has `db_constraint=False`.

A folder loaded with `select_related("parent")` dumps its parent without the parent's own `parent`, as a self relation is dumped once.
That `parent` is a part of the parent's key, so `Folder(**folder.model_dump())` and `Folder.model_validate_json(folder.model_dump_json())` raise `ValidationError` (`parent` field required).
Dump the parent as its key to rebuild the folder:

```python
folder = await Folder.objects.select_related("parent").get(code="d")
folder.model_dump()["parent"]  # {"name": "root", "code": "r"}, no parent of its own
Folder(**folder.model_dump(exclude={"parent": {"name"}}))  # parent {"code": "r"}: works
```

A foreign key to a model whose primary key is a foreign key not resolved yet raises
`ModelDefinitionError` too: declare the model it leads to and call `update_forward_refs()`
of the model first. Primary keys of two models referencing each other can't be resolved.

## Foreign keys to several columns

A foreign key to a model with a composite primary key, or to a set of columns that is
unique together (`to_field=[...]`, matching a `UniqueColumns` constraint), is stored in
one column per referenced column, with one composite `FOREIGN KEY` constraint. The
columns are named `<field>_<referenced column>` unless `columns=` maps each referenced
column (by its database name) to a column name. `name=` can't be used for them.

```python
class Order(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="orders")

    tenant_id: int = ormar.Integer(primary_key=True)
    number: int = ormar.Integer(primary_key=True, name="order_no")


class OrderLine(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="order_lines")

    id: int = ormar.Integer(primary_key=True)
    order: Optional[Order] = ormar.ForeignKey(
        Order, columns={"tenant_id": "ord_tenant", "order_no": "ord_no"}
    )
    # FOREIGN KEY (ord_tenant, ord_no) REFERENCES orders (tenant_id, order_no)


await OrderLine.objects.create(order=order)  # a model,
await OrderLine.objects.create(order=(1, 7))  # its key tuple
await OrderLine.objects.create(order={"tenant_id": 1, "number": 7})  # or a dict

await OrderLine.objects.filter(order=order).all()
await OrderLine.objects.filter(order__in=[(1, 7), (1, 8)]).all()
await OrderLine.objects.filter(order__isnull=True).all()
await OrderLine.objects.filter(order__note="first").all()  # through the relation
await Order.objects.prefetch_related("lines").get(pk=(1, 7))

await OrderLine.objects.values(["id", "order"])
# [{"id": 1, "order": {"tenant_id": 1, "number": 7}}]
await OrderLine.objects.values_list(["id", "order"])  # [(1, (1, 7))]
line.model_dump(flatten_fields={"order"})["order"]  # {"tenant_id": 1, "number": 7}
```

* Only `=`, `__in` and `__isnull` lookups work on the relation itself; filter other
  conditions through the related fields. A key with a missing part
  (`filter(order={"tenant_id": 1})`) raises `QueryDefinitionError`.
* `order_by("order")` / `order_by("-order")` sorts by all its columns, in key order.
* A row with any of the columns `NULL` references no row: the relation reads as
  `None` and matches `order__isnull=True`.
* `unique=True` (and `OneToOne`) adds a unique constraint over all the columns,
  `index=True` one index over them.
* The values of a key you give are converted to the types of the referenced fields:
  after `line.order = ("1", "7")` or
  `line.order = {"tenant_id": "1", "number": "7"}` the key `line.order.pk` is `(1, 7)`.
  A value that can't be converted, e.g. `("x", 7)`, raises pydantic `ValidationError`
  and the relation stays as it was, also when it is one key of a list. Filter values
  and keys read from the database are not converted.
* A key can also be given as a list (`[1, 7]`, as JSON has no tuples). In
  `get_pydantic(flatten_fields=...)` the relation is a typed dict of the referenced
  fields, validated per field.

### Link tables keyed by foreign keys to several columns

A foreign key to several columns can be part of the primary key, and fields can share
a column: name the same column in `columns=` of several foreign keys (or use the name
of a plain field). The table creates the column once. A typical multi-tenant link
table:

```python
class Member(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="members")

    tenant_id: int = ormar.Integer(primary_key=True)
    login: str = ormar.String(max_length=20, primary_key=True)


class Team(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="teams")

    tenant_id: int = ormar.Integer(primary_key=True)
    code: str = ormar.String(max_length=10, primary_key=True)


class Membership(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="memberships")

    tenant_id: int = ormar.Integer(primary_key=True)  # optional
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
    # PRIMARY KEY (tenant_id, member_login, team_code)
    # FOREIGN KEY (tenant_id, member_login) REFERENCES members
    # FOREIGN KEY (tenant_id, team_code) REFERENCES teams


membership = await Membership.objects.create(member=alice, team=core)
membership.pk  # (1, "alice", "core"): one part per key column
membership.tenant_id  # 1, filled in from the foreign keys
await Membership.objects.get(pk=(1, "alice", "core"))
await Membership.objects.get(member=alice, team=core)  # the same row
```

* The key value has one part per key column, a shared column once, in the order the
  columns first appear.
* A shared column gets the value its fields agree on. Two different values (a member
  and a team of different tenants) raise `ModelPersistenceError` on `save()`,
  `update()`, `bulk_create()`, `bulk_update()` and queryset `update()`. A queryset
  `update()` checks only the values it is given, and the database's foreign keys
  check the rest.
* Setting a foreign key that shares a column to `None` writes `NULL` to its own
  columns and leaves the shared column as it is. The relation then reads as `None`.
  The shared column becomes `NULL` only when every foreign key storing it is `None`
  and no plain field stores it.
* A plain field sharing the column that isn't set is filled in from the foreign keys
  when the model is created (`Membership(member=alice, team=core).tenant_id == 1`, so
  `model_dump()` and `pk` agree before saving), which also lets a required plain field
  be left out. A foreign key assigned later fills the plain field on `save()`.
* `exclude_fields()` / `fields()` work per field: excluding the plain field leaves it
  `None` on loaded models (even a required one) while its foreign keys still read the
  column, and excluding a foreign key leaves the plain field loaded.
* `update(_columns=[...])` writes only the listed columns: updating the shared column
  alone leaves the other columns of its foreign keys as they are, so the database's
  foreign keys reject a pair that no longer exists.
* With [partial updates](../models/methods.md#which-columns-are-written), assigning a
  foreign key writes all of its columns, the shared one included, so a value that
  conflicts with the other fields still raises `ModelPersistenceError`.
* Only columns named explicitly (`columns=` / `name=`) are shared. A field whose name
  clashes with a generated column name (`<field>_<column>`) still raises
  `ModelDefinitionError`, as do two plain fields on one column and fields giving a
  shared column different types (`String(3)` and `String(20)`, or `BigInteger` and
  `Integer`, differ too).
* The shared column keeps the options of every field storing it on its own: the
  foreign key constraint of a foreign key to one column (`name="tenant_id"`), and the
  `index`, `unique`, `default`, `server_default` and `comment` of a plain field,
  whichever field is declared first. It is part of the primary key when any of its
  fields is, and nullable only when all of them are.
* A link table like this can be the `through` model of a `ManyToMany` (see
  [many to many](many-to-many.md#models-with-a-composite-primary-key)).

### Relations to link tables

A model whose primary key holds foreign keys (like `Membership` above) is referenced
like any other model with a composite key: a `ForeignKey`, `OneToOne` or `ManyToMany`
to it stores one column per **key column**, each shared column once, and a link table
can declare a `ManyToMany` itself.

```python
class Shift(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="shifts")

    id: int = ormar.Integer(primary_key=True)
    membership: Optional[Membership] = ormar.ForeignKey(Membership)
    # membership_tenant_id, membership_member_login, membership_team_code
    # FOREIGN KEY (...) REFERENCES memberships (tenant_id, member_login, team_code)


class Seniority(ormar.Model):  # keyed by the link table's key
    ormar_config = base_ormar_config.copy(tablename="seniorities")

    membership: Membership = ormar.OneToOne(Membership, primary_key=True)
    years: int = ormar.Integer(default=0)


await Shift.objects.create(membership=membership)
await Shift.objects.create(membership=(1, "alice", "core"))  # key tuple
await Shift.objects.filter(membership__member__login="alice").all()
shift.model_dump(flatten_fields={"membership"})["membership"]
# {"tenant_id": 1, "member": {"tenant_id": 1, "login": "alice"},
#  "team": {"tenant_id": 1, "code": "core"}}
```

* `columns=` is keyed by the **columns** of the referenced key
  (`{"tenant_id": ..., "member_login": ..., "team_code": ...}`), and the default
  column names are `<field>_<key column>`.
* A key value is the flat tuple of the key columns (`membership.pk`). A dict of the
  key fields works too, with a foreign key in the key given as a model, a dict of its
  fields or its own key tuple. So does a tuple with one item per key field, each
  foreign key of several columns given the same way:
  `membership=(1, (1, "alice"), "core")`.
* A key value with too many or too few parts raises `QueryDefinitionError`, in
  `filter()` too.
* A dict of the key fields given to the relation is checked the same way. A column
  several key fields share must get one value from each of them:
  `Shift(membership={"tenant_id": 1, "member": (2, "alice"), "team": "core"})` raises
  `QueryDefinitionError`, at init, on assignment and in `model_validate()`.
* Flattened output (`flatten_fields`, `get_pydantic(flatten_fields=...)`) and
  `values()` give the dict of the key fields, where a foreign key in the key is
  represented by its own flattened value (nested dicts above). `values_list()` gives
  the flat tuple.

## Relation Setup

You have several ways to set-up a relationship connection.

### `Model` instance

The most obvious one is to pass a related `Model` instance to the constructor.

```Python hl_lines="35-36"
--8<-- "../docs_src/relations/docs001.py"
```

### Primary key value

You can setup the relation also with just the pk column value of the related model.

```Python hl_lines="38-39"
--8<-- "../docs_src/relations/docs001.py"
```

### Dictionary

Next option is with a dictionary of key-values of the related model.

You can build the dictionary yourself or get it from existing model with `model_dump()` method.

```Python hl_lines="41-42"
--8<-- "../docs_src/relations/docs001.py"
```

A dict holding only the key of the related model gives a key-only model, like the key itself.
`save_related()` does not write it, so the other columns of its row stay as they are.
A key field that is itself a foreign key can be given by its key, a dict of its key or a model:

```python
widget = Widget(settings={"profile": {"member": {"tenant_id": 1, "login": "alice"}}})
widget.settings.pk  # (1, "alice"), a key-only Settings
widget = Widget(settings={"profile": (1, "alice")})
widget.settings.pk  # (1, "alice"), the same key-only Settings
await widget.save_related()  # writes no Settings row, its theme stays as stored

widget = Widget(settings={"profile": (1, "alice"), "theme": "light"})
await widget.save_related()  # a full Settings: UPDATE settings SET theme='light' ...
```

A dict with other fields builds a full model, and `save_related()` writes all its columns.

### None

Finally you can explicitly set it to None (default behavior if no value passed).

```Python hl_lines="44-45"
--8<-- "../docs_src/relations/docs001.py"
```

You can also clear a `ForeignKey` relation on an already-loaded model by
assigning `None` — the field must be `nullable` for this to persist. The
related model is unregistered from the instance immediately, so subsequent
reads return `None` without requiring a reload:

```python
track = await Track.objects.select_related("album").get(id=track_id)
assert track.album is not None

track.album = None
assert track.album is None  # in-memory state cleared

await track.update(_columns=["album"])  # persists NULL to the database
```

!!!note
    Assigning `None` to a non-nullable `ForeignKey` is ignored at the
    in-memory level. Make the field `nullable=True` (the default) if you
    need to unassign it.

!!!warning
    In all not None cases the primary key value for related model **has to exist in database**.
    
    Otherwise an IntegrityError will be raised by your database driver library.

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
[server_default]: ../fields/common-parameters.md#server-default
