"""
Models covering every relation kind, shared by the relation invariant op
sequences, the round-trip matrix and the memory gates.

- ``Album`` / ``Track``: reverse foreign key
- ``Post`` / ``Tag``: many to many with the default through model
- ``Student`` / ``Course`` / ``Enrollment``: many to many through a model with a
  composite primary key
- ``Person`` / ``Passport``: one to one
- ``Node``: self-referencing foreign key
- ``Label`` / ``Sticker``: foreign key to a unique non-pk column (``to_field``)
- ``Order`` / ``OrderLine``: foreign key to a composite primary key (two columns)
- ``Account`` / ``Profile`` / ``Comment``: foreign key to a model whose primary key
  is a foreign key
- ``Enrollment`` / ``Mark``: foreign key to a model whose primary key is two
  foreign keys

``LOADS`` gives the relations to ``select_related`` for each model and an
order of the rows, so every load is the same on every backend.
"""

from typing import ForwardRef, Optional

import ormar
from tests.settings import create_config

zoo_config = create_config()


class Album(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_albums")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    name: str = ormar.String(max_length=50, default="album")


class Track(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_tracks")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    name: str = ormar.String(max_length=50, default="track")
    album: Optional[Album] = ormar.ForeignKey(Album, related_name="tracks")


class Tag(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_tags")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    name: str = ormar.String(max_length=50, default="tag")


class Post(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_posts")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    name: str = ormar.String(max_length=50, default="post")
    tags = ormar.ManyToMany(Tag, related_name="posts")


class Student(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_students")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    name: str = ormar.String(max_length=50, default="student")


class Course(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_courses")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    name: str = ormar.String(max_length=50, default="course")
    students = ormar.ManyToMany(
        Student, through=ForwardRef("Enrollment"), related_name="courses"
    )


class Enrollment(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_enrollments")

    student: Student = ormar.ForeignKey(
        Student, primary_key=True, name="student_id", related_name="enrollments"
    )
    course: Course = ormar.ForeignKey(
        Course, primary_key=True, name="course_id", related_name="enrollments"
    )
    grade: Optional[str] = ormar.String(max_length=5, nullable=True)


Course.update_forward_refs()


class Mark(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_marks")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    enrollment: Optional[Enrollment] = ormar.ForeignKey(
        Enrollment,
        columns={"student_id": "mark_student", "course_id": "mark_course"},
        related_name="marks",
    )


class Person(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_people")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    name: str = ormar.String(max_length=50, default="person")


class Passport(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_passports")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    holder: Optional[Person] = ormar.OneToOne(
        Person, nullable=True, related_name="passport"
    )


class Node(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_nodes")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    parent = ormar.ForeignKey(
        ForwardRef("Node"), related_name="children", nullable=True
    )


Node.update_forward_refs()


class Label(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_labels")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    code: str = ormar.String(max_length=10, unique=True)


class Sticker(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_stickers")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    label: Optional[Label] = ormar.ForeignKey(
        Label, to_field="code", name="label_code", related_name="stickers"
    )


class Order(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_orders")

    tenant_id: int = ormar.Integer(primary_key=True, autoincrement=False)
    number: int = ormar.Integer(primary_key=True, autoincrement=False)


class OrderLine(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_order_lines")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    order: Optional[Order] = ormar.ForeignKey(
        Order,
        columns={"tenant_id": "order_tenant_id", "number": "order_number"},
        related_name="lines",
    )


class Account(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_accounts")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)


class Profile(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_profiles")

    account: Account = ormar.ForeignKey(
        Account, primary_key=True, name="account_id", related_name="profiles"
    )
    name: str = ormar.String(max_length=50, default="profile")


class Comment(ormar.Model):
    ormar_config = zoo_config.copy(tablename="zoo_comments")

    id: int = ormar.Integer(primary_key=True, autoincrement=False)
    profile: Optional[Profile] = ormar.ForeignKey(Profile, related_name="comments")


ZOO_MODELS: tuple[type[ormar.Model], ...] = (
    Album,
    Track,
    Tag,
    Post,
    Student,
    Course,
    Enrollment,
    Mark,
    Person,
    Passport,
    Node,
    Label,
    Sticker,
    Order,
    OrderLine,
    Account,
    Profile,
    Comment,
)
"""Every zoo model, parents before the models that point at them."""

LOADS: dict[type[ormar.Model], tuple[list[str], list[str]]] = {
    Album: (["tracks"], ["id", "tracks__id"]),
    Track: (["album"], ["id"]),
    Post: (["tags"], ["id", "tags__id"]),
    Tag: (["posts"], ["id", "posts__id"]),
    Student: (["enrollments", "courses"], ["id", "courses__id"]),
    Course: (["students"], ["id", "students__id"]),
    Node: (["children", "parent"], ["id", "children__id"]),
    Person: (["passport"], ["id"]),
    Passport: (["holder"], ["id"]),
    Label: (["stickers"], ["id", "stickers__id"]),
    Sticker: (["label"], ["id"]),
    Order: (["lines"], ["tenant_id", "number", "lines__id"]),
    OrderLine: (["order"], ["id"]),
    Account: (["profiles__comments"], ["id", "profiles__comments__id"]),
    Profile: (["comments"], ["comments__id"]),
    Comment: (["profile"], ["id"]),
}
"""Relations loaded with ``select_related`` and the order of the rows, by model."""


def load_query(model_cls: type[ormar.Model]) -> ormar.QuerySet:
    """
    :param model_cls: zoo model
    :type model_cls: type[ormar.Model]
    :return: query of the model with the relations of ``LOADS``, ordered
    :rtype: ormar.QuerySet
    """
    related, order = LOADS[model_cls]
    return model_cls.objects.select_related(related).order_by(order)
