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


ZOO_MODELS: tuple[type[ormar.Model], ...] = (
    Album,
    Track,
    Tag,
    Post,
    Student,
    Course,
    Enrollment,
    Person,
    Passport,
    Node,
    Label,
    Sticker,
)
"""Every zoo model, parents before the models that point at them."""
