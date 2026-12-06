import pickle
from typing import Callable, ForwardRef, Optional
from weakref import ProxyTypes

import pytest
import pytest_asyncio

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Student(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_students")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)


class Course(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_courses")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50)
    students = ormar.ManyToMany(
        Student, through=ForwardRef("Enrollment"), related_name="courses"
    )


class Enrollment(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_enrollments")

    pupil: Student = ormar.ForeignKey(
        Student, primary_key=True, name="student_id", related_name="enrollments"
    )
    klass: Course = ormar.ForeignKey(
        Course, primary_key=True, name="course_id", related_name="enrollments"
    )
    grade: Optional[str] = ormar.String(max_length=5, nullable=True)


Course.update_forward_refs()


class Shelf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_shelves")

    id: int = ormar.Integer(primary_key=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=50)
    shelf: Shelf = ormar.ForeignKey(Shelf, nullable=False, related_name="books")


class Note(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_notes")

    id: int = ormar.Integer(primary_key=True)
    text: str = ormar.String(max_length=50)
    shelf: Optional[Shelf] = ormar.ForeignKey(Shelf, related_name="notes")


create_test_database = init_tests(base_ormar_config)


@pytest_asyncio.fixture(autouse=True)
async def clean():
    async with base_ormar_config.database:
        for model in (Enrollment, Student, Course):
            await model.objects.delete(each=True)
        yield


def pickle_round_trip(student: Student) -> Student:
    return pickle.loads(pickle.dumps(student))


def dump_round_trip(student: Student) -> Student:
    return Student(**student.model_dump())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "restore", [pickle_round_trip, dump_round_trip], ids=["pickle", "model_dump"]
)
async def test_composite_pk_through_relations_survive_round_trip(
    restore: Callable[[Student], Student],
):
    student = await Student.objects.create(name="Ann")
    course = await Course.objects.create(title="Math")
    await course.students.add(student)
    loaded = await Student.objects.select_related(["enrollments", "courses"]).get(
        id=student.id
    )

    restored = restore(loaded)

    enrollment = restored.enrollments[0]
    assert not isinstance(enrollment, ProxyTypes)
    assert enrollment.pupil.id == student.id
    assert enrollment.klass.id == course.id
    assert enrollment.pk == (student.id, course.id)
    assert [related.id for related in restored.courses] == [course.id]
    assert hash(restored) == hash(loaded)


@pytest.mark.parametrize(
    "relation_name, child_data",
    [("books", {"id": 2, "title": "Dune"}), ("notes", {"id": 3, "text": "dusty"})],
    ids=["required_back_reference", "nullable_back_reference"],
)
def test_reverse_relation_built_from_dict(relation_name: str, child_data: dict):
    passed_data = dict(child_data)

    shelf = Shelf(id=1, **{relation_name: [passed_data]})

    child = getattr(shelf, relation_name)[0]
    assert not isinstance(child, ProxyTypes)
    assert child.shelf.id == shelf.id
    assert passed_data == child_data


@pytest.mark.parametrize("forward_first", [True, False], ids=["forward", "reverse"])
def test_reverse_relation_keeps_strong_child(forward_first: bool):
    shelf = Shelf(id=1)
    if forward_first:
        note = Note(id=2, text="dusty", shelf=shelf)
        assert isinstance(shelf.notes[0], ProxyTypes)
        shelf.notes = [note]
    else:
        note = Note(id=2, text="dusty")
        shelf.notes = [note]
        note.shelf = shelf

    assert len(shelf.notes) == 1
    assert shelf.notes[0] is note
