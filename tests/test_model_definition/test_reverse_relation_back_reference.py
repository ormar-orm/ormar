import copy
import gc
import pickle
from typing import Any, Callable, ForwardRef, Optional, Union
from weakref import ProxyTypes

import pydantic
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


class User(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_users")

    id: int = ormar.Integer(primary_key=True)


class Profile(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_profiles")

    id: int = ormar.Integer(primary_key=True)
    bio: str = ormar.String(max_length=50)
    user: User = ormar.OneToOne(User, nullable=False, related_name="profile")


class Library(ormar.Model):
    ormar_config = base_ormar_config.copy(
        tablename="backref_libraries", extra=ormar.Extra.ignore
    )

    id: int = ormar.Integer(primary_key=True)


# initialised before its reverse relation exists, caching its relation names
Library(id=0)


class Card(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_cards")

    library: Library = ormar.ForeignKey(Library, primary_key=True, related_name="cards")
    code: str = ormar.String(max_length=10, primary_key=True)


class Box(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_boxes")

    id: int = ormar.Integer(primary_key=True)

    @pydantic.model_validator(mode="before")
    @classmethod
    def require_items(cls, data: Any) -> Any:
        if isinstance(data, dict) and "items" not in data:
            raise ValueError("a box needs items")
        return data

    @pydantic.field_validator("items", check_fields=False)
    @classmethod
    def require_item_values(cls, items: Any) -> Any:
        if not items:
            raise ValueError("items field is empty")
        return items

    @pydantic.model_validator(mode="after")
    def require_validated_items(self) -> "Box":
        if not self.__dict__.get("items"):
            raise ValueError("validated box has no items")
        return self


class Item(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_items")

    id: int = ormar.Integer(primary_key=True)
    box: Box = ormar.ForeignKey(Box, nullable=False, related_name="items")


class Parcel(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_parcels")

    id: int = ormar.Integer(primary_key=True)
    crate = ormar.ForeignKey(
        ForwardRef("Crate"), nullable=False, related_name="parcels"
    )


class Crate(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="backref_crates")

    id: int = ormar.Integer(primary_key=True)

    @pydantic.model_validator(mode="after")
    def require_validated_parcels(self) -> "Crate":
        if not self.__dict__.get("parcels"):
            raise ValueError("validated crate has no parcels")
        return self


Parcel.update_forward_refs()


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


def validate_round_trip(student: Student) -> Student:
    return Student.model_validate(student.model_dump())


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "restore",
    [pickle_round_trip, dump_round_trip, validate_round_trip],
    ids=["pickle", "model_dump", "model_validate"],
)
async def test_composite_pk_through_relations_survive_round_trip(
    restore: Callable[[Student], Student],
):
    student = await Student.objects.create(name="Ann")
    math = await Course.objects.create(title="Math")
    art = await Course.objects.create(title="Art")
    await Enrollment.objects.create(pupil=student, klass=math, grade="A")
    await Enrollment.objects.create(pupil=student, klass=art, grade="A")
    loaded = await Student.objects.select_related(["enrollments", "courses"]).get(
        id=student.id
    )
    restored = restore(loaded)

    expected_pks = [(student.id, math.id), (student.id, art.id)]
    assert [enrollment.pk for enrollment in restored.enrollments] == expected_pks
    assert [hash(enrollment) for enrollment in restored.enrollments] == [
        hash(enrollment) for enrollment in loaded.enrollments
    ]
    assert not any(isinstance(item, ProxyTypes) for item in restored.enrollments)
    assert {enrollment.pupil.id for enrollment in restored.enrollments} == {student.id}
    assert [related.id for related in restored.courses] == [math.id, art.id]
    assert hash(restored) == hash(loaded)


@pytest.mark.parametrize(
    "parent_model, relation_name, child_data",
    [
        (Shelf, "books", [{"id": 2, "title": "Dune"}]),
        (Shelf, "books", [{"id": 2, "title": "Dune", "shelf": None}]),
        (Shelf, "notes", [{"id": 3, "text": "dusty"}]),
        (User, "profile", {"id": 4, "bio": "reader"}),
        (Library, "cards", [{"code": "A1"}]),
    ],
    ids=[
        "required_back_reference",
        "explicit_none",
        "nullable_back_reference",
        "required_one_to_one",
        "parent_used_before_child_defined",
    ],
)
def test_reverse_relation_built_from_dict(
    parent_model: type[ormar.Model],
    relation_name: str,
    child_data: Union[dict, list[dict]],
):
    passed_data = copy.deepcopy(child_data)

    parent = parent_model(id=1, **{relation_name: passed_data})

    value = getattr(parent, relation_name)
    child = value[0] if isinstance(value, list) else value
    back_reference = parent_model.ormar_config.model_fields[
        relation_name
    ].get_related_name()
    data = child_data[0] if isinstance(child_data, list) else child_data
    assert not isinstance(child, ProxyTypes)
    assert getattr(child, back_reference).id == parent.id
    assert hash(child) == hash(type(child)(**{**data, back_reference: parent}))
    assert relation_name in parent.model_fields_set
    assert passed_data == child_data


@pytest.mark.parametrize(
    "build_items",
    [
        lambda: [Item(id=2, box={"id": 9})],
        lambda: [{"id": 2, "box": 9}],
        lambda: [{"id": 2, "box": {"id": 9}}],
        lambda: [{"id": 2}],
        lambda: [{"id": 2, "box": None}],
    ],
    ids=[
        "model",
        "dict_with_back_reference_pk",
        "dict_with_back_reference_dict",
        "key_only_dict",
        "key_only_dict_with_none",
    ],
)
def test_validators_see_children_that_are_not_deferred(
    build_items: Callable[[], list],
):
    box = Box(id=1, items=build_items())

    assert [item.id for item in box.items] == [2]
    assert box.items[0].box.id == box.id


@pytest.mark.parametrize(
    "box_data, message",
    [({}, "a box needs items"), ({"items": []}, "items field is empty")],
    ids=["missing", "empty"],
)
def test_validators_reject_box_without_items(box_data: dict, message: str):
    with pytest.raises(pydantic.ValidationError, match=message):
        Box(id=3, **box_data)


def add_forward_then_reverse() -> tuple[Shelf, list[Note]]:
    shelf = Shelf(id=1)
    note = Note(id=2, text="dusty", shelf=shelf)
    assert isinstance(shelf.notes[0], ProxyTypes)
    shelf.notes = [note]
    return shelf, [note]


def add_reverse_then_forward() -> tuple[Shelf, list[Note]]:
    shelf = Shelf(id=1)
    note = Note(id=2, text="dusty")
    shelf.notes = [note]
    note.shelf = shelf
    return shelf, [note]


def add_other_model_with_same_pk() -> tuple[Shelf, list[Note]]:
    shelf = Shelf(id=1)
    listed = Note(id=2, text="listed", shelf=shelf)
    shelf.notes = [Note(id=2, text="other")]
    return shelf, [listed]


def add_over_dead_proxy() -> tuple[Shelf, list[Note]]:
    shelf = Shelf(id=1)
    Note(id=2, text="gone", shelf=shelf)
    gc.collect()
    note = Note(id=2, text="new")
    shelf.notes = [note]
    return shelf, [note]


def add_forward_over_dead_proxy() -> tuple[Shelf, list[Note]]:
    shelf = Shelf(id=1)
    Note(id=2, text="gone", shelf=shelf)
    kept = Note(id=3, text="kept", shelf=shelf)
    gc.collect()
    note = Note(id=2, text="new", shelf=shelf)
    return shelf, [note, kept]


@pytest.mark.parametrize(
    "build",
    [
        add_forward_then_reverse,
        add_reverse_then_forward,
        add_other_model_with_same_pk,
        add_over_dead_proxy,
        add_forward_over_dead_proxy,
    ],
)
def test_reverse_relation_add(build: Callable[[], tuple[Shelf, list[Note]]]):
    shelf, expected = build()

    assert [note.text for note in shelf.notes] == [note.text for note in expected]


def test_reverse_relation_keeps_strong_reference_to_child():
    shelf, (note,) = add_forward_then_reverse()

    assert shelf.notes[0] is note


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda: Item(id=2, box=9), id="init-key"),
        pytest.param(lambda: Item(id=2, box={"id": 9}), id="init-key-dict"),
        pytest.param(
            lambda: Item.model_validate_json('{"id": 2, "box": 9}'),
            id="model-validate-json-key",
        ),
        pytest.param(lambda: Item(**Item(id=2, box=9).model_dump()), id="dump-init"),
        pytest.param(
            lambda: pickle.loads(pickle.dumps(Item(id=2, box=9))), id="pickle"
        ),
    ],
)
def test_key_of_validated_model_skips_its_validators(build: Callable[[], Item]):
    item = build()

    assert (item.box.id, item.box.__pk_only__, item.box.items[0].id) == (9, True, 2)


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda: Parcel(id=2, crate=9), id="init-key"),
        pytest.param(lambda: Parcel(id=2, crate={"id": 9}), id="init-key-dict"),
        pytest.param(
            lambda: Parcel.model_validate_json('{"id": 2, "crate": 9}'),
            id="model-validate-json-key",
        ),
        pytest.param(
            lambda: Parcel(**Parcel(id=2, crate=9).model_dump()), id="dump-init"
        ),
    ],
)
def test_key_of_validated_forward_ref_model_skips_its_validators(
    build: Callable[[], Parcel],
):
    parcel = build()

    assert (parcel.crate.id, parcel.crate.__pk_only__) == (9, True)


def test_validated_forward_ref_model_runs_its_validators():
    with pytest.raises(
        pydantic.ValidationError, match="validated crate has no parcels"
    ):
        Parcel(id=2, crate=Crate(id=9))


def test_validated_forward_ref_model_with_parcels():
    crate = Crate(id=9, parcels=[{"id": 2}])

    assert [parcel.id for parcel in crate.parcels] == [2]


def test_key_of_wrong_type_is_refused():
    with pytest.raises(ormar.exceptions.RelationshipInstanceError):
        Item(id=2, box="x")
