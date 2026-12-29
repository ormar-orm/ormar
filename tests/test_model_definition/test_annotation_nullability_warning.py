import datetime
import itertools
import typing
import warnings
from typing import Annotated, Any, ForwardRef, Literal, Optional, Union

import pytest
import sqlalchemy

import ormar
from ormar import OrmarAnnotationNullabilityWarning
from ormar.models.metaclass import ModelMetaclass
from tests.settings import create_config

base_ormar_config = create_config()

T = typing.TypeVar("T")


class Owner(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="ann_owners")

    id: int = ormar.Integer(primary_key=True)


RELATED_NAMES = (f"probes_{number}" for number in itertools.count())


def build_model(annotation: Any, field: Any) -> tuple[type, list[str]]:
    """Defines a model with one field ``value`` and returns the warnings."""
    namespace = {
        "__module__": __name__,
        "__qualname__": "Probe",
        "__annotations__": {"id": int, "value": annotation},
        "ormar_config": base_ormar_config.copy(metadata=sqlalchemy.MetaData()),
        "id": ormar.Integer(primary_key=True),
        "value": field,
    }
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        model = ModelMetaclass("Probe", (ormar.Model,), namespace)
    messages = [
        str(item.message)
        for item in caught
        if issubclass(item.category, OrmarAnnotationNullabilityWarning)
    ]
    return model, messages


BARE = (
    "Model Probe: the annotation of fields value says not None but the field is "
    "nullable. Make them agree: change the annotation, or pass nullable= to the "
    "field (sql_nullable= sets the column only)."
)
OPTIONAL = (
    "Model Probe: the annotation of fields value says Optional but the field is "
    "NOT NULL. Make them agree: change the annotation, or pass nullable= to the "
    "field (sql_nullable= sets the column only)."
)

CASES = [
    ("bare-required", str, lambda: ormar.String(max_length=5), None),
    ("optional-required", Optional[str], lambda: ormar.String(max_length=5), OPTIONAL),
    ("pipe-required", str | None, lambda: ormar.String(max_length=5), OPTIONAL),
    ("union-required", Union[str, None], lambda: ormar.String(max_length=5), OPTIONAL),
    (
        "annotated-required",
        Annotated[Optional[str], "meta"],
        lambda: ormar.String(max_length=5),
        OPTIONAL,
    ),
    ("bare-literal-default", int, lambda: ormar.Integer(default=0), None),
    (
        "optional-literal-default",
        Optional[int],
        lambda: ormar.Integer(default=0),
        OPTIONAL,
    ),
    (
        "bare-callable-default",
        datetime.datetime,
        lambda: ormar.DateTime(default=datetime.datetime.now),
        BARE,
    ),
    (
        "optional-callable-default",
        Optional[datetime.datetime],
        lambda: ormar.DateTime(default=datetime.datetime.now),
        None,
    ),
    (
        "bare-callable-default-not-null",
        datetime.datetime,
        lambda: ormar.DateTime(default=datetime.datetime.now, nullable=False),
        None,
    ),
    ("bare-text-default", str, lambda: ormar.Text(default="x"), BARE),
    (
        "bare-server-default",
        datetime.datetime,
        lambda: ormar.DateTime(server_default=sqlalchemy.func.now()),
        None,
    ),
    (
        "optional-server-default",
        Optional[datetime.datetime],
        lambda: ormar.DateTime(server_default=sqlalchemy.func.now()),
        None,
    ),
    (
        "bare-server-default-explicit-nullable",
        datetime.datetime,
        lambda: ormar.DateTime(server_default=sqlalchemy.func.now(), nullable=True),
        BARE,
    ),
    ("bare-nullable", str, lambda: ormar.String(max_length=5, nullable=True), BARE),
    (
        "optional-not-null",
        Optional[str],
        lambda: ormar.String(max_length=5, nullable=False),
        OPTIONAL,
    ),
    (
        "bare-sql-nullable-only",
        int,
        lambda: ormar.Integer(nullable=False, sql_nullable=True),
        None,
    ),
    (
        "literal-none-nullable",
        Literal["a", None],
        lambda: ormar.String(max_length=5, nullable=True),
        None,
    ),
    (
        "literal-none-required",
        Literal["a", None],
        lambda: ormar.String(max_length=5),
        OPTIONAL,
    ),
    (
        "union-with-literal-none",
        Union[int, Literal["a", None]],
        lambda: ormar.String(max_length=5, nullable=True),
        None,
    ),
    ("optional-json", Optional[dict], lambda: ormar.JSON(), OPTIONAL),
    ("any-nullable", Any, lambda: ormar.String(max_length=5, nullable=True), None),
    ("typevar-nullable", T, lambda: ormar.String(max_length=5, nullable=True), None),
    ("string-optional", "Optional[str]", lambda: ormar.String(max_length=5), OPTIONAL),
    ("string-unresolved", "Missing", lambda: ormar.String(max_length=5), None),
    ("forward-ref", ForwardRef("Missing"), lambda: ormar.String(max_length=5), None),
    (
        "bare-fk",
        Owner,
        lambda: ormar.ForeignKey(Owner, related_name=next(RELATED_NAMES)),
        BARE,
    ),
    (
        "optional-fk",
        Optional[Owner],
        lambda: ormar.ForeignKey(Owner, related_name=next(RELATED_NAMES)),
        None,
    ),
    (
        "bare-fk-not-null",
        Owner,
        lambda: ormar.ForeignKey(
            Owner, nullable=False, related_name=next(RELATED_NAMES)
        ),
        None,
    ),
    (
        "optional-fk-not-null",
        Optional[Owner],
        lambda: ormar.ForeignKey(
            Owner, nullable=False, related_name=next(RELATED_NAMES)
        ),
        OPTIONAL,
    ),
    (
        "bare-one-to-one",
        Owner,
        lambda: ormar.OneToOne(Owner, related_name=next(RELATED_NAMES)),
        BARE,
    ),
    (
        "many-to-many",
        Owner,
        lambda: ormar.ManyToMany(Owner, related_name=next(RELATED_NAMES)),
        None,
    ),
]


@pytest.mark.parametrize(
    "annotation, field_factory, expected",
    [pytest.param(*case[1:], id=case[0]) for case in CASES],
)
def test_warning_lists_fields_whose_annotation_disagrees(
    annotation, field_factory, expected
):
    _, messages = build_model(annotation=annotation, field=field_factory())
    assert messages == ([expected] if expected else [])


def test_warning_points_at_the_class_definition():
    with pytest.warns(OrmarAnnotationNullabilityWarning) as caught:

        class Pointed(ormar.Model):
            ormar_config = base_ormar_config.copy(metadata=sqlalchemy.MetaData())

            id: int = ormar.Integer(primary_key=True)
            note: Optional[str] = ormar.String(max_length=5)

    assert caught[0].filename == __file__


def test_one_warning_lists_both_kinds_in_declaration_order():
    with pytest.warns(OrmarAnnotationNullabilityWarning) as caught:

        class Mixed(ormar.Model):
            ormar_config = base_ormar_config.copy(metadata=sqlalchemy.MetaData())

            id: int = ormar.Integer(primary_key=True)
            first: Optional[str] = ormar.String(max_length=5)
            owner: Owner = ormar.ForeignKey(Owner, related_name=next(RELATED_NAMES))
            second: int = ormar.Integer(nullable=True)

    assert len(caught) == 1
    assert str(caught[0].message) == (
        "Model Mixed: the annotation of fields owner, second says not None but the "
        "field is nullable, and the annotation of fields first says Optional but "
        "the field is NOT NULL. Make them agree: change the annotation, or pass "
        "nullable= to the field (sql_nullable= sets the column only)."
    )


def test_abstract_and_proxy_models_do_not_warn_and_children_do():
    metadata = sqlalchemy.MetaData()
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")

        class Draft(ormar.Model):
            ormar_config = base_ormar_config.copy(metadata=metadata, abstract=True)

            note: Optional[str] = ormar.String(max_length=5)

        class Article(Draft):
            ormar_config = base_ormar_config.copy(metadata=metadata)

            id: int = ormar.Integer(primary_key=True)

        class ArticleProxy(Article):
            ormar_config = base_ormar_config.copy(metadata=metadata, proxy=True)

    messages = [
        str(item.message)
        for item in caught
        if issubclass(item.category, OrmarAnnotationNullabilityWarning)
    ]
    assert len(messages) == 1
    assert messages[0].startswith("Model Article: the annotation of fields note")
    assert ArticleProxy.ormar_config.table is Article.ormar_config.table


def test_nothing_changes_but_the_warning():
    model, _ = build_model(annotation=Optional[str], field=ormar.String(max_length=5))
    assert not model.ormar_config.model_fields["value"].nullable
    assert not model.ormar_config.table.columns["value"].nullable


@pytest.mark.parametrize("nullable, sql_nullable", [(True, False), (False, True)])
def test_encrypted_column_follows_sql_nullable(nullable, sql_nullable):
    model, _ = build_model(
        annotation=Optional[str],
        field=ormar.String(
            max_length=100,
            nullable=nullable,
            sql_nullable=sql_nullable,
            encrypt_secret="secret",
            encrypt_backend=ormar.EncryptBackends.FERNET,
        ),
    )
    assert model.ormar_config.model_fields["value"].nullable is nullable
    assert model.ormar_config.table.columns["value"].nullable is sql_nullable
