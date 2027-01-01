from typing import Optional

import pytest

import ormar
from ormar.exceptions import QueryDefinitionError
from tests.settings import create_config

base_ormar_config = create_config()


class Author(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="wfp_authors")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=100)


class Tag(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="wfp_tags")

    id: int = ormar.Integer(primary_key=True)


class Book(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="wfp_books")

    id: int = ormar.Integer(primary_key=True)
    title: str = ormar.String(max_length=100, name="title_column")
    author: Optional[Author] = ormar.ForeignKey(Author, related_name="books")
    tags = ormar.ManyToMany(Tag, related_name="books")


@pytest.mark.parametrize(
    "build, message",
    [
        (lambda: Book.objects.filter(bogus=1), "'bogus' is no field of Book"),
        (lambda: Book.objects.exclude(bogus__in=[1]), "'bogus' is no field of Book"),
        (
            lambda: Book.objects.filter(author__bogus=1),
            "filter 'author__bogus': 'bogus' is no field of Author",
        ),
        (lambda: Book.objects.filter(bogus__name=1), "'bogus' is no field of Book"),
        (lambda: Book.objects.filter(title__year=1), "'title' of Book is no relation"),
        (lambda: Book.objects.order_by("title__x"), "'title' of Book is no relation"),
        (lambda: Book.objects.fields("title__x"), "'title' of Book is no relation"),
        (lambda: Book.objects.filter(tags=1), "the relation 'tags' has no column"),
        (lambda: Author.objects.filter(books=1), "e.g. books__pk"),
    ],
    ids=[
        "filter",
        "exclude",
        "field of a relation",
        "missing relation",
        "after a field",
        "order_by",
        "fields",
        "many to many",
        "reverse relation",
    ],
)
def test_a_wrong_path_names_the_field(build, message):
    with pytest.raises(QueryDefinitionError, match=message):
        build()


@pytest.mark.parametrize(
    "kwargs",
    [{"title_column": "a"}, {"tags__pk": 1}, {"author": 1}, {"author__books__id": 1}],
    ids=str,
)
def test_filters_on_columns_and_relations_are_built(kwargs):
    assert Book.objects.filter(**kwargs).filter_clauses
