"""
Annotations: values computed by the database for each returned row, added to
a select with ``QuerySet.annotate()``::

    users = (
        await User.objects.annotate(active=Count("bookings").filter(status="active"))
        .order_by("-active")
        .all()
    )
    ormar.annotations_of(users[0])["active"]  # -> 3

Each annotation is an expression resolved from the queried model, selected
under its name as a label. Its literals and the values of its conditions are
bound as ``ormar_a{i}_*`` slots, ``i`` being its position among the
queryset's annotations.
"""

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any, Callable, Iterable, Iterator, NamedTuple, Optional

import ormar
from ormar.exceptions import QueryDefinitionError
from ormar.queryset.actions.query_action import QueryAction
from ormar.queryset.actions.select_action import (
    SelectAction,
    check_condition_path,
    expression_paths,
    resolve_expression,
)
from ormar.queryset.expressions import (
    Expression,
    expression_clause,
    expression_key,
    expression_params,
)
from ormar.queryset.utils import is_model_name

#: prefix of the slot names of annotations, ``ormar_a{i}``
ANNOTATION_SLOT_PREFIX = "ormar_a"

#: prefix of the names of annotations ordering by an expression (see
#: ``QuerySet.order_by``), reserved for them
ORDER_ANNOTATION_PREFIX = "ormar_order_"


class Annotation(NamedTuple):
    """
    Expression of ``annotate()`` resolved from the queried model, with what
    the select needs to add it as a column (see ``resolve_annotation``).

    Example::

        annotation = Author.objects.annotate(book_count=Count("books"))._annotations[
            "book_count"
        ]
        annotation.name  # -> "book_count"
        annotation.slot  # -> "ormar_a0"
        annotation.hidden  # -> False, it is returned

    :ivar name: name of the annotation, the label of its column
    :ivar node: resolved expression (see ``resolve_expression``)
    :ivar columns: fields the expression reads by path
    :ivar slot: slot name of its bound values, ``ormar_a{i}``
    :ivar key: name and expression shape, its part of the select cache key
    :ivar params: values it binds, by slot name (see ``expression_params``)
    :ivar convert: converts a value returned by the database where drivers
        differ (see ``Expression._result_type``), None to keep it
    :ivar hidden: the annotation only orders the rows (see
        ``QuerySet.order_by``), it is not returned
    """

    name: str
    node: Any
    columns: dict[str, SelectAction]
    slot: str
    key: tuple
    params: dict[str, Any]
    convert: Optional[Callable[[Any], Any]]
    hidden: bool = False

    def clause(self) -> Any:
        """
        :return: SQL of the expression, its literals bound as slots
        :rtype: Any
        """
        return expression_clause(node=self.node, columns=self.columns, slot=self.slot)

    def paths(self) -> list[QueryAction]:
        """
        :return: the relation paths the expression joins (see
            ``expression_paths``)
        :rtype: list[QueryAction]
        """
        return expression_paths(node=self.node, columns=self.columns)

    def value(self, value: Any) -> Any:
        """
        :param value: value returned by the database
        :type value: Any
        :return: the value converted with ``convert``
        :rtype: Any
        """
        if value is None or self.convert is None:
            return value
        return self.convert(value)


def check_annotation_name(
    name: str, model: type["ormar.Model"], annotations: Mapping[str, Annotation]
) -> None:
    """
    Reject a name used by a field, relation or column of the model or by
    another annotation, containing ``__``, which separates relations, or
    starting with ``ormar_order_``, which names the expressions of
    ``order_by()``.

    Example::

        check_annotation_name(name="book_count", model=Author, annotations={})
        # -> None, the name is free
        check_annotation_name(name="name", model=Author, annotations={})
        # raises QueryDefinitionError, name is a field of Author
        check_annotation_name(name="ormar_order_0", model=Author, annotations={})
        # raises QueryDefinitionError, the prefix is reserved

    :param name: name of the annotation
    :type name: str
    :param model: queried model
    :type model: type[Model]
    :param annotations: annotations already on the queryset
    :type annotations: Mapping[str, Annotation]
    :raises QueryDefinitionError: if the name is taken, contains ``__`` or
        starts with ``ormar_order_``
    """
    if name.startswith(ORDER_ANNOTATION_PREFIX):
        raise QueryDefinitionError(
            f"annotate(): '{name}' starts with '{ORDER_ANNOTATION_PREFIX}', "
            f"which names the expressions of order_by(), give the annotation "
            f"another name"
        )
    if "__" in name:
        raise QueryDefinitionError(
            f"annotate(): '{name}' contains '__', which separates relations, "
            f"give the annotation another name"
        )
    if is_model_name(model=model, name=name):
        raise QueryDefinitionError(
            f"annotate(): '{name}' is a field or column of "
            f"{model.get_name(lower=False)}, give the annotation another name"
        )
    if name in annotations:
        raise QueryDefinitionError(f"annotate(): '{name}' is already annotated")


def resolve_annotation(
    name: str,
    expression: Any,
    model: type["ormar.Model"],
    index: int,
    hidden: bool = False,
) -> Annotation:
    """
    Resolve an expression of ``annotate()`` from the queried model. Its
    fields and the conditions of its ``When`` branches read related models
    only through foreign keys, so each row keeps one value.

    Example::

        annotation = resolve_annotation(
            name="book_count", expression=Count("books"), model=Author, index=0
        )
        annotation.slot  # -> "ormar_a0"
        annotation.clause()
        # -> coalesce((SELECT count(*) AS count_1 FROM books AS books_1,
        #    authors WHERE books_1.author = authors.id), 0)
        resolve_annotation(
            name="year", expression=F("books__year"), model=Author, index=0
        )
        # raises QueryDefinitionError, books is a reverse relation

    :param name: name of the annotation
    :type name: str
    :param expression: annotated expression
    :type expression: Any
    :param model: queried model
    :type model: type[Model]
    :param index: position of the annotation on the queryset
    :type index: int
    :param hidden: the annotation only orders the rows (see
        ``QuerySet.order_by``)
    :type hidden: bool
    :raises QueryDefinitionError: if the value is not an expression or reads
        a related model through a reverse or many to many relation
    :return: resolved annotation
    :rtype: Annotation
    """
    if not isinstance(expression, Expression):
        raise QueryDefinitionError(
            f"annotate({name}=...) takes an expression (Count(), F(), Func(), "
            f"Case()...), not {type(expression).__name__}"
        )
    node, columns = resolve_expression(node=expression._node(), model=model)
    owner = "order_by() expressions" if hidden else f"annotate({name}=...) expressions"
    for path, column in columns.items():
        check_condition_path(
            model=column.source_model,
            path=column.related_parts,
            upsert=False,
            owner=owner,
            hint=f"; aggregate F('{path}') with Count(), Sum()...",
        )
    slot = f"{ANNOTATION_SLOT_PREFIX}{index}"
    return Annotation(
        name=name,
        node=node,
        columns=columns,
        slot=slot,
        key=(name, expression_key(node=node)),
        params=expression_params(value=node, slot=slot),
        convert=node._result_type(),
        hidden=hidden,
    )


class Annotations(Mapping[str, Annotation]):
    """
    Immutable annotations of a queryset by name, in the order they were
    added. ``add()`` returns a new instance; the cache key and the bound
    values are collected once, when it is built.
    """

    __slots__ = ("_items", "_cache_key", "_params")

    def __init__(self, items: Iterable[Annotation] = ()) -> None:
        """
        :param items: resolved annotations, in order
        :type items: Iterable[Annotation]
        """
        self._items = {annotation.name: annotation for annotation in items}
        self._cache_key = tuple(annotation.key for annotation in self._items.values())
        self._params = {
            name: value
            for annotation in self._items.values()
            for name, value in annotation.params.items()
        }

    def __getitem__(self, name: str) -> Annotation:
        return self._items[name]

    def __iter__(self) -> Iterator[str]:
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)

    def add(
        self,
        model: type["ormar.Model"],
        expressions: Mapping[str, Any],
        hidden: bool = False,
    ) -> "Annotations":
        """
        Return new annotations with the expressions resolved and added after
        the current ones. This instance does not change, so each queryset
        keeps its own annotations.

        Example::

            annotations = NO_ANNOTATIONS.add(
                model=Author,
                expressions={
                    "book_count": Count("books"),
                    "newest": Max("books__year"),
                },
            )
            list(annotations)  # -> ["book_count", "newest"]
            annotations.add(model=Author, expressions={"name": Count("books")})
            # raises QueryDefinitionError, name is a field of Author

        :param model: queried model
        :type model: type[Model]
        :param expressions: expressions by annotation name
        :type expressions: Mapping[str, Any]
        :param hidden: the annotations only order the rows, they are not
            returned
        :type hidden: bool
        :raises QueryDefinitionError: if a name is taken (see
            ``check_annotation_name``) or an expression is not allowed (see
            ``resolve_annotation``)
        :return: these annotations followed by the expressions resolved
        :rtype: Annotations
        """
        items = dict(self._items)
        for name, expression in expressions.items():
            if not hidden:
                check_annotation_name(name=name, model=model, annotations=items)
            items[name] = resolve_annotation(
                name=name,
                expression=expression,
                model=model,
                index=len(items),
                hidden=hidden,
            )
        return Annotations(items=items.values())

    def cache_key(self) -> tuple:
        """
        :return: names and expression shapes of the annotations, in order
        :rtype: tuple
        """
        return self._cache_key

    def params(self) -> dict[str, Any]:
        """
        :return: values the annotations bind, by slot name; not to be changed
        :rtype: dict[str, Any]
        """
        return self._params

    def visible(self) -> dict[str, Annotation]:
        """
        Return the annotations named by the user, without the ones
        ``order_by()`` added to order by an expression. Only these are
        returned and can be named in ``order_by()`` and ``values()``.

        Example::

            # Author.objects.annotate(book_count=Count("books"))
            #     .order_by(F("name").desc())
            list(annotations)  # -> ["book_count", "ormar_order_1"]
            list(annotations.visible())  # -> ["book_count"]

        :return: the annotations named by the user, by name
        :rtype: dict[str, Annotation]
        """
        return {
            name: annotation
            for name, annotation in self._items.items()
            if not annotation.hidden
        }

    def names(self) -> list[str]:
        """
        Return the names of the returned annotations, without the ones only
        ordering the rows (see ``visible``).

        Example::

            # Author.objects.annotate(book_count=Count("books"))
            #     .order_by(F("name").desc())
            annotations.names()  # -> ["book_count"]

        :return: names of the returned annotations
        :rtype: list[str]
        """
        return list(self.visible())

    def columns(self) -> list[Any]:
        """
        :return: the selected expressions, labelled with their names
        :rtype: list[Any]
        """
        return [
            annotation.clause().label(name) for name, annotation in self._items.items()
        ]

    def row_values(self, row: Any) -> dict[str, Any]:
        """
        :param row: database row
        :type row: Any
        :return: values of the annotations in the row, by name
        :rtype: dict[str, Any]
        """
        return {
            name: annotation.value(row[name])
            for name, annotation in self._items.items()
            if not annotation.hidden
        }

    def attach(
        self, instances: Iterable[Optional["ormar.Model"]], rows: Iterable[Any]
    ) -> None:
        """
        Keep the annotations of each row on the model built from it, read
        with ``annotations_of()``.

        :param instances: models built from the rows, None for a row without
            one
        :type instances: Iterable[Optional[Model]]
        :param rows: database rows
        :type rows: Iterable[Any]
        """
        for instance, row in zip(instances, rows):
            if instance is not None:
                object.__setattr__(
                    instance, "__ormar_annotations__", self.row_values(row=row)
                )

    def split_fields(self, fields: Any) -> tuple[Any, list[str]]:
        """
        Split the ``fields`` of ``values()`` into the model's fields and the
        names of annotations::

            annotations.split_fields(fields=["name", "active"])
            # -> (["name"], ["active"])

        :param fields: field name, list, set or dict of fields
        :type fields: Any
        :return: the model's fields in the same form, None if there are none,
            and the annotation names
        :rtype: tuple[Any, list[str]]
        """
        visible = self.visible()
        if not visible:
            return fields, []
        if isinstance(fields, str):
            fields = [fields]
        names = [name for name in fields if name in visible]
        if isinstance(fields, dict):
            remaining: Any = {
                name: value for name, value in fields.items() if name not in visible
            }
        else:
            remaining = type(fields)(name for name in fields if name not in visible)
        return remaining or None, names

    def convert_values(
        self, values: list[Any], names: list[str], as_dict: bool
    ) -> list[Any]:
        """
        Convert the annotations of the extracted ``values()`` rows that need
        it (see ``Annotation.convert``).

        :param values: extracted rows, dicts by name or tuples
        :type values: list[Any]
        :param names: returned names, in the order of the tuples
        :type names: list[str]
        :param as_dict: the rows are dicts
        :type as_dict: bool
        :return: the rows with the values converted
        :rtype: list[Any]
        """
        converted = [
            (position, name, self._items[name])
            for position, name in enumerate(names)
            if name in self._items and self._items[name].convert is not None
        ]
        if not converted:
            return values
        if as_dict:
            for row in values:
                for _, name, annotation in converted:
                    row[name] = annotation.value(row[name])
            return values
        result = []
        for row in values:
            items = list(row)
            for position, _, annotation in converted:
                items[position] = annotation.value(items[position])
            result.append(tuple(items))
        return result


#: annotations of a queryset without ``annotate()``
NO_ANNOTATIONS = Annotations()


def annotations_of(instance: "ormar.Model") -> Mapping[str, Any]:
    """
    Return the values ``annotate()`` computed for a model loaded by a
    queryset, by annotation name::

        user = await User.objects.annotate(active=Count("bookings")).first()
        ormar.annotations_of(user)["active"]  # -> 3

    Annotations are not fields: ``model_dump()`` does not return them and
    ``save()`` does not write them.

    :param instance: loaded model
    :type instance: Model
    :return: read-only mapping of the annotations, empty for a model loaded
        without them
    :rtype: Mapping[str, Any]
    """
    return MappingProxyType(getattr(instance, "__ormar_annotations__", None) or {})
