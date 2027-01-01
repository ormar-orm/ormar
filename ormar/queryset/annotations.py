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

import sqlalchemy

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
    expression_aggregates,
    expression_clause,
    expression_key,
    expression_params,
)
from ormar.queryset.utils import is_model_name

#: prefix of the slot names of annotations, ``ormar_a{i}``
ANNOTATION_SLOT_PREFIX = "ormar_a"


class Annotation(NamedTuple):
    """
    Expression of ``annotate()`` resolved from the queried model.

    :ivar name: name of the annotation, the label of its column
    :ivar node: resolved expression (see ``resolve_expression``)
    :ivar columns: fields the expression reads by path, the ones its aggregates
        read from the rows of each group included
    :ivar slot: slot name of its bound values, ``ormar_a{i}``
    :ivar key: name and expression shape, its part of the select cache key
    :ivar params: values it binds, by slot name (see ``expression_params``)
    :ivar convert: converts a value returned by the database where drivers
        differ (see ``Expression._result_type``), None to keep it
    """

    name: str
    node: Any
    columns: dict[str, SelectAction]
    slot: str
    key: tuple
    params: dict[str, Any]
    convert: Optional[Callable[[Any], Any]]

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
    another annotation, or containing ``__``, which separates relations.

    :param name: name of the annotation
    :type name: str
    :param model: queried model
    :type model: type[Model]
    :param annotations: annotations already on the queryset
    :type annotations: Mapping[str, Annotation]
    :raises QueryDefinitionError: if the name is taken or contains ``__``
    """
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
    group_paths: Optional[list[str]] = None,
) -> Annotation:
    """
    Resolve an expression of ``annotate()`` from the queried model. Its
    fields and the conditions of its ``When`` branches read related models
    only through foreign keys, so each row keeps one value. On a grouped
    queryset its aggregates aggregate the rows of each group.

    Example::

        resolve_annotation(
            name="books", expression=Count("books"), model=Author, index=0
        ).clause()
        # -> coalesce((SELECT count(*) AS count_1 FROM books AS books_1,
        #    authors WHERE books_1.author = authors.id), 0)
        resolve_annotation(
            name="books",
            expression=Count("id"),
            model=Book,
            index=0,
            group_paths=["author"],
        ).clause()
        # -> count(books.id)

    :param name: name of the annotation
    :type name: str
    :param expression: annotated expression
    :type expression: Any
    :param model: queried model
    :type model: type[Model]
    :param index: position of the annotation on the queryset
    :type index: int
    :param group_paths: names given to ``group_by()``, None if the queryset
        is not grouped
    :type group_paths: Optional[list[str]]
    :raises QueryDefinitionError: if the value is not an expression or reads
        a related model through a reverse or many to many relation, or on a
        grouped queryset has more than one value in a group (see
        ``check_group_value``)
    :return: resolved annotation
    :rtype: Annotation
    """
    if not isinstance(expression, Expression):
        raise QueryDefinitionError(
            f"annotate({name}=...) takes an expression (Count(), F(), Func(), "
            f"Case()...), not {type(expression).__name__}"
        )
    node, columns = resolve_expression(
        node=expression._node(), model=model, grouped=group_paths is not None
    )
    for path, column in columns.items():
        check_condition_path(
            model=column.source_model,
            path=column.related_parts,
            upsert=False,
            owner=f"annotate({name}=...) expressions",
            hint=f"; aggregate F('{path}') with Count(), Sum()...",
        )
    if group_paths is not None:
        check_group_value(
            name=name, node=node, columns=columns, group_paths=group_paths
        )
        targets = (
            aggregate.group_target for aggregate, _ in expression_aggregates(node=node)
        )
        columns = {
            **columns,
            **{target.query_str: target for target in targets if target is not None},
        }
    slot = f"{ANNOTATION_SLOT_PREFIX}{index}"
    return Annotation(
        name=name,
        node=node,
        columns=columns,
        slot=slot,
        key=(name, expression_key(node=node)),
        params=expression_params(value=node, slot=slot),
        convert=node._result_type(),
    )


def check_group_value(
    name: str, node: Any, columns: dict[str, SelectAction], group_paths: list[str]
) -> None:
    """
    Reject an annotation of a grouped queryset that has no single value in a
    group: SQLite and MySQL would return the one of any row.

    Example::

        # Book.objects.group_by("author")
        annotate(newest=Max("year"))  # one value per author
        annotate(next=F("year") + 1)  # raises QueryDefinitionError

    :param name: name of the annotation
    :type name: str
    :param node: resolved expression
    :type node: Any
    :param columns: fields the expression reads outside of its aggregates
    :type columns: dict[str, SelectAction]
    :param group_paths: names given to ``group_by()``
    :type group_paths: list[str]
    :raises QueryDefinitionError: if a field read outside of the aggregates is
        not grouped or is a ``JSON`` field, or a ``When``
        condition has an aggregate
    """
    if any(
        aggregate.group_target is None
        for aggregate, _ in expression_aggregates(node=node)
    ):
        raise QueryDefinitionError(
            f"annotate({name}=...) after group_by() cannot use aggregates in "
            f"When() conditions, filter the groups with having()"
        )
    reads = {
        "__".join([*action.related_parts, action.field_name]): action.column.type
        for action in expression_paths(node=node, columns=columns)
    }
    ungrouped = [
        path
        for path, column_type in reads.items()
        if path not in group_paths or isinstance(column_type, sqlalchemy.JSON)
    ]
    if ungrouped:
        raise QueryDefinitionError(
            f"annotate({name}=...) after group_by() reads {', '.join(ungrouped)} "
            f"outside of an aggregate, where it takes only group_by() fields, and "
            f"no JSON ones: annotate() them before group_by()"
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
        group_paths: Optional[list[str]] = None,
    ) -> "Annotations":
        """
        :param model: queried model
        :type model: type[Model]
        :param expressions: expressions by annotation name
        :type expressions: Mapping[str, Any]
        :param group_paths: names given to ``group_by()``, None if the
            queryset is not grouped
        :type group_paths: Optional[list[str]]
        :raises QueryDefinitionError: if a name is taken (see
            ``check_annotation_name``) or an expression is not allowed (see
            ``resolve_annotation``)
        :return: these annotations followed by the expressions resolved
        :rtype: Annotations
        """
        items = dict(self._items)
        for name, expression in expressions.items():
            check_annotation_name(name=name, model=model, annotations=items)
            items[name] = resolve_annotation(
                name=name,
                expression=expression,
                model=model,
                index=len(items),
                group_paths=group_paths,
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
        if not self._items:
            return fields, []
        if isinstance(fields, str):
            fields = [fields]
        names = [name for name in fields if name in self._items]
        if isinstance(fields, dict):
            remaining: Any = {
                name: value for name, value in fields.items() if name not in self._items
            }
        else:
            remaining = type(fields)(name for name in fields if name not in self._items)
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
