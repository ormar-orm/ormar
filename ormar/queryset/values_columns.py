"""
Maps prefixed columns of a raw query to the relation string keys returned by
``values()`` and ``values_list()``.
"""

from dataclasses import dataclass
from operator import itemgetter
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Mapping, Optional, Sequence, cast

from ormar.relations.aliases import alias_for

if TYPE_CHECKING:  # pragma: no cover
    from ormar import ForeignKeyField, Model
    from ormar.models.excludable import ExcludableItems


@dataclass(frozen=True)
class ValuesColumns:
    """
    Columns of a raw query returned by ``values()`` / ``values_list()``.

    :ivar names: ``(query column label, returned name)`` pairs in query
        order; the columns of a foreign key stored in several columns share
        one name, a column several fields share is listed once per field
    :ivar key_parts: resolved column by ``(label, name)``, for the columns of
        foreign keys stored in several columns
    :ivar through_names: returned names read from through tables of many to
        many relations
    """

    names: tuple[tuple[str, str], ...]
    key_parts: dict[tuple[str, str], "ReturnedColumn"]
    through_names: frozenset[str]

    def returned_names(self) -> list[str]:
        """
        :return: the returned names, each once, in query order
        :rtype: list[str]
        """
        return list(dict.fromkeys(name for _, name in self.names))


@dataclass(frozen=True)
class JoinedTable:
    """
    A table joined in the query, as returned by ``values()``.

    :ivar label: relation string labelling the columns of the table
    :ivar model: model of the table
    :ivar columns: names of the columns of the table to return
    :ivar is_through: flag if the table is the through table of a many to
        many relation
    """

    label: str
    model: type["Model"]
    columns: set[str]
    is_through: bool = False


@dataclass(frozen=True)
class ReturnedColumn:
    """
    A field of the query columns resolved for ``values()``.

    :ivar name: name of the field
    :ivar relation: the field, for a foreign key stored in several columns
    :ivar part: target column the column stores, for such a foreign key
        (empty otherwise)
    """

    name: str
    relation: Optional["ForeignKeyField"] = None
    part: str = ""


def resolve_column(
    model_cls: type["Model"], column: str, allowed: set[str]
) -> list[ReturnedColumn]:
    """
    :param model_cls: model of the table the column belongs to
    :type model_cls: type[Model]
    :param column: database column name
    :type column: str
    :param allowed: names of the fields to return
    :type allowed: set[str]
    :return: the returned fields storing the column (several when fields
        share it), empty if none is returned
    :rtype: list[ReturnedColumn]
    """
    resolved = []
    for field_name in model_cls.get_field_names_of_column(column=column):
        if field_name not in allowed:
            continue
        field = model_cls.ormar_config.model_fields.get(field_name)
        pairs = (
            cast("ForeignKeyField", field).link.pairs
            if field is not None and field.kind.holds_columns
            else ()
        )
        if len(pairs) > 1:
            part = next(
                pair.target_column for pair in pairs if pair.source_column == column
            )
            resolved.append(
                ReturnedColumn(
                    name=field_name,
                    relation=cast("ForeignKeyField", field),
                    part=part,
                )
            )
        else:
            resolved.append(ReturnedColumn(name=field_name))
    return resolved


def allowed_columns(
    model_cls: type["Model"],
    excludable: "ExcludableItems",
    alias: str,
    is_excluded: bool,
) -> set[str]:
    """
    Returns the columns of a joined table that should be returned to the user,
    without the primary key columns added only to construct models.

    :param model_cls: model of the joined table
    :type model_cls: type["Model"]
    :param excludable: structure of fields to include and exclude
    :type excludable: ExcludableItems
    :param alias: alias of the joined table
    :type alias: str
    :param is_excluded: flag if the relation is excluded on its parent model
    :type is_excluded: bool
    :return: set of column names
    :rtype: set[str]
    """
    if is_excluded:
        return set()
    return set(
        model_cls.own_table_columns(
            model=model_cls, excludable=excludable, alias=alias, add_pk_columns=False
        )
    )


def joined_table_columns(
    model_cls: type["Model"],
    select_related: list[str],
    excludable: "ExcludableItems",
    exclude_through: bool,
) -> dict[str, JoinedTable]:
    """
    Maps the alias of each joined table to the relation string used to label
    its columns, its model and the set of its columns that should be returned.

    Through tables of many to many relations are labelled with the through
    model name following the parent relation string.
    Relations excluded on their parent model keep their alias with no columns,
    so their columns are not mistaken for columns of the main model.

    :param model_cls: main model of the query
    :type model_cls: type["Model"]
    :param select_related: list of related relation strings joined in the query
    :type select_related: list[str]
    :param excludable: structure of fields to include and exclude
    :type excludable: ExcludableItems
    :param exclude_through: flag if through models should be excluded
    :type exclude_through: bool
    :return: dictionary of table alias to the joined table
    :rtype: dict[str, JoinedTable]
    """
    tables: dict[str, JoinedTable] = dict()
    for related in select_related:
        current_model, parent_str = model_cls, ""
        for relation in related.split("__"):
            field = cast(
                "ForeignKeyField", current_model.ormar_config.model_fields[relation]
            )
            related_str = f"{parent_str}__{relation}" if parent_str else relation
            parent_excludable = excludable.get(field.owner, alias=alias_for(parent_str))
            if field.is_multi and not exclude_through:
                through_name = field.through.get_name()
                through_alias = alias_for(f"{related_str}__{through_name}")
                tables[through_alias] = JoinedTable(
                    label=(
                        f"{parent_str}__{through_name}" if parent_str else through_name
                    ),
                    model=field.through,
                    columns=allowed_columns(
                        model_cls=field.through,
                        excludable=excludable,
                        alias=through_alias,
                        is_excluded=parent_excludable.is_excluded(through_name),
                    ),
                    is_through=True,
                )
            alias = alias_for(related_str)
            tables[alias] = JoinedTable(
                label=related_str,
                model=field.to,
                columns=allowed_columns(
                    model_cls=field.to,
                    excludable=excludable,
                    alias=alias,
                    is_excluded=parent_excludable.is_excluded(field.name),
                ),
            )
            current_model, parent_str = field.to, related_str
    return tables


def field_positions(groups: Sequence[Sequence[str]]) -> dict[str, int]:
    """
    Position of each path named in the fields of ``values()`` or
    ``fields()``, by the group naming it first (see ``requested_groups``);
    the names of a set share one position.

    Example::

        field_positions(groups=[("title",), ("author__name", "author__age")])
        # {"title": 0, "author__name": 1, "author__age": 1}
        field_positions(groups=[("title",), ("title", "pages")])
        # {"title": 0, "pages": 1}, the first group naming a path wins
        field_positions(groups=[])  # {}

    :param groups: groups of dunder paths, in the order they were named
    :type groups: Sequence[Sequence[str]]
    :return: position by dunder path, empty when no fields are named
    :rtype: dict[str, int]
    """
    positions: dict[str, int] = dict()
    for position, group in enumerate(groups):
        for path in group:
            positions.setdefault(path, position)
    return positions


def returned_position(name: str, field_order: Mapping[str, int]) -> int:
    """
    Sort key of a returned name in ``values()``: the position of the longest
    named path it starts with, so the fields of a named relation keep its
    place; names not named go last.

    Example::

        field_order = {"title": 0, "author": 1}
        returned_position(name="title", field_order=field_order)  # 0
        returned_position(name="author__name", field_order=field_order)  # 1
        returned_position(name="pages", field_order=field_order)  # 2, not named

    :param name: returned name, a dunder path
    :type name: str
    :param field_order: position of each path named in ``fields``
    :type field_order: Mapping[str, int]
    :return: position of the longest named path the name starts with, after
        all named paths when none
    :rtype: int
    """
    parts = name.split("__")
    for end in range(len(parts), 0, -1):
        position = field_order.get("__".join(parts[:end]))
        if position is not None:
            return position
    return len(field_order)


def values_column_map(
    model_cls: type["Model"],
    select_related: list[str],
    excludable: "ExcludableItems",
    exclude_through: bool,
    column_names: list[str],
    annotation_names: Sequence[str] = (),
    field_order: Mapping[str, int] = MappingProxyType({}),
) -> ValuesColumns:
    """
    Maps prefixed columns of a raw query to relation strings
    (relation names connected with dunders), skipping excluded columns,
    followed by the returned annotations, labelled with their names.

    With ``field_order`` the names come in the order of the ``fields`` they
    were named by, the ones not named (columns of through models, fields
    selected by an earlier ``fields()``) after them in query order.

    Sample: translates: "t1a2b3c_name" -> into: "posts__user__name"

    Example::

        queryset = Book.objects.select_related(related="author").fields(
            columns=["title", "author__name"]
        )
        # column_names of its query: ["id", "title", "t1feedee6f3_id",
        # "t1feedee6f3_name"], t1feedee6f3 being the alias of the author join
        values_column_map(
            model_cls=Book,
            select_related=queryset._select_related,
            excludable=queryset._excludable,
            exclude_through=False,
            column_names=column_names,
            field_order={"author__name": 0, "title": 1},
        ).names
        # (("t1feedee6f3_name", "author__name"), ("title", "title"))
        # without field_order: (("title", "title"),
        #                       ("t1feedee6f3_name", "author__name"))

    :param model_cls: main model of the query
    :type model_cls: type["Model"]
    :param select_related: list of related relation strings joined in the query
    :type select_related: list[str]
    :param excludable: structure of fields to include and exclude
    :type excludable: ExcludableItems
    :param exclude_through: flag if through models should be excluded
    :type exclude_through: bool
    :param column_names: list of column names with prefixes from query
    :type column_names: list[str]
    :param annotation_names: returned annotations, in order
    :type annotation_names: Sequence[str]
    :param field_order: position of each path named in ``fields`` (see
        ``field_positions``), empty to keep the query order
    :type field_order: Mapping[str, int]
    :return: query columns and the names they are returned under
    :rtype: ValuesColumns
    """
    tables = joined_table_columns(
        model_cls=model_cls,
        select_related=select_related,
        excludable=excludable,
        exclude_through=exclude_through,
    )
    own_columns = set(
        model_cls.own_table_columns(
            model=model_cls, excludable=excludable, add_pk_columns=False
        )
    )
    names: list[tuple[str, str]] = []
    key_parts: dict[tuple[str, str], ReturnedColumn] = dict()
    through_names: set[str] = set()
    for column_name in column_names:
        prefix, _, column = column_name.partition("_")
        table = tables.get(prefix)
        if table is not None:
            resolved = resolve_column(
                model_cls=table.model, column=column, allowed=table.columns
            )
            name_prefix = f"{table.label}__"
        else:
            resolved = resolve_column(
                model_cls=model_cls, column=column_name, allowed=own_columns
            )
            name_prefix = ""
        for returned in resolved:
            entry = (column_name, f"{name_prefix}{returned.name}")
            names.append(entry)
            if returned.relation is not None:
                key_parts[entry] = returned
            if table is not None and table.is_through:
                through_names.add(entry[1])
    names.extend((name, name) for name in annotation_names)
    if field_order:
        names.sort(
            key=lambda entry: returned_position(name=entry[1], field_order=field_order)
        )
    return ValuesColumns(
        names=tuple(names),
        key_parts=key_parts,
        through_names=frozenset(through_names),
    )


def extract_values(rows: list[Any], columns: ValuesColumns, as_dict: bool) -> list[Any]:
    """
    Extracts the mapped columns of each row, in the order of the query columns,
    as a dictionary keyed by relation string or as a tuple of values.

    Sample: with names (("t1a2b3c_name", "posts__user__name"),) a row
    {"id": 1, "t1a2b3c_name": "a"} becomes {"posts__user__name": "a"} or ("a",)

    A foreign key stored in several columns is one value: a dict of its
    target fields (``{"tenant_id": 1, "number": 7}``) or, in tuples, a tuple
    (``(1, 7)``), ``None`` when any of its columns is null.

    Rows of a query whose labels are already the returned names, with no
    column skipped, are copied as a whole.

    :param rows: database rows
    :type rows: list[Any]
    :param columns: returned columns of the query
    :type columns: ValuesColumns
    :param as_dict: return dictionaries instead of tuples
    :type as_dict: bool
    :return: extracted values
    :rtype: list[Any]
    """
    if columns.key_parts:
        return extract_grouped_values(rows=rows, columns=columns, as_dict=as_dict)
    labels = [label for label, _ in columns.names]
    names = [name for _, name in columns.names]
    if as_dict and labels == names == list(rows[0].keys()):
        return [dict(row) for row in rows]
    if len(labels) > 1:
        values = list(map(itemgetter(*labels), rows))
    else:  # itemgetter of a single label returns a bare value, not a tuple
        values = [tuple(row[label] for label in labels) for row in rows]
    if not as_dict:
        return values
    return [dict(zip(names, row_values)) for row_values in values]


def extract_grouped_values(
    rows: list[Any], columns: ValuesColumns, as_dict: bool
) -> list[Any]:
    """
    Extract values of a query returning foreign keys stored in several
    columns, combining their columns into one value (see ``extract_values``).

    :param rows: database rows
    :type rows: list[Any]
    :param columns: returned columns of the query
    :type columns: ValuesColumns
    :param as_dict: return dictionaries instead of tuples
    :type as_dict: bool
    :return: extracted values
    :rtype: list[Any]
    """
    groups: dict[str, list[str]] = dict()
    for label, name in columns.names:
        groups.setdefault(name, []).append(label)
    result = []
    for row in rows:
        values = [
            group_value(
                row=row, name=name, labels=labels, columns=columns, as_dict=as_dict
            )
            for name, labels in groups.items()
        ]
        result.append(dict(zip(groups, values)) if as_dict else tuple(values))
    return result


def group_value(
    row: Any, name: str, labels: list[str], columns: ValuesColumns, as_dict: bool
) -> Any:
    """
    :param row: database row
    :type row: Any
    :param name: returned name
    :type name: str
    :param labels: query column labels of the returned name
    :type labels: list[str]
    :param columns: returned columns of the query
    :type columns: ValuesColumns
    :param as_dict: shape a foreign key stored in several columns as a dict
    :type as_dict: bool
    :return: the value of the returned name
    :rtype: Any
    """
    first = columns.key_parts.get((labels[0], name))
    if first is None:
        return row[labels[0]]
    values = {columns.key_parts[(label, name)].part: row[label] for label in labels}
    if None in values.values():
        return None
    relation = cast("ForeignKeyField", first.relation)
    if as_dict:
        return relation.flat_from_columns(values=values)
    return tuple(values[column] for column in relation.link.target_columns())
