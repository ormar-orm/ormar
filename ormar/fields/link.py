"""
Column-level description of a relation: which columns of one table connect to
which columns of the next table.

A ``RelationLink`` is the only place that decides how two models are joined,
filtered against each other and how a relation's key value is read, so joins,
prefetch and relation proxies never derive the columns themselves.
"""

import operator
from dataclasses import dataclass
from functools import cached_property
from typing import TYPE_CHECKING, Any, Callable, Iterable, Literal, Mapping, cast

from pydantic import BaseModel

from ormar.exceptions import QueryDefinitionError

if TYPE_CHECKING:  # pragma: no cover
    from ormar.fields import BaseField, ForeignKeyField
    from ormar.models import Model


# values that are not a single column value
NOT_SCALAR = (tuple, list, dict, BaseModel)


def qualified_fk_reference(target: type["Model"], column_alias: str) -> str:
    """
    Builds the dotted reference string passed to ``sqlalchemy.ForeignKey``.

    SQLAlchemy expects ``"schema.table.column"`` for cross-schema foreign keys
    and ``"table.column"`` when the target is in the default schema.

    :param target: target ormar Model
    :type target: type["Model"]
    :param column_alias: alias of the referenced column on the target table
    :type column_alias: str
    :return: dotted reference string
    :rtype: str
    """
    config = target.ormar_config
    prefix = f"{config.schema}." if config.schema else ""
    return f"{prefix}{config.tablename}.{column_alias}"


def key_value(parts: tuple[Any, ...]) -> Any:
    """
    Pack the parts of a key into its value: the part itself for a key of one
    column, a tuple otherwise.

    :param parts: key parts in key order
    :type parts: tuple[Any, ...]
    :return: key value
    :rtype: Any
    """
    return parts[0] if len(parts) == 1 else parts


def key_parts(value: Any, size: int) -> tuple[Any, ...]:
    """
    Unpack a key value into its parts, the inverse of ``key_value``. Used to
    read the columns of a link from a raw key given for the related model.

    Example::

        key_parts(value=5, size=1)  # (5,)
        key_parts(value=[1, "alice"], size=2)  # (1, "alice")
        key_parts(value=(1,), size=2)
        # QueryDefinitionError: A key of 2 columns needs one value per
        # column, got (1,)
        key_parts(value=(1, (2, 3)), size=2)  # QueryDefinitionError, too

    :param value: key value
    :type value: Any
    :param size: number of key columns
    :type size: int
    :raises QueryDefinitionError: if a key of several columns is not a tuple or
        list of one single value per column
    :return: key parts in key order
    :rtype: tuple[Any, ...]
    """
    if size == 1:
        return (value,)
    if (
        not isinstance(value, (tuple, list))
        or len(value) != size
        or any(isinstance(part, NOT_SCALAR) for part in value)
    ):
        raise QueryDefinitionError(
            f"A key of {size} columns needs one value per column, got {value!r}"
        )
    return tuple(value)


def key_from_json(value: Any) -> Any:
    """
    A key of several columns given as a JSON list becomes the tuple a key
    of several columns is; other values are returned unchanged.

    :param value: key value as passed
    :type value: Any
    :return: the key value
    :rtype: Any
    """
    return tuple(value) if value.__class__ is list else value


ColumnReader = Callable[[Any], Any]


def column_value(model: type["Model"], data: Any, column: str) -> Any:
    """
    Read the value one of a model's columns stores out of an instance of the
    model, its key-only pydantic model or a dict of its fields (see
    ``column_reader``).

    :param model: model the column belongs to
    :type model: type[Model]
    :param data: instance of the model, its key-only model or a dict of its
        fields
    :type data: Any
    :param column: database column of the model
    :type column: str
    :return: raw value of the column, ``None`` when not set
    :rtype: Any
    """
    return model.column_reader(column=column)(data)


def column_reader(model: type["Model"], column: str) -> ColumnReader:
    """
    Build the reader of one of a model's columns. A column stored by a
    relation is read out of the related value (a model, a dict of its fields
    or a raw key), recursively, so a key holding foreign keys is read column
    by column like any other::

        Track, "album" -> track.album.id
        Membership, "member_login" -> membership.member.login
        {"member": (1, "alice")}, "member_login" -> "alice"

    A column several fields share is read from the first one holding a value.

    :param model: model the column belongs to
    :type model: type[Model]
    :param column: database column of the model
    :type column: str
    :return: callable reading the column's raw value out of an instance of the
        model, its key-only model or a dict of its fields (``None`` when not
        set)
    :rtype: ColumnReader
    """
    model_fields = model.ormar_config.model_fields
    readers = [
        field_reader(name=name, field=model_fields[name], column=column)
        for name in model.get_field_names_of_column(column=column)
    ]
    if len(readers) == 1:
        return readers[0]

    def read_first_set(data: Any) -> Any:
        for reader in readers:
            value = reader(data)
            if value is not None:
                return value
        return None

    return read_first_set


def column_python_type(model: type["Model"], column: str) -> Any:
    """
    The python type of the field storing a column of a model; a column a
    foreign key stores takes the type of the column it references, followed
    through as many foreign keys as needed. Used to compare values given for
    one column by several key fields.

    Example::

        # Membership: tenant_id int, member -> Member(tenant_id int, login str)
        # stored in tenant_id and member_login
        column_python_type(model=Membership, column="tenant_id")  # int
        column_python_type(model=Membership, column="member_login")  # str
        column_python_type(model=Shift, column="membership_member_login")
        # str, through Shift.membership and Membership.member

    :param model: model the column belongs to
    :type model: type[Model]
    :param column: database column of the model
    :type column: str
    :return: python type of the column's values
    :rtype: Any
    """
    model_fields = model.ormar_config.model_fields
    names = model.get_field_names_of_column(column=column)
    for name in names:
        if not model_fields[name].is_relation:
            return model_fields[name].__type__
    link = cast("ForeignKeyField", model_fields[names[0]]).link
    pair = next(pair for pair in link.pairs if pair.source_column == column)
    return column_python_type(model=link.target, column=pair.target_column)


def field_reader(name: str, field: "BaseField", column: str) -> ColumnReader:
    """
    :param name: name of the field storing the column
    :type name: str
    :param field: the field
    :type field: BaseField
    :param column: database column the field stores
    :type column: str
    :return: callable reading the column's raw value out of the field's value
        (see ``column_reader``)
    :rtype: ColumnReader
    """
    if not field.is_relation:

        def read_plain(data: Any) -> Any:
            if isinstance(data, dict):
                return data.get(name)
            return getattr(data, name, None)

        return read_plain
    link = cast("ForeignKeyField", field).link
    position = link.source_columns().index(column)
    single = len(link.pairs) == 1
    target = link.target
    target_column = link.pairs[position].target_column
    # resolved on first use: a self-referencing key reaches its own reader
    related: list[ColumnReader] = []

    def read_relation(data: Any) -> Any:
        value = data.get(name) if isinstance(data, dict) else getattr(data, name, None)
        if value is None:
            return None
        if isinstance(value, (BaseModel, dict)):
            if not related:
                related.append(target.column_reader(column=target_column))
            return related[0](value)
        return value if single else tuple(value)[position]

    return read_relation


def flat_field_from_columns(
    model: type["Model"], field: str, values: dict[str, Any]
) -> Any:
    """
    :param model: model the field belongs to
    :type model: type[Model]
    :param field: referenced field
    :type field: str
    :param values: values of the model's columns by column name
    :type values: dict[str, Any]
    :return: the field's value in flattened output: a relation's own
        flattened value (see ``ForeignKeyField.flat_from_columns``), else the
        value of its column
    :rtype: Any
    """
    model_field = model.ormar_config.model_fields[field]
    if not model_field.is_relation:
        return values[model.get_column_alias(field_name=field)]
    relation = cast("ForeignKeyField", model_field)
    return relation.flat_from_columns(
        values={
            pair.target_column: values[pair.source_column]
            for pair in relation.link.pairs
        }
    )


def relation_keys(
    model: type["Model"], fields: Iterable[str], values: dict[str, Any]
) -> dict[str, Any]:
    """
    Reads the keys out of the related models of a model given as dicts.

    Example::

        # Shift: membership -> Membership, whose key is (tenant_id, login)
        relation_keys(
            model=Shift,
            fields=("id", "membership"),
            values={"id": 5, "membership": {"tenant_id": 1, "login": "alice"}},
        )
        # {"membership": (1, "alice")}

    :param model: model the fields belong to
    :type model: type[Model]
    :param fields: names of the fields to read
    :type fields: Iterable[str]
    :param values: values of the model by field name
    :type values: dict[str, Any]
    :return: keys of the fields given as dicts by field name
    :rtype: dict[str, Any]
    """
    model_fields = model.ormar_config.model_fields
    return {
        field: key_value(
            parts=tuple(
                cast("ForeignKeyField", model_fields[field])
                .link.values_for(related=values[field])
                .values()
            )
        )
        for field in fields
        if values[field].__class__ is dict
    }


@dataclass(frozen=True)
class ColumnPair:
    """
    One column of the source table and the column of the target table it
    matches.

    :ivar source_field: ormar field on the source model (the relation field
        itself on the side holding the foreign key)
    :ivar source_column: database column on the source table
    :ivar target_field: ormar field on the target model
    :ivar target_column: database column on the target table
    """

    source_field: str
    source_column: str
    target_field: str
    target_column: str

    def mirrored(self) -> "ColumnPair":
        """
        :return: the same pair seen from the target side
        :rtype: ColumnPair
        """
        return ColumnPair(
            source_field=self.target_field,
            source_column=self.target_column,
            target_field=self.source_field,
            target_column=self.source_column,
        )


@dataclass(frozen=True)
class RelationLink:
    """
    Ordered column pairs connecting a source model's table to a target model's
    table, e.g. ``tracks.album_ref -> albums.id`` for ``Track.album``.

    :ivar source: model the relation starts from
    :ivar target: model the relation leads to
    :ivar pairs: matched columns, in key order of the referenced key
    """

    source: type["Model"]
    target: type["Model"]
    pairs: tuple[ColumnPair, ...]

    def source_fields(self) -> tuple[str, ...]:
        """
        :return: ormar field names on the source side
        :rtype: tuple[str, ...]
        """
        return tuple(pair.source_field for pair in self.pairs)

    def source_columns(self) -> tuple[str, ...]:
        """
        :return: database columns on the source side
        :rtype: tuple[str, ...]
        """
        return tuple(pair.source_column for pair in self.pairs)

    def target_fields(self) -> tuple[str, ...]:
        """
        :return: ormar field names on the target side
        :rtype: tuple[str, ...]
        """
        return tuple(pair.target_field for pair in self.pairs)

    def target_columns(self) -> tuple[str, ...]:
        """
        :return: database columns on the target side
        :rtype: tuple[str, ...]
        """
        return tuple(pair.target_column for pair in self.pairs)

    def mirrored(self) -> "RelationLink":
        """
        :return: the same link walked from the target to the source
        :rtype: RelationLink
        """
        return RelationLink(
            source=self.target,
            target=self.source,
            pairs=tuple(pair.mirrored() for pair in self.pairs),
        )

    def key_of(self, model: "Model") -> Any:
        """
        Read the value a source model holds for this link, column by column
        (see ``column_value``)::

            Track.album link, track.album == Album(id=4) -> 4
            Ledger.entries link, ledger.tenant == Tenant(id=4) -> (4, 1)

        :param model: instance of the source model
        :type model: Model
        :return: the value, a tuple for links of several columns
        :rtype: Any
        """
        readers = self.source_readers
        if len(readers) == 1:
            return readers[0](model)
        return tuple([read(model) for read in readers])

    def values_for(self, related: Any) -> dict[str, Any]:
        """
        Turn a related value into the source-side values that store it, keyed
        by ``source_keys()``::

            Track.album link: Album(id=2) | {"id": 2} | 2 -> {"album": 2}
            OrderLine.order link: Order(1, 7) -> {"ord_tenant": 1, "ord_no": 7}

        A related model without its key yields ``None`` values; callers decide
        whether that is an error.

        :param related: related model (or its key-only pydantic model), dict of
            its fields, raw key value or ``None``
        :type related: Any
        :return: values by source field name
        :rtype: dict[str, Any]
        """
        if related is None:
            parts: tuple[Any, ...] = (None,) * len(self.pairs)
        elif self.targets_key and self.is_key_value(related=related):
            parts = self.target.ormar_config.pk.flat_parts(value=related)
        elif isinstance(related, (BaseModel, dict)):
            parts = tuple([read(related) for read in self.target_readers])
        else:
            parts = key_parts(value=related, size=len(self.pairs))
        return dict(zip(self.source_keys(), parts))

    def is_key_value(self, related: Any) -> bool:
        """
        Tells if a value given for a link that ``targets_key`` is the key of
        the target, so it can be split into the link columns, and not a model
        or a dict of a model.

        Example::

            # Shift.membership -> Membership, key (tenant_id, member, team)
            link = Shift.ormar_config.model_fields["membership"].link
            link.is_key_value(related=(1, "alice", 2))  # True
            link.is_key_value(
                related={"tenant_id": 1, "member": (1, "alice"), "team": 2}
            )  # True
            link.is_key_value(related={"tenant_id": 1})  # False
            link.is_key_value(
                related=Membership(tenant_id=1, member=(1, "alice"), team=2)
            )  # False

        :param related: related value given for a link that ``targets_key``
        :type related: Any
        :return: whether the value is a key of the target: a raw value or a
            dict of exactly the key fields (not a model or a dict of a model)
        :rtype: bool
        """
        if isinstance(related, dict):
            return related.keys() == set(self.target.ormar_config.pk.fields)
        return not isinstance(related, BaseModel)

    @cached_property
    def targets_key(self) -> bool:
        """
        Tells if the link is stored in several columns that reference the
        primary key of the target, so a raw value given for it is the
        target's key. Computed once per link.

        Example::

            # Membership key (tenant_id, member -> Member, team)
            Shift.ormar_config.model_fields["membership"].link.targets_key  # True
            # Member key (tenant_id, login)
            Profile.ormar_config.model_fields["member"].link.targets_key  # True
            # to_field=["tenant_id", "sku"], not the key of Product
            Stock.ormar_config.model_fields["product"].link.targets_key  # False
            # one column
            Membership.ormar_config.model_fields["team"].link.targets_key  # False

        :return: whether the link is stored in several columns that reference
            the primary key of the target, so a raw value is the target's key
        :rtype: bool
        """
        return (
            len(self.pairs) > 1
            and self.target_columns() == self.target.ormar_config.pk.column_aliases()
        )

    @cached_property
    def source_readers(self) -> tuple[ColumnReader, ...]:
        """
        :return: readers of the source columns (see ``column_reader``)
        :rtype: tuple[ColumnReader, ...]
        """
        return tuple(
            self.source.column_reader(column=pair.source_column) for pair in self.pairs
        )

    @cached_property
    def target_readers(self) -> tuple[ColumnReader, ...]:
        """
        :return: readers of the target columns (see ``column_reader``)
        :rtype: tuple[ColumnReader, ...]
        """
        return tuple(
            self.target.column_reader(column=pair.target_column) for pair in self.pairs
        )

    def source_keys(self) -> tuple[str, ...]:
        """
        :return: keys the source side stores the link's values under in a model
            dict: the relation field for a single column, the columns otherwise
        :rtype: tuple[str, ...]
        """
        if len(self.pairs) == 1:
            return (self.pairs[0].source_field,)
        return self.source_columns()

    def key_getter(
        self, *, side: Literal["source", "target"], prefix: str = ""
    ) -> Callable[[Mapping[str, Any]], Any]:
        """
        Build a reader of this link's value out of a database row.

        :param side: which table's columns the row holds
        :type side: Literal["source", "target"]
        :param prefix: table prefix of the row's column labels
            (``<prefix>_<column>``), empty for unprefixed columns
        :type prefix: str
        :return: reader returning the value, a tuple for links of several
            columns
        :rtype: Callable[[Mapping[str, Any]], Any]
        """
        columns = self.source_columns() if side == "source" else self.target_columns()
        label_prefix = f"{prefix}_" if prefix else ""
        return operator.itemgetter(*(label_prefix + column for column in columns))
