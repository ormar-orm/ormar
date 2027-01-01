import sys
from functools import cached_property
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    ForwardRef,
    NamedTuple,
    Optional,
    Union,
    cast,
    overload,
)

import sqlalchemy
from pydantic import BaseModel, ValidationError

import ormar  # noqa I101
from ormar.exceptions import ModelDefinitionError, RelationshipInstanceError
from ormar.fields.base import BaseField, is_model_type
from ormar.fields.key_only import (
    KeyTypes,
    key_dict_type,
    key_only_instance,
    key_only_model_type,
)
from ormar.fields.link import (
    ColumnPair,
    RelationLink,
    column_python_type,
    column_value,
    key_from_json,
    key_parts,
    key_value,
    qualified_fk_reference,
)
from ormar.fields.referential_actions import ReferentialAction
from ormar.fields.relation_kind import FOREIGN_KEY_KINDS, RelationKind
from ormar.relations.pickled_relation import PickledRelation
from ormar.relations.relation import UNREAD_KEY, ParentKey
from ormar.relations.utils import is_proxy, referent

if TYPE_CHECKING:  # pragma no cover
    from ormar.models import Model, NewBaseModel, OrmarConfig, T
    from ormar.models.primary_key import CompositeKey


class FkParams(NamedTuple):
    """
    Parameters of a relation field derived from the model it leads to.

    :ivar annotation: pydantic type of the field
    :ivar column_type: SQLAlchemy type of the referencing column
    :ivar key_only_model: pydantic model validating key-only values
    """

    annotation: Any
    column_type: Any
    key_only_model: type[BaseModel]


def to_field_names(
    to_field: Union[str, list[str], tuple[str, ...], None],
) -> Optional[tuple[str, ...]]:
    """
    :param to_field: ``to_field`` as given: one field name or several
    :type to_field: Union[str, list[str], tuple[str, ...], None]
    :return: the referenced field names as a tuple, ``None`` for the primary key
    :rtype: Optional[tuple[str, ...]]
    """
    if to_field is None:
        return None
    if isinstance(to_field, str):
        return (to_field,)
    return tuple(to_field)


def referenced_columns(
    to: type["Model"], to_field: Union[str, list[str], tuple[str, ...], None]
) -> dict[str, str]:
    """
    :param to: target model
    :type to: type[Model]
    :param to_field: referenced field(s), ``None`` for the primary key
    :type to_field: Union[str, list[str], tuple[str, ...], None]
    :return: database columns of the target a foreign key references, each
        with the target field storing it: the ``to_field`` columns or the
        primary key columns (a key holding foreign keys contributes their
        columns, each shared column once)
    :rtype: dict[str, str]
    """
    names = to_field_names(to_field=to_field)
    if names is None:
        layout = to.ormar_config.pk.layout()
        return dict(zip(layout.column_aliases, layout.column_fields))
    return {to.get_column_alias(field_name=name): name for name in names}


def populate_fk_params_based_on_to_model(
    *,
    to: type["T"],
    nullable: bool,
    virtual: bool,
    to_field: Union[str, list[str], tuple[str, ...], None] = None,
) -> FkParams:
    """
    Based on target to model to which relation leads to populates the type of the
    pydantic field to use and the type of the referencing column. The field takes
    the related model, its key or its key-only model, in this order: pydantic
    tries the arms in order until one matches exactly, and related models are
    the most common value.

    :param to: target related ormar Model
    :type to: Model class
    :param nullable: marks field as optional/ required
    :type nullable: bool
    :param virtual: whether the field is a reverse relation holding no column
    :type virtual: bool
    :param to_field: unique field(s) of the target referenced instead of its pk
    :type to_field: Union[str, list[str], tuple[str, ...], None]
    :return: annotation, column type and key-only model of the relation
    :rtype: FkParams
    """
    key = to.ormar_config.pk
    names = to_field_names(to_field=to_field)
    if names is None:
        validate_key_chain(model=to)
        target_fields = key.fields
        value_type = key.python_type()
    else:
        validate_to_field(to=to, fields=names)
        target_fields = names
        value_type = (
            to.ormar_config.model_fields[names[0]].__type__
            if len(names) == 1
            else tuple
        )
    target_field = to.ormar_config.model_fields[target_fields[0]]
    key_only_model = key_only_model_type(target=to, fields=target_fields)
    annotation = (
        Union[to, value_type, key_only_model]
        if not nullable
        else Optional[Union[to, value_type, key_only_model]]
    )
    return FkParams(
        annotation=annotation,
        column_type=target_field.column_type,
        key_only_model=key_only_model,
    )


def column_type(model: type["Model"], field: str, column: str) -> Any:
    """
    :param model: model the column belongs to
    :type model: type[Model]
    :param field: field of the model storing the column
    :type field: str
    :param column: database column
    :type column: str
    :return: SQLAlchemy type of the column: the field's own type, the type
        of the referenced column for a foreign key
    :rtype: Any
    """
    model_field = model.ormar_config.model_fields[field]
    if not model_field.is_relation:
        return model_field.column_type
    pair = next(
        pair
        for pair in cast("ForeignKeyField", model_field).link.pairs
        if pair.source_column == column
    )
    return column_type(
        model=model_field.to, field=pair.target_field, column=pair.target_column
    )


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


def flat_field_type(model: type["Model"], field: str) -> Any:
    """
    :param model: model the field belongs to
    :type model: type[Model]
    :param field: referenced field
    :type field: str
    :return: python type of the field in flattened output (see
        ``flat_field_from_columns``)
    :rtype: Any
    """
    model_field = model.ormar_config.model_fields[field]
    if model_field.is_relation:
        return cast("ForeignKeyField", model_field).flat_value_type()
    return model_field.__type__


def validate_link_columns(
    to: type["Model"],
    to_field: Union[str, list[str], tuple[str, ...], None],
    columns: Optional[dict[str, str]],
    name: Optional[str],
) -> None:
    """
    Validate the column options of a foreign key against the columns it
    references.

    :raises ModelDefinitionError: if ``columns=`` doesn't map exactly the
        referenced columns or ``name=`` is used for several columns
    :param to: target model
    :type to: type[Model]
    :param to_field: referenced field(s), ``None`` for the primary key
    :type to_field: Union[str, list[str], tuple[str, ...], None]
    :param columns: local column names by referenced column
    :type columns: Optional[dict[str, str]]
    :param name: single local column name
    :type name: Optional[str]
    """
    referenced = set(referenced_columns(to=to, to_field=to_field))
    if columns is not None and set(columns) != referenced:
        raise ModelDefinitionError(
            f"columns= must map every referenced column of {to.__name__} "
            f"({sorted(referenced)}) to a column name, got {sorted(columns)}."
        )
    if len(referenced) == 1 and columns is not None:
        raise ModelDefinitionError(
            f"columns= is for foreign keys to several columns of {to.__name__}, "
            "use name= to name the column."
        )
    if len(referenced) > 1 and name is not None:
        raise ModelDefinitionError(
            f"A foreign key to several columns of {to.__name__} needs columns= "
            "instead of name=."
        )


def validate_view_target(to: type["Model"], virtual: bool, db_constraint: bool) -> None:
    """
    A database can't enforce a foreign key to a view, so a relation to a model
    mapped to a view must not create one.

    :raises ModelDefinitionError: if a foreign key to a view keeps its constraint
    :param to: target model
    :type to: type[Model]
    :param virtual: whether the field is a reverse relation holding no column
    :type virtual: bool
    :param db_constraint: whether the foreign key creates a database constraint
    :type db_constraint: bool
    """
    if to.ormar_config.view and not virtual and db_constraint:
        raise ModelDefinitionError(
            f"{to.__name__} is a view, a foreign key to it needs db_constraint=False."
        )


def validate_to_field(to: type["Model"], fields: tuple[str, ...]) -> None:
    """
    Check that ``to_field`` names fields identifying one row of the target: its
    primary key, a ``unique=True`` field, or exactly the columns of a unique
    constraint (``UniqueColumns``).

    :raises ModelDefinitionError: if a field does not exist or the set is not
        unique
    :param to: target model
    :type to: type[Model]
    :param fields: referenced field names
    :type fields: tuple[str, ...]
    """
    model_fields = to.ormar_config.model_fields
    for name in fields:
        field = model_fields.get(name)
        if field is None or field.is_relation:
            raise ModelDefinitionError(
                f"to_field '{name}' is not a column field of {to.__name__}."
            )
    aliases = {model_fields[name].get_alias() for name in fields}
    unique_sets = unique_column_sets(config=to.ormar_config)
    if not (
        set(to.ormar_config.pk.fields) == set(fields)
        or (len(fields) == 1 and model_fields[fields[0]].unique)
        or aliases in unique_sets
    ):
        raise ModelDefinitionError(
            f"to_field {list(fields)} of {to.__name__} must be unique "
            "(primary key, unique=True or a UniqueColumns constraint)."
        )


def unique_column_sets(config: "OrmarConfig") -> list[set[str]]:
    """
    Gives the column names of each unique constraint of a model's table. A
    model referencing itself through a forward reference has no table yet
    while the reference resolves, so the names come from the constraints
    declared in its config then.

    Example::

        class Label(ormar.Model):
            ormar_config = base_ormar_config.copy(
                constraints=[ormar.UniqueColumns("shop", "code")]
            )
            ...


        unique_column_sets(config=Label.ormar_config)  # [{"shop", "code"}]

    :param config: config of the model
    :type config: OrmarConfig
    :return: the column names of each unique constraint
    :rtype: list[set[str]]
    """
    if config.table is None:
        return [
            {str(column) for column in constraint._pending_colargs}
            for constraint in config.constraints
            if isinstance(constraint, sqlalchemy.UniqueConstraint)
        ]
    return [
        {column.name for column in constraint.columns}
        for constraint in config.table.constraints
        if isinstance(constraint, sqlalchemy.UniqueConstraint)
    ]


def validate_key_chain(model: type["Model"]) -> None:
    """
    Checks that the primary key of a model ends in plain columns. A key part
    that is a foreign key to another model's primary key takes that key's
    columns, so following such parts must not come back to a model on the
    way: the key would need itself. A part still pointing at a forward
    reference to a model on the way closes such a loop too. Parts with
    ``to_field`` reference plain columns and end the chain, other parts
    pointing at a forward reference are checked when it resolves.

    Example::

        class Node(ormar.Model):
            ormar_config = base_ormar_config.copy()

            parent = ormar.ForeignKey(ForwardRef("Node"), primary_key=True)


        Node.update_forward_refs()
        # ModelDefinitionError: The primary key of Node holds itself through
        # Node.parent -> Node ...

    :raises ModelDefinitionError: if the key chain loops
    :param model: model whose primary key is checked
    :type model: type[Model]
    """
    walk_key_chain(model=model, path=(model,), steps=())


def walk_key_chain(
    model: type["Model"], path: tuple[type["Model"], ...], steps: tuple[str, ...]
) -> None:
    """
    Follows the key parts of ``model`` that reference another primary key,
    for ``validate_key_chain``.

    Example::

        walk_key_chain(model=Enrollment, path=(Enrollment,), steps=())
        # follows Enrollment.student -> Student and Enrollment.course -> Course,
        # whose keys are plain columns: returns None

        # First.second -> ForwardRef("Second") and Second.first -> First
        walk_key_chain(model=Second, path=(Second,), steps=())
        # ModelDefinitionError: The primary key of Second holds itself through
        # Second.first -> First.second -> Second ...

    :raises ModelDefinitionError: if the chain loops
    :param model: model whose key parts are followed
    :type model: type[Model]
    :param path: models on the way to ``model``, ``model`` included
    :type path: tuple[type[Model], ...]
    :param steps: the key parts followed so far, as ``Model.field``
    :type steps: tuple[str, ...]
    """
    for name, field in model.ormar_config.pk.relation_parts.items():
        if field.to_field is not None:
            continue
        chain = (*steps, f"{model.__name__}.{name}")
        if field.has_unresolved_forward_refs():
            looped = next(
                (
                    on_path
                    for on_path in path
                    if on_path.__name__ == field.to.__forward_arg__
                ),
                None,
            )
        else:
            looped = field.to if field.to in path else None
        if looped is not None:
            raise ModelDefinitionError(
                f"The primary key of {looped.__name__} holds itself through "
                f"{' -> '.join(chain)} -> {looped.__name__}. Use a primary key "
                "of its own, or reference a unique field with to_field=."
            )
        if not field.has_unresolved_forward_refs():
            walk_key_chain(model=field.to, path=(*path, field.to), steps=chain)


def validate_not_allowed_fields(kwargs: dict) -> None:
    """
    Verifies if not allowed parameters are set on relation models.
    Usually they are omitted later anyway but this way it's explicitly
    notify the user that it's not allowed/ supported.

    :raises ModelDefinitionError: if any forbidden field is set
    :param kwargs: dict of kwargs to verify passed to relation field
    :type kwargs: dict
    """
    default = kwargs.pop("default", None)
    encrypt_secret = kwargs.pop("encrypt_secret", None)
    encrypt_backend = kwargs.pop("encrypt_backend", None)
    encrypt_custom_backend = kwargs.pop("encrypt_custom_backend", None)
    overwrite_pydantic_type = kwargs.pop("overwrite_pydantic_type", None)

    not_supported = [
        default,
        encrypt_secret,
        encrypt_backend,
        encrypt_custom_backend,
        overwrite_pydantic_type,
    ]
    if any(x is not None for x in not_supported):
        raise ModelDefinitionError(
            f"Argument {next((x for x in not_supported if x is not None))} "
            f"is not supported "
            "on relation fields!"
        )


def validate_referential_action(
    action: Optional[Union[ReferentialAction, str]],
) -> Optional[str]:
    """
    Validation `onupdate` and `ondelete` action cast to a string value

    :raises ModelDefinitionError: if action is a not valid name string value
    :param action: referential action attribute or name string
    :type action: Optional[Union[ReferentialAction, str]]
    :rtype: Optional[str]
    """

    if action is not None and not isinstance(action, ReferentialAction):
        try:
            action = ReferentialAction(action.upper())
        except (ValueError, AttributeError):
            raise ModelDefinitionError(f"{action} ReferentialAction not supported.")

    return action.value if action is not None else None


@overload
def ForeignKey(to: type["T"], **kwargs: Any) -> "T":  # pragma: no cover
    ...


@overload
def ForeignKey(to: ForwardRef, **kwargs: Any) -> "Model":  # pragma: no cover
    ...


def ForeignKey(  # type: ignore # noqa CFQ002
    to: Union[type["T"], "ForwardRef"],
    *,
    name: Optional[str] = None,
    unique: bool = False,
    nullable: Optional[bool] = None,
    related_name: Optional[str] = None,
    virtual: bool = False,
    onupdate: Union[ReferentialAction, str, None] = None,
    ondelete: Union[ReferentialAction, str, None] = None,
    foreign_key_name: Optional[str] = None,
    **kwargs: Any,
) -> "T":
    """
    Despite a name it's a function that returns constructed ForeignKeyField.
    This function is actually used in model declaration (as ormar.ForeignKey(ToModel)).

    Accepts number of relation setting parameters as well as all BaseField ones.

    :param to: target related ormar Model
    :type to: Model class
    :param name: name of the database field - later called alias
    :type name: str
    :param unique: parameter passed to sqlalchemy.ForeignKey, unique flag
    :type unique: bool
    :param nullable: marks field as optional/ required; defaults to optional,
        and to required for a foreign key in the primary key
    :type nullable: Optional[bool]
    :param related_name: name of reversed FK relation populated for you on to model
    :type related_name: str
    :param virtual: marks if relation is virtual.
    It is for reversed FK and auto generated FK on through model in Many2Many relations.
    :type virtual: bool
    :param onupdate: parameter passed to sqlalchemy.ForeignKey.
    How to treat child rows on update of parent (the one where FK is defined) model.
    :type onupdate: Union[ReferentialAction, str]
    :param ondelete: parameter passed to sqlalchemy.ForeignKey.
    How to treat child rows on delete of parent (the one where FK is defined) model.
    :type ondelete: Union[ReferentialAction, str]
    :param foreign_key_name: optional override for the foreign key constraint name
    generated in migrations. Useful when the auto-generated name exceeds a database
    specific identifier length limit (for example MySQL 64 chars).
    :type foreign_key_name: Optional[str]
    :param kwargs: all other args to be populated by BaseField
    :type kwargs: Any
    :return: ormar ForeignKeyField with relation to selected model
    :rtype: ForeignKeyField
    """

    onupdate = validate_referential_action(action=onupdate)
    ondelete = validate_referential_action(action=ondelete)

    owner = kwargs.pop("owner", None)
    self_reference = kwargs.pop("self_reference", False)

    orders_by = kwargs.pop("orders_by", None)
    related_orders_by = kwargs.pop("related_orders_by", None)

    skip_reverse = kwargs.pop("skip_reverse", False)
    skip_field = kwargs.pop("skip_field", False)

    primary_key = kwargs.pop("primary_key", False)
    if primary_key and nullable:
        raise ModelDefinitionError(
            "A foreign key that is part of the primary key cannot be nullable."
        )
    nullable = (not primary_key) if nullable is None else nullable
    sql_nullable = kwargs.pop("sql_nullable", None)
    sql_nullable = nullable if sql_nullable is None else sql_nullable

    index = kwargs.pop("index", False)
    to_field = kwargs.pop("to_field", None)
    columns = kwargs.pop("columns", None)
    if columns is not None and name is not None:
        raise ModelDefinitionError(
            "Pass either name= (one column) or columns= (column names by "
            "referenced column), not both."
        )
    db_constraint = kwargs.pop("db_constraint", True)
    if not db_constraint and (
        onupdate is not None or ondelete is not None or foreign_key_name is not None
    ):
        raise ModelDefinitionError(
            "ondelete/onupdate/foreign_key_name need a database constraint, they "
            "cannot be used with db_constraint=False."
        )

    validate_not_allowed_fields(kwargs)
    key_only_model = None
    if to.__class__ == ForwardRef:
        __type__ = to if not nullable else Optional[to]
        column_type = None
    else:
        validate_view_target(
            to=to,  # type: ignore
            virtual=virtual,
            db_constraint=db_constraint,
        )
        params = populate_fk_params_based_on_to_model(
            to=to,  # type: ignore
            nullable=nullable,
            virtual=virtual,
            to_field=to_field,
        )
        validate_link_columns(
            to=to,  # type: ignore
            to_field=to_field,
            columns=columns,
            name=name,
        )
        __type__ = params.annotation
        column_type = params.column_type
        key_only_model = params.key_only_model

    namespace = dict(
        __type__=__type__,
        to=to,
        to_key_only=key_only_model,
        through=None,
        alias=name,
        name=kwargs.pop("real_name", None),
        nullable=nullable,
        sql_nullable=sql_nullable,
        unique=unique,
        column_type=column_type,
        related_name=related_name,
        virtual=virtual,
        primary_key=primary_key,
        index=index,
        default=None,
        server_default=None,
        onupdate=onupdate,
        ondelete=ondelete,
        foreign_key_name=foreign_key_name,
        to_field=to_field,
        columns=columns,
        db_constraint=db_constraint,
        owner=owner,
        self_reference=self_reference,
        is_relation=True,
        orders_by=orders_by,
        related_orders_by=related_orders_by,
        skip_reverse=skip_reverse,
        skip_field=skip_field,
        **kwargs,
    )

    Field = type("ForeignKey", (ForeignKeyField, BaseField), {})
    return Field(**namespace)


@overload
def OneToOne(to: type["T"], **kwargs: Any) -> "T":  # pragma: no cover
    ...


@overload
def OneToOne(to: ForwardRef, **kwargs: Any) -> "Model":  # pragma: no cover
    ...


def OneToOne(  # type: ignore
    to: Union[type["T"], "ForwardRef"], **kwargs: Any
) -> "T":
    """
    A foreign key whose related model has at most one model pointing back at it:
    its column is unique (unless it is the primary key, which already is), and
    the reverse side holds a single model or ``None`` instead of a list. The
    default reverse name is the owner model name, without the trailing ``s``.

    Accepts the same arguments as ``ForeignKey``.

    :param to: target related ormar Model
    :type to: Model class
    :param kwargs: ``ForeignKey`` parameters
    :type kwargs: Any
    :return: ormar ForeignKeyField with a one to one relation
    :rtype: ForeignKeyField
    """
    if kwargs.get("unique") is False:
        raise ModelDefinitionError(
            "A OneToOne relation is always unique, use a ForeignKey for a "
            "non-unique relation."
        )
    if not kwargs.get("primary_key"):
        kwargs["unique"] = True
    return cast("T", ForeignKey(to=to, one_to_one=True, **kwargs))


class ForeignKeyField(BaseField):  # type: ignore[misc]
    """
    Actual class returned from ForeignKey function call and stored in model_fields.
    """

    def __init__(self, **kwargs: Any) -> None:
        if TYPE_CHECKING:  # pragma: no cover
            self.__type__: type
            self.to: type["Model"]
        self.ondelete: str = kwargs.pop("ondelete", None)
        self.onupdate: str = kwargs.pop("onupdate", None)
        self.foreign_key_name: Optional[str] = kwargs.pop("foreign_key_name", None)
        self.to_field: Union[str, list[str], tuple[str, ...], None] = kwargs.pop(
            "to_field", None
        )
        self.columns: Optional[dict[str, str]] = kwargs.pop("columns", None)
        self.db_constraint: bool = kwargs.pop("db_constraint", True)
        self.deferred_related_name_checks: list[ForeignKeyField] = []
        super().__init__(**kwargs)

    def construct_constraints(self) -> list:
        """
        Build the SQLAlchemy foreign keys of the field's column from its link,
        one per column pair, named ``foreign_key_name`` or
        ``fk_<owner table>_<target table>_<target column>_<field name>``.
        Built on every call, as SQLAlchemy binds a ForeignKey to one table and
        subclasses need their own.

        :return: SQLAlchemy foreign keys, empty until the target is resolved
        :rtype: list
        """
        if (
            self.virtual
            or not self.db_constraint
            or self.has_unresolved_forward_refs()
            or self.owner.ormar_config.view
        ):
            return []
        owner_table = self.owner.ormar_config.tablename
        target_table = self.to.ormar_config.tablename
        return [
            sqlalchemy.ForeignKey(
                column=qualified_fk_reference(
                    target=self.to, column_alias=pair.target_column
                ),
                ondelete=self.ondelete,
                onupdate=self.onupdate,
                name=self.foreign_key_name
                or f"fk_{owner_table}_{target_table}_{pair.target_column}_{self.name}",
            )
            for pair in self.link.pairs
        ]

    @property
    def kind(self) -> RelationKind:
        """
        :return: forward or reverse side of a foreign key or one-to-one relation
        :rtype: RelationKind
        """
        return FOREIGN_KEY_KINDS[(self.one_to_one, self.virtual)]

    def get_related_name(self) -> str:
        """
        Returns name to use for reverse relation.
        It's either set as `related_name` or by default it's owner model. get_name + 's'
        :return: name of the related_name or default related name.
        :rtype: str
        """
        suffix = "" if self.one_to_one else "s"
        return self.related_name or self.owner.get_name() + suffix

    def default_target_field_name(self) -> str:
        """
        Returns default target model name on through model.
        :return: name of the field
        :rtype: str
        """
        prefix = "from_" if self.self_reference else ""
        return self.through_reverse_relation_name or f"{prefix}{self.to.get_name()}"

    def default_source_field_name(self) -> str:
        """
        Returns default target model name on through model.
        :return: name of the field
        :rtype: str
        """
        prefix = "to_" if self.self_reference else ""
        return self.through_relation_name or f"{prefix}{self.owner.get_name()}"

    def get_filter_clause_target(self) -> type["Model"]:
        return self.to

    @property
    def link(self) -> RelationLink:
        """
        Columns connecting the owner's table to the table of the related model,
        built once per owner and target: a field copied to another model
        (inheritance) or re-targeted (forward refs) builds its own link.

        :return: link from the owner to the related model
        :rtype: RelationLink
        """
        cache_key = (self.owner, self.to, self.through)
        cached = self.__dict__.get("link_cache")
        if cached is not None and cached[0] == cache_key:
            return cached[1]
        link = self.build_link()
        self.__dict__["link_cache"] = (cache_key, link)
        return link

    def build_link(self) -> RelationLink:
        """
        A foreign key links its own column to the target's primary key, a
        reverse relation is the mirror of the foreign key it was created from.

        :return: link from the owner to the related model
        :rtype: RelationLink
        """
        if self.virtual:
            forward = self.to.ormar_config.model_fields[self.get_related_name()]
            return cast("ForeignKeyField", forward).link.mirrored()
        columns = referenced_columns(to=self.to, to_field=self.to_field)
        return RelationLink(
            source=self.owner,
            target=self.to,
            pairs=tuple(
                ColumnPair(
                    source_field=self.name,
                    source_column=self.local_column(
                        target_column=column, several=len(columns) > 1
                    ),
                    target_field=field,
                    target_column=column,
                )
                for column, field in columns.items()
            ),
        )

    def target_fields(self) -> tuple[str, ...]:
        """
        :return: fields of the related model the foreign key references: its
            ``to_field`` or its primary key fields
        :rtype: tuple[str, ...]
        """
        names = to_field_names(to_field=self.to_field)
        if names is not None:
            return names
        return self.to.ormar_config.pk.fields

    def local_column(self, target_column: str, several: bool) -> str:
        """
        :param target_column: referenced column of the related model's table
        :type target_column: str
        :param several: whether the foreign key references several columns
        :type several: bool
        :return: name of the owner's column storing it: from ``columns=``, the
            field's own column for a single-column key, or
            ``<field>_<referenced column>`` for keys of several columns
        :rtype: str
        """
        if self.columns is not None:
            return self.columns[target_column]
        if not several:
            return self.get_alias()
        return f"{self.name}_{target_column}"

    def get_columns(self) -> list[sqlalchemy.Column]:
        """
        :return: the owner's columns of the foreign key, one per referenced
            column (a placeholder single column until a forward reference is
            resolved)
        :rtype: list[sqlalchemy.Column]
        """
        if self.has_unresolved_forward_refs():
            return [self.get_column(self.get_alias())]
        pairs = self.link.pairs
        if len(pairs) == 1:
            return [self.get_column(pairs[0].source_column)]
        return [
            sqlalchemy.Column(
                name=pair.source_column,
                type_=column_type(
                    model=self.to, field=pair.target_field, column=pair.target_column
                ),
                nullable=self.sql_nullable,
                primary_key=self.primary_key,
                autoincrement=False,
            )
            for pair in pairs
        ]

    def column_aliases(self) -> tuple[str, ...]:
        """
        :return: the owner's column names of the foreign key
        :rtype: tuple[str, ...]
        """
        if self.virtual or self.has_unresolved_forward_refs():
            return (self.get_alias(),)
        return self.link.source_columns()

    def construct_table_constraints(self, table_name: str) -> list:
        """
        Builds the table-level items of a foreign key stored in several
        columns, which a single column cannot declare: the foreign key
        constraint itself and, when asked for, the unique constraint or index
        over its columns. A foreign key of one column declares them on its
        column instead.

        Example::

            # Team key (tenant_id, code)
            # team: Optional[Team] = ormar.ForeignKey(Team, unique=True)
            field = Album.ormar_config.model_fields["team"]
            field.construct_table_constraints(table_name="albums")
            # [ForeignKeyConstraint "fk_albums_teams_team",
            #  UniqueConstraint "uc_albums_team"], in DDL:
            # CONSTRAINT fk_albums_teams_team FOREIGN KEY(team_tenant_id,
            #   team_code) REFERENCES teams (tenant_id, code),
            # CONSTRAINT uc_albums_team UNIQUE (team_tenant_id, team_code)

        :param table_name: name of the table of the field, unused as the
            foreign key constraints are named by their own rules
        :type table_name: str
        :return: the table-level items of a foreign key of several columns:
            its ``FOREIGN KEY (a, b) REFERENCES t (x, y)``, and a composite
            unique constraint / index when the field is unique / indexed;
            empty for other fields
        :rtype: list
        """
        if (
            not self.kind.holds_columns
            or self.has_unresolved_forward_refs()
            or self.owner.ormar_config.view
        ):
            return []
        pairs = self.link.pairs
        if len(pairs) == 1:
            return []
        columns = [pair.source_column for pair in pairs]
        owner_table = self.owner.ormar_config.tablename
        target_table = self.to.ormar_config.tablename
        items: list = []
        if self.db_constraint:
            items.append(
                sqlalchemy.ForeignKeyConstraint(
                    columns=columns,
                    refcolumns=[
                        qualified_fk_reference(
                            target=self.to, column_alias=pair.target_column
                        )
                        for pair in pairs
                    ],
                    ondelete=self.ondelete,
                    onupdate=self.onupdate,
                    name=self.foreign_key_name
                    or f"fk_{owner_table}_{target_table}_{self.name}",
                )
            )
        if self.unique:
            items.append(
                sqlalchemy.UniqueConstraint(
                    *columns, name=f"uc_{owner_table}_{self.name}"
                )
            )
        if self.index:
            items.append(sqlalchemy.Index(f"ix_{owner_table}_{self.name}", *columns))
        return items

    def _evaluate_forward_ref(
        self, globalns: Any, localns: Any, is_through: bool = False
    ) -> None:
        target = "through" if is_through else "to"
        target_obj = getattr(self, target)
        if sys.version_info.minor <= 8:  # pragma: no cover
            evaluated = target_obj._evaluate(globalns, localns)
        else:  # pragma: no cover
            evaluated = target_obj._evaluate(globalns, localns, recursive_guard=set())
        setattr(self, target, evaluated)

    def evaluate_forward_ref(self, globalns: Any, localns: Any) -> None:
        """
        Evaluates the ForwardRef to actual Field based on global and local namespaces

        :param globalns: global namespace
        :type globalns: Any
        :param localns: local namespace
        :type localns: Any
        :return: None
        :rtype: None
        """
        if self.to.__class__ == ForwardRef:
            self._evaluate_forward_ref(globalns, localns)
            validate_view_target(
                to=self.to, virtual=self.virtual, db_constraint=self.db_constraint
            )
            if self.primary_key:
                # the key of the owner now leads to the resolved model
                validate_key_chain(model=self.owner)
            params = populate_fk_params_based_on_to_model(
                to=self.to,
                nullable=self.nullable,
                virtual=self.virtual,
                to_field=self.to_field,
            )
            if not self.virtual:
                validate_link_columns(
                    to=self.to,
                    to_field=self.to_field,
                    columns=self.columns,
                    name=self.db_alias,
                )
            self.__type__ = params.annotation
            self.column_type = params.column_type
            self.to_key_only = params.key_only_model

    def _extract_model_from_sequence(
        self, value: list, child: "Model", to_register: bool
    ) -> list["Model"]:
        """
        Takes a list of Models and registers them on parent.
        Registration is mutual, so children have also reference to parent.
        The keys are checked and the models built before the first one is
        registered, so a refused key leaves the relation as it was. Only dicts
        that link themselves to the parent when built (see
        ``links_when_built``) wait for their turn, to keep the order of the list.

        Used in reverse FK relations.

        Example::

            field = Album.ormar_config.model_fields["tracks"]
            field._extract_model_from_sequence(
                value=[track, {"id": "x"}], child=album, to_register=True
            )
            # pydantic ValidationError, track.album is not changed

        :param value: list of Model
        :type value: list
        :param child: child/ related Model
        :type child: Model
        :param to_register: flag if the relation should be set in RelationshipManager
        :type to_register: bool
        :return: list (if needed) registered Models
        :rtype: list["Model"]
        """
        models = [
            val
            if val.__class__ is self.to
            or self.links_when_built(value=val, parent=child)
            else self.expand_relationship(
                value=key_from_json(value=val), child=child, to_register=False
            )
            for val in value
        ]
        return [
            self.expand_relationship(  # type: ignore
                value=model, child=child, to_register=to_register, typed_key=True
            )
            for model in models
        ]

    def links_when_built(self, value: Any, parent: "Model") -> bool:
        """
        Tells if building the related model from a value already puts it in the
        relation list of ``parent``. That is true for a dict of a full model, or
        of a key with through model values, that names the parent, and for a
        dict of a full model that gets it as its required back-reference.

        Example::

            # Page.binder is a required foreign key to Binder
            field = Binder.ormar_config.model_fields["pages"]
            field.links_when_built(value={"id": 2, "name": "a"}, parent=binder)
            # True: Page(id=2, name="a", binder=binder) is built
            field.links_when_built(value={"id": 2}, parent=binder)
            # False: only the key, gives a key-only Page
            field.links_when_built(
                value={"id": 2, "name": "a", "binder": 7}, parent=binder
            )  # False: links the page to another Binder

        :param value: one item of the list given for the relation
        :type value: Any
        :param parent: model holding the relation
        :type parent: Model
        :return: whether the built model links itself to the parent
        :rtype: bool
        """
        if value.__class__ is not dict:
            return False
        given = value.get(self.get_related_name())
        if given is None:
            names_parent = self.required_back_reference is not None
        else:
            owners = given if given.__class__ is list else (given,)
            names_parent = any(
                owner is parent or (is_proxy(owner) and referent(value=owner) is parent)
                for owner in owners
            )
        return names_parent and (
            self.holds_through_values(value=value)
            or not self.is_key_only_dict(value=value)
        )

    def holds_through_values(self, value: dict) -> bool:
        """
        Tells if a dict of a related model of a many to many relation holds the
        values of the through model, so it builds a model that keeps them for
        its link also when the rest of the dict is only the key.

        Example::

            # tags = ormar.ManyToMany(Tag, through=PostTag), PostTag has sort
            field = Post.ormar_config.model_fields["tags"]
            field.holds_through_values(value={"id": 1, "posttag": {"sort": 2}})
            # True
            field.holds_through_values(value={"id": 1})  # False

        :param value: dictionary of a related Model
        :type value: dict
        :return: whether the dict holds through model values
        :rtype: bool
        """
        return self.is_multi and value.get(self.through.get_name()) is not None

    def _keep_own_relation_list(
        self, value: list, child: "Model", to_register: bool
    ) -> Any:
        """
        Keeps the relation list of ``child`` assigned back to it, as
        ``album.tracks += [track]`` does after editing the list in place; the
        list is not linked again, as a plain list edit changes only the list
        in memory. The list of another owner is refused like any other value
        that is not a model, a dict of one or a list of them.

        :param value: a relation list
        :type value: list
        :param child: model the list is assigned to
        :type child: Model
        :param to_register: flag if the relation should be set in RelationshipManager
        :type to_register: bool
        :raises RelationshipInstanceError: for the list of another owner
        :return: the list
        :rtype: Any
        """
        relation = child._orm._get(self.name)
        if relation is None or relation.related_models is not value:
            return self._construct_model_from_pk(
                value=value, child=child, to_register=to_register
            )
        child.__dict__[self.name] = value
        return value

    def _construct_model_from_dict(
        self, value: dict, child: "Model", to_register: bool
    ) -> "Model":
        """
        Takes a dictionary, creates a instance and registers it for parent.
        If dictionary holds only the referenced key fields it is a __pk_only__
        model (see ``is_key_only_dict``). Related fields may be present if they
        are None, empty, the relation back to the child (as in serialized
        responses) or the through model of a many to many relation, whose
        values the key-only model keeps for the link ``save_related()`` writes
        (``add()`` ignores them); any other related value
        makes it a full model, so nested related models are kept.
        Registration is mutual, so children have also reference to parent.

        Used in normal FK for dictionaries.

        Example::

            # tags = ormar.ManyToMany(Tag, through=PostTag), PostTag has sort
            field = Post.ormar_config.model_fields["tags"]
            post = Post(id=1, title="t")
            field._construct_model_from_dict(
                value={"id": 1}, child=post, to_register=False
            )
            # PkOnlyTag(id=1), the key-only pydantic model
            field._construct_model_from_dict(
                value={"id": 2, "posttag": {"sort": 2}}, child=post, to_register=False
            )
            # key-only Tag(id=2) holding PostTag(sort=2) for its link
            field._construct_model_from_dict(
                value={"id": 3, "name": "x"}, child=post, to_register=True
            )
            # full Tag(id=3, name="x"), now in post.tags

        :param value: dictionary of a Model
        :type value: dict
        :param child: child/ related Model
        :type child: Model
        :param to_register: flag if the relation should be set in RelationshipManager
        :type to_register: bool
        :return: (if needed) registered Model
        :rtype: Model
        """
        key_only = self.is_key_only_dict(value=value)
        holds_through = False
        key_only_model = None
        if key_only:
            key_only_model = self.typed_key_only(value=value)
            value = {**value, **vars(key_only_model)}
            # the through values ride on the related model to its link
            holds_through = self.holds_through_values(value=value)
            if holds_through:
                key_only_model = None
            elif not to_register:
                return cast("Model", key_only_model)
        model = self.model_of_dict(value=value, parent=child, key_only=key_only)
        if to_register:
            self.register_relation(model=model, child=child)
        if key_only_model is not None:
            return cast("Model", key_only_model)
        return model

    def _construct_models_from_pickled(
        self, value: PickledRelation, child: "Model", to_register: bool
    ) -> Union["Model", list["Model"]]:
        """
        Rebuilds the related models of an unpickled model from their dumps, each
        with the load state and the left out foreign keys pickled next to it.

        Example::

            # author.books of a pickled author, read without "year"
            books = PickledRelation(value=[{"id": 1, "title": "a", "year": None}])
            books.states = (frozenset({"year"}), None)
            field._construct_models_from_pickled(
                value=books, child=author, to_register=True
            )
            # -> [Book(id=1, title="a")] in author.books, "year" is not loaded

        :param value: dumps of the related models
        :type value: PickledRelation
        :param child: model holding the relation
        :type child: Model
        :param to_register: flag if the relation should be set in RelationshipManager
        :type to_register: bool
        :return: the related model, or the list of them
        :rtype: Union[Model, list[Model]]
        """
        models = []
        plain_name = self.plain_field_name()
        restores_dumps = self.to.dumps_raw_values()
        # models read by one query mostly share one state
        previous_state, refused, is_key_only = None, frozenset[str](), False
        for index, dump in enumerate(value):
            state = value.state(index=index)
            left_out = (
                value.left_out_keys(index=index, target=self.to)
                if value.left_out
                else None
            )
            if state is not previous_state:
                previous_state = state
                refused = self.to._refused_unloaded(state=state)
                is_key_only = isinstance(state, tuple) and state[0] is None
            model = None
            # the dump of a full model has all its fields, checked first as cheap
            if is_key_only or (
                plain_name not in dump
                and self.is_pickled_key_only(dump=dump, state=state, left_out=left_out)
            ):
                model = self.to._construct_key_only_from_pickled(
                    values=self.with_left_out_key(dump=dump, left_out=left_out),
                    state=state,
                    left_out=left_out,
                )
            elif self.required_back_reference is not None:
                dump = self.with_required_back_reference(value=dump, parent=child)
            if model is None and restores_dumps and not refused:
                model = self.to._construct_from_raw_dump(
                    values=dump, state=state, left_out=left_out
                )
            if model is None:
                model = self.to._construct_validated_from_pickled(
                    values=dump, state=state, left_out=left_out, refused=refused
                )
            if to_register:
                self.register_relation(model=model, child=child)
            models.append(model)
        return models if value.is_many else models[0]

    def is_pickled_key_only(
        self, dump: dict, state: Any, left_out: Optional[dict[str, ParentKey]]
    ) -> bool:
        """
        Tells if a pickled related model whose dump lacks ``plain_field_name()``
        was key-only and its load state does not say so. For a model with no
        field besides its key the dumps of both look the same, then only a full
        model has a state (ormar 0.32 pickled no difference).

        Example::

            field = Track.ormar_config.model_fields["album"]
            field.is_pickled_key_only(dump={"id": 1}, state=None, left_out=None)
            # -> True

            # Note has only an id and foreign keys, this one was loaded in full
            field = Book.ormar_config.model_fields["notes"]
            field.is_pickled_key_only(
                dump={"id": 1}, state=(frozenset(), None), left_out=None
            )
            # -> False

        :param dump: dump of the related model
        :type dump: dict
        :param state: its pickled load state
        :type state: Any
        :param left_out: foreign keys its dump left out
        :type left_out: Optional[dict[str, ParentKey]]
        :return: whether a key-only model has to be built
        :rtype: bool
        """
        if self.is_through:
            return False
        is_full_state = isinstance(state, tuple) and state[0] is not None
        if is_full_state and self.plain_field_name() is None:
            return False
        return self.is_key_only_dict(
            value=self.with_left_out_key(dump=dump, left_out=left_out)
        )

    def with_left_out_key(
        self, dump: dict, left_out: Optional[dict[str, ParentKey]]
    ) -> dict:
        """
        Adds the foreign keys of the primary key that the dump of a key-only
        model left out. The passed dump is not modified.

        Example::

            # the key of Vote is (author -> Author, number)
            field.with_left_out_key(
                dump={"number": 1},
                left_out={"author": ParentKey(field=author, value=2)},
            )
            # -> {"number": 1, "author": 2}

        :param dump: dump of the related model
        :type dump: dict
        :param left_out: foreign keys its dump left out
        :type left_out: Optional[dict[str, ParentKey]]
        :return: the dump, or its copy with the keys
        :rtype: dict
        """
        if not left_out:
            return dump
        keys = {
            name: left_out[name].value
            for name in self.target_field_set() & left_out.keys()
            if left_out[name].value is not UNREAD_KEY
        }
        return {**dump, **keys}

    def check_key_dict(self, value: dict) -> None:
        """
        Raises ``QueryDefinitionError`` when a dict with the related model's
        composite key gives its columns conflicting values or too few values.
        Two key fields that share a column must give it the same value, and a
        key field stored in two columns needs a value for each of them.

        Example::

            # Shift.membership is a foreign key to Membership, whose key is
            # (tenant_id, member, team). member is a foreign key to Member
            # stored in two columns, tenant_id and member_login, so tenant_id
            # is set both by the tenant_id field and by member.
            field = Shift.ormar_config.model_fields["membership"]
            field.check_key_dict(
                value={"tenant_id": 1, "member": (1, "alice"), "team": 2}
            )  # None: both give tenant_id the value 1
            field.check_key_dict(
                value={"tenant_id": 1, "member": (2, "alice"), "team": 2}
            )
            # QueryDefinitionError: tenant_id gets 1 from the field and 2 from
            # member ("Membership primary key column tenant_id gets 1 and 2
            # in {...}; give one value per column")
            field.check_key_dict(
                value={"tenant_id": 1, "member": (1,), "team": 2}
            )  # QueryDefinitionError: no value for member_login
            field.check_key_dict(
                value={"tenant_id": 1, "member": "alice", "team": 2}
            )  # QueryDefinitionError: one value for two columns

        :param value: dict holding only the key of the related model
        :type value: dict
        :raises QueryDefinitionError: if two key fields give a shared column
            different values, or a key field has fewer values than columns
        """
        if self._key_dict_shape_matters():
            key = cast("CompositeKey", self.to.ormar_config.pk)
            key.check_field_values(
                value={field: value.get(field) for field in key.fields}
            )

    def _key_dict_shape_matters(self) -> bool:
        """
        Tells if ``check_key_dict()`` has anything to check. That is true only
        for a relation to the whole key of the related model, where the key
        has several fields and at least one field is stored in several columns.

        Example::

            Shift.ormar_config.model_fields["membership"]._key_dict_shape_matters()
            # True: member is stored in tenant_id and member_login
            Widget.ormar_config.model_fields["settings"]._key_dict_shape_matters()
            # False: the key of Settings is the one field profile

        :return: True if ``check_key_dict()`` has a shape to check
        :rtype: bool
        """
        key = self.to.ormar_config.pk
        return (
            len(key.fields) > 1
            and not key.layout().simple
            and self.target_field_set() == frozenset(key.fields)
        )

    def typed_key_only(self, value: dict) -> BaseModel:
        """
        Checks the key of a dict holding only the key of the related model and
        converts its values to the types of the key fields. A model given as a
        part of the key stays that model.

        Example::

            # Shift.membership -> Membership, whose key is tenant_id, member
            # (a foreign key to Member, whose key is tenant_id, login) and team
            field = Shift.ormar_config.model_fields["membership"]
            field.typed_key_only(
                value={"tenant_id": "1", "member": ("1", "alice"), "team": "2"}
            )
            # -> PkOnlyMembership(tenant_id=1, member=(1, "alice"), team=2)

            field.typed_key_only(
                value={"tenant_id": "x", "member": (1, "alice"), "team": 2}
            )
            # pydantic ValidationError: tenant_id is not an integer

            field.typed_key_only(
                value={"tenant_id": 1, "member": (3, "alice"), "team": 2}
            )
            # QueryDefinitionError: tenant_id gets 1 and 3 (see check_key_dict)

        :param value: dict holding only the key (see ``is_key_only_dict``)
        :type value: dict
        :raises ValidationError: if a value does not fit the type of its field
        :raises QueryDefinitionError: if the values don't match the key's columns
        :return: key-only pydantic model of the relation with the converted key
        :rtype: BaseModel
        """
        if self.to.ormar_config.pk.layout().simple:
            # one column per field: no part is a key of several columns
            keys = self.with_relation_keys(value=value)
            return cast(BaseModel, self.to_key_only(**keys))
        value = self.with_column_keys(value=value)
        keys = self.with_relation_keys(value=value)
        # validated first, so a value of the wrong type is a ValidationError
        # and not a mismatch of the key
        key_only = self.to_key_only(**keys)
        self.check_key_dict(value=value)
        model_fields = self.to.ormar_config.model_fields
        for name, part in vars(key_only).items():
            if isinstance(part, tuple):
                relation = cast("ForeignKeyField", model_fields[name])
                setattr(key_only, name, relation.typed_key(value=part))
        return cast(BaseModel, key_only)

    def typed_key(self, value: Any) -> Any:
        """
        Converts the values of a key of several columns given by a user to the
        types of the columns. A key given with one item per key field (see
        ``CompositeKey.is_field_tuple``) becomes one with a value per column.
        Keys of one column are returned as given, ``checked_key`` converts them.
        Keys read from the database don't go through here.

        Example::

            # Shift.membership -> Membership, whose key is tenant_id, member
            # (a foreign key to Member, whose key is tenant_id, login) and team
            field = Shift.ormar_config.model_fields["membership"]
            field.typed_key(value=("1", "alice", "2"))  # (1, "alice", 2)
            field.typed_key(value=("1", ("1", "alice"), "2"))  # (1, "alice", 2)
            field.typed_key(value=("x", "alice", 2))
            # pydantic ValidationError: tenant_id is not an integer

        :param value: key of the related model
        :type value: Any
        :raises RelationshipInstanceError: for a tuple given for a key of one column
        :raises QueryDefinitionError: if the key has a wrong number of values
        :raises ValidationError: if a value does not fit the type of its column
        :return: the key with the values converted
        :rtype: Any
        """
        if not isinstance(value, tuple):
            return value
        types = self.key_types()
        if types.fit(key=value):
            return value
        value = self.checked_key(value=value)
        names = to_field_names(to_field=self.to_field)
        return types.convert(
            key=self.to.ormar_config.pk.flat_parts(value=value)
            if names is None
            else key_parts(value=value, size=len(names))
        )

    def key_types(self) -> KeyTypes:
        """
        Gives the types of the columns a key of the related model fills, built
        once per target, like ``target_field_set``.

        Example::

            # Line.order -> Order, whose key is tenant_id (integer), code (string)
            Line.ormar_config.model_fields["order"].key_types()
            # KeyTypes("OrderKey", ("tenant_id", "code"), (int, str))

        :return: columns of the key and their python types
        :rtype: KeyTypes
        """
        cached = self.__dict__.get("key_types_cache")
        if cached is not None and cached[0] is self.to:
            return cached[1]
        columns = self.flat_columns()
        types = KeyTypes(
            name=f"{self.to.__name__}Key",
            columns=columns,
            types=tuple(
                column_python_type(model=self.to, column=column) for column in columns
            ),
        )
        self.__dict__["key_types_cache"] = (self.to, types)
        return types

    def model_of_dict(self, value: dict, parent: "Model", key_only: bool) -> "Model":
        """
        Makes the related model from a dict. With ``key_only=True`` (the dict
        holds only the key, already converted by ``typed_key_only``) it gives a
        model with just that key. Otherwise it gives a full model validated from the
        dict. When the related model requires the relation back to ``parent``
        (for example because it is part of its key), ``parent`` is filled in
        if the dict does not give it.

        Example::

            # Membership's key is (tenant_id, member, team), and team is the
            # foreign key back to Team
            field = Team.ormar_config.model_fields["memberships"]
            team = Team(id=2)

            field.model_of_dict(
                value={"tenant_id": 1, "member": (1, "alice"), "team": 2},
                parent=team,
                key_only=True,
            )
            # -> Membership with only the key (1, "alice", 2)

            field.model_of_dict(
                value={"tenant_id": 1, "member": (1, "alice")},
                parent=team,
                key_only=False,
            )
            # -> full Membership with team=team, now listed in team.memberships

        :param value: values of the related model
        :type value: dict
        :param parent: model holding the relation
        :type parent: Model
        :param key_only: whether the dict holds only the key (``is_key_only_dict``)
        :type key_only: bool
        :return: the related model
        :rtype: Model
        """
        if key_only:
            return cast(
                "Model",
                self.to._internal_construct(_pk_only=True, _excluded=None, **value),
            )
        return self.to(**self.with_required_back_reference(value=value, parent=parent))

    def with_relation_keys(self, value: dict) -> dict:
        """
        Replaces the dicts of a key-only dict that give key fields which are
        relations by the keys they hold, so the related models of the key are
        built key-only as well. The passed dictionary is not modified.

        Example::

            # Widget.settings -> Settings, whose key is profile -> Profile,
            # whose key is member -> Member(tenant_id, login)
            field = Widget.ormar_config.model_fields["settings"]
            field.with_relation_keys(
                value={"profile": {"member": {"tenant_id": 1, "login": "a"}}}
            )
            # {"profile": (1, "a")}
            field.with_relation_keys(value={"profile": (1, "a")})
            # the same dict, nothing to replace

        :param value: dict holding only the key of the related model
        :type value: dict
        :return: the dictionary, or its copy with the keys
        :rtype: dict
        """
        model_fields = self.to.ormar_config.model_fields
        relation_keys = {
            field: key_value(
                parts=tuple(
                    cast("ForeignKeyField", model_fields[field])
                    .link.values_for(related=value[field])
                    .values()
                )
            )
            for field in self.target_field_set()
            if value[field].__class__ is dict
        }
        return {**value, **relation_keys} if relation_keys else value

    def with_column_keys(self, value: dict) -> dict:
        """
        Replaces the parts of a key-only dict that are keys given with one item
        per field (see ``CompositeKey.is_field_tuple``) by keys with one item
        per column. The passed dictionary is not modified.

        Example::

            # Scan.badge -> Badge, whose key is membership -> Membership, whose
            # key is tenant_id, member (two columns) and team
            field = Scan.ormar_config.model_fields["badge"]
            field.with_column_keys(value={"membership": (1, (1, "alice"), 2)})
            # {"membership": (1, "alice", 2)}
            field.with_column_keys(value={"membership": (1, "alice", 2)})
            # the same dict, nothing to replace

        :param value: dict holding only the key of the related model
        :type value: dict
        :return: the dictionary, or its copy with the replaced keys
        :rtype: dict
        """
        model_fields = self.to.ormar_config.model_fields
        by_column = {}
        for name in self.target_field_set():
            part = value[name]
            field = model_fields[name]
            if not (isinstance(part, (tuple, list)) and field.is_relation):
                continue
            link = cast("ForeignKeyField", field).link
            key = link.target.ormar_config.pk
            if link.targets_key and cast("CompositeKey", key).is_field_tuple(
                value=part
            ):
                by_column[name] = key.flat_parts(value=part)
        return {**value, **by_column} if by_column else value

    def with_required_back_reference(self, value: dict, parent: "Model") -> dict:
        """
        Adds the parent under the back-reference of a reverse relation when the
        related model requires it and the dictionary lacks it (or holds None),
        e.g. a foreign key that is part of the related model's primary key.
        Serialized reverse relations omit the back-reference, so the related
        model could not be validated without it. Called for dicts that are not
        key-only. The passed dictionary is not modified.

        :param value: dictionary of a related Model
        :type value: dict
        :param parent: model that holds this reverse relation
        :type parent: Model
        :return: the dictionary, or its copy with the parent added
        :rtype: dict
        """
        back_reference = self.required_back_reference
        if back_reference is None or value.get(back_reference) is not None:
            return value
        return {**value, back_reference: parent}

    def target_field_set(self) -> frozenset[str]:
        """
        Fields of the related model the foreign key references, as a set built
        once per target (a re-targeted field builds its own).

        :return: set of the referenced field names
        :rtype: frozenset[str]
        """
        cached = self.__dict__.get("target_field_set_cache")
        if cached is not None and cached[0] is self.to:
            return cached[1]
        target_fields = frozenset(self.target_fields())
        self.__dict__["target_field_set_cache"] = (self.to, target_fields)
        return target_fields

    def other_relation_names(self) -> frozenset[str]:
        """
        Relations of the related model a dict holding only its key may name
        besides the key: those that are not key fields, and the through model
        of a many to many relation. Built once per target, like
        ``target_field_set``. Used by ``is_key_only_dict``.

        Example::

            # tags = ormar.ManyToMany(Tag, through=PostTag)
            Post.ormar_config.model_fields["tags"].other_relation_names()
            # frozenset({"posts", "posttag"})
            # settings = ormar.ForeignKey(Settings, related_name="widgets")
            Widget.ormar_config.model_fields["settings"].other_relation_names()
            # frozenset({"widgets"})

        :return: names of the relations
        :rtype: frozenset[str]
        """
        cached = self.__dict__.get("other_relation_names_cache")
        if cached is not None and cached[0] is self.to:
            return cached[1]
        names = set(self.to.extract_related_names()) - self.target_field_set()
        if self.is_multi:
            names.add(self.through.get_name())
        other_names = frozenset(names)
        self.__dict__["other_relation_names_cache"] = (self.to, other_names)
        return other_names

    def plain_field_name(self) -> Optional[str]:
        """
        Gives a field of the related model that is neither a referenced key field
        nor a relation: the dump of a full model has it, of a key-only model
        does not. With no such field both dumps look the same.

        Example::

            Track.ormar_config.model_fields["album"].plain_field_name()
            # -> "name", Album has the fields id and name

        :return: name of the field, None when there is none; cached per target
        :rtype: Optional[str]
        """
        cached = self.__dict__.get("plain_field_name_cache")
        if cached is not None and cached[0] is self.to:
            return cached[1]
        names = self.target_field_set() | self.to.extract_related_names()
        plain_name = next(
            (name for name in self.to.model_fields if name not in names), None
        )
        self.__dict__["plain_field_name_cache"] = (self.to, plain_name)
        return plain_name

    def is_key_only_dict(self, value: dict) -> bool:
        """
        Checks if a dict of a related model holds only the referenced key fields
        (all set, a key field that is a relation by its key, a model or a dict
        holding only its key), with other relations empty or only the relation
        back to the owner or the through model of a many to many relation. Such
        a dict builds a key-only model without validation.

        Example::

            tags = Post.ormar_config.model_fields["tags"]
            tags.is_key_only_dict(value={"id": 1})  # True
            tags.is_key_only_dict(value={"id": 1, "posttag": {"sort": 2}})  # True
            tags.is_key_only_dict(value={"id": 1, "posts": []})  # True
            tags.is_key_only_dict(value={"id": 1, "name": "a"})  # False

            settings = Widget.ormar_config.model_fields["settings"]
            member = {"tenant_id": 1, "login": "a"}
            settings.is_key_only_dict(value={"profile": {"member": member}})  # True
            settings.is_key_only_dict(
                value={"profile": {"member": member, "bio": "x"}}
            )  # False, builds a full Settings

        :param value: dictionary of a related Model
        :type value: dict
        :return: whether the dict builds a key-only model
        :rtype: bool
        """
        if self.is_through:
            return False
        target_fields = self.target_field_set()
        other_relations = self.other_relation_names()
        if value.keys() - other_relations != target_fields:
            return False
        target_model_fields = self.to.ormar_config.model_fields
        for field in target_fields:
            part = value[field]
            if part is None or (
                part.__class__ is dict
                and target_model_fields[field].is_relation
                and not cast(
                    "ForeignKeyField", target_model_fields[field]
                ).is_key_only_dict(value=part)
            ):
                return False
        back_reference = self.get_related_name()
        through_name = self.through.get_name() if self.is_multi else None
        for name in value.keys() & other_relations:
            nested = value[name]
            if (
                name not in (back_reference, through_name)
                and nested is not None
                and nested != []
            ):
                return False
        return True

    def lacks_back_reference(self, value: Any) -> bool:
        """
        Checks if a value of this reverse relation, whose related model requires
        its parent (``required_back_reference`` is set), holds a dict that does
        not name the parent (the key is missing or None) and is not a key-only
        dict. Such children can only be built once the parent is validated.

        :param value: value passed for the relation: a dict, a model or a list
        :type value: Any
        :return: whether a dict in the value lacks the required back-reference
        :rtype: bool
        """
        back_reference = cast(str, self.required_back_reference)
        items = value if isinstance(value, list) else (value,)
        return any(
            isinstance(item, dict)
            and item.get(back_reference) is None
            and not self.is_key_only_dict(value=item)
            for item in items
        )

    def _construct_model_from_pk(
        self,
        value: Any,
        child: "Model",
        to_register: bool,
        typed_key: bool = False,
    ) -> "Model":
        """
        Takes a pk value, creates a dummy instance and registers it for parent.
        Registration is mutual, so children have also reference to parent.

        Used in normal FK for dictionaries.

        :param value: value of a related pk / fk column
        :type value: Any
        :param child: child/ related Model
        :type child: Model
        :param to_register: flag if the relation should be set in RelationshipManager
        :type to_register: bool
        :param typed_key: whether the key was converted before or comes from the
            database, so it is taken as it is (see ``typed_key``)
        :type typed_key: bool
        :return: (if needed) registered Model
        :rtype: Model
        """
        key = value if typed_key else self.typed_key(value=value)
        model = self.construct_key_only_model(value=key)
        if to_register:
            self.register_relation(model=model, child=child)
        return model

    def related_model_of(self, value: Any, parent: "Model") -> "Model":
        """
        Turns one value given for the relation into the related model without
        registering it, as the relation helpers ``add()`` and ``remove()`` take
        it: a model of the related class as it is, a dict as the related model
        built from it (a dict holding only the key gives a key-only model), and
        a key, a composite key tuple or the key-only model of the field as the
        key-only model. Through model values a many to many dict holds stay on
        the model, ``add()`` takes them as its keyword arguments only.

        Example::

            categories = Post.ormar_config.model_fields["categories"]
            categories.related_model_of(value={"id": 1}, parent=post)
            # key-only Category(id=1)
            categories.related_model_of(value={"id": 1, "name": "a"}, parent=post)
            # Category(id=1, name="a")
            categories.related_model_of(value=1, parent=post)  # key-only Category(id=1)
            categories.related_model_of(value=album, parent=post)
            # raises RelationshipInstanceError

        :param value: model, dict, key or key-only model of the related model
        :type value: Any
        :param parent: model holding the relation
        :type parent: Model
        :raises RelationshipInstanceError: for a model of another class or a key
            of another type
        :raises ValidationError: if a value of a key of several columns, or of a
            key dict, does not fit its type
        :raises QueryDefinitionError: for a composite key dict giving its columns
            conflicting values or too few values (see ``check_key_dict``)
        :return: the related model
        :rtype: Model
        """
        if isinstance(value, self.to):
            return value
        if isinstance(value, ormar.Model):
            raise RelationshipInstanceError(
                f"Relationship error - {parent.get_name()}.{self.name} relates "
                f"{self.to.__name__} models, got {value.__class__.__name__}."
            )
        if isinstance(value, dict):
            key_only = self.is_key_only_dict(value=value)
            if key_only:
                value = {**value, **vars(self.typed_key_only(value=value))}
            return self.model_of_dict(value=value, parent=parent, key_only=key_only)
        return self.construct_key_only_model(value=self.typed_key(value=value))

    def construct_key_only_model(self, value: Any) -> "Model":
        """
        Takes a key value and creates an instance of the related model with
        only the key populated, without registering it on any side. The values
        of a key of several columns are taken as they are (see ``typed_key``).

        :param value: value of a related pk / fk column
        :type value: Any
        :raises RelationshipInstanceError: if value does not match the pk type
        :return: related model with only pk set
        :rtype: Model
        """
        if isinstance(value, self.to_key_only):
            values = {field: getattr(value, field) for field in self.target_fields()}
        else:
            values = self.target_values(value=self.checked_key(value=value))
        return key_only_instance(target=self.to, values=values)

    def checked_key(self, value: Any) -> Any:
        """
        Checks that a raw key matches the type of the referenced field(s). A key
        of one column given as another type is converted as pydantic does it.

        Example::

            # Track.album -> Album, whose key is an integer
            Track.ormar_config.model_fields["album"].checked_key(value="1")
            # -> 1

        :param value: value of a related pk / fk column
        :type value: Any
        :raises RelationshipInstanceError: if value does not match the pk type
        :return: the key in the type of the referenced field
        :rtype: Any
        """
        value_type = self.target_value_type()
        if isinstance(value, value_type):
            return value
        refused = RelationshipInstanceError(
            f"Relationship error - ForeignKey {self.to.__name__} "
            f"is of type {value_type} "
            f"while {type(value)} passed as a parameter."
        )
        # a string for a bytes key may be base64 or plain text
        if value_type in (tuple, bytes):
            raise refused
        try:
            return self.key_types().convert_single(value=value)
        except ValidationError as error:
            raise refused from error

    def value_to_validate(
        self, value: Any, child: Union["Model", "NewBaseModel"]
    ) -> Any:
        """
        Turns a value passed for the relation into the one pydantic validates
        before the relation is registered. A key of the related model is
        validated as the key itself (each key of a list for a relation to many
        models), so the related model and its validators are not involved;
        registration builds the key-only related models afterwards. Models,
        dicts and relation lists are expanded into related models (a dict
        holding only the key into the key-only model of the field).

        :param value: value passed for the relation
        :type value: Any
        :param child: model the relation is set on
        :type child: Union[Model, NewBaseModel]
        :raises RelationshipInstanceError: if a key does not match the pk type
        :return: value to validate
        :rtype: Any
        """
        if value.__class__ is list and self.kind.many:
            return [self.item_to_validate(value=item, child=child) for item in value]
        return self.item_to_validate(value=value, child=child)

    def item_to_validate(
        self, value: Any, child: Union["Model", "NewBaseModel"]
    ) -> Any:
        """
        The value pydantic validates for one related model (see
        ``value_to_validate``): the checked key for a key, converted unless
        ``child`` is a key-only model being built from a key, and the expanded
        value otherwise.

        :param value: a related model as passed: a key, a dict, a model or
            a relation list
        :type value: Any
        :param child: model the relation is set on
        :type child: Union[Model, NewBaseModel]
        :raises RelationshipInstanceError: if a key does not match the pk type
        :return: value to validate
        :rtype: Any
        """
        value_class = value.__class__
        if (
            value is None
            or value_class is self.to
            or value_class is dict
            or value_class is PickledRelation
            or value_class is self.to_key_only
            or value_class.__name__ == "RelationProxy"
        ):
            return self.expand_relationship(value=value, child=child, to_register=False)
        key = key_from_json(value=value)
        if not child.__pk_only__:
            key = self.typed_key(value=key)
        return self.checked_key(value=key)

    def target_value_of(self, related: Any) -> Any:
        """
        :param related: related model, its key-only model, a dict of its
            fields or a raw value
        :type related: Any
        :return: the value this foreign key stores for it, ``None`` when the
            related model lacks it
        :rtype: Any
        """
        return self.link.values_for(related=related)[self.name]

    def target_field(self) -> BaseField:
        """
        :return: the field of the related model this foreign key, stored in one
            column, references: its ``to_field`` or its primary key
        :rtype: BaseField
        """
        return self.to.ormar_config.model_fields[self.target_fields()[0]]

    def filter_value(self, value: Any) -> Any:
        """
        Convert a value a filter compares the relation with into the value the
        foreign key stores: a model is replaced by the key it is referenced by,
        another value is converted like a value of the referenced field.

        Example::

            # Author.country = ormar.ForeignKey(Country, to_field="iso")
            country = Author.ormar_config.model_fields["country"]
            country.filter_value(value=Country(id=5, iso="PL"))  # -> "PL"
            country.filter_value(value="DE")  # -> "DE"

        :param value: compared value
        :type value: Any
        :return: value to bind
        :rtype: Any
        """
        if isinstance(value, ormar.Model):
            return self.target_value_of(related=value)
        return self.target_field().filter_value(value=value)

    def converted_values(self, values: list, value_types: set[type]) -> list:
        """
        Convert the values of a list, one without models like values of the
        referenced field.

        Example::

            # Book.author = ormar.ForeignKey(Author)
            author = Book.ormar_config.model_fields["author"]
            author.converted_values(values=[1, 2], value_types={int})
            # -> the same list
            author.converted_values(values=[Author(id=1), 2], value_types={Author, int})
            # -> [1, 2]

        :param values: compared values
        :type values: list
        :param value_types: types of the values
        :type value_types: set[type]
        :return: values to bind
        :rtype: list
        """
        if any(map(is_model_type, value_types)):
            return super().converted_values(values=values, value_types=value_types)
        return self.target_field().converted_values(
            values=values, value_types=value_types
        )

    def parent_key(self, parent: Any) -> Any:
        """
        The value this foreign key stores for ``parent``, kept by a child that
        refers to its parent weakly, so it can restore a key-only parent once
        the parent is gone (see ``Relation.get``)::

            Book.author, Author(id=4) -> 4
            City.country (to_field="iso"), Country(iso="PL") -> "PL"
            Line.order, Order(tenant_id=1, number=7) -> (1, 7)

        :param parent: related model, or a weak proxy to one
        :type parent: Any
        :return: the value, ``None`` while the parent lacks (part of) it
        :rtype: Any
        """
        # built once per target, as this runs for every child registered
        # under its parent
        cached = self.__dict__.get("parent_key_cache")
        if cached is None or cached[0] is not self.to:
            cached = (self.to, self.parent_key_reader())
            self.__dict__["parent_key_cache"] = cached
        return cached[1](parent)

    def parent_key_reader(self) -> Callable[[Any], Any]:
        """
        Build the reader of ``parent_key``: a plain field referenced alone is
        read from the parent's ``__dict__``, a primary key of several columns or
        holding a foreign key as ``pk`` reads it, other keys through the link
        seen from the parent.

        :return: callable reading the key of a parent
        :rtype: Callable[[Any], Any]
        """
        from_parent = self.link.mirrored()
        pairs = from_parent.pairs
        target_field = pairs[0].source_field
        if (
            len(pairs) == 1
            and not self.to.ormar_config.model_fields[target_field].is_relation
            and len(self.to.get_field_names_of_column(column=pairs[0].source_column))
            == 1
        ):

            def read_field(parent: Any) -> Any:
                return parent.__dict__.get(target_field)

            return read_field

        def read_link(parent: Any) -> Any:
            key = from_parent.key_of(model=parent)
            if type(key) is tuple and None in key:
                return None
            return key

        primary_key = self.to.ormar_config.pk
        if from_parent.source_columns() != primary_key.column_aliases():
            return read_link

        def read_primary_key(parent: Any) -> Any:
            key = primary_key.value(instance=parent)
            # a key field not set may share its column with a foreign key
            # outside the key, which holds the value
            return read_link(parent) if key is None else key

        return read_primary_key

    def flat_fields(self) -> tuple[str, ...]:
        """
        :return: fields of a related model that represent it in flattened
            output: the referenced fields of a foreign key, the primary key
            of a reverse or many-to-many relation
        :rtype: tuple[str, ...]
        """
        if not self.kind.holds_columns:
            return self.to.ormar_config.pk.fields
        return self.target_fields()

    def flat_value(self, related: "Model") -> Any:
        """
        Represent a related model in flattened output (``flatten_fields``)::

            Track.album -> 4
            Address.country (to_field="iso_code") -> "PL"
            OrderLine.order (two columns) -> {"tenant_id": 1, "number": 7}
            Shift.membership -> {"tenant_id": 1, "member": {...}, "team": {...}}

        A referenced field that is itself a relation (a key holding a foreign
        key) is represented by its own flattened value.

        :param related: related model
        :type related: Model
        :return: the referenced value, a dict of them for several fields
        :rtype: Any
        """
        return self.flat_from_columns(
            values={
                column: column_value(model=self.to, data=related, column=column)
                for column in self.flat_columns()
            }
        )

    def flat_columns(self) -> tuple[str, ...]:
        """
        :return: columns of the related model holding ``flat_fields``
        :rtype: tuple[str, ...]
        """
        if not self.kind.holds_columns:
            return self.to.ormar_config.pk.column_aliases()
        return self.link.target_columns()

    def flat_from_columns(self, values: dict[str, Any]) -> Any:
        """
        Build the flattened representation of a related model (see
        ``flat_value``) out of the values of its ``flat_columns``.

        :param values: values of the related model's columns by column name
        :type values: dict[str, Any]
        :return: the referenced value, a dict of them for several fields
        :rtype: Any
        """
        fields = self.flat_fields()
        flat = {
            field: flat_field_from_columns(model=self.to, field=field, values=values)
            for field in fields
        }
        return flat[fields[0]] if len(fields) == 1 else flat

    def flat_value_type(self) -> Any:
        """
        :return: python type of a flattened related model (see ``flat_value``)
        :rtype: Any
        """
        fields = self.flat_fields()
        if len(fields) > 1:
            return key_dict_type(target=self.to, fields=fields)
        return flat_field_type(model=self.to, field=fields[0])

    def target_value_type(self) -> Any:
        """
        Gives the python type of a raw value of the relation: the type of the
        ``to_field`` field, or of the related model's key. A relation still
        pointing at a forward reference has no such type yet, e.g. the key of
        a model whose primary key is that relation, read by a foreign key to
        it declared before the reference resolves.

        Example::

            Track.ormar_config.model_fields["album"].target_value_type()  # int
            Sticker.ormar_config.model_fields["label"].target_value_type()  # str


            class Badge(ormar.Model):
                ...
                holder = ormar.ForeignKey(ForwardRef("Holder"), primary_key=True)


            class Award(ormar.Model):
                ...
                badge = ormar.ForeignKey(Badge)


            # ModelDefinitionError: The foreign key holder of Badge leads to
            # Holder, which is not resolved yet, so the key of Badge is not
            # known. Declare Holder and call Badge.update_forward_refs() ...

        :raises ModelDefinitionError: if the relation points at a forward
            reference not resolved yet
        :return: python type of a raw value of the relation: the ``to_field``
            type or the related model's key type
        :rtype: Any
        """
        if self.has_unresolved_forward_refs():
            owner = self.owner.__name__
            target = self.to.__forward_arg__
            raise ModelDefinitionError(
                f"The foreign key {self.name} of {owner} leads to {target}, which "
                f"is not resolved yet, so the key of {owner} is not known. "
                f"Declare {target} and call {owner}.update_forward_refs() before "
                f"a foreign key references {owner}; primary keys referencing each "
                "other can't be resolved."
            )
        names = to_field_names(to_field=self.to_field)
        if names is None:
            return self.to.ormar_config.pk.python_type()
        if len(names) == 1:
            return self.to.ormar_config.model_fields[names[0]].__type__
        return tuple

    def target_values(self, value: Any) -> dict[str, Any]:
        """
        :param value: raw value of the relation
        :type value: Any
        :return: the value split into the referenced fields of the related model
        :rtype: dict[str, Any]
        """
        names = to_field_names(to_field=self.to_field)
        if names is None:
            return self.to.ormar_config.pk.to_dict(value=value)
        return dict(zip(names, key_parts(value=value, size=len(names))))

    def register_relation(self, model: "Model", child: "Model") -> None:
        """
        Registers relation between parent and child in relation manager.
        Relation manager is kep on each model (different instance).

        Used in Metaclass and sometimes some relations are missing
        (i.e. cloned Models in fastapi might miss one).

        :param model: parent model (with relation definition)
        :type model: Model class
        :param child: child model
        :type child: Model class
        """
        model._orm.add(parent=model, child=child, field=self)

    def has_unresolved_forward_refs(self) -> bool:
        """
        Verifies if the filed has any ForwardRefs that require updating before the
        model can be used.

        :return: result of the check
        :rtype: bool
        """
        return self.to.__class__ == ForwardRef

    @cached_property
    def links_primary_key(self) -> bool:
        """
        Tells if the foreign key of the relation is part of the primary key of
        the model storing it, seen from both sides. Computed once per field, as
        every registered relation reads it.

        Example::

            # Ledger key: (user -> User, year), Ledger.editor is a plain foreign key
            Ledger.ormar_config.model_fields["user"].links_primary_key
            # -> True

            User.ormar_config.model_fields["ledgers"].links_primary_key
            # -> True

            Ledger.ormar_config.model_fields["editor"].links_primary_key
            # -> False

        :return: whether setting the relation can change a primary key
        :rtype: bool
        """
        if not self.virtual:
            return self.primary_key
        return self.get_related_name() in self.to.ormar_config.pk.relation_parts

    @cached_property
    def _constructor_dispatch(self) -> dict[str, Any]:
        """
        Per-field map from input class name to the constructor handling that
        shape. Built once at first access — by the time
        ``expand_relationship`` runs, ``_verify_model_can_be_initialized``
        has already gated on ``requires_ref_update``, so the bound methods
        captured here are stable.

        :return: dispatch table for the slow path of ``expand_relationship``
        :rtype: dict[str, Any]
        """
        return {
            "dict": self._construct_model_from_dict,
            "list": self._extract_model_from_sequence,
            "PickledRelation": self._construct_models_from_pickled,
            "RelationProxy": self._keep_own_relation_list,
        }

    def expand_relationship(
        self,
        value: Any,
        child: Union["Model", "NewBaseModel"],
        to_register: bool = True,
        typed_key: bool = False,
    ) -> Optional[Union["Model", list["Model"]]]:
        """
        For relations the child model is first constructed (if needed),
        registered in relation and returned.
        For relation fields the value can be a pk value (Any type of field),
        dict (from Model) or actual instance/list of a "Model".

        Selects the appropriate constructor based on a passed value.

        :param value: a Model field value, returned untouched for non relation fields.
        :type value: Any
        :param child: a child Model to register
        :type child: Union["Model", "NewBaseModel"]
        :param to_register: flag if the relation should be set in RelationshipManager
        :type to_register: bool
        :param typed_key: whether a key given as the value was converted before or
            comes from the database, so it is taken as it is (see ``typed_key``)
        :type typed_key: bool
        :return: returns a Model or a list of Models
        :rtype: Optional[Union["Model", list["Model"]]]
        """
        if value is None:
            return [] if self.kind.many else None
        # Fast path: ``value`` is already a Model of ``self.to``. Dominant
        # case in row materialization and in user kwargs that pass
        # constructed Models directly. Skips the dispatch table and the
        # ``_register_existing_model`` indirection entirely.
        if value.__class__ is self.to:
            if to_register:
                self.register_relation(model=value, child=cast("Model", child))
            return value
        if self.kind.holds_columns:
            value = key_from_json(value=value)
        constructor = self._constructor_dispatch.get(value.__class__.__name__)
        if constructor is not None:
            return constructor(value, child, to_register)
        return self._construct_model_from_pk(
            value=value,
            child=cast("Model", child),
            to_register=to_register,
            typed_key=typed_key,
        )

    def get_relation_name(self) -> str:  # pragma: no cover
        """
        Returns name of the relation, which can be a own name or through model
        names for m2m models

        :return: result of the check
        :rtype: bool
        """
        return self.name
