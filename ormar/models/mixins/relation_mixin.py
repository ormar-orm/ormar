from typing import TYPE_CHECKING, Callable, Optional, Union, cast

from ormar import BaseField, ForeignKeyField
from ormar.fields.relation_kind import REVERSE_FOREIGN_KEY, REVERSE_ONE_TO_ONE
from ormar.models.traversal import (
    DEFAULT_FOLLOW_DEPTH,
    NO_ANCESTORS,
    PathRelationMap,
    relation_paths,
)


class RelationMixin:
    """
    Used to return relation fields/names etc. from given model
    """

    if TYPE_CHECKING:  # pragma no cover
        from ormar.models.ormar_config import OrmarConfig

        ormar_config: OrmarConfig
        _related_names: Optional[set]
        _ordered_related_names: Optional[tuple[str, ...]]
        _through_names: Optional[set]
        _deferred_relation_names: Optional[frozenset[str]]
        _related_fields: Optional[list]
        _related_field_map: Optional[dict[str, ForeignKeyField]]
        _referenced_fields: Optional[frozenset[str]]
        _key_child_names: Optional[tuple[str, ...]]
        get_name: Callable

    @classmethod
    def extract_db_own_fields(cls) -> set:
        """
        Returns only fields that are stored in the own database table, exclude all
        related fields.
        :return: set of model fields with relation fields excluded
        :rtype: set
        """
        try:
            return cls._db_own_fields  # type: ignore[attr-defined]
        except AttributeError:
            related_names = cls.extract_related_names()
            self_fields = {
                name
                for name in cls.ormar_config.model_fields.keys()
                if name not in related_names
            }
            cls._db_own_fields = self_fields  # type: ignore[attr-defined]
            return self_fields

    @classmethod
    def extract_related_fields(cls) -> list["ForeignKeyField"]:
        """
        Returns list of ormar Fields for all relations declared on a model.
        List is cached in cls._related_fields for quicker access.

        :return: list of related fields
        :rtype: list
        """
        if cls._related_fields is not None:
            return cls._related_fields

        related_fields = []
        for name in cls.extract_related_names().union(cls.extract_through_names()):
            related_fields.append(
                cast("ForeignKeyField", cls.ormar_config.model_fields[name])
            )
        cls._related_fields = related_fields

        return related_fields

    @classmethod
    def extract_related_field_map(cls) -> dict[str, "ForeignKeyField"]:
        """
        Returns the relation fields of a model by name, built once per model
        and shared by the ``RelationsManager`` of every instance, which must
        not modify it. Cached in cls._related_field_map and reset together
        with cls._related_fields::

            Book.extract_related_field_map()  # -> {"author": <ForeignKeyField>}

        :return: relation fields by name
        :rtype: dict[str, ForeignKeyField]
        """
        field_map = cls._related_field_map
        if field_map is None:
            field_map = {field.name: field for field in cls.extract_related_fields()}
            cls._related_field_map = field_map
        return field_map

    @classmethod
    def extract_referenced_fields(cls) -> frozenset[str]:
        """
        Returns the fields foreign keys pointing at the model store: its
        primary key fields (and ``pk``) and the fields ``to_field`` foreign
        keys reference. Setting one passes the new key to the loaded children
        (see ``RelationsManager.refresh_children_keys``). Cached in
        cls._referenced_fields and reset together with cls._related_fields::

            Country.extract_referenced_fields()  # -> {"pk", "id", "iso"}

        :return: names of the referenced fields
        :rtype: frozenset[str]
        """
        referenced = cls._referenced_fields
        if referenced is None:
            names = {"pk", *cls.ormar_config.pk.fields}
            for field in cls.extract_related_fields():
                if field.kind in (REVERSE_FOREIGN_KEY, REVERSE_ONE_TO_ONE):
                    names.update(field.link.source_fields())
            referenced = frozenset(names)
            cls._referenced_fields = referenced
        return referenced

    @classmethod
    def extract_key_child_names(cls) -> tuple[str, ...]:
        """
        Returns the reverse relations whose models hold the foreign key back to
        this model in their primary key, so their key changes with the key of
        this model (see ``RelationsManager.refresh_children_keys``). Cached in
        cls._key_child_names and reset together with cls._related_fields.

        Example::

            # Ledger key: (user -> User, year), the key of Session is its id
            User.extract_key_child_names()  # User has "ledgers" and "sessions"
            # -> ("ledgers",)

        :return: names of the reverse relations
        :rtype: tuple[str, ...]
        """
        names = cls._key_child_names
        if names is None:
            names = tuple(
                field.name
                for field in cls.extract_related_fields()
                if field.kind in (REVERSE_FOREIGN_KEY, REVERSE_ONE_TO_ONE)
                and field.get_related_name() in field.to.ormar_config.pk.relation_parts
            )
            cls._key_child_names = names
        return names

    @classmethod
    def extract_through_names(cls) -> set[str]:
        """
        Extracts related fields through names which are shortcuts to through models.

        :return: set of related through fields names
        :rtype: set
        """
        if cls._through_names is not None:
            return cls._through_names

        related_names = set()
        for name, field in cls.ormar_config.model_fields.items():
            if isinstance(field, BaseField) and field.is_through:
                related_names.add(name)

        cls._through_names = related_names
        return related_names

    @classmethod
    def extract_deferred_relation_names(cls) -> frozenset[str]:
        """
        Extracts names of reverse relations whose related models require this
        model as their parent (a not nullable foreign key back to it), so their
        dict values can only be built once this model is validated.
        Stores them in cls._deferred_relation_names, which callers read first.

        :return: names of relations built after validation
        :rtype: frozenset[str]
        """
        deferred_names = frozenset(
            name
            for name, field in cls.ormar_config.model_fields.items()
            if field.required_back_reference
        )
        cls._deferred_relation_names = deferred_names
        return deferred_names

    @classmethod
    def extract_ordered_related_names(cls) -> tuple[str, ...]:
        """
        Returns the names of all relations declared on a model in the order of
        its fields, reverse relations in the order their models were defined.
        Cached in cls._ordered_related_names and reset together with
        cls._related_names::

            Book.extract_ordered_related_names()  # -> ("author", "publisher")

        :return: related field names in field order
        :rtype: tuple[str, ...]
        """
        ordered_names = cls._ordered_related_names
        if ordered_names is None:
            ordered_names = tuple(
                name
                for name, field in cls.ormar_config.model_fields.items()
                if isinstance(field, BaseField)
                and field.is_relation
                and not field.is_through
                and not field.skip_field
            )
            cls._ordered_related_names = ordered_names
        return ordered_names

    @classmethod
    def extract_related_names(cls) -> set[str]:
        """
        Returns set of fields names for all relations declared on a model.
        Set is cached in cls._related_names for quicker access.

        :return: set of related fields names
        :rtype: set
        """
        if cls._related_names is not None:
            return cls._related_names

        related_names = set(cls.extract_ordered_related_names())
        cls._related_names = related_names

        return related_names

    @classmethod
    def _extract_db_related_names(cls) -> set:
        """
        Returns only fields that are stored in the own database table, exclude
        related fields that are not stored as foreign keys on given model.
        :return: set of model fields with non fk relation fields excluded
        :rtype: set
        """
        related_names = cls.extract_related_names()
        related_names = {
            name
            for name in related_names
            if cls.ormar_config.model_fields[name].is_valid_uni_relation()
        }
        return related_names

    @classmethod
    def _default_relation_map(cls) -> PathRelationMap:
        """
        Returns the default relation map of ``model_dump`` and ``save_related``,
        a ``PathRelationMap`` that decides from the path of the walk::

            Author._default_relation_map()  # -> PathRelationMap(author below {})

        :return: relation map to follow
        :rtype: PathRelationMap
        """
        return PathRelationMap.for_path(model=cls, ancestors=NO_ANCESTORS)

    @classmethod
    def _follow_relation_paths(
        cls, max_depth: Optional[int] = None, follow_reverse: Union[bool, int] = 0
    ) -> list[str]:
        """
        Returns the relation paths loaded by ``select_all(follow=True)`` and
        ``load_all(follow=True)``. Forward foreign keys are followed up to
        ``max_depth`` (``DEFAULT_FOLLOW_DEPTH``) relations deep, and reverse and
        many to many relations only in the first ``follow_reverse`` levels
        (``True`` = 1)::

            Chapter._follow_relation_paths()  # -> ["book__author__country"]
            Book._follow_relation_paths(follow_reverse=True)  # + "tags"

        :param max_depth: number of relations to follow at most
        :type max_depth: Optional[int]
        :param follow_reverse: number of first levels that follow reverse and
            many to many relations too
        :type follow_reverse: Union[bool, int]
        :return: relation paths in dunder notation
        :rtype: list[str]
        """
        return relation_paths(
            model=cls,
            max_depth=max_depth if max_depth is not None else DEFAULT_FOLLOW_DEPTH,
            reverse_depth=int(follow_reverse),
        )
