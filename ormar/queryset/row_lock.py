"""
Options of ``QuerySet.select_for_update()`` and the relations whose rows it
locks together with the rows of the queried model.
"""

from dataclasses import dataclass
from itertools import accumulate
from typing import TYPE_CHECKING, Any

from ormar.exceptions import QueryDefinitionError
from ormar.queryset.utils import (
    extract_access_chains,
    get_relationship_alias_model_and_str,
)
from ormar.relations.aliases import prefixed_table

if TYPE_CHECKING:  # pragma: no cover
    from sqlalchemy import Select

    from ormar import Model


@dataclass(frozen=True)
class RowLock:
    """
    Row lock of a select, a part of its cache key.

    Example::

        lock = RowLock(nowait=True, of=("album__artist",))
        lock.inner_joins()  # -> frozenset({"album", "album__artist"})
        lock.apply(expr=select, model=Track)
        # SELECT ... FOR UPDATE OF tracks, <alias>_artists NOWAIT

    :ivar nowait: raise instead of waiting for rows locked by others
    :ivar skip_locked: leave out rows locked by others
    :ivar read: shared lock
    :ivar key_share: weaker PostgreSQL lock
    :ivar of: paths of the relations whose rows are locked too
    """

    nowait: bool = False
    skip_locked: bool = False
    read: bool = False
    key_share: bool = False
    of: tuple[str, ...] = ()

    def inner_joins(self) -> frozenset[str]:
        """
        Example::

            RowLock(of=("album__artist",)).inner_joins()
            # -> frozenset({"album", "album__artist"})
            RowLock().inner_joins()  # -> frozenset()

        :return: the locked relations and the relations leading to them, all
            joined with an inner join
        :rtype: frozenset[str]
        """
        return frozenset(
            step
            for path in self.of
            for step in accumulate(path.split("__"), "{}__{}".format)
        )

    def apply(self, expr: "Select", model: type["Model"]) -> "Select":
        """
        Example::

            RowLock(of=("album",)).apply(expr=select, model=Track)
            # SELECT ... FOR UPDATE OF tracks, <alias>_albums

        :param expr: select joining the locked relations
        :type expr: Select
        :param model: queried model
        :type model: type[Model]
        :return: select locking the rows of the model and of the relations
        :rtype: Select
        """
        tables: list[Any] = [model.ormar_config.table]
        for path in self.of:
            alias, related_model, _, _ = get_relationship_alias_model_and_str(
                source_model=model, related_parts=path.split("__")
            )
            related_table = related_model.ormar_config.table
            tables.append(prefixed_table(alias=alias, table=related_table))
        return expr.with_for_update(
            nowait=self.nowait,
            skip_locked=self.skip_locked,
            read=self.read,
            key_share=self.key_share,
            of=tables,
        )


def locked_paths(model: type["Model"], of: Any) -> tuple[str, ...]:
    """
    Return the relation paths named in ``select_for_update(of=...)``, each
    once and sorted, so the same relations give the same statement.

    Example::

        locked_paths(model=Track, of=[Track.album.artist, "album"])
        # -> ("album", "album__artist")
        locked_paths(model=Track, of=None)  # -> ()
        locked_paths(model=Track, of="cover")  # an optional foreign key
        # raises QueryDefinitionError

    :param model: queried model
    :type model: type[Model]
    :param of: relation name or field accessor, or a list, tuple or set of them
    :type of: Any
    :raises QueryDefinitionError: if a value is not a name or accessor of a
        relation, or its rows cannot be locked (see ``check_lockable``)
    :return: paths of the locked relations
    :rtype: tuple[str, ...]
    """
    if of is None:
        return ()
    values = list(of) if isinstance(of, (list, tuple, set, frozenset)) else [of]
    paths = extract_access_chains(value=values)
    for path in paths:
        if not isinstance(path, str):
            raise QueryDefinitionError(
                "select_for_update(of=...) takes names or field accessors of "
                f"relations, or a list of them, got {path!r}."
            )
        check_lockable(model=model, path=path)
    return tuple(sorted(set(paths)))


def check_lockable(model: type["Model"], path: str) -> None:
    """
    Check that every step of a relation path always has a related row. Only
    then the inner join, which locking the related rows needs, returns the
    same rows as the outer join of ``select_related()``.

    Example::

        # Track.album and Album.artist are required, Track.cover is optional
        check_lockable(model=Track, path="album__artist")
        check_lockable(model=Track, path="cover__artist")
        # raises QueryDefinitionError: ... cannot lock 'cover__artist':
        # Track has no required foreign key 'cover' ...

    :param model: queried model
    :type model: type[Model]
    :param path: relation path, ``album`` or ``album__artist``
    :type path: str
    :raises QueryDefinitionError: if a step is not a relation, or one that can
        have no related row (see ``BaseField.always_has_related_row``)
    """
    source = model
    for name in path.split("__"):
        field = source.ormar_config.model_fields.get(name)
        if field is None or not field.always_has_related_row():
            raise QueryDefinitionError(
                f"select_for_update(of=...) cannot lock {path!r}: "
                f"{source.get_name(lower=False)} has no required foreign key "
                f"{name!r} with a NOT NULL column and a database constraint."
            )
        source = field.to
