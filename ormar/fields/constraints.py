from typing import Any, Optional, Sequence, Union

from sqlalchemy import CheckConstraint, Index, UniqueConstraint, column, func, text
from sqlalchemy.sql.elements import ColumnElement

from ormar.exceptions import ModelDefinitionError

#: dialect keywords of sqlalchemy.Index that ``IndexColumns(where=)`` sets
PARTIAL_INDEX_KWARGS = frozenset({"postgresql_where", "sqlite_where"})


class UniqueColumns(UniqueConstraint):
    """
    Subclass of sqlalchemy.UniqueConstraint.
    Used to avoid importing anything from sqlalchemy by user.
    """


class IndexColumns(Index):
    """
    Subclass of sqlalchemy.Index.
    Used to avoid importing anything from sqlalchemy by user.

    Passing ``unique=True`` together with ``case_insensitive=True`` builds a
    case-insensitive unique index by wrapping each named column in ``LOWER()``,
    which is how case-insensitive uniqueness is expressed (a regular
    UniqueConstraint cannot hold SQL expressions). A list of column names
    lowers only those columns.

    ``where`` builds a partial index on PostgreSQL and SQLite.

    Example::

        IndexColumns("code_hash", unique=True, where="used_at IS NULL")
        # CREATE UNIQUE INDEX ix_codes_code_hash ON codes (code_hash)
        # WHERE used_at IS NULL
    """

    def __init__(
        self,
        *args: Any,
        name: Optional[str] = None,
        case_insensitive: Union[bool, Sequence[str]] = False,
        where: Union[str, ColumnElement[bool], None] = None,
        **kw: Any,
    ) -> None:
        """
        Build the index from column names or SQL expressions. Columns named
        in ``case_insensitive`` are wrapped in ``LOWER()`` and ``where`` is
        passed on as the partial index condition of PostgreSQL and SQLite.
        Without ``name`` the index gets a temporary name that the model
        replaces with ``ix_<table>_<columns>``.

        Example::

            IndexColumns("email", unique=True, case_insensitive=True)
            # CREATE UNIQUE INDEX ix_users_lower_email ON users (lower(email))
            IndexColumns("code_hash", unique=True, where="used_at IS NULL")
            # CREATE UNIQUE INDEX ix_codes_code_hash ON codes (code_hash)
            # WHERE used_at IS NULL
            IndexColumns("a", where="b IS NULL", postgresql_where="b IS NULL")
            # ModelDefinitionError: IndexColumns takes either where or
            # postgresql_where / sqlite_where, not both

        :raises ModelDefinitionError: if ``case_insensitive`` names a column the
            index does not have, or ``where`` is passed together with
            ``postgresql_where`` or ``sqlite_where``
        :param args: column names, or SQL expressions for a functional index
        :type args: Any
        :param name: optional explicit index name
        :type name: Optional[str]
        :param case_insensitive: wrap the named columns in ``LOWER()`` so the
            index (and its uniqueness, when ``unique=True``) ignores case:
            ``True`` for every named column, or the names of the columns
        :type case_insensitive: Union[bool, Sequence[str]]
        :param where: condition of a partial index, raw SQL with database
            column names (a ``:`` before a word is written ``\\:``) or a
            SQLAlchemy expression
        :type where: Union[str, ColumnElement[bool], None]
        :param kw: additional keyword arguments passed to sqlalchemy.Index
        :type kw: Any
        :return: None
        :rtype: None
        """
        if case_insensitive:
            args = lowered_columns(columns=args, case_insensitive=case_insensitive)
        self.where = where
        if where is not None:
            if PARTIAL_INDEX_KWARGS & kw.keys():
                raise ModelDefinitionError(
                    "IndexColumns takes either where or "
                    f"{' / '.join(sorted(PARTIAL_INDEX_KWARGS))}, not both"
                )
            condition = text(where) if isinstance(where, str) else where
            kw.update(dict.fromkeys(PARTIAL_INDEX_KWARGS, condition))
        if isinstance(kw.get("sqlite_where"), str):
            # sqlalchemy converts a string postgresql_where only
            kw["sqlite_where"] = text(kw["sqlite_where"])
        if not name:
            name = "TEMPORARY_NAME"
        super().__init__(name, *args, **kw)


def lowered_columns(
    *, columns: Sequence[Any], case_insensitive: Union[bool, Sequence[str]]
) -> tuple[Any, ...]:
    """
    Wrap the column names of an index in ``LOWER()``: every name for ``True``,
    else the listed ones; SQL expressions are kept as they are. Used by
    ``IndexColumns(case_insensitive=...)``.

    Example::

        lowered_columns(columns=("child", "title"), case_insensitive=["title"])
        # ("child", lower(title))
        lowered_columns(columns=("child", "title"), case_insensitive=True)
        # (lower(child), lower(title))
        lowered_columns(columns=("child", "title"), case_insensitive="title")
        # ModelDefinitionError: ... pass ['title']
        lowered_columns(columns=("child", "title"), case_insensitive=["nope"])
        # ModelDefinitionError: case_insensitive names columns the index
        # does not have: ['nope']

    :raises ModelDefinitionError: if a listed name is not a column of the
        index, or a single string is given instead of a list
    :param columns: column names or SQL expressions of the index
    :type columns: Sequence[Any]
    :param case_insensitive: ``True`` or the names of the lowered columns
    :type case_insensitive: Union[bool, Sequence[str]]
    :return: index columns with the chosen ones lowered
    :rtype: tuple[Any, ...]
    """
    if isinstance(case_insensitive, str):
        raise ModelDefinitionError(
            f"case_insensitive takes True or a list of column names, "
            f"not the string {case_insensitive!r}: pass [{case_insensitive!r}]"
        )
    names = {column_name for column_name in columns if isinstance(column_name, str)}
    lowered = names if isinstance(case_insensitive, bool) else set(case_insensitive)
    unknown = lowered - names
    if unknown:
        raise ModelDefinitionError(
            f"case_insensitive names columns the index does not have: {sorted(unknown)}"
        )
    return tuple(
        (
            func.lower(column(column_name))
            if isinstance(column_name, str) and column_name in lowered
            else column_name
        )
        for column_name in columns
    )


class CheckColumns(CheckConstraint):
    """
    Subclass of sqlalchemy.CheckConstraint.
    Used to avoid importing anything from sqlalchemy by user.

    Note that some databases do not actively support check constraints such as MySQL.
    """
