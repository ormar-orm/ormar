from typing import Any, Literal, Optional, Sequence, Union

from sqlalchemy import CheckConstraint, Index, UniqueConstraint, column, func, text
from sqlalchemy.sql.elements import ColumnElement

from ormar.exceptions import ModelDefinitionError

IndexMethod = Literal["gin", "gist", "brin", "fulltext"]

#: dialect keywords of sqlalchemy.Index that build each ``IndexColumns(method=)``
INDEX_METHOD_KWARGS: dict[str, dict[str, str]] = {
    "gin": {"postgresql_using": "gin"},
    "gist": {"postgresql_using": "gist"},
    "brin": {"postgresql_using": "brin"},
    "fulltext": {"mysql_prefix": "FULLTEXT", "mariadb_prefix": "FULLTEXT"},
}


class UniqueColumns(UniqueConstraint):
    """
    Subclass of sqlalchemy.UniqueConstraint.
    Used to avoid importing anything from sqlalchemy by user.

    ``nulls_not_distinct=True`` makes NULLs equal in the key on PostgreSQL 15+.

    Example::

        UniqueColumns("owner", "slug", nulls_not_distinct=True)
        # CONSTRAINT uc_pages_owner_slug UNIQUE NULLS NOT DISTINCT (owner, slug)
    """

    def __init__(
        self,
        *columns: Any,
        nulls_not_distinct: bool = False,
        **kw: Any,
    ) -> None:
        """
        Build the unique key from column names. ``nulls_not_distinct`` is
        stored on the key (so inheriting models copy it) and passed on as
        sqlalchemy's ``postgresql_nulls_not_distinct``.

        Example::

            UniqueColumns("owner", "slug", nulls_not_distinct=True)
            # CONSTRAINT uc_pages_owner_slug UNIQUE NULLS NOT DISTINCT (owner, slug)
            UniqueColumns(
                "owner",
                "slug",
                nulls_not_distinct=True,
                postgresql_nulls_not_distinct=True,
            )
            # ModelDefinitionError: Constraint takes either nulls_not_distinct
            # or postgresql_nulls_not_distinct, not both

        :raises ModelDefinitionError: if ``nulls_not_distinct`` is passed together
            with ``postgresql_nulls_not_distinct``
        :param columns: column names of the unique key
        :type columns: Any
        :param nulls_not_distinct: treat NULLs as equal, so the key allows one
            NULL; PostgreSQL 15+ only
        :type nulls_not_distinct: bool
        :param kw: additional keyword arguments passed to sqlalchemy.UniqueConstraint
        :type kw: Any
        :return: None
        :rtype: None
        """
        self.nulls_not_distinct = nulls_not_distinct
        add_option_kwargs(
            kw=kw, options=option_kwargs(nulls_not_distinct=nulls_not_distinct)
        )
        super().__init__(*columns, **kw)


def option_kwargs(
    *,
    where: Union[str, ColumnElement[bool], None] = None,
    method: Optional[str] = None,
    nulls_not_distinct: bool = False,
) -> dict[str, dict[str, Any]]:
    """
    Dialect keywords of sqlalchemy that each given ormar option of an index or
    unique key sets, by option name; options left at their default are
    skipped. Used to build a constraint and to tell which dialect keywords of
    a parent constraint its copy sets again.

    Example::

        option_kwargs(method="brin")
        # {"method": {"postgresql_using": "brin"}}
        option_kwargs(where="used_at IS NULL")
        # {"where": {"postgresql_where": text("used_at IS NULL"),
        #            "sqlite_where": text("used_at IS NULL")}}
        option_kwargs(nulls_not_distinct=True)
        # {"nulls_not_distinct": {"postgresql_nulls_not_distinct": True}}
        option_kwargs()  # {}
        option_kwargs(method="hash")
        # ModelDefinitionError: Unknown index method 'hash', use one of
        # ['gin', 'gist', 'brin', 'fulltext']

    :raises ModelDefinitionError: for an unknown index method
    :param where: condition of a partial index
    :type where: Union[str, ColumnElement[bool], None]
    :param method: index method
    :type method: Optional[str]
    :param nulls_not_distinct: NULLs are equal in the unique key
    :type nulls_not_distinct: bool
    :return: dialect keywords by option name
    :rtype: dict[str, dict[str, Any]]
    """
    options: dict[str, dict[str, Any]] = {}
    if where is not None:
        condition = text(where) if isinstance(where, str) else where
        options["where"] = {"postgresql_where": condition, "sqlite_where": condition}
    if method is not None:
        if method not in INDEX_METHOD_KWARGS:
            raise ModelDefinitionError(
                f"Unknown index method {method!r}, "
                f"use one of {list(INDEX_METHOD_KWARGS)}"
            )
        options["method"] = INDEX_METHOD_KWARGS[method]
    if nulls_not_distinct:
        options["nulls_not_distinct"] = {"postgresql_nulls_not_distinct": True}
    return options


def add_option_kwargs(
    *, kw: dict[str, Any], options: dict[str, dict[str, Any]]
) -> None:
    """
    Add the dialect keywords of ormar options to the keywords of a constraint,
    refusing a keyword that was also passed by hand, as the two could
    disagree.

    Example::

        kw = {"unique": True}
        add_option_kwargs(kw=kw, options=option_kwargs(nulls_not_distinct=True))
        kw  # {"unique": True, "postgresql_nulls_not_distinct": True}
        add_option_kwargs(
            kw={"postgresql_using": "gin"}, options=option_kwargs(method="brin")
        )
        # ModelDefinitionError: Constraint takes either method or
        # postgresql_using, not both

    :raises ModelDefinitionError: if a keyword is also passed explicitly
    :param kw: keyword arguments of the constraint, updated in place
    :type kw: dict[str, Any]
    :param options: dialect keywords by option name, from ``option_kwargs``
    :type options: dict[str, dict[str, Any]]
    :return: None
    :rtype: None
    """
    for option, dialect_kwargs in options.items():
        clash = dialect_kwargs.keys() & kw.keys()
        if clash:
            raise ModelDefinitionError(
                f"Constraint takes either {option} or "
                f"{' / '.join(sorted(clash))}, not both"
            )
        kw.update(dialect_kwargs)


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

    ``method`` picks an index method of the model's backend::

        IndexColumns("created", method="brin")
        # CREATE INDEX ix_events_created ON events USING brin (created)
    """

    def __init__(
        self,
        *args: Any,
        name: Optional[str] = None,
        case_insensitive: Union[bool, Sequence[str]] = False,
        where: Union[str, ColumnElement[bool], None] = None,
        method: Optional[IndexMethod] = None,
        nulls_not_distinct: bool = False,
        **kw: Any,
    ) -> None:
        """
        Build the index from column names or SQL expressions. Columns named
        in ``case_insensitive`` are wrapped in ``LOWER()``; ``where``,
        ``method`` and ``nulls_not_distinct`` are stored on the index (so
        inheriting models copy them) and passed on as the dialect keywords
        they set (see ``option_kwargs``). Without ``name`` the index gets a
        temporary name that the model replaces with ``ix_<table>_<columns>``.

        Example::

            IndexColumns("email", unique=True, case_insensitive=True)
            # CREATE UNIQUE INDEX ix_users_lower_email ON users (lower(email))
            IndexColumns("code_hash", unique=True, where="used_at IS NULL")
            # CREATE UNIQUE INDEX ix_codes_code_hash ON codes (code_hash)
            # WHERE used_at IS NULL
            IndexColumns("body", method="fulltext")  # on MySQL
            # CREATE FULLTEXT INDEX ix_events_body ON events (body)
            IndexColumns("a", where="b IS NULL", postgresql_where="b IS NULL")
            # ModelDefinitionError: Constraint takes either where or
            # postgresql_where, not both
            IndexColumns("tags", method="gin", unique=True)
            # ModelDefinitionError: Index method 'gin' cannot build a unique
            # index
            IndexColumns("slug", nulls_not_distinct=True)
            # ModelDefinitionError: nulls_not_distinct needs a unique index
            # (unique=True)

        :raises ModelDefinitionError: if ``case_insensitive`` names a column the
            index does not have, an option is passed together with the dialect
            keyword it sets (``where`` with ``postgresql_where``), the method is
            unknown or given for a unique index, or ``nulls_not_distinct`` is
            given for an index that is not unique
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
        :param method: index method: ``gin``, ``gist`` or ``brin`` on
            PostgreSQL, ``fulltext`` on MySQL
        :type method: Optional[IndexMethod]
        :param nulls_not_distinct: treat NULLs as equal in a unique index, so it
            allows one NULL; PostgreSQL 15+ only
        :type nulls_not_distinct: bool
        :param kw: additional keyword arguments passed to sqlalchemy.Index
        :type kw: Any
        :return: None
        :rtype: None
        """
        if case_insensitive:
            args = lowered_columns(columns=args, case_insensitive=case_insensitive)
        unique = kw.get("unique", False)
        if method is not None and unique:
            raise ModelDefinitionError(
                f"Index method {method!r} cannot build a unique index"
            )
        if nulls_not_distinct and not unique:
            raise ModelDefinitionError(
                "nulls_not_distinct needs a unique index (unique=True)"
            )
        self.where = where
        self.method = method
        self.nulls_not_distinct = nulls_not_distinct
        add_option_kwargs(
            kw=kw,
            options=option_kwargs(
                where=where, method=method, nulls_not_distinct=nulls_not_distinct
            ),
        )
        if isinstance(kw.get("sqlite_where"), str):
            # sqlalchemy converts a string postgresql_where only
            kw["sqlite_where"] = text(kw["sqlite_where"])
        if not name:
            name = "TEMPORARY_NAME"
        super().__init__(name, *args, **kw)


# The MySQL and MariaDB compilers read index options registered for the exact
# class only, so without this they ignore mysql_prefix, mysql_length and the
# other options of an IndexColumns.
for dialect_name in ("mysql", "mariadb"):
    for argument_name in ("using", "length", "prefix", "with_parser"):
        IndexColumns.argument_for(
            dialect_name=dialect_name, argument_name=argument_name, default=None
        )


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
