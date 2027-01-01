"""
Resolves the options of a ``DatabaseConnection`` into what its engines are
created with, in one place.
"""

from dataclasses import dataclass
from typing import Any, Dict, Mapping, Optional, Type, cast

from sqlalchemy import exc
from sqlalchemy.engine import make_url
from sqlalchemy.engine.default import DefaultDialect
from sqlalchemy.pool import QueuePool

from ormar.databases.dialects import DialectRules
from ormar.databases.native.adapters import ADAPTERS, DriverAdapter
from ormar.fields.parsers import deserialize_json_column, serialize_json_column

# overflow connections are closed on checkin, so pool_size should cover the
# usual concurrency
DEFAULT_POOL_SIZE = 10
DEFAULT_MAX_OVERFLOW = 10
DEFAULT_ITERATE_POOL_SIZE = 5


@dataclass(frozen=True)
class EngineSettings:
    """
    Options of a ``DatabaseConnection`` resolved for its engines. Built by
    ``resolve`` when the connection is created or configured, read when
    ``connect()`` creates the engines.

    Example::

        settings = EngineSettings.resolve(
            url="sqlite+aiosqlite:///db.sqlite",
            options={"pool_size": 3},
            native_execution=True,
            rules=rules_for(backend_name="sqlite"),
        )
        settings.min_connections  # 3
        settings.iterate_options  # None, SQLite reads its rows at once
        settings.autocommit_by_default  # True
        settings.autocommit_switch  # False

    :param engine_options: keyword arguments of ``create_async_engine`` for
        the main engine
    :param iterate_options: the same for the engine of ``iterate()``, or None
        when ``iterate()`` reads on the main engine
    :param min_connections: connections ``connect()`` opens up front
    :param force_rollback: ``connect()`` begins a transaction that
        ``disconnect()`` rolls back
    :param autocommit_by_default: ormar runs the engine in AUTOCOMMIT, as no
        isolation level was given (SQLite, MySQL)
    :param engine_in_autocommit: the engine runs in AUTOCOMMIT, by default or
        set by the user, so a transaction has to switch its connection out of it
    :param autocommit_switch: transactions switch the driver connection's
        autocommit off and on again with ``SET autocommit``
    :param lazy_reset_adapter: native adapter that tells idle connections
        apart, so the pool's rollback of every returned connection is replaced
        by one that skips them, or None
    """

    engine_options: Dict[str, Any]
    iterate_options: Optional[Dict[str, Any]]
    min_connections: int
    force_rollback: bool
    autocommit_by_default: bool
    engine_in_autocommit: bool
    autocommit_switch: bool
    lazy_reset_adapter: Optional[Type[DriverAdapter]]

    @classmethod
    def resolve(
        cls,
        url: str,
        options: Mapping[str, Any],
        native_execution: bool,
        rules: DialectRules,
    ) -> "EngineSettings":
        """
        Resolve the options given to ``DatabaseConnection`` and
        ``configure()``.

        A pool with a size (a ``QueuePool``, the default of every URL but
        SQLite ``:memory:``) gets ``pool_size=10`` and ``max_overflow=10``
        unless given, fills ``min_connections`` (default: the pool size) up
        front and gets an ``iterate()`` pool of ``iterate_pool_size``. A pool
        without a size (``poolclass=NullPool``, ``StaticPool``) or a ``pool``
        instance gets none of them.

        Example (``json_serializer`` and ``json_deserializer`` left out)::

            settings = EngineSettings.resolve(
                url="postgresql+asyncpg://u:p@localhost/db",
                options={},
                native_execution=True,
                rules=rules_for(backend_name="postgresql"),
            )
            settings.engine_options  # {"pool_size": 10, "max_overflow": 10}
            settings.iterate_options  # {"pool_size": 5, "max_overflow": 5}
            settings.min_connections  # 10

            settings = EngineSettings.resolve(
                url="postgresql+asyncpg://u:p@localhost/db",
                options={"poolclass": NullPool},
                native_execution=True,
                rules=rules_for(backend_name="postgresql"),
            )
            settings.engine_options  # {"poolclass": NullPool}
            settings.iterate_options  # None
            settings.min_connections  # 0

            settings = EngineSettings.resolve(
                url="sqlite+aiosqlite:///db.sqlite",
                options={"pool_size": 3},
                native_execution=True,
                rules=rules_for(backend_name="sqlite"),
            )
            settings.engine_options
            # {"pool_size": 3, "isolation_level": "AUTOCOMMIT", "max_overflow": 10}

        :param url: database URL
        :type url: str
        :param options: options of the ``DatabaseConnection``
        :type options: Mapping[str, Any]
        :param native_execution: statements run natively on the driver
        :type native_execution: bool
        :param rules: rules of the URL's dialect
        :type rules: DialectRules
        :return: resolved settings
        :rtype: EngineSettings
        """
        engine_options = dict(options)
        force_rollback = engine_options.pop("force_rollback", False)
        min_connections = engine_options.pop("min_connections", None)
        iterate_pool_size = engine_options.pop(
            "iterate_pool_size", DEFAULT_ITERATE_POOL_SIZE
        )
        engine_options.setdefault("json_serializer", serialize_json_column)
        engine_options.setdefault("json_deserializer", deserialize_json_column)
        isolation_level = engine_options.get("isolation_level")
        autocommit_by_default = (
            "isolation_level" not in engine_options and rules.autocommit_engine
        )
        engine_in_autocommit = autocommit_by_default or (
            isinstance(isolation_level, str) and isolation_level.upper() == "AUTOCOMMIT"
        )
        lazy_reset_adapter = (
            lazy_reset_adapter_of(url=url, options=engine_options)
            if native_execution
            else None
        )
        if autocommit_by_default:
            engine_options["isolation_level"] = "AUTOCOMMIT"
        if lazy_reset_adapter is not None:
            engine_options["pool_reset_on_return"] = None

        iterate_options = None
        pool_size = 0
        if has_pool_size(url=url, options=engine_options):
            engine_options.setdefault("pool_size", DEFAULT_POOL_SIZE)
            engine_options.setdefault("max_overflow", DEFAULT_MAX_OVERFLOW)
            pool_size = engine_options["pool_size"]
            # iterate() outside a transaction holds its connection for the
            # whole loop: a pool of its own keeps the queries of the loop body
            # from waiting for connections loops hold (SQLite reads its rows at
            # once, ``iterate_pool_size=0`` reads on the main pool)
            if iterate_pool_size and not rules.buffered_iterate:
                iterate_options = {
                    **engine_options,
                    "pool_size": iterate_pool_size,
                    "max_overflow": iterate_pool_size,
                }
        return cls(
            engine_options=engine_options,
            iterate_options=iterate_options,
            min_connections=min(
                pool_size if min_connections is None else min_connections, pool_size
            ),
            force_rollback=force_rollback,
            autocommit_by_default=autocommit_by_default,
            engine_in_autocommit=engine_in_autocommit,
            autocommit_switch=rules.autocommit_switch and engine_in_autocommit,
            lazy_reset_adapter=lazy_reset_adapter,
        )


def lazy_reset_adapter_of(
    url: str, options: Mapping[str, Any]
) -> Optional[Type[DriverAdapter]]:
    """
    Return the native adapter of the URL's driver when it replaces the pool's
    rollback of every returned connection (see
    ``DriverAdapter.reset_returned_connection``). A reset the user set, or
    the one of their own ``pool`` instance, stays as it is.

    Example::

        mysql_url = "mysql+asyncmy://u:p@localhost/db"
        lazy_reset_adapter_of(url=mysql_url, options={})  # AsyncmyAdapter
        lazy_reset_adapter_of(url=mysql_url, options={"pool": my_pool})  # None
        lazy_reset_adapter_of(
            url=mysql_url, options={"pool_reset_on_return": "rollback"}
        )
        # None
        lazy_reset_adapter_of(url="sqlite+aiosqlite:///db.sqlite", options={})  # None

    :param url: database URL
    :type url: str
    :param options: engine options
    :type options: Mapping[str, Any]
    :return: the adapter, or None when the pool resets its connections itself
    :rtype: Optional[Type[DriverAdapter]]
    """
    if "pool_reset_on_return" in options or options.get("pool") is not None:
        return None
    adapter_cls = ADAPTERS.get(make_url(url).get_driver_name())
    return adapter_cls if adapter_cls and adapter_cls.lazy_pool_reset else None


def has_pool_size(url: str, options: Mapping[str, Any]) -> bool:
    """
    Tell if the engine's pool has a size: the ``poolclass`` given, or else
    the dialect's default pool for the URL, is a ``QueuePool``. A ``pool``
    instance is the user's own, ormar sizes nothing of it.

    Example::

        pg_url = "postgresql+asyncpg://u:p@localhost/db"
        has_pool_size(url=pg_url, options={})  # True
        has_pool_size(url="sqlite+aiosqlite:///db.sqlite", options={})  # True
        has_pool_size(url="sqlite+aiosqlite://", options={})  # False (StaticPool)
        has_pool_size(url=pg_url, options={"poolclass": NullPool})  # False
        has_pool_size(url=pg_url, options={"pool": my_pool})  # False
        # a driver that is not installed fails later, in connect()
        has_pool_size(url="postgresql+nosuchdriver://u:p@localhost/db", options={})
        # True

    :param url: database URL
    :type url: str
    :param options: engine options
    :type options: Mapping[str, Any]
    :return: the pool takes ``pool_size`` and ``max_overflow``
    :rtype: bool
    """
    if options.get("pool") is not None:
        return False
    pool_class = options.get("poolclass")
    if pool_class is None:
        parsed = make_url(url)
        try:
            dialect_class = cast(Type[DefaultDialect], parsed.get_dialect())
        except exc.NoSuchModuleError:
            # a dialect that is not installed fails when connect() creates the
            # engine, not when the database is created at import
            return True
        pool_class = dialect_class.get_pool_class(url=parsed)
    return issubclass(pool_class, QueuePool)
