"""
A database of its own for every pytest-xdist worker.

Each worker runs the tests on ``<database>_<worker>``, e.g. ``testsuite_gw0``,
created before its first test and dropped after its last one. A run without
xdist uses the given database as it is.
"""

import os
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

import sqlalchemy
from sqlalchemy.engine import URL, make_url

WORKER = os.getenv("PYTEST_XDIST_WORKER", "")
"""Name of the xdist worker running the tests, empty in a run without xdist."""


def worker_name(name: str, worker: str = WORKER) -> str:
    """
    Name of something all workers share on the server, e.g. a MySQL schema,
    which is a database there, made separate for each worker.

    Example::

        worker_name(name="hr", worker="gw0")
        # -> "hr_gw0"

        worker_name(name="hr", worker="")
        # -> "hr"

    :param name: name used in a run without xdist
    :type name: str
    :param worker: name of the xdist worker, empty without xdist
    :type worker: str
    :return: name for this worker
    :rtype: str
    """
    return f"{name}_{worker}" if worker else name


def worker_url(url: str, worker: str = WORKER) -> str:
    """
    Database URL the worker runs on, the given one in a run without xdist.

    Example::

        worker_url(url="sqlite:///test.db", worker="gw0")
        # -> "sqlite:///test_gw0.db"

        worker_url(url="mysql://user:pass@localhost/testsuite", worker="gw0")
        # -> "mysql://user:pass@localhost/testsuite_gw0"

    :param url: database URL of the whole run
    :type url: str
    :param worker: name of the xdist worker, empty without xdist
    :type worker: str
    :return: database URL for this worker
    :rtype: str
    """
    if not worker:
        return url
    parsed = make_url(url)
    path = Path(str(parsed.database))
    name = worker_name(name=path.stem, worker=worker)
    return parsed.set(
        database=str(path.with_name(f"{name}{path.suffix}"))
    ).render_as_string(hide_password=False)


def reset_server_database(url: URL, database: str, create: bool) -> None:
    """
    Drop a database on the server, if there is one, also when connections to it
    are still open.

    :param url: URL of an existing database on the same server
    :type url: URL
    :param database: name of the database to drop
    :type database: str
    :param create: whether to create it again, empty
    :type create: bool
    """
    engine = sqlalchemy.create_engine(url, isolation_level="AUTOCOMMIT")
    name = engine.dialect.identifier_preparer.quote(database)
    statements = [f"DROP DATABASE IF EXISTS {name}"]
    if engine.dialect.name == "postgresql":
        # PostgreSQL does not drop a database in use, MySQL does
        statements.insert(
            0,
            "SELECT pg_terminate_backend(pid) FROM pg_stat_activity"
            f" WHERE datname = '{database}'",
        )
    if create:
        statements.append(f"CREATE DATABASE {name}")
    with engine.connect() as connection:
        for statement in statements:
            connection.exec_driver_sql(statement)
    engine.dispose()


@contextmanager
def worker_database(url: str, worker: str = WORKER) -> Iterator[None]:
    """
    Give the worker an empty database for the time of the block, and drop it
    afterwards. One left by an interrupted run is replaced. Does nothing in a
    run without xdist.

    :param url: database URL of the whole run, with a sync driver
    :type url: str
    :param worker: name of the xdist worker, empty without xdist
    :type worker: str
    """
    if not worker:
        yield
        return
    run_url = make_url(url)
    database = str(make_url(worker_url(url=url, worker=worker)).database)
    if run_url.get_backend_name() == "sqlite":
        # SQLite creates the file on the first connection
        Path(database).unlink(missing_ok=True)
        yield
        Path(database).unlink(missing_ok=True)
        return
    reset_server_database(url=run_url, database=database, create=True)
    yield
    reset_server_database(url=run_url, database=database, create=False)
