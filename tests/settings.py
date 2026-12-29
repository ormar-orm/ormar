import os

import sqlalchemy
from sqlalchemy.ext.asyncio import create_async_engine

import ormar
from ormar.databases.connection import DatabaseConnection
from tests.worker_database import worker_url

MYSQL_DRIVER = os.getenv("MYSQL_DRIVER", "asyncmy")


def convert_to_async_url(url: str) -> str:  # pragma: nocover
    """Convert database URL to async driver version."""
    if url.startswith("postgresql://"):
        return url.replace("postgresql://", "postgresql+asyncpg://", 1)
    elif url.startswith("mysql://"):
        return url.replace("mysql://", f"mysql+{MYSQL_DRIVER}://", 1)
    elif url.startswith("sqlite://"):
        return url.replace("sqlite://", "sqlite+aiosqlite://", 1)
    return url


def convert_to_sync_url(url: str) -> str:
    """
    Convert database URL to sync driver version. SQLAlchemy 2.1 defaults
    postgresql:// to psycopg 3, the tests install psycopg2.
    """
    return url.replace("postgresql://", "postgresql+psycopg2://", 1)


# the database given for the whole run, each pytest-xdist worker uses its own one
RUN_DATABASE_URL = os.getenv("DATABASE_URL", "sqlite:///test.db")
DATABASE_URL = worker_url(url=RUN_DATABASE_URL)
ASYNC_DATABASE_URL = convert_to_async_url(DATABASE_URL)
SYNC_DATABASE_URL = convert_to_sync_url(url=DATABASE_URL)
print("USED DB:", ASYNC_DATABASE_URL)
# most tests need one connection; opening a whole pool on the server for each of
# them slows the suite and can use up the local ports
POOL_DEFAULTS = {} if DATABASE_URL.startswith("sqlite") else {"min_connections": 1}


def create_config(**args):
    database_ = DatabaseConnection(ASYNC_DATABASE_URL, **{**POOL_DEFAULTS, **args})
    metadata_ = sqlalchemy.MetaData()
    async_engine_ = create_async_engine(ASYNC_DATABASE_URL)

    return ormar.OrmarConfig(
        metadata=metadata_,
        database=database_,
        engine=async_engine_,
    )
