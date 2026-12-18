"""Test-suite wide settings."""

import gc
from typing import Iterator

import pytest

from tests import cross_check
from tests.allocation_counters import frozen_heap
from tests.settings import DATABASE_URL, RUN_DATABASE_URL, convert_to_sync_url
from tests.worker_database import worker_database

# MySQL has no partial indexes, the module's models cannot be defined there
collect_ignore = (
    ["test_meta_constraints/test_partial_index_db.py"]
    if DATABASE_URL.startswith("mysql")
    else []
)


def pytest_configure(config):
    """Registers the suite-wide warning filters."""
    # test models mix annotations and nullability on purpose; the warning is
    # covered by tests/test_model_definition/test_annotation_nullability_warning.py
    config.addinivalue_line(
        "filterwarnings", "ignore::ormar.warnings.OrmarAnnotationNullabilityWarning"
    )


# Every template and trusted construction is also built the old way and compared.
cross_check.install()


@pytest.fixture(scope="session", autouse=True)
def frozen_collection() -> Iterator[None]:
    """
    Freeze what collecting the tests made, mostly their models, so the many full
    garbage collections in the tests scan only the objects the tests make.
    """
    gc.collect()
    with frozen_heap():
        yield


@pytest.fixture(scope="session", autouse=True)
def own_database() -> Iterator[None]:
    """Give each pytest-xdist worker a database of its own."""
    with worker_database(url=convert_to_sync_url(url=RUN_DATABASE_URL)):
        yield
