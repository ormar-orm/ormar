"""Test-suite wide settings."""

from tests import cross_check
from tests.settings import DATABASE_URL

# MySQL has no partial indexes, the module's models cannot be defined there
collect_ignore = (
    ["test_meta_constraints/test_partial_index_db.py"]
    if DATABASE_URL.startswith("mysql")
    else []
)

# Every template and trusted construction is also built the old way and compared.
cross_check.install()
