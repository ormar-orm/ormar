"""Helpers for selecting which schema tests run on which dialect."""

import pytest

from tests.settings import DATABASE_URL

IS_SQLITE = DATABASE_URL.startswith("sqlite")

requires_schemas = pytest.mark.skipif(
    IS_SQLITE,
    reason="SQLite does not support per-table schemas",
)
