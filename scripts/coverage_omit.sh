#!/bin/sh
# Prints the coverage omit patterns for the current DATABASE_URL.
# Each native driver adapter, and tests that run on one database only, are
# measured only on that database's run.

NATIVE="*/ormar/databases/native"
TESTS="*/tests/test_databases"

pg="$NATIVE/adapters/asyncpg.py,$TESTS/test_native_adapter_asyncpg.py,$TESTS/test_postgresql_enum_types.py"
mysql="$NATIVE/adapters/asyncmy.py,$TESTS/test_native_adapter_asyncmy.py,$TESTS/test_mysql_transactions.py"
# partial indexes do not exist on MySQL, the module is not collected there
partial="*/tests/test_meta_constraints/test_partial_index_db.py"
sqlite="$NATIVE/adapters/aiosqlite.py,$TESTS/test_native_adapter_aiosqlite.py"
# interrupts a statement running on a server
servers="$TESTS/test_interrupted_statement.py"

case "${DATABASE_URL:-sqlite}" in
    postgresql*) echo "$mysql,$sqlite" ;;
    mysql*) echo "$pg,$sqlite,$partial" ;;
    *) echo "$pg,$mysql,$servers" ;;
esac
