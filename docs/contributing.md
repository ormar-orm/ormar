All contributions to *ormar* are welcomed!

## Issues

To make it as simple as possible for us to help you, please include the following:

*  OS 
*  python version
*  ormar version
*  database backend (mysql, sqlite or postgresql)

Please try to always include the above unless you're unable to install *ormar* or **know** it's not relevant
to your question or feature request.

## Pull Requests

It should be quite straight forward to get started and create a Pull Request.

!!! note
    Unless your change is trivial (typo, docs tweak etc.), please create an issue to discuss the change before
    creating a pull request.

To make contributing as easy and fast as possible, you'll want to run tests and linting locally. 

You'll need to have **python 3.11** or newer (up to **3.15**), **poetry**, and **git** installed.

```bash
# 1. clone your fork and cd into the repo directory
git clone git@github.com:<your username>/ormar.git
cd ormar

# 2. Install ormar, dependencies and test dependencies
poetry install -E dev

# 3. Checkout a new branch and make your changes
git checkout -b my-new-feature-branch
# make your changes...

# 4. Formatting and linting
# ormar uses ruff for formatting and linting and mypy for type hints check
# run all of the following as all those calls will be run on travis after every push
ruff format ormar tests
ruff check ormar tests
flake8 ormar
mypy ormar tests

# 5. Run tests
# on localhost all tests are run against sglite backend
# rest of the backends will be checked after push
pytest -svv --cov=ormar --cov=tests --cov-fail-under=100 --cov-report=term-missing

# 6. Build documentation
mkdocs build
# if you have changed the documentation make sure it builds successfully
# you can also use `mkdocs serve` to serve the documentation at localhost:8000

# ... commit, push, and create your pull request
```

!!!tip
    For more information on how and why ormar works the way it works 
    please see the [API documentation][API documentation]

### Running tests in parallel

`bash scripts/test.sh` runs the whole suite in 4 processes, as the CI does, and `pytest -n 4 tests` does the same without coverage.
Each process creates a database of its own next to the one in `DATABASE_URL`, e.g. `testsuite_gw0`, and drops it at the end, so on PostgreSQL and MySQL the database user needs the right to create databases.
Wrap the name of a schema your tests create in `worker_name()` from `tests/worker_database.py`, as a MySQL schema is a database all the processes share.
Without `-n` pytest runs in one process on the given database.

### Lowest supported versions

The CI runs the tests on Python 3.11 with the lowest supported `pydantic` and `SQLAlchemy`, and on the newer Python versions with the locked ones.
To run them locally with the lowest versions, install those first:

```bash
pip install $(python scripts/lowest_requirements.py)
```

### Changing relations

Relation changes run the relation invariant op sequences with every operation enabled.
Disabled operations your change does not touch are expected to keep failing; check that the ones it should fix pass.

```bash
ORMAR_INVARIANT_OPS=all pytest tests/test_relations/test_relation_op_sequences.py
```

Each seed is one test case, and a failing one prints its trail of steps.
Rerun a single seed with `pytest "tests/test_relations/test_relation_op_sequences.py::test_memory_ops[seed_17]"`.
`ORMAR_INVARIANT_SEEDS=500` runs more seeds.

Operations that fail on master carry a `disabled` reason in `OPS`.
A fix enables its operation by deleting the `disabled=` line, or by blanking the reason for operations listed as `(name, reason)` pairs.
Disabled rows of the dump key order test are enabled the same way, and a round-trip path skipping a check (`changes_original`, `dies_with_original`) by deleting that line.

[API documentation]: ./api/index.md