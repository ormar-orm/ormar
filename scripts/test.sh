#!/bin/sh -e

PACKAGE="ormar"

PREFIX=""
if [ -d 'venv' ] ; then
    PREFIX="venv/bin/"
fi

ORMAR_COV_OMIT="$(sh scripts/coverage_omit.sh)"
export ORMAR_COV_OMIT

# sys.monitoring (Python 3.12+) makes coverage much faster; it sees the lines run
# in greenlets too, but coverage refuses it together with the greenlet option
if ${PREFIX}python -c "import sys; sys.exit(sys.version_info < (3, 12))"; then
    export COVERAGE_CORE=sysmon ORMAR_COV_CONCURRENCY=thread
fi

set -x

# one database per worker, see tests/worker_database.py; "-n 0" runs one process
PYTHONPATH=. ${PREFIX}pytest -n 4 --dist loadfile --ignore venv --cov=${PACKAGE} --cov=tests --cov-report=xml --cov-fail-under=100 --cov-report=term-missing tests/ "${@}"
