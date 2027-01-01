"""
Prints the lowest supported versions of pydantic and SQLAlchemy as pip
requirements, read from their lower bounds in pyproject.toml.

Example::

    pip install $(python scripts/lowest_requirements.py)
    # -> installs pydantic==2.11.9 sqlalchemy[asyncio]==2.0.50
"""

import re
import tomllib
from pathlib import Path

PYPROJECT = Path(__file__).parent.parent / "pyproject.toml"


def lower_bound(constraint: str) -> str:
    """
    Lower bound of a version constraint. Raises for one that is not written as
    a single range with ``>=``, as its lowest version would be a guess.

    Example::

        lower_bound(constraint=">=2.11.9,<2.15")
        # -> "2.11.9"

        lower_bound(constraint="^2.11")
        # -> raises ValueError

    :param constraint: version constraint with a ``>=`` part
    :type constraint: str
    :return: the lowest version the constraint allows
    :rtype: str
    :raises ValueError: if the constraint is not a range with one ``>=``
    """
    bounds = re.findall(r">=\s*([^\s,|]+)", constraint)
    if len(bounds) != 1 or re.search(r"[\^~|]|==", constraint):
        raise ValueError(f"Expected one lower bound (>=) in {constraint!r}")
    return bounds[0]


if __name__ == "__main__":
    dependencies = tomllib.loads(PYPROJECT.read_text())["tool"]["poetry"][
        "dependencies"
    ]
    pydantic_version = lower_bound(constraint=dependencies["pydantic"])
    sqlalchemy_version = lower_bound(constraint=dependencies["SQLAlchemy"]["version"])
    print(f"pydantic=={pydantic_version} sqlalchemy[asyncio]=={sqlalchemy_version}")
