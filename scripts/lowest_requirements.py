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
    Lower bound of a version constraint.

    Example::

        lower_bound(constraint=">=2.11.9,<2.15")
        # -> "2.11.9"

    :param constraint: version constraint with a ``>=`` part
    :type constraint: str
    :return: the lowest version the constraint allows
    :rtype: str
    """
    return re.findall(r">=([^,]+)", constraint)[0]


if __name__ == "__main__":
    dependencies = tomllib.loads(PYPROJECT.read_text())["tool"]["poetry"][
        "dependencies"
    ]
    pydantic_version = lower_bound(constraint=dependencies["pydantic"])
    sqlalchemy_version = lower_bound(constraint=dependencies["SQLAlchemy"]["version"])
    print(f"pydantic=={pydantic_version} sqlalchemy[asyncio]=={sqlalchemy_version}")
