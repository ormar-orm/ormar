from enum import Enum
from typing import Any


class Extra(str, Enum):
    ignore = "ignore"
    forbid = "forbid"


def holds_dict(value: Any) -> bool:
    """
    Checks if a relation value is a dict or a list with a dict in it.

    :param value: value passed for a relation field
    :type value: Any
    :return: whether the value holds a dict to build a related model from
    :rtype: bool
    """
    if isinstance(value, dict):
        return True
    return isinstance(value, list) and any(isinstance(item, dict) for item in value)
