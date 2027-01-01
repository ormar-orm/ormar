"""
JSON containment in Python: the SQL function ormar registers on SQLite, which has
none of its own, for ``contains`` and ``contained_by`` filters of ``ormar.JSON``
fields. It finds the rows ``jsonb @>`` of PostgreSQL finds.
"""

import json
from decimal import Decimal
from functools import lru_cache
from typing import Any, Callable, Optional, Union

# name of the SQLite function (see ``json_contains``)
SQLITE_JSON_CONTAINS = "ormar_json_contains"


def is_container(value: Any) -> bool:
    """
    Tells if a decoded JSON value is an object or an array.

    Example::

        is_container(value={"a": 1})  # -> True
        is_container(value="a")  # -> False

    :param value: decoded JSON value
    :type value: Any
    :return: whether the value holds other values
    :rtype: bool
    """
    return isinstance(value, (dict, list))


def scalar_key(value: Any) -> tuple[bool, Any]:
    """
    Return what two scalars are compared by. Python takes ``True`` for ``1``, JSON
    does not.

    Example::

        scalar_key(value=1) == scalar_key(value=1.0)  # -> True
        scalar_key(value=1) == scalar_key(value=True)  # -> False

    :param value: decoded JSON scalar
    :type value: Any
    :return: whether it is a boolean, and the scalar
    :rtype: tuple[bool, Any]
    """
    return isinstance(value, bool), value


def array_contains(items: list, wanted: list) -> bool:
    """
    Tells if every wanted item is contained in one of the items of an array. The
    order and the number of equal items do not matter.

    Example::

        array_contains(items=[1, 2, 3], wanted=[3, 1, 1])  # -> True
        array_contains(items=[{"a": 1, "b": 2}], wanted=[{"a": 1}])  # -> True
        array_contains(items=[1, [2]], wanted=[2])  # -> False

    :param items: items of the array searched in
    :type items: list
    :param wanted: items searched for
    :type wanted: list
    :return: whether all of them are found
    :rtype: bool
    """
    scalars = {scalar_key(value=item) for item in items if not is_container(value=item)}
    containers = [item for item in items if is_container(value=item)]
    return all(
        any(json_value_contains(target=item, candidate=value) for item in containers)
        if is_container(value=value)
        else scalar_key(value=value) in scalars
        for value in wanted
    )


def json_value_contains(target: Any, candidate: Any) -> bool:
    """
    Tells if a decoded JSON value contains another one of the same kind: an object
    the keys of the other one with values containing its values, an array every
    item of the other one (see ``array_contains``), a scalar an equal scalar of
    the same JSON type.

    Example::

        json_value_contains(target={"a": {"b": 1, "c": 2}}, candidate={"a": {"b": 1}})
        # -> True
        json_value_contains(target=1, candidate=1.0)  # -> True
        json_value_contains(target=[True], candidate=[1])  # -> False
        json_value_contains(target=["a", "b"], candidate="a")  # -> False

    :param target: value searched in
    :type target: Any
    :param candidate: value searched for
    :type candidate: Any
    :return: whether the target contains the candidate
    :rtype: bool
    """
    if isinstance(target, dict):
        return isinstance(candidate, dict) and all(
            key in target and json_value_contains(target=target[key], candidate=value)
            for key, value in candidate.items()
        )
    if isinstance(target, list):
        return isinstance(candidate, list) and array_contains(
            items=target, wanted=candidate
        )
    return not is_container(value=candidate) and (
        scalar_key(value=target) == scalar_key(value=candidate)
    )


# decodes JSON with exact numbers, as Python compares them with integers exactly
DECODER = json.JSONDecoder(parse_float=Decimal)
# longest text kept decoded, so that stored documents do not fill the memory
KEPT_TEXT_LENGTH = 65536
kept_text = lru_cache(maxsize=16)(DECODER.decode)


def decoded_text(text: str) -> Any:
    """
    Decode JSON text, keeping numbers with a fraction or an exponent as decimals,
    so they are compared digit by digit, like ``numeric`` of PostgreSQL. The value
    of a filter is the same for every row, so it is decoded once, unless it is
    longer than ``KEPT_TEXT_LENGTH``.

    Example::

        decoded_text('{"a": [1, 0.1]}')  # -> {"a": [1, Decimal("0.1")]}

    :param text: JSON text
    :type text: str
    :return: decoded value, shared by the calls: it must not be changed
    :rtype: Any
    """
    if len(text) > KEPT_TEXT_LENGTH:
        return DECODER.decode(text)
    return kept_text(text)


# decoders by the type SQLite gives a stored value with: it keeps a number in a
# JSON column as a number, and bytes, given by a ``json_serializer``, as bytes
DECODERS: dict[type, Callable[[Any], Any]] = {
    str: decoded_text,
    bytes: lambda stored: decoded_text(stored.decode()),
    int: int,
    float: lambda stored: Decimal(repr(stored)),
}


def json_contains(
    target: Optional[Union[str, bytes, int, float]],
    candidate: Optional[Union[str, bytes, int, float]],
) -> Optional[bool]:
    """
    SQL function ``ormar_json_contains(target, candidate)`` of SQLite. A scalar is
    also contained in an array holding it, on the top level only, like on
    PostgreSQL.

    Example::

        json_contains(target='{"a": 1, "b": 2}', candidate='{"a": 1}')  # -> True
        json_contains(target='["a", "b"]', candidate='"a"')  # -> True
        json_contains(target='{"a": ["b"]}', candidate='{"a": "b"}')  # -> False
        json_contains(target=None, candidate="1")  # -> None

    :param target: JSON searched in (see ``DECODERS``), None for NULL
    :type target: Optional[Union[str, bytes, int, float]]
    :param candidate: JSON searched for (see ``DECODERS``), None for NULL
    :type candidate: Optional[Union[str, bytes, int, float]]
    :return: whether the target contains the candidate, None (NULL) when either
        is NULL
    :rtype: Optional[bool]
    """
    if target is None or candidate is None:
        return None
    container, value = (
        DECODERS[type(stored)](stored) for stored in (target, candidate)
    )
    if isinstance(container, list) and not is_container(value=value):
        value = [value]
    return json_value_contains(target=container, candidate=value)
