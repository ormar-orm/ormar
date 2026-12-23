"""
Kinds of relation fields: which side of a relation a field is and how many
related models it holds. Each field class reports its own kind, so code that
needs to know whether a relation holds a list or a single model asks the
field's kind instead of combining the ``virtual`` / ``is_multi`` /
``is_through`` flags itself. Fields that aren't relations report
``NOT_A_RELATION``.
"""

from dataclasses import dataclass


@dataclass(frozen=True, eq=False)
class RelationKind:
    """
    Kind of a relation field. Each kind exists once, so kinds are compared and
    hashed by identity, which is cheap for each relation a model builds.

    :ivar name: kind name, for messages and debugging
    :ivar many: whether the field holds a list of related models
    :ivar holds_columns: whether the field stores the relation in columns of
        its own model (the forward side of a foreign key or one-to-one)
    """

    name: str
    many: bool
    holds_columns: bool = False


FORWARD_FOREIGN_KEY = RelationKind(
    name="forward foreign key", many=False, holds_columns=True
)
REVERSE_FOREIGN_KEY = RelationKind(name="reverse foreign key", many=True)
FORWARD_ONE_TO_ONE = RelationKind(
    name="forward one to one", many=False, holds_columns=True
)
REVERSE_ONE_TO_ONE = RelationKind(name="reverse one to one", many=False)
MANY_TO_MANY = RelationKind(name="many to many", many=True)
THROUGH = RelationKind(name="through", many=False)
NOT_A_RELATION = RelationKind(name="not a relation", many=False)

FOREIGN_KEY_KINDS = {
    (False, False): FORWARD_FOREIGN_KEY,
    (False, True): REVERSE_FOREIGN_KEY,
    (True, False): FORWARD_ONE_TO_ONE,
    (True, True): REVERSE_ONE_TO_ONE,
}
"""Kind of a foreign key field by its ``(one_to_one, virtual)`` flags."""

REVERSE_KINDS = frozenset((REVERSE_FOREIGN_KEY, REVERSE_ONE_TO_ONE))
"""Kinds of the relations whose related models hold the foreign key."""
