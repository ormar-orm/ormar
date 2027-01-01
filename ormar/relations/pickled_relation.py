"""
Related models of an unpickled model, as the relation fields get them.
"""

from typing import TYPE_CHECKING, Any, cast

from ormar.relations.relation import ParentKey

if TYPE_CHECKING:  # pragma: no cover
    from ormar.fields import ForeignKeyField
    from ormar.models import Model


class PickledRelation(list):
    """
    Dumps of the related models of one relation in a pickle, together with what
    the dumps do not show: how the models were loaded and the foreign keys left
    out to break cycles. ``Model.__setstate__`` gives it to the relation field,
    which rebuilds the models from it.

    Example::

        # author.books of a pickled author, both read by one query without "year"
        books = PickledRelation(value=[{"id": 1}, {"id": 2}])
        books.states = (frozenset({"year"}), None)
        books.state(index=1)
        # -> (frozenset({"year"}), None)
    """

    __slots__ = ("is_many", "states", "left_out", "parent_keys")

    def __init__(self, value: Any) -> None:
        """
        :param value: dump of the relation, a list for a relation to many models
        :type value: Any
        """
        self.is_many = isinstance(value, list)
        super().__init__(value if self.is_many else (value,))
        # one item per dump, or one item equal for all of them
        self.states: Any = None
        self.left_out: dict[str, Any] = {}
        # keys given to the models before, equal ones are shared
        self.parent_keys: dict[tuple[str, Any], ParentKey] = {}

    def state(self, index: int) -> Any:
        """
        Gives the pickled load state of one related model.

        :param index: position of its dump
        :type index: int
        :return: the state (see ``PickledLoadState``), None without one
        :rtype: Any
        """
        states = self.states
        return states[index] if isinstance(states, list) else states

    def left_out_keys(self, index: int, target: type["Model"]) -> dict[str, ParentKey]:
        """
        Gives the foreign keys the dump of one related model left out.

        Example::

            # the dumps of reviews lack their author, all have the author 2
            reviews.left_out = {"author": 2}
            reviews.left_out_keys(index=0, target=Review)
            # -> {"author": ParentKey} with the value 2, the same for each review

        :param index: position of its dump
        :type index: int
        :param target: class of the related models
        :type target: type[Model]
        :return: keys by name of the foreign key
        :rtype: dict[str, ParentKey]
        """
        keys = {}
        for name, values in self.left_out.items():
            value = values[index] if isinstance(values, list) else values
            if value is None:
                continue
            key = self.parent_keys.get((name, value))
            if key is None:
                field = cast("ForeignKeyField", target.ormar_config.model_fields[name])
                key = ParentKey(field=field, value=value)
                self.parent_keys[(name, value)] = key
            keys[name] = key
        return keys


def add_pickled_states(relations: dict[str, Any], nested: dict[Any, Any]) -> None:
    """
    Puts the pickled load states and left out foreign keys of related models
    next to their dumps.

    Example::

        # a book loaded with its reviews, all written by the author 2
        relations = {"reviews": PickledRelation(value=[{"id": 5, "text": "r"}])}
        nested = {"reviews": True, ("reviews", "author"): 2}
        add_pickled_states(relations=relations, nested=nested)
        relations["reviews"].states, relations["reviews"].left_out
        # -> (True, {"author": 2})

    :param relations: relations of a model by name
    :type relations: dict[str, Any]
    :param nested: load states of the related models by relation name, and keys
        by relation and foreign key name (see ``NestedLoadStates``)
    :type nested: dict[Any, Any]
    """
    for relation_name, states in nested.items():
        if isinstance(relation_name, tuple):
            name, foreign_key = relation_name
            relations[name].left_out[foreign_key] = states
        else:
            relations[relation_name].states = states


def as_pickled_relation(value: Any) -> Any:
    """
    Wraps the dump of a relation in a ``PickledRelation``.

    Example::

        as_pickled_relation(value=[{"id": 1}])
        # -> PickledRelation([{"id": 1}])

        as_pickled_relation(value=[])
        # -> []

    :param value: value of a relation in a pickled dump
    :type value: Any
    :return: the wrapped dumps; a value without a dump, e.g. None, an empty list
        or keys of an overridden ``model_dump()``, is returned as it is
    :rtype: Any
    """
    first = value[0] if value.__class__ is list and value else value
    return PickledRelation(value=value) if first.__class__ is dict else value
