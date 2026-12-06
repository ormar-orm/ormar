"""Reference relation maps for comparing with the default relation map."""

from typing import Any

import ormar


def expanded_tree(model: type[ormar.Model], ancestors: tuple = ()) -> dict:
    """
    Reference relation tree with every path spelled out: a relation is
    followed unless its target is on the path above the current model or it
    points to an unresolved forward reference::

        expanded_tree(model=Book)  # -> {"author": {"country": ...}, "tags": ...}

    :param model: model of the current node
    :type model: type[ormar.Model]
    :param ancestors: models on the path above the current node
    :type ancestors: tuple
    :return: nested dict of relation names, ``...`` at the leaves
    :rtype: dict
    """
    tree: dict = {}
    for relation in sorted(model.extract_related_names()):
        field = model.ormar_config.model_fields[relation]
        if field.has_unresolved_forward_refs() or field.to in ancestors:
            continue
        tree[relation] = (
            expanded_tree(model=field.to, ancestors=(*ancestors, model)) or Ellipsis
        )
    return tree


def relation_map_to_dict(relation_map: Any) -> dict:
    """
    Spells out a relation map (a ``PathRelationMap`` node) as a nested dict::

        relation_map_to_dict(relation_map=Book._default_relation_map())
        # -> {"author": {"country": ...}, "tags": ...}

    :param relation_map: relation map to expand
    :type relation_map: Any
    :return: nested dict of relation names, ``...`` at the leaves
    :rtype: dict
    """
    return {
        relation: Ellipsis if child is Ellipsis else relation_map_to_dict(child)
        for relation, child in relation_map.items()
    }


def default_map(model: type[ormar.Model]) -> dict:
    """
    The default relation map of a model spelled out as a nested dict.

    :param model: model class
    :type model: type[ormar.Model]
    :return: nested dict of relation names, ``...`` at the leaves
    :rtype: dict
    """
    return relation_map_to_dict(relation_map=model._default_relation_map())


def path_count(tree: dict) -> int:
    """
    Number of relation paths of a nested relation dict, counting only the
    deepest paths (the leaves)::

        path_count(tree={"author": {"country": ...}, "tags": ...})  # -> 2

    :param tree: nested dict of relation names, ``...`` at the leaves
    :type tree: dict
    :return: number of leaf paths
    :rtype: int
    """
    return sum(
        1 if child is Ellipsis else path_count(tree=child) for child in tree.values()
    )


def ormar_models(concrete_only: bool = False) -> list[type[ormar.Model]]:
    """
    Every ``ormar.Model`` subclass declared so far in the test session::

        ormar_models(concrete_only=True)  # -> [Book, Author, ...]

    :param concrete_only: leave out abstract models and the classes whose
        definition raised before their ormar options were set
    :type concrete_only: bool
    :return: model classes, each once
    :rtype: list[type[ormar.Model]]
    """
    found: dict[type[ormar.Model], None] = {}
    pending = list(ormar.Model.__subclasses__())
    while pending:
        model = pending.pop()
        if model not in found:
            found[model] = None
            pending.extend(model.__subclasses__())
    if not concrete_only:
        return list(found)
    return [
        model
        for model in found
        if "__ormar_fields_validators__" in vars(model)
        and not model.ormar_config.abstract
    ]
