"""
Ways of rebuilding a model from another one, shared by the round-trip matrix
and the copy memory gate.
"""

import copy
import pickle
from typing import Callable

import ormar

REBUILDS: dict[str, Callable[[ormar.Model], ormar.Model]] = {
    "pickle": lambda model: pickle.loads(pickle.dumps(model)),
    "dump_init": lambda model: type(model)(**model.model_dump()),
    "model_validate": lambda model: type(model).model_validate(model.model_dump()),
    "model_validate_json": lambda model: type(model).model_validate_json(
        model.model_dump_json()
    ),
    "copy": copy.copy,
    "deepcopy": copy.deepcopy,
    "model_copy": lambda model: model.model_copy(),
    "model_copy_deep": lambda model: model.model_copy(deep=True),
}
"""Rebuilds by name: each returns a new model built from the given one."""
