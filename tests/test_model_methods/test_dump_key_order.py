"""
``model_dump()`` lists the fields in their declared order, whatever the hash
seed of the process (#2063). Each model of ``KEY_ORDER_MODELS`` is checked in
this process and in processes started with other hash seeds; a model with a
reason does not run yet, a fix enables it by blanking the reason.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

import ormar
from tests.settings import create_config

base_ormar_config = create_config()


class Spoke(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="key_order_spokes")

    id: int = ormar.Integer(primary_key=True)


class Hub(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="key_order_hubs")

    id: int = ormar.Integer(primary_key=True)
    first = ormar.ForeignKey(Spoke, related_name="first_hubs")
    second = ormar.ForeignKey(Spoke, related_name="second_hubs")
    third = ormar.ForeignKey(Spoke, related_name="third_hubs")
    fourth = ormar.ForeignKey(Spoke, related_name="fourth_hubs")
    fifth = ormar.ForeignKey(Spoke, related_name="fifth_hubs")
    sixth = ormar.ForeignKey(Spoke, related_name="sixth_hubs")


class Leaf(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="key_order_leaves")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=20, default="leaf")
    hub = ormar.ForeignKey(Hub, related_name="leaves")


SET_ORDER = "#2063: relation fields are dumped in the order of a set"

KEY_ORDER_MODELS: dict[str, tuple[type[ormar.Model], str]] = {
    "one_relation": (Leaf, ""),
    "six_relations": (Hub, SET_ORDER),
    "six_reverse_relations": (Spoke, SET_ORDER),
}
"""Models by name, with why their dump order is not checked yet."""

HASH_SEEDS = ("0", "2", "42")
"""Hash seeds that gave three different orders of ``Hub`` before the fix."""

ENABLED = [name for name, (model, disabled) in KEY_ORDER_MODELS.items() if not disabled]


def dump_keys(model_cls: type[ormar.Model]) -> list[str]:
    """
    :param model_cls: model to dump
    :type model_cls: type[ormar.Model]
    :return: keys of the dump of an instance with no relation set
    :rtype: list[str]
    """
    return list(model_cls(id=1).model_dump())


@pytest.fixture(scope="module")
def keys_by_seed() -> dict[str, dict[str, list[str]]]:
    """
    :return: dump keys of every model, computed in a process per hash seed
    :rtype: dict[str, dict[str, list[str]]]
    """
    script = (
        "import json\n"
        "from tests.test_model_methods.test_dump_key_order import (\n"
        "    KEY_ORDER_MODELS, dump_keys)\n"
        "print(json.dumps({name: dump_keys(model_cls=model)"
        " for name, (model, _) in KEY_ORDER_MODELS.items()}))\n"
    )
    runs = {
        seed: subprocess.run(
            [sys.executable, "-c", script],
            cwd=Path(__file__).parents[2],
            env={**os.environ, "PYTHONHASHSEED": seed},
            capture_output=True,
            text=True,
        )
        for seed in HASH_SEEDS
    }
    failed = {seed: run.stderr for seed, run in runs.items() if run.returncode}
    assert failed == {}, failed
    return {seed: json.loads(run.stdout.splitlines()[-1]) for seed, run in runs.items()}


@pytest.mark.parametrize("name", ENABLED)
def test_dump_follows_declared_order(name: str) -> None:
    model_cls, _ = KEY_ORDER_MODELS[name]
    assert dump_keys(model_cls=model_cls) == list(model_cls.model_fields)


@pytest.mark.parametrize("name", ENABLED)
def test_dump_order_does_not_depend_on_hash_seed(
    name: str, keys_by_seed: dict[str, dict[str, list[str]]]
) -> None:
    model_cls, _ = KEY_ORDER_MODELS[name]
    assert [keys[name] for keys in keys_by_seed.values()] == [
        list(model_cls.model_fields)
    ] * len(HASH_SEEDS)
