import pickle
from typing import Any

import pytest
from pydantic import PrivateAttr

import ormar
from tests.lifespan import init_tests
from tests.settings import create_config

base_ormar_config = create_config()


class Subscription(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="subscriptions")

    id: int = ormar.Integer(primary_key=True)
    stripe_subscription_id: str = ormar.String(nullable=False, max_length=256)

    _add_payments: list[str] = PrivateAttr(default_factory=list)

    def add_payment(self, payment: str):
        self._add_payments.append(payment)


class Hooked(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hooked")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)

    def model_post_init(self, context: Any) -> None:
        self.name = self.name.upper()


class HookedWithPrivate(ormar.Model):
    ormar_config = base_ormar_config.copy(tablename="hooked_with_private")

    id: int = ormar.Integer(primary_key=True)
    name: str = ormar.String(max_length=50)

    _calls: list[str] = PrivateAttr(default_factory=list)

    def model_post_init(self, context: Any) -> None:
        self._calls.append(self.name)


create_test_database = init_tests(base_ormar_config)


def test_private_attribute():
    sub = Subscription(stripe_subscription_id="2312312sad231")
    sub.add_payment("test")


@pytest.mark.parametrize("method", ["__init__", "model_construct"])
@pytest.mark.parametrize(
    "model_class, name, private",
    [
        pytest.param(Hooked, "ANNA", None, id="hook"),
        pytest.param(
            HookedWithPrivate, "anna", {"_calls": ["anna"]}, id="hook_and_private"
        ),
    ],
)
def test_model_with_post_init_pickles(model_class, name, private, method):
    build = model_class if method == "__init__" else model_class.model_construct
    model = build(id=1, name="anna")
    restored = pickle.loads(pickle.dumps(model))

    for hooked in (model, restored):
        assert (hooked.id, hooked.name) == (1, name)
        assert hooked.__pydantic_private__ == private
