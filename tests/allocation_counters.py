"""
Deterministic counters of the ormar objects a piece of code creates, for the
memory gates in ``tests/test_memory``.

``AllocationCounter.install`` wraps ``__init__`` of the tracked classes with
``monkeypatch``, so the counts come from ormar itself and do not depend on the
Python version, the platform or the database::

    counter = AllocationCounter()
    counter.install(monkeypatch=monkeypatch)
    rows = await Track.objects.all()
    counter.created  # -> Counter({"Track": 10, "Album": 10, "Relation": 10})

Models are counted by their ``RelationsManager`` (every model builds one), under
the model class name; other objects under their class name.

``live(collect=False)`` inside ``gc_disabled()`` shows what reference counting
alone frees, without the cyclic garbage collector.
"""

import gc
import weakref
from collections import Counter
from contextlib import contextmanager
from typing import Any, Callable, Iterator

from pytest import MonkeyPatch

from ormar.relations.querysetproxy import QuerysetProxy
from ormar.relations.relation import Relation
from ormar.relations.relation_manager import RelationsManager
from ormar.relations.relation_proxy import RelationProxy

TRACKED_CLASSES = (RelationsManager, Relation, RelationProxy, QuerysetProxy)
"""Classes whose instances are counted."""


def allocation_label(instance: Any) -> str:
    """
    :param instance: tracked object
    :type instance: Any
    :return: the model class name for a ``RelationsManager``, the class name
        for other objects
    :rtype: str
    """
    if isinstance(instance, RelationsManager):
        return instance.owner.__class__.__name__
    return type(instance).__name__


class AllocationCounter:
    """Counts the tracked objects created while installed, and which still live."""

    def __init__(self) -> None:
        self.created: Counter[str] = Counter()
        self.references: list[tuple[str, weakref.ref]] = []

    def install(self, monkeypatch: MonkeyPatch) -> None:
        """
        Start counting; ``monkeypatch`` restores the classes after the test.

        :param monkeypatch: pytest monkeypatch fixture
        :type monkeypatch: MonkeyPatch
        """
        for tracked_cls in TRACKED_CLASSES:
            monkeypatch.setattr(
                tracked_cls, "__init__", self.counting(init=tracked_cls.__init__)
            )

    def counting(self, init: Callable[..., None]) -> Callable[..., None]:
        """
        :param init: original ``__init__``
        :type init: Callable[..., None]
        :return: ``__init__`` that also records the new object
        :rtype: Callable[..., None]
        """

        def counted_init(instance: Any, *args: Any, **kwargs: Any) -> None:
            init(instance, *args, **kwargs)
            label = allocation_label(instance=instance)
            self.created[label] += 1
            self.references.append((label, weakref.ref(instance)))

        return counted_init

    def reset(self) -> None:
        """Forget everything counted so far."""
        self.created.clear()
        self.references.clear()

    def live(self, collect: bool = True) -> Counter[str]:
        """
        :param collect: run a full collection first; without it only what
            reference counting freed is gone
        :type collect: bool
        :return: counted objects still alive
        :rtype: Counter[str]
        """
        if collect:
            gc.collect()
        return Counter(
            label for label, reference in self.references if reference() is not None
        )


@contextmanager
def gc_disabled() -> Iterator[None]:
    """
    Switch the cyclic garbage collector off inside the block, so only
    reference counting frees objects; a full collection runs first, so no
    earlier garbage is left behind.
    """
    gc.collect()
    gc.disable()
    try:
        yield
    finally:
        gc.enable()


@contextmanager
def frozen_heap() -> Iterator[None]:
    """
    Move the objects alive before the block out of the garbage collector's
    reach inside it, so a full collection there scans only the objects made
    in the block: fast in a large test process.
    """
    gc.freeze()
    try:
        yield
    finally:
        gc.unfreeze()
