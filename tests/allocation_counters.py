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
            """
            :param instance: the new object, counted after ``init`` ran
            :type instance: Any
            """
            init(instance, *args, **kwargs)
            label = allocation_label(instance=instance)
            self.created[label] += 1
            self.references.append((label, weakref.ref(instance)))

        return counted_init

    def reset(self) -> None:
        """Forget everything counted so far."""
        self.created.clear()
        self.references.clear()

    def live(self) -> Counter[str]:
        """
        :return: counted objects still alive after a full collection
        :rtype: Counter[str]
        """
        gc.collect()
        return Counter(
            label for label, reference in self.references if reference() is not None
        )


FROZEN_BLOCKS = [0]
"""Number of ``frozen_heap`` blocks open, nested ones included."""


@contextmanager
def frozen_heap() -> Iterator[None]:
    """
    Move the objects alive before the block out of the garbage collector's
    reach inside it, so a full collection there scans only the objects made
    in the block: fast in a large test process. Inside an outer frozen block
    the heap is left as the outer block set it.

    Nesting is counted here, not read from ``gc.get_freeze_count()``: Python
    3.12 starts with objects already frozen, and another test may leave some
    frozen too. Leaving the outermost block unfreezes all of them, which only
    makes them collectable again.
    """
    outermost = FROZEN_BLOCKS[0] == 0
    if outermost:
        gc.freeze()
    FROZEN_BLOCKS[0] += 1
    try:
        yield
    finally:
        FROZEN_BLOCKS[0] -= 1
        if outermost:
            gc.unfreeze()
