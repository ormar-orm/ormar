import decimal
from typing import TYPE_CHECKING, Any, Optional, Sequence, TypeVar, Union

try:
    from typing import Protocol
except ImportError:  # pragma: nocover
    from typing_extensions import Protocol  # type: ignore

if TYPE_CHECKING:  # noqa: C901; #pragma nocover
    from ormar import Model
    from ormar.queryset.prefetch import Prefetch
    from ormar.relations.querysetproxy import QuerysetProxy

#: Python type of a field ``sum()`` and ``avg()`` take, for their overloads
NumberT = TypeVar("NumberT", int, float, decimal.Decimal)
#: Python type of a field ``min()`` and ``max()`` take, for their overloads
ValueT = TypeVar("ValueT")


class QuerySetProtocol(Protocol):  # pragma: nocover
    def filter(self, **kwargs: Any) -> "QuerysetProxy":  # noqa: A003, A001
        ...

    def exclude(self, **kwargs: Any) -> "QuerysetProxy":  # noqa: A003, A001
        ...

    def select_related(self, related: Union[list, str]) -> "QuerysetProxy": ...

    def prefetch_related(
        self, related: Union[list, str, "Prefetch"]
    ) -> "QuerysetProxy": ...

    async def exists(self) -> bool: ...

    async def count(self, distinct: bool = True) -> int: ...

    async def clear(self) -> int: ...

    def limit(self, limit_count: int) -> "QuerysetProxy": ...

    def offset(self, offset: int) -> "QuerysetProxy": ...

    async def first(self, **kwargs: Any) -> "Model": ...

    async def get(self, **kwargs: Any) -> "Model": ...

    async def all(  # noqa: A003, A001
        self, **kwargs: Any
    ) -> Sequence[Optional["Model"]]: ...

    async def create(self, **kwargs: Any) -> "Model": ...

    async def update(self, each: bool = False, **kwargs: Any) -> int: ...

    async def update_returning(
        self, each: bool = False, **kwargs: Any
    ) -> Sequence["Model"]: ...

    async def get_or_create(
        self,
        _defaults: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> tuple["Model", bool]: ...

    async def update_or_create(self, **kwargs: Any) -> "Model": ...

    def fields(self, columns: Union[list, str, set, dict]) -> "QuerysetProxy": ...

    def exclude_fields(
        self, columns: Union[list, str, set, dict]
    ) -> "QuerysetProxy": ...

    def order_by(self, columns: Union[list, str]) -> "QuerysetProxy": ...

    def annotate(self, **expressions: Any) -> "QuerysetProxy": ...
