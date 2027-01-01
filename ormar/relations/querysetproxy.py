import decimal
from _weakref import CallableProxyType
from typing import (  # noqa: I100, I201
    TYPE_CHECKING,
    Any,
    AsyncGenerator,
    Generic,
    Literal,
    MutableSequence,
    Optional,
    Sequence,
    TypeVar,
    Union,
    cast,
    overload,
)

import ormar  # noqa: I100, I202
from ormar.exceptions import ModelPersistenceError, NoMatch, QueryDefinitionError
from ormar.protocols.queryset_protocol import NumberT, ValueT
from ormar.relations.utils import is_dead_proxy, required_key_error

if TYPE_CHECKING:  # pragma no cover
    from ormar import (
        ForeignKeyField,
        ManyToManyField,
        OrderAction,
        Random,
        RandomOrder,
        RelationType,
    )
    from ormar.models import Model, T
    from ormar.queryset import FieldAccessor, QuerySet
    from ormar.queryset.prefetch import Prefetch
    from ormar.relations import Relation
else:
    T = TypeVar("T", bound="Model")


class QuerysetProxy(Generic[T]):
    """
    Exposes QuerySet methods on relations, but also handles creating and removing
    of through Models for m2m relations.
    """

    if TYPE_CHECKING:  # pragma no cover
        relation: "Relation"

    def __init__(
        self,
        relation: "Relation",
        to: type["T"],
        type_: "RelationType",
        qryset: Optional["QuerySet[T]"] = None,
    ) -> None:
        """
        Builds the queryset of the related models of the relation owner.

        :param relation: weak handle to the relation (``Relation._weak_self``),
            which raises ``ReferenceError`` once the owner is gone
        :type relation: Relation
        :param to: model the relation leads to
        :type to: type[Model]
        :param type_: type of the relation
        :type type_: RelationType
        :param qryset: queryset of the related models, set later by the
            ``RelationProxy`` when not given
        :type qryset: Optional[QuerySet]
        """
        self.relation: "Relation" = relation
        self._queryset: Optional["QuerySet[T]"] = qryset
        self.type_: "RelationType" = type_
        self._owner: Union[CallableProxyType, "Model"] = relation._owner
        self.related_field_name = self._owner.ormar_config.model_fields[
            self.relation.field_name
        ].get_related_name()
        self.to: type[T] = to
        self.related_field = to.ormar_config.model_fields[self.related_field_name]
        self.owner_pk_value = self._owner.pk
        self.through_model_name = (
            self.related_field.through.get_name()
            if self.type_ == ormar.RelationType.MULTIPLE
            else ""
        )

    @property
    def queryset(self) -> "QuerySet[T]":
        """
        Returns queryset if it's set, AttributeError otherwise.
        :return: QuerySet
        :rtype: QuerySet
        """
        if not self._queryset:
            raise AttributeError  # pragma: no cover
        return self._queryset

    @queryset.setter
    def queryset(self, value: "QuerySet") -> None:
        """
        set's the queryset. Initialized in RelationProxy.
        :param value: QuerySet
        :type value: QuerySet
        """
        self._queryset = value

    def _assign_child_to_parent(self, child: Optional["T"]) -> None:
        """
        Registers child in parents RelationManager.

        :param child: child to register on parent side.
        :type child: Model
        """
        if child:
            owner = cast("Model", self._owner)
            field = owner.ormar_config.model_fields[self.relation.field_name]
            # a loaded child holds the owner already: it is registered without
            # the checks of an assignment by the user
            field.expand_relationship(value=child, child=owner)

    def _register_related(self, child: Union["T", Sequence[Optional["T"]]]) -> None:
        """
        Registers child/ children in parents RelationManager.

        :param child: child or list of children models to register.
        :type child: Union[Model,list[Model]]
        """
        if isinstance(child, list):
            for subchild in child:
                self._assign_child_to_parent(subchild)
        else:
            assert isinstance(child, ormar.Model)
            child = cast("T", child)
            self._assign_child_to_parent(child)

    def _clean_items_on_load(self) -> None:
        """
        Cleans the current list of the related models.
        """
        self.relation.remove_all()

    def _get_through_columns(self) -> tuple[str, str]:
        """
        Returns names of the through model columns pointing to the owner and
        the child, resolving the side of self-referencing m2m relations.

        :return: owner column name and child column name
        :rtype: tuple[str, str]
        """
        field = cast("ManyToManyField", self.related_field)
        return field.through_target_field_name(), field.through_owner_field_name()

    def _get_through_link_kwargs(self, child_pk: Any) -> dict[str, Any]:
        """
        Returns filter kwargs matching the through model rows linking the owner
        with the child of given primary key.

        Example::

            post.tags.queryset_proxy._get_through_link_kwargs(child_pk=2)
            # -> {"post": 1, "tag": 2}, post.pk == 1

        :param child_pk: primary key of the child
        :type child_pk: Any
        :return: through column names mapped to owner and child pk values
        :rtype: dict[str, Any]
        """
        owner_column, child_column = self._get_through_columns()
        return {owner_column: self._owner.pk, child_column: child_pk}

    async def create_through_instance(self, child: "T", **kwargs: Any) -> None:
        """
        Crete a through model instance in the database for m2m relations.

        :param kwargs: dict of additional keyword arguments for through instance
        :type kwargs: Any
        :param child: child model instance
        :type child: Model
        """
        model_cls = self.relation.through
        final_kwargs = {**self._get_through_link_kwargs(child_pk=child.pk), **kwargs}
        if child.pk is None:
            raise ModelPersistenceError(
                f"You cannot save {child.get_name()} "
                f"model without primary key set! \n"
                f"Save the child model first."
            )
        await model_cls(**final_kwargs).save()

    async def update_through_instance(self, child: "T", **kwargs: Any) -> None:
        """
        Updates a through model instance in the database for m2m relations.
        Without kwargs only checks that the through instance exists.

        :param kwargs: dict of additional keyword arguments for through instance
        :type kwargs: Any
        :param child: child model instance
        :type child: Model
        """
        model_cls = self.relation.through
        through_model = await model_cls.objects.get(
            **self._get_through_link_kwargs(child_pk=child.pk)
        )
        if kwargs:
            await through_model.update(_partial=True, **kwargs)

    async def upsert_through_instance(self, child: "T", **kwargs: Any) -> None:
        """
        Updates a through model instance in the database for m2m relations if
        it already exists, else creates one.

        :param kwargs: dict of additional keyword arguments for through instance
        :type kwargs: Any
        :param child: child model instance
        :type child: Model
        """
        try:
            await self.update_through_instance(child=child, **kwargs)
        except NoMatch:
            await self.create_through_instance(child=child, **kwargs)

    async def link_through_instance(self, child: "T", **kwargs: Any) -> bool:
        """
        Writes the through model row linking the owner with ``child`` for
        ``save_related()``: inserts it, or writes the given fields whose
        stored value differs, and tells whether it wrote anything, so a link
        whose row already holds the values is not written again.

        Example::

            await post.tags.queryset_proxy.link_through_instance(child=news, sort=1)
            # -> True, the through row of news is inserted with sort=1
            await post.tags.queryset_proxy.link_through_instance(child=news, sort=1)
            # -> False, the row holds sort=1 already
            await post.tags.queryset_proxy.link_through_instance(child=news, sort=2)
            # -> True, UPDATE ... SET sort=2

        :param child: child model instance
        :type child: Model
        :param kwargs: fields of the through model
        :type kwargs: Any
        :return: whether the through row was inserted or updated
        :rtype: bool
        """
        try:
            through_model = await self.relation.through.objects.get(
                **self._get_through_link_kwargs(child_pk=child.pk)
            )
        except NoMatch:
            await self.create_through_instance(child=child, **kwargs)
            return True
        changed = {
            name: value
            for name, value in kwargs.items()
            if getattr(through_model, name) != value
        }
        if changed:
            await through_model.update(_partial=True, **changed)
        return bool(changed)

    async def delete_through_instance(self, child_pk: Any) -> int:
        """
        Removes the through model instances linking the owner with the child of
        given primary key from the database for m2m relations. The child
        itself is neither deleted nor removed from the list in memory.

        Example::

            await post.tags.add(item=news)  # news.pk == 1
            await post.tags.queryset_proxy.delete_through_instance(child_pk=1)  # -> 1
            await post.tags.queryset_proxy.delete_through_instance(child_pk=1)  # -> 0

        :param child_pk: primary key of the child
        :type child_pk: Any
        :return: number of removed through model instances
        :rtype: int
        """
        model_cls = self.relation.through
        links = await model_cls.objects.filter(
            **self._get_through_link_kwargs(child_pk=child_pk)
        ).all()
        for link_instance in links:
            await link_instance.delete()
        return len(links)

    async def exists(self) -> bool:
        """
        Returns a bool value to confirm if there are rows matching the given criteria
        (applied with `filter` and `exclude` if set).

        Actual call delegated to QuerySet.

        :return: result of the check
        :rtype: bool
        """
        return await self.queryset.exists()

    async def count(self, distinct: bool = True) -> int:
        """
        Returns number of rows matching the given criteria
        (applied with `filter` and `exclude` if set before).
        If `distinct` is `True` (the default), this will return
        the number of primary rows selected. If `False`,
        the count will be the total number of rows returned
        (including extra rows for `one-to-many` or `many-to-many`
        left `select_related` table joins).
        `False` is the legacy (buggy) behavior for workflows that depend on it.

        Actual call delegated to QuerySet.

        :param distinct: flag if the primary table rows should be distinct or not
        :return: number of rows
        :rtype: int
        """
        return await self.queryset.count(distinct=distinct)

    @overload
    async def max(self, columns: str) -> Any: ...  # noqa: A003

    @overload
    async def max(self, columns: list) -> Any: ...  # noqa: A003

    @overload
    async def max(self, columns: Optional[ValueT]) -> Optional[ValueT]: ...  # noqa: A003

    async def max(self, columns: Any) -> Any:  # noqa: A003
        """
        Returns max value of columns for rows matching the given criteria
        (applied with `filter` and `exclude` if set before), None when no row
        matches. The value has the type of the field.

        Actual call delegated to QuerySet.

        Example::

            await shop.sales.max(columns="day")  # datetime.date(2022, 1, 1)

        :param columns: dunder path or field accessor of the column, or a
            list of them
        :type columns: Union[str, FieldAccessor, list]
        :return: max value of the column, or values by column if several
            columns were passed
        :rtype: Any
        """
        return await self.queryset.max(columns=columns)

    @overload
    async def min(self, columns: str) -> Any: ...  # noqa: A003

    @overload
    async def min(self, columns: list) -> Any: ...  # noqa: A003

    @overload
    async def min(self, columns: Optional[ValueT]) -> Optional[ValueT]: ...  # noqa: A003

    async def min(self, columns: Any) -> Any:  # noqa: A003
        """
        Returns min value of columns for rows matching the given criteria
        (applied with `filter` and `exclude` if set before), None when no row
        matches. The value has the type of the field.

        Actual call delegated to QuerySet.

        Example::

            await shop.sales.min(columns="items")  # 1

        :param columns: dunder path or field accessor of the column, or a
            list of them
        :type columns: Union[str, FieldAccessor, list]
        :return: min value of the column, or values by column if several
            columns were passed
        :rtype: Any
        """
        return await self.queryset.min(columns=columns)

    @overload
    async def sum(self, columns: str) -> Any: ...  # noqa: A003

    @overload
    async def sum(self, columns: list) -> Any: ...  # noqa: A003

    @overload
    async def sum(self, columns: Optional[NumberT]) -> NumberT: ...  # noqa: A003

    async def sum(self, columns: Any) -> Any:  # noqa: A003
        """
        Returns sum value of columns for rows matching the given criteria
        (applied with `filter` and `exclude` if set before). The sum has the
        type of the field (``int``, ``float`` or ``Decimal``) and is zero when
        no row matches.

        Actual call delegated to QuerySet.

        Example::

            await shop.sales.sum(columns="items")  # 3
            await empty_shop.sales.sum(columns="items")  # 0

        :param columns: dunder path or field accessor of a numeric column, or
            a list of them
        :type columns: Union[str, FieldAccessor, list]
        :return: sum of the column, or sums by column if several columns
            were passed
        :rtype: Union[int, float, Decimal, dict]
        """
        return await self.queryset.sum(columns=columns)

    @overload
    async def avg(self, columns: str) -> Any: ...

    @overload
    async def avg(self, columns: list) -> Any: ...

    @overload
    async def avg(  # type: ignore[overload-overlap]
        self, columns: Optional[float]
    ) -> Optional[float]: ...

    @overload
    async def avg(
        self, columns: Optional[decimal.Decimal]
    ) -> Optional[decimal.Decimal]: ...

    async def avg(self, columns: Any) -> Any:
        """
        Returns avg value of columns for rows matching the given criteria
        (applied with `filter` and `exclude` if set before), None when no row
        matches: a ``float`` for an integer or float field, a ``Decimal`` for a
        decimal field.

        Actual call delegated to QuerySet.

        Example::

            await shop.sales.avg(columns="price")  # Decimal("1.75")
            await empty_shop.sales.avg(columns="items")  # None

        :param columns: dunder path or field accessor of a numeric column, or
            a list of them
        :type columns: Union[str, FieldAccessor, list]
        :return: average of the column, or averages by column if several
            columns were passed
        :rtype: Union[float, Decimal, None, dict]
        """
        return await self.queryset.avg(columns=columns)

    async def clear(self, keep_reversed: bool = True) -> int:
        """
        Removes all related models from given relation.

        Removes all through models for m2m relation.

        For reverse FK relations keep_reversed flag marks if the reversed models
        should be kept or deleted from the database too (False means that models
        will be deleted, and not only removed from relation).

        The related models loaded in the relation are unlinked from the owner in
        memory too, as after ``remove()``.

        Example::

            await post.tags.add(item=news)
            await post.tags.add(item=tech)
            await post.tags.clear()  # -> 2, both through rows are deleted
            post.tags  # -> []
            await Tag.objects.count()  # -> 2, the tags stay

            # an album with 2 tracks
            await album.tracks.clear()  # -> 2, the tracks stay, album=None
            # or
            await album.tracks.clear(keep_reversed=False)  # -> 2, deleted

        :param keep_reversed: flag if reverse models in reverse FK should be deleted
        or not, keep_reversed=False deletes them from database.
        :type keep_reversed: bool
        :raises ModelPersistenceError: when reverse models with a required
            foreign key exist and would be kept, before anything changes
        :return: number of deleted models
        :rtype: int
        """
        if self.type_ == ormar.RelationType.MULTIPLE:
            queryset = ormar.QuerySet(model_cls=self.relation.through)  # type: ignore
            owner_column = self.related_field.get_relation_name()  # type: ignore
        else:
            queryset = ormar.QuerySet(model_cls=self.relation.to)  # type: ignore
            owner_column = self.related_field_name
        kwargs = {owner_column: self._owner}
        if keep_reversed and self.type_ == ormar.RelationType.REVERSE:
            if (
                not self.related_field.nullable
                and await queryset.filter(_exclude=False, **kwargs).exists()
            ):
                raise required_key_error(
                    children=f"the {self.to.get_name()} rows",
                    owner_name=self._owner.get_name(),
                    field_name=owner_column,
                )
            update_kwrgs = {f"{owner_column}": None}
            result = await queryset.filter(_exclude=False, **kwargs).update(
                each=False, **update_kwrgs
            )
        else:
            result = await queryset.delete(**kwargs)  # type: ignore
        self._unlink_cleared(keep_reversed=keep_reversed)
        return result

    def _unlink_cleared(self, keep_reversed: bool) -> None:
        """
        Unlinks the related models loaded in the relation, after ``clear()``
        changed their rows: none is listed by the owner any more and a many to
        many item no longer lists the owner back. A reverse child whose foreign
        key holds the owner row (the rows ``clear()`` changed) no longer points
        at the owner, and is marked as not saved when it was deleted, as after
        ``remove()``.

        :param keep_reversed: whether reverse children were kept, not deleted
        :type keep_reversed: bool
        """
        related = self.relation.related_models
        # a list never read holds no loaded models
        items = (
            [item for item in related if not is_dead_proxy(value=item)]
            if isinstance(related, MutableSequence)
            else []
        )
        # emptied first, so unlinking each item finds nothing left to drop
        self._clean_items_on_load()
        back_name = self.related_field_name
        if self.type_ == ormar.RelationType.MULTIPLE:
            for item in items:
                item._orm.remove(name=back_name, child=self._owner)
        else:
            link = cast("ForeignKeyField", self.related_field).link
            owner_key = link.values_for(related=self._owner)
            for item in items:
                if link.values_for(related=getattr(item, back_name)) != owner_key:
                    continue
                item._orm.detach(name=back_name)
                if not keep_reversed:
                    item._mark_deleted()

    async def values(
        self,
        fields: Union[list, str, set, dict, None] = None,
        exclude_through: bool = False,
    ) -> list:
        """
        Return a list of dictionaries with column values in order of the fields
        passed or all fields from queried models.

        With ``fields`` the keys come in the order of ``fields`` (a set has no
        order, so its fields come in model order); columns not named, like
        those of through models, come after them.

        To filter for given row use filter/exclude methods before values,
        to limit number of rows use limit/offset or paginate before values.

        Note that it always return a list even for one row from database.

        Example::

            genre = await Genre.objects.get(name="scifi")
            await genre.books.values(fields=["pages", "title"])
            # [{"pages": 100, "title": "Dune"}]

        :param exclude_through: flag if through models should be excluded
        :type exclude_through: bool
        :param fields: field name or list of field names to extract from db
        :type fields:  Union[list, str, set, dict]
        :return: one dictionary per row
        :rtype: list
        """
        return await self.queryset.values(
            fields=fields, exclude_through=exclude_through
        )

    async def values_list(
        self,
        fields: Union[list, str, set, dict, None] = None,
        flatten: bool = False,
        exclude_through: bool = False,
    ) -> list:
        """
        Return a list of tuples with column values in order of the fields passed or
        all fields from queried models.

        With ``fields`` the values come in the order of ``fields``, so they can be
        unpacked in that order (a set has no order, so its fields come in model
        order); columns not named, like those of through models, come after
        them.

        When one field is passed you can flatten the list of tuples into list of values
        of that single field.

        To filter for given row use filter/exclude methods before values,
        to limit number of rows use limit/offset or paginate before values.

        Note that it always return a list even for one row from database.

        Example::

            genre = await Genre.objects.get(name="scifi")
            await genre.books.values_list(fields=["pages", "title"])
            # [(100, "Dune")]
            await genre.books.values_list(
                fields="title", flatten=True, exclude_through=True
            )
            # ["Dune"]

        :param exclude_through: flag if through models should be excluded
        :type exclude_through: bool
        :param fields: field name or list of field names to extract from db
        :type fields: Union[str, list[str]]
        :param flatten: when one field is passed you can flatten the list of tuples
        :type flatten: bool
        :return: one tuple per row, or one value per row when flattened
        :rtype: list
        """
        return await self.queryset.values(
            fields=fields,
            exclude_through=exclude_through,
            _as_dict=False,
            _flatten=flatten,
        )

    async def first(self, *args: Any, **kwargs: Any) -> "T":
        """
        Gets the first row from the db ordered by primary key column ascending.

        Actual call delegated to :meth:`QuerySet.first`, which always issues
        ``LIMIT 1`` and therefore never raises ``MultipleMatches``. Use
        :meth:`get` instead if you want to assert a single match.

        Passing args and/or kwargs is a shortcut and equals to calling
        ``filter(*args, **kwargs).first()``.

        List of related models is cleared before the call.

        :raises NoMatch: if no rows match the criteria
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model
        :rtype: Model
        """
        first = await self.queryset.first(*args, **kwargs)
        self._clean_items_on_load()
        self._register_related(first)
        return first

    async def first_or_none(self, *args: Any, **kwargs: Any) -> Optional["T"]:
        """
        Gets the first row from the db ordered by primary key column ascending.

        Behaves like :meth:`first` but returns ``None`` instead of raising
        ``NoMatch`` when no row matches.

        Passing args and/or kwargs is a shortcut and equals to calling
        ``filter(*args, **kwargs).first_or_none()``.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model or None
        :rtype: Optional[Model]
        """
        first = await self.queryset.first_or_none(*args, **kwargs)
        self._clean_items_on_load()
        if first is not None:
            self._register_related(first)
        return first

    async def last(self, *args: Any, **kwargs: Any) -> "T":
        """
        Gets the last row from the db ordered by primary key column descending.

        Actual call delegated to :meth:`QuerySet.last`, which always issues
        ``LIMIT 1`` and therefore never raises ``MultipleMatches``. Use
        :meth:`get` instead if you want to assert a single match.

        Passing args and/or kwargs is a shortcut and equals to calling
        ``filter(*args, **kwargs).last()``.

        List of related models is cleared before the call.

        :raises NoMatch: if no rows match the criteria
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model
        :rtype: Model
        """
        last = await self.queryset.last(*args, **kwargs)
        self._clean_items_on_load()
        self._register_related(last)
        return last

    async def last_or_none(self, *args: Any, **kwargs: Any) -> Optional["T"]:
        """
        Gets the last row from the db ordered by primary key column descending.

        Behaves like :meth:`last` but returns ``None`` instead of raising
        ``NoMatch`` when no row matches.

        Passing args and/or kwargs is a shortcut and equals to calling
        ``filter(*args, **kwargs).last_or_none()``.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model or None
        :rtype: Optional[Model]
        """
        last = await self.queryset.last_or_none(*args, **kwargs)
        self._clean_items_on_load()
        if last is not None:
            self._register_related(last)
        return last

    async def get_or_none(self, *args: Any, **kwargs: Any) -> Optional["T"]:
        """
        Gets a single row from the db matching the criteria set by args/kwargs.

        Behaves like :meth:`get` but returns ``None`` instead of raising
        ``NoMatch`` when no row matches. ``MultipleMatches`` is still raised
        when criteria are provided and more than one row matches.

        Passing args and/or kwargs is a shortcut and equals to calling
        ``filter(*args, **kwargs).get_or_none()``.

        :raises MultipleMatches: when criteria are set (via ``filter``/``exclude``
            or args/kwargs) and more than one row matches them.
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model or None
        :rtype: Optional[Model]
        """
        try:
            get = await self.queryset.get(*args, **kwargs)
        except ormar.NoMatch:
            return None

        self._clean_items_on_load()
        self._register_related(get)
        return get

    async def get(self, *args: Any, **kwargs: Any) -> "T":
        """
        Gets a single row from the db matching the criteria set by args/kwargs.

        Passing args and/or kwargs is a shortcut and equals to calling
        ``filter(*args, **kwargs).get()``. Actual call is delegated to
        :meth:`QuerySet.get`; see its docstring for the full contract.

        When criteria are set (here or via chained :meth:`filter`/:meth:`exclude`)
        the query asserts that exactly one row matches: ``NoMatch`` is raised
        when none match and ``MultipleMatches`` when more than one matches.
        When no criteria are set, ``get()`` returns the last row of the table
        ordered by primary key descending.

        List of related models is cleared before the call.

        :raises NoMatch: if no rows match the criteria
        :raises MultipleMatches: when criteria are set and more than one row
            matches them.
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: returned model
        :rtype: Model
        """
        get = await self.queryset.get(*args, **kwargs)
        self._clean_items_on_load()
        self._register_related(get)
        return get

    async def all(self, *args: Any, **kwargs: Any) -> list["T"]:  # noqa: A003
        """
        Returns all rows from a database for given model for set filter options.

        Passing args and/or kwargs is a shortcut and equals to calling
        `filter(*args, **kwargs).all()`.

        If there are no rows meeting the criteria an empty list is returned.

        Actual call delegated to QuerySet.

        List of related models is cleared before the call.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: list of returned models
        :rtype: list[Model]
        """
        all_items = await self.queryset.all(*args, **kwargs)
        self._clean_items_on_load()
        self._register_related(all_items)
        return all_items

    async def iterate(  # noqa: A003
        self,
        *args: Any,
        **kwargs: Any,
    ) -> AsyncGenerator["T", None]:
        """
        Return async iterable generator for all rows from a database for given model.

        Passing args and/or kwargs is a shortcut and equals to calling
        `filter(*args, **kwargs).iterate()`.

        If there are no rows meeting the criteria an empty async generator is returned.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: asynchronous iterable generator of returned models
        :rtype: AsyncGenerator[Model]
        """

        async for item in self.queryset.iterate(*args, **kwargs):
            yield item

    @overload
    async def create(
        self, *, on_conflict: Literal["ignore"], **kwargs: Any
    ) -> Optional["T"]: ...

    @overload
    async def create(
        self,
        *,
        on_conflict: Literal["update"],
        conflict_target: Optional[list[str]] = None,
        update_fields: Optional[list[str]] = None,
        update_values: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> "T": ...

    @overload
    async def create(self, *, on_conflict: None = None, **kwargs: Any) -> "T": ...

    async def create(
        self,
        *,
        on_conflict: Optional[Literal["ignore", "update"]] = None,
        conflict_target: Optional[list[str]] = None,
        update_fields: Optional[list[str]] = None,
        update_values: Optional[dict[str, Any]] = None,
        **kwargs: Any,
    ) -> Optional["T"]:
        """
        Creates the model instance, saves it in a database and returns the updates model
        (with pk populated if not passed and autoincrement is set).

        The allowed kwargs are `Model` fields names and proper value types.

        For m2m relation the through model is created automatically.

        Actual call delegated to QuerySet.

        :raises QueryDefinitionError: for ``on_conflict`` on a many to many relation
        :param on_conflict: ``ignore`` to skip a conflicting row, ``update`` to
            update it (see ``QuerySet.create``), not for many to many relations
        :type on_conflict: Optional[Literal["ignore", "update"]]
        :param conflict_target: names of the fields of the unique key the row
            conflicts on, only with ``update``
        :type conflict_target: Optional[list[str]]
        :param update_fields: names of the fields updated from the inserted
            row, only with ``update``
        :type update_fields: Optional[list[str]]
        :param update_values: values or expressions set on conflict by field
            name, only with ``update`` (see ``QuerySet.create``)
        :type update_values: Optional[dict[str, Any]]
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: created model, ``None`` when the row was skipped
        :rtype: Optional[Model]
        """
        self.to.verify_writable()
        if on_conflict and self.type_ == ormar.RelationType.MULTIPLE:
            raise QueryDefinitionError(
                "on_conflict is not supported for many to many relations"
            )
        through_kwargs = kwargs.pop(self.through_model_name, {})
        if self.type_ == ormar.RelationType.REVERSE:
            kwargs[self.related_field_name] = self._owner
            # a conflicting row of another owner moves to this one, so the
            # created model belongs to the relation it was created through
            related = self.related_field_name
            if (
                (update_fields or update_values)
                and related not in (update_fields or ())
                and related not in (update_values or {})
            ):
                update_fields = [*(update_fields or ()), related]
        created = await self.queryset.create(
            on_conflict=on_conflict,
            conflict_target=conflict_target,
            update_fields=update_fields,
            update_values=update_values,
            **kwargs,
        )
        if created is None:
            return None
        self._register_related(created)
        if self.type_ == ormar.RelationType.MULTIPLE:
            await self.create_through_instance(created, **through_kwargs)
        return created

    def check_update_filtered(self, each: bool) -> None:
        """
        :param each: flag if all related models should be affected if no filter
            is passed
        :type each: bool
        :raises QueryDefinitionError: if the queryset has no filter besides the
            one on the parent model and ``each`` is not set
        """
        # queryset proxy always have one filter for pk of parent model
        if (
            not each
            and (len(self.queryset.filter_clauses) + len(self.queryset.exclude_clauses))
            == 1
        ):
            raise QueryDefinitionError(
                "You cannot update without filtering the queryset first. "
                "If you want to update all rows pass each=True."
            )

    async def update(self, each: bool = False, **kwargs: Any) -> int:
        """
        Updates the model table after applying the filters from kwargs.

        You have to either pass a filter to narrow down a query or explicitly pass
        each=True flag to affect whole table.

        :param each: flag if whole table should be affected if no filter is passed
        :type each: bool
        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: number of updated rows
        :rtype: int
        """
        self.check_update_filtered(each=each)

        through_kwargs = kwargs.pop(self.through_model_name, {})
        children = await self.queryset.all()
        for child in children:
            await child.update(_partial=True, **kwargs)  # type: ignore
            if self.type_ == ormar.RelationType.MULTIPLE and through_kwargs:
                await self.update_through_instance(
                    child=child,
                    **through_kwargs,  # type: ignore
                )
        return len(children)

    async def update_returning(self, each: bool = False, **kwargs: Any) -> list["T"]:
        """
        Updates the related models in one statement, like
        ``QuerySet.update_returning()``, and returns them as stored after the
        update. Unlike ``update()`` it runs no per-model ``update()``: no
        signals are sent and fields of the through model are not updated.

        You have to either pass a filter to narrow down a query or explicitly pass
        each=True flag to affect all related models.

        :param each: flag if all related models should be affected if no filter
            is passed
        :type each: bool
        :param kwargs: fields names and proper value types, or column expressions
        :type kwargs: Any
        :return: updated models
        :rtype: list[Model]
        """
        self.check_update_filtered(each=each)
        return await self.queryset.update_returning(each=True, **kwargs)

    async def get_or_create(
        self,
        _defaults: Optional[dict[str, Any]] = None,
        *args: Any,
        **kwargs: Any,
    ) -> tuple["T", bool]:
        """
        Combination of create and get methods.

        Tries to get a row meeting the criteria for kwargs
        and if `NoMatch` exception is raised
        it creates a new one with given kwargs and _defaults.

        If a concurrent caller wins the race and creates a matching row
        between this call's ``get`` and ``create``, the ``create`` raises
        ``sqlalchemy.exc.IntegrityError`` and ``get`` is retried once.
        If the retry still finds no row, the original ``IntegrityError`` is
        re-raised because the violation isn't a race but a legitimate
        constraint conflict (e.g. a different unique key). Inside a transaction
        the ``create`` runs in a savepoint, so the transaction stays usable.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :param _defaults: default values for creating object
        :type _defaults: Optional[dict[str, Any]]
        :return: model instance and a boolean
        :rtype: tuple("T", bool)
        """
        _defaults = _defaults or {}
        return await ormar.queryset.utils.get_or_create_with_retry(
            database=self.queryset.model_config.database,
            get=lambda: self.get(*args, **kwargs),
            create=lambda: self.create(**{**kwargs, **_defaults}),
        )

    async def update_or_create(self, **kwargs: Any) -> "T":
        """
        Updates the model, or in case there is no match in database creates a new one.

        If a pk is supplied but no row exists with that pk, a new row is
        created with the supplied pk and field values rather than raising
        ``NoMatch``.

        Actual call delegated to QuerySet.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: updated or created model
        :rtype: Model
        """
        key = self.queryset.model_config.pk
        kwargs = key.expand_pk_kwarg(kwargs=kwargs)
        if (
            self.type_ == ormar.RelationType.REVERSE
            and self.related_field_name in key.fields
        ):
            kwargs.setdefault(self.related_field_name, self._owner)
        lookup = key.lookup(kwargs=kwargs)
        if lookup is None:
            return await self.create(**kwargs)
        try:
            model = await self.queryset.get(**lookup)
        except NoMatch:
            return await self.create(**kwargs)
        return await model.update(_partial=True, **kwargs)

    def filter(  # noqa: A003, A001
        self, *args: Any, **kwargs: Any
    ) -> "QuerysetProxy[T]":
        """
        Allows you to filter by any `Model` attribute/field
        as well as to fetch instances, with a filter across an FK relationship.

        You can use special filter suffix to change the filter operands:

        *  exact - like `album__name__exact='Malibu'` (exact match)
        *  iexact - like `album__name__iexact='malibu'` (exact match case insensitive)
        *  contains - like `album__name__contains='Mal'` (sql like)
        *  icontains - like `album__name__icontains='mal'` (sql like case insensitive)
        *  in - like `album__name__in=['Malibu', 'Barclay']` (sql in)
        *  isnull - like `album__name__isnull=True` (sql is null)
           (isnotnull `album__name__isnull=False` (sql is not null))
        *  gt - like `position__gt=3` (sql >)
        *  gte - like `position__gte=3` (sql >=)
        *  lt - like `position__lt=3` (sql <)
        *  lte - like `position__lte=3` (sql <=)
        *  startswith - like `album__name__startswith='Mal'` (exact start match)
        *  istartswith - like `album__name__istartswith='mal'` (case insensitive)
        *  endswith - like `album__name__endswith='ibu'` (exact end match)
        *  iendswith - like `album__name__iendswith='IBU'` (case insensitive)

        Actual call delegated to QuerySet.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: filtered QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.filter(*args, **kwargs)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def exclude(self, *args: Any, **kwargs: Any) -> "QuerysetProxy[T]":  # noqa: A003, A001
        """
        Works exactly the same as filter and all modifiers (suffixes) are the same,
        but returns a *not* condition.

        So if you use `filter(name='John')` which is `where name = 'John'` in SQL,
        the `exclude(name='John')` equals to `where name <> 'John'`

        Note that all conditions are joined so if you pass multiple values it
        becomes a union of conditions.

        `exclude(name='John', age>=35)` will become
        `where not (name='John' and age>=35)`

        Actual call delegated to QuerySet.

        :param kwargs: fields names and proper value types
        :type kwargs: Any
        :return: filtered QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.exclude(*args, **kwargs)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def select_all(
        self,
        follow: bool = False,
        max_depth: Optional[int] = None,
        follow_reverse: Union[bool, int] = 0,
    ) -> "QuerysetProxy[T]":
        """
        By default adds only directly related models.

        If follow=True is set it adds also related models of related models.

        To not get stuck in an infinite loop as related models also keep a relation
        to parent model visited models set is kept.

        That way already visited models that are nested are loaded, but the load do not
        follow them inside. So Model A -> Model B -> Model C -> Model A -> Model X
        will load second Model A but will never follow into Model X.
        Nested relations of those kind need to be loaded manually.

        :param follow: flag to trigger deep save -
        by default only directly related models are saved
        with follow=True also related models of related models are saved
        :type follow: bool
        :param max_depth: number of relations to follow at most with follow=True
        :type max_depth: Optional[int]
        :param follow_reverse: number of first levels where follow=True also
            follows reverse and many to many relations, ``True`` = 1
        :type follow_reverse: Union[bool, int]
        :return: reloaded Model
        :rtype: Model
        """
        queryset = self.queryset.select_all(
            follow=follow, max_depth=max_depth, follow_reverse=follow_reverse
        )
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def select_related(self, related: Union[list, str]) -> "QuerysetProxy[T]":
        """
        Allows to prefetch related models during the same query.

        **With `select_related` always only one query is run against the database**,
        meaning that one (sometimes complicated) join is generated and later nested
        models are processed in python.

        To fetch related model use `ForeignKey` names.

        To chain related `Models` relation use double underscores between names.

        Actual call delegated to QuerySet.

        :param related: list of relation field names, can be linked by '__' to nest
        :type related: Union[list, str]
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.select_related(related)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def prefetch_related(
        self, related: Union[list, str, "Prefetch"]
    ) -> "QuerysetProxy[T]":
        """
        Allows to prefetch related models during query - but opposite to
        `select_related` each subsequent model is fetched in a separate database query.

        **With `prefetch_related` always one query per Model is run against the
        database**, meaning that you will have multiple queries executed one
        after another.

        To fetch related model use `ForeignKey` names.

        To chain related `Models` relation use double underscores between names.

        Actual call delegated to QuerySet.

        :param related: list of relation field names, can be linked by '__' to nest
        :type related: Union[list, str]
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.prefetch_related(related)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def paginate(self, page: int, page_size: int = 20) -> "QuerysetProxy[T]":
        """
        You can paginate the result which is a combination of offset and limit clauses.
        Limit is set to page size and offset is set to (page-1) * page_size.

        Actual call delegated to QuerySet.

        :param page_size: numbers of items per page
        :type page_size: int
        :param page: page number
        :type page: int
        :return: QuerySet
        :rtype: QuerySet
        """
        queryset = self.queryset.paginate(page=page, page_size=page_size)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def limit(self, limit_count: int) -> "QuerysetProxy[T]":
        """
        You can limit the results to desired number of parent models.

        Actual call delegated to QuerySet.

        :param limit_count: number of models to limit
        :type limit_count: int
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.limit(limit_count)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def offset(self, offset: int) -> "QuerysetProxy[T]":
        """
        You can also offset the results by desired number of main models.

        Actual call delegated to QuerySet.

        :param offset: numbers of models to offset
        :type offset: int
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.offset(offset)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def fields(self, columns: Union[list, str, set, dict]) -> "QuerysetProxy[T]":
        """
        With `fields()` you can select subset of model columns to limit the data load.

        Note that `fields()` and `exclude_fields()` works both for main models
        (on normal queries like `get`, `all` etc.)
        as well as `select_related` and `prefetch_related`
        models (with nested notation).

        You can select specified fields by passing a `str, list[str], set[str] or
        dict` with nested definition.

        To include related models use notation
        `{related_name}__{column}[__{optional_next} etc.]`.

        `fields()` can be called several times, building up the columns to select.

        If you include related models into `select_related()` call but you won't specify
        columns for those models in fields - implies a list of all fields for
        those nested models.

        Mandatory fields cannot be excluded as it will raise `ValidationError`,
         to exclude a field it has to be nullable.

        Pk column cannot be excluded - it's always auto added even if
        not explicitly included.

        You can also pass fields to include as dictionary or set.

        To mark a field as included in a dictionary use it's name as key
        and ellipsis as value.

        To traverse nested models use nested dictionaries.

        To include fields at last level instead of nested dictionary a set can be used.

        To include whole nested model specify model related field name and ellipsis.

        Actual call delegated to QuerySet.

        :param columns: columns to include
        :type columns: Union[list, str, set, dict]
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.fields(columns)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def exclude_fields(
        self, columns: Union[list, str, set, dict]
    ) -> "QuerysetProxy[T]":
        """
        With `exclude_fields()` you can select subset of model columns that will
        be excluded to limit the data load.

        It's the opposite of `fields()` method so check documentation above
        to see what options are available.

        Especially check above how you can pass also nested dictionaries
        and sets as a mask to exclude fields from whole hierarchy.

        Note that `fields()` and `exclude_fields()` works both for main models
        (on normal queries like `get`, `all` etc.)
        as well as `select_related` and `prefetch_related` models
        (with nested notation).

        Mandatory fields cannot be excluded as it will raise `ValidationError`,
        to exclude a field it has to be nullable.

        Pk column cannot be excluded - it's always auto added even
        if explicitly excluded.

        Actual call delegated to QuerySet.

        :param columns: columns to exclude
        :type columns: Union[list, str, set, dict]
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.exclude_fields(columns=columns)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def annotate(self, **expressions: Any) -> "QuerysetProxy[T]":
        """
        Add values computed by the database for each related row, by name,
        read with ``ormar.annotations_of()``.

        Actual call delegated to QuerySet.

        :param expressions: expressions by annotation name
        :type expressions: Any
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.annotate(**expressions)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def distinct(
        self, on: Union[str, "FieldAccessor", list, None] = None
    ) -> "QuerysetProxy[T]":
        """
        Keep distinct related rows: distinct values in ``values()``, or one
        row per combination of the ``on`` fields, the first in the order of
        ``order_by()``.

        Actual call delegated to QuerySet.

        Example::

            red = await Tag.objects.get(name="red")  # tag of Ann and Bob
            await red.authors.distinct().values_list("city", flatten=True)
            # -> ["Krakow", None]
            ann = await Author.objects.get(name="Ann")  # books 2000, 2010
            await (
                ann.books.distinct(on="author")
                .order_by("-year")
                .values_list("year", flatten=True)
            )
            # -> [2010]

        :param on: fields keeping one row per combination of their values
        :type on: Union[str, FieldAccessor, list, None]
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.distinct(on=on)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def group_by(
        self, columns: Union[str, "FieldAccessor", list]
    ) -> "QuerysetProxy[T]":
        """
        Group the related rows by fields and annotations, for ``values()``
        and ``values_list()`` returning one row per group.

        Actual call delegated to QuerySet.

        Example::

            ann = await Author.objects.get(name="Ann")  # books of 2000, 2010
            await (
                ann.books.group_by("author")
                .annotate(books=Count("id"), newest=Max("year"))
                .values()
            )
            # -> [{"author": 1, "books": 2, "newest": 2010}]

        :param columns: grouping fields and annotation names
        :type columns: Union[str, FieldAccessor, list]
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.group_by(columns=columns)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def having(self, **conditions: Any) -> "QuerysetProxy[T]":
        """
        Keep the groups of ``group_by()`` matching the conditions.

        Actual call delegated to QuerySet.

        Example::

            ann = await Author.objects.get(name="Ann")  # books of 2000, 2010
            await (
                ann.books.group_by("year")
                .having(year__gte=2005)
                .values_list("year", flatten=True)
            )
            # -> [2010]

        :param conditions: ``<name>__<operator>`` and the compared value
        :type conditions: Any
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.having(**conditions)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def order_by(
        self, columns: Union[list, str, "OrderAction", "RandomOrder", "Random"]
    ) -> "QuerysetProxy[T]":
        """
        With `order_by()` you can order the results from database based on your
        choice of fields.

        You can provide a string with field name or list of strings with fields names.

        Ordering in sql will be applied in order of names you provide in order_by.

        By default if you do not provide ordering `ormar` explicitly orders by
        all primary keys

        If you are sorting by nested models that causes that the result rows are
        unsorted by the main model `ormar` will combine those children rows into
        one main model.

        The main model will never duplicate in the result

        To order by main model field just provide a field name

        To sort on nested models separate field names with dunder '__'.

        You can sort this way across all relation types -> `ForeignKey`,
        reverse virtual FK and `ManyToMany` fields.

        To sort in descending order provide a hyphen in front of the field name

        To sort randomly provide ``"?"``, ``ormar.random()`` or ``ormar.Random()``

        Actual call delegated to QuerySet.

        :param columns: columns by which models should be sorted
        :type columns: Union[list, str]
        :return: QuerysetProxy
        :rtype: QuerysetProxy
        """
        queryset = self.queryset.order_by(columns)
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )

    def __getitem__(self, key: Union[int, slice]) -> "QuerysetProxy[T]":
        """
        Slices the underlying QuerySet using Python integer or slice syntax.

        Negative indices and slices are supported the same way as on
        ``QuerySet.__getitem__`` — they are translated into a reversed-order
        query plus an in-memory list reversal on ``.all()``.

        Actual call delegated to QuerySet.

        :param key: integer index or slice
        :type key: int | slice
        :return: QuerysetProxy with updated pagination
        :rtype: QuerysetProxy
        """
        queryset = self.queryset[key]
        return self.__class__(
            relation=self.relation, type_=self.type_, to=self.to, qryset=queryset
        )
