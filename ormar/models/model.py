import builtins
import warnings
from typing import TYPE_CHECKING, Any, Literal, Optional, TypeVar, Union, cast

import sqlalchemy
from sqlalchemy import Executable
from sqlalchemy.exc import IntegrityError

import ormar.queryset  # noqa I100
from ormar.exceptions import ModelPersistenceError, NoMatch, QueryDefinitionError
from ormar.models import NewBaseModel  # noqa I100
from ormar.models.model_row import ModelRow, build_shared_row_plan
from ormar.queryset.actions.select_action import resolve_expression
from ormar.queryset.expressions import Expression, fields_read
from ormar.queryset.templates import (
    conflict_target_columns,
    insert_template,
    update_values_params,
)
from ormar.queryset.templates.cache import TEMPLATE_CACHES
from ormar.queryset.utils import subtract_dict, translate_list_to_dict
from ormar.queryset.write_statements import (
    DeleteWrite,
    RowSelectWrite,
    UpdateWrite,
    row_template,
)
from ormar.relations.aliases import build_prefixed_columns, prefixed_table

T = TypeVar("T", bound="Model")

if TYPE_CHECKING:  # pragma: no cover
    from ormar import ForeignKeyField
    from ormar.models.ormar_config import OrmarConfig


class Model(ModelRow):
    __abstract__ = False
    if TYPE_CHECKING:  # pragma nocover
        ormar_config: OrmarConfig

    def __repr__(self) -> str:  # pragma nocover
        _repr = {
            k: getattr(self, k)
            for k, v in self.ormar_config.model_fields.items()
            if not v.skip_field
        }
        return f"{self.__class__.__name__}({str(_repr)})"

    @classmethod
    def reset_column_caches(cls) -> None:
        """
        Drop the cached column mappings of the model (see ``AliasMixin``), and
        the statements and row plans of all models: those of a related model
        select the columns of this one too. Called when a model gets new
        columns, which only happens while models are defined.

        Example::

            await Role.objects.all()
            # caches SELECT id, fee FROM roles


            class Movie(ormar.Model):  # gives Role its foreign keys
                actors = ormar.ManyToMany(Actor, through=Role)


            await Role.objects.all()
            # SELECT id, fee, actor, movie FROM roles

        :return: None
        :rtype: None
        """
        super().reset_column_caches()
        TEMPLATE_CACHES.clear()
        build_shared_row_plan.cache_clear()
        build_prefixed_columns.cache_clear()
        prefixed_table.cache_clear()

    async def _execute_query(
        self,
        expr: Executable,
        is_select: bool = False,
        params: Optional[dict] = None,
    ) -> Any:
        """
        Run a statement of this model: fetch one row of a select, otherwise
        execute the write and return its result (inserted primary key or
        number of changed rows).

        Single-row writes and ``load()`` pass a cached statement template
        (see ``ormar.queryset.templates``) and its values as ``params``.

        :param expr: statement to run
        :type expr: Executable
        :param is_select: fetch one row instead of executing a write
        :type is_select: bool
        :param params: values for named bind parameters of the statement
        :type params: Optional[dict]
        :return: fetched row, inserted primary key or row count
        :rtype: Any
        """
        async with self.ormar_config.database.get_query_executor() as executor:
            row = (
                await executor.fetch_one(query=expr, params=params)
                if is_select
                else await executor.execute(query=expr, params=params)
            )
        return row

    async def _emit_signal(self, name: str, **kwargs: Any) -> None:
        """
        Emit a lifecycle signal on this model's SignalEmitter.

        When ``ormar_config.emit_parent_signals`` is True, the same signal is
        also dispatched on every concrete ormar ancestor in the MRO. Each
        emit uses ``sender=ancestor_cls`` so handlers registered with
        ``@pre_save(Parent)`` see the parent class as the sender.

        :param name: signal name on the SignalEmitter (e.g. ``"pre_save"``).
        :type name: str
        :param kwargs: extra payload forwarded to receivers.
        :type kwargs: Any
        """
        cls = type(self)
        await getattr(self.ormar_config.signals, name).send(sender=cls, **kwargs)
        if not self.ormar_config.emit_parent_signals:
            return
        seen = {id(self.ormar_config.signals)}
        for ancestor in cls.__mro__[1:]:
            cfg = getattr(ancestor, "ormar_config", None)
            if cfg is None or cfg.abstract or id(cfg.signals) in seen:
                continue
            seen.add(id(cfg.signals))
            await getattr(cfg.signals, name).send(sender=ancestor, **kwargs)

    async def upsert(self: T, **kwargs: Any) -> T:
        """
        Performs either a save or an update:

        * a model loaded from or already saved to the database is updated,
        * a model without a primary key is inserted,
        * a model never saved but with its key set (uuid default, natural or
          composite key) is looked up first and updated if the row exists,
          inserted otherwise.

        For save kwargs are ignored, used only in update if provided.
        ``__force_save__`` is accepted for backwards compatibility and ignored.

        :param kwargs: list of fields to update
        :type kwargs: Any
        :return: saved Model
        :rtype: Model
        """
        self.verify_writable()
        kwargs.pop("__force_save__", None)
        if self.persisted:
            return await self.update(**kwargs)
        if self.pk is None:
            return await self.save()
        template = row_template(
            statement=RowSelectWrite, model_cls=type(self), pk=self.pk
        )
        row = await self._execute_query(
            expr=template.statement, is_select=True, params=template.params
        )
        if not row:
            return await self.save()
        return await self.update(_partial=False, **kwargs)

    async def save(self: T) -> T:
        """
        Performs a save of given Model instance.
        If primary key is already saved, db backend will throw integrity error.

        Related models are saved by pk number, reverse relation and many to many fields
        are not saved - use corresponding relations methods.

        If there are fields with server_default set and those fields
        are not already filled save will trigger also a second query
        to refreshed the fields populated server side.

        Does not recognize if model was previously saved.
        If you want to perform update or insert depending on the pk
        fields presence use upsert.

        Sends pre_save and post_save signals.

        Sets model save status to True.

        :return: saved Model
        :rtype: Model
        """
        return cast(T, await self._save())

    async def _save(
        self: T, on_conflict: Optional[Literal["ignore"]] = None
    ) -> Optional[T]:
        """
        Body of ``save()``. With ``on_conflict="ignore"`` a row conflicting with
        an existing one is skipped: ``None`` is returned, ``post_save`` not sent.

        :param on_conflict: ``ignore`` to skip a conflicting row
        :type on_conflict: Optional[Literal["ignore"]]
        :return: saved Model, ``None`` when the row was skipped
        :rtype: Optional[Model]
        """
        self.verify_writable()
        await self._emit_signal("pre_save", instance=self)
        self_fields = self._prepare_insert_row()
        key = self.ormar_config.pk
        # MySQL has no conflict clause telling an insert from a skipped row, so
        # it runs a plain insert and a duplicate key error means skipped
        rules = self.ormar_config.database.rules
        returning = bool(on_conflict) and rules.conflict_returning
        template = insert_template(
            model_cls=type(self),
            values=self_fields,
            on_conflict=on_conflict if returning else None,
            returning=key.column_aliases() if returning else (),
        )
        try:
            pk = await self._execute_query(
                expr=template.statement, is_select=returning, params=template.params
            )
        except IntegrityError as error:
            if not on_conflict or not rules.is_duplicate_key(error=error):
                raise
            return None  # pragma: no cover
        if returning:  # pragma: no cover
            if pk is None:
                return None
            pk = key.getter(keys=key.column_aliases())(pk)

        pk_returned_from_insert = False
        if pk and self.pk is None and isinstance(pk, key.python_type()):
            for field, part in key.to_dict(value=pk).items():
                setattr(self, field, part)
            pk_returned_from_insert = True

        if self.pk is None:
            raise ModelPersistenceError(  # pragma: no cover
                f"Could not recover the generated primary key for "
                f"{self.__class__.__name__} after INSERT. This happens on "
                "backends that lack RETURNING support for server-side "
                "defaults on non-AUTO_INCREMENT primary keys — most notably "
                "Oracle MySQL, which does not implement RETURNING in any "
                "version. Use autoincrement=True, provide the primary key "
                "client-side, or switch to a RETURNING-capable backend "
                "(PostgreSQL, SQLite 3.35+, MariaDB 10.5+)."
            )

        self.set_save_status(True)
        # refresh server-side defaults — but skip the pk if the insert already
        # returned it, so save() stays a single round-trip when the pk is the
        # only server_default field.
        if any(
            field.server_default is not None
            for name, field in self.ormar_config.model_fields.items()
            if name not in self_fields
            and not (pk_returned_from_insert and name in key.fields)
        ):
            await self.load()

        self._reset_change_tracking()
        await self._emit_signal("post_save", instance=self)
        return self

    def _prepare_insert_row(self) -> builtins.dict[str, Any]:
        """
        Fill the default values of the instance and return its row to insert,
        by column name. A generated primary key that is not set is left out.

        :raises ModelPersistenceError: if only a part of the primary key is set
        :return: inserted values by column name
        :rtype: dict[str, Any]
        """
        self_fields = self._extract_model_db_fields()
        key = self.ormar_config.pk
        if not self.pk and key.autoincrement:
            for field in key.fields:
                self_fields.pop(field, None)
        self_fields = self.populate_default_values(self_fields)
        # Values taken from ``__dict__`` are already set, re-assigning them only
        # costs a validation and two hash recomputations per field.
        current_values = self.__dict__
        related_names = self.extract_related_names()
        self.update_from_dict(
            {
                name: value
                for name, value in self_fields.items()
                if name not in related_names
                and name in self.ormar_config.model_fields
                and (name not in current_values or current_values[name] is not value)
            }
        )
        self_fields = self.translate_columns_to_aliases(self_fields)
        self._verify_key_parts_set(row=self_fields)
        return self_fields

    @classmethod
    def _conflict_updates(
        cls,
        update_fields: Optional[list[str]],
        update_values: Optional[builtins.dict[str, Any]],
    ) -> tuple[builtins.dict[str, Any], builtins.dict[str, Any]]:
        """
        Validate the ``update_values`` of an upsert like ``QuerySet.update()``
        validates its values and return the ``on_update`` values of the fields
        set by neither ``update_fields`` nor ``update_values``, and the
        ``update_values`` as column values or expression nodes, both by column
        name.

        :param update_fields: names of the fields updated from the inserted row
        :type update_fields: Optional[list[str]]
        :param update_values: value or expression by field name
        :type update_values: Optional[dict[str, Any]]
        :raises QueryDefinitionError: for a field not stored in the model's
            table (unknown, reverse or many to many relation), a field also in
            ``update_fields``, an expression setting a relation, reading a
            related model or another field the upsert sets
        :return: ``on_update`` values and ``update_values``, by column name
        :rtype: tuple[dict[str, Any], dict[str, Any]]
        """
        update_fields = update_fields or []
        update_values = update_values or {}
        # foreign keys stored in the model's own table, no reverse or m2m names
        related_names = cls._extract_db_related_names()
        unknown = [
            name
            for name in update_values
            if name not in cls.extract_db_own_fields() and name not in related_names
        ]
        if unknown:
            raise QueryDefinitionError(
                f"update_values names fields the model does not store in its "
                f"table: {unknown}"
            )
        repeated = [name for name in update_values if name in update_fields]
        if repeated:
            raise QueryDefinitionError(
                f"Fields cannot be in both update_fields and update_values: {repeated}"
            )
        model_fields = cls.ormar_config.model_fields
        on_update = {
            cls.get_column_alias(field_name=name): model_fields[name].get_on_update()
            for name in sorted(cls._onupdate_fields)
            if name not in update_fields and name not in update_values
        }
        updated = {*update_fields, *update_values, *cls._onupdate_fields}
        expressions = {}
        for name, value in update_values.items():
            if not isinstance(value, Expression):
                continue
            node = resolve_expression(node=value._node(), model=cls, upsert=True)[0]
            expressions[name] = node
            read = fields_read(node=node)
            if name in related_names or any(
                field != name and field in updated for field in read
            ):
                raise QueryDefinitionError(
                    f"update_values cannot set '{name}' from an expression reading "
                    f"{read}: expressions set no relations and read no fields set "
                    f"by the same upsert (use Inserted() for the inserted value)."
                )
        values = cls.validate_update_values(
            {
                name: value
                for name, value in update_values.items()
                if name not in expressions
            }
        )
        values = cls.reconvert_str_to_bytes(values)
        return on_update, cls.translate_columns_to_aliases({**values, **expressions})

    async def _upsert(
        self: T,
        conflict_target: Optional[list[str]] = None,
        update_fields: Optional[list[str]] = None,
        update_values: Optional[builtins.dict[str, Any]] = None,
    ) -> T:
        """
        Insert the instance, or update the row it conflicts with on
        ``conflict_target`` (the primary key by default), in one statement, and
        fill the instance with the stored row. ``update_fields`` (by default
        all inserted fields but the target and the key, none with
        ``update_values``), ``update_values`` and the fields with ``on_update``
        are updated.

        PostgreSQL and SQLite return the stored row from the insert. MySQL has
        no RETURNING and conflicts on any unique key: the row is read back by
        the ``conflict_target`` values.

        Sends pre_save and post_save signals, whether the row was inserted or
        updated.

        :param conflict_target: names of the fields of the conflicting unique key
        :type conflict_target: Optional[list[str]]
        :param update_fields: names of the fields updated on conflict
        :type update_fields: Optional[list[str]]
        :param update_values: values or expressions set on conflict, by field
        :type update_values: Optional[dict[str, Any]]
        :raises QueryDefinitionError: if a field of the target has no value or
            ``update_values`` are invalid (see ``_conflict_updates``)
        :raises NoMatch: if on MySQL no row matches the target values after the
            write (a conflict on another unique key, or values the database
            stores rounded)
        :return: the stored row
        :rtype: Model
        """
        self.verify_writable()
        on_update, values = self._conflict_updates(
            update_fields=update_fields, update_values=update_values
        )
        await self._emit_signal("pre_save", instance=self)
        self_fields = self._prepare_insert_row()
        config = self.ormar_config
        target_fields = conflict_target or list(config.pk.fields)
        unknown = [name for name in target_fields if name not in config.model_fields]
        if unknown:
            raise QueryDefinitionError(
                f"conflict_target names fields the model does not have: {unknown}"
            )
        target = {
            column: self_fields.get(column)
            for column in conflict_target_columns(
                model_cls=type(self), conflict_target=target_fields
            )
        }
        missing = [column for column, value in target.items() if value is None]
        if missing:
            raise QueryDefinitionError(
                f"on_conflict='update' needs a value for every field of the "
                f"conflict target, missing: {missing}"
            )
        rules = config.database.rules
        template = insert_template(
            model_cls=type(self),
            values=self_fields,
            on_conflict="update",
            conflict_target=conflict_target,
            update_fields=update_fields,
            on_update=tuple(sorted(on_update)),
            update_values=values,
            returning=(
                tuple(column.name for column in config.table.columns)
                if rules.conflict_returning
                else ()
            ),
        )
        params = {
            **template.params,
            **{
                f"ormar_on_update_{column}": value
                for column, value in on_update.items()
            },
            **update_values_params(update_values=values),
        }
        # each branch runs on its own databases only
        if rules.conflict_returning:  # pragma: no cover
            row = await self._execute_query(
                expr=template.statement, is_select=True, params=params
            )
        else:  # pragma: no cover
            await self._execute_query(expr=template.statement, params=params)
            table = config.table
            row = await self._execute_query(
                expr=sqlalchemy.select(table).where(
                    *(table.c[column] == value for column, value in target.items())
                ),
                is_select=True,
            )
            if row is None:
                raise NoMatch(
                    f"The row was written, but no row matches the conflict target "
                    f"{target} when read back: the conflict was on another unique "
                    f"key, or the database stored different values (rounded "
                    f"floats or datetimes)"
                )
        values = self.translate_row_to_fields(row=dict(row))
        self.build_multi_column_keys(values=values)
        self.update_from_dict(values)
        self.set_save_status(True)
        self._reset_change_tracking()
        await self._emit_signal("post_save", instance=self)
        return self

    async def save_related(  # noqa: CCR001, CFQ002
        self,
        follow: bool = False,
        save_all: bool = False,
        relation_map: Optional[builtins.dict] = None,
        exclude: Union[set, builtins.dict, None] = None,
        update_count: int = 0,
        previous_model: Optional["Model"] = None,
        relation_field: Optional["ForeignKeyField"] = None,
    ) -> int:
        """
        Triggers a upsert method on all related models
        if the instances are not already saved.
        By default saves only the directly related ones.

        Edits made by hand to the lists of reverse and many to many relations
        it visits are saved too: a child removed from a list is unlinked (a
        reverse child keeps its row, with the foreign key set to None), and a
        child put into a list is linked. Order is not saved.

        If follow=True is set it saves also related models of related models.

        To not get stuck in an infinite loop as related models also keep a relation
        to parent model visited models set is kept.

        That way already visited models that are nested are saved, but the save do not
        follow them inside. So Model A -> Model B -> Model A -> Model C will save second
        Model A but will never follow into Model C.
        Nested relations of those kind need to be persisted manually.

        Example::

            album = await Album.objects.select_related(related="tracks").get()
            # tracks in the database: One and Two, both of this album
            track = album.tracks.pop(index=0)  # One, removed by hand
            album.tracks.append(Track(title="Three"))  # a new track
            await album.save_related()  # -> 2
            await Track.objects.values_list(fields=["title", "album"])
            # -> [("One", None), ("Two", 1), ("Three", 1)]

        :param relation_field: field with relation leading to this model
        :type relation_field: Optional[ForeignKeyField]
        :param previous_model: previous model from which method came
        :type previous_model: Model
        :param exclude: items to exclude during saving of relations
        :type exclude: Union[set, dict]
        :param relation_map: map of relations to follow
        :type relation_map: dict
        :param save_all: flag if all models should be saved or only not saved ones
        :type save_all: bool
        :param follow: flag to trigger deep save -
        by default only directly related models are saved
        with follow=True also related models of related models are saved
        :type follow: bool
        :param update_count: internal parameter for recursive calls -
        number of updated instances
        :type update_count: int
        :raises ModelPersistenceError: when a child removed from a list by
            hand has a required foreign key, before anything is written
        :return: number of updated/saved models
        :rtype: int
        """
        self.verify_writable()
        relation_map = (
            relation_map if relation_map is not None else self._default_relation_map()
        )
        if exclude and isinstance(exclude, set):
            exclude = translate_list_to_dict(exclude)
        relation_map = subtract_dict(relation_map, exclude or {})

        if relation_map:
            fields_to_visit = {
                field
                for field in self.extract_related_fields()
                if field.name in relation_map
            }
            pre_save = {
                field
                for field in fields_to_visit
                if not field.virtual and not field.is_multi
            }
            post_save = fields_to_visit - pre_save
            edited_lists = [
                edited
                for field in post_save
                if (edited := self._orm.hand_edited_list(name=field.name)) is not None
            ]
            plans = [
                (edited, await edited.plan_hand_edits()) for edited in edited_lists
            ]

            update_count = await self._update_relation_list(
                fields_list=pre_save,
                follow=follow,
                save_all=save_all,
                relation_map=relation_map,
                update_count=update_count,
            )

            update_count = await self._upsert_model(
                instance=self,
                save_all=save_all,
                previous_model=previous_model,
                relation_field=relation_field,
                update_count=update_count,
            )

            for edited, plan in plans:
                update_count += await edited.save_hand_edits(
                    plan=plan, save_all=save_all
                )

            update_count = await self._update_relation_list(
                fields_list=post_save,
                follow=follow,
                save_all=save_all,
                relation_map=relation_map,
                update_count=update_count,
            )

        else:
            update_count = await self._upsert_model(
                instance=self,
                save_all=save_all,
                previous_model=previous_model,
                relation_field=relation_field,
                update_count=update_count,
            )

        return update_count

    async def update(
        self: T,
        _columns: Optional[list[str]] = None,
        _partial: Optional[bool] = None,
        **kwargs: Any,
    ) -> T:
        """
        Performs update of Model instance in the database.
        Fields can be updated before or you can pass them as kwargs.

        Which columns are written (never the ones the model was loaded
        without, see ``fields()``, unless assigned since):

        * ``_columns`` given: only those (and ``onupdate`` fields),
        * nothing changed since the model was loaded or saved: all columns,
        * partial update (``_partial=True``, or ``partial_updates=True`` in
          ``OrmarConfig`` when ``_partial`` is not given): the kwargs, the
          fields assigned since the last load or save (also by ``pre_update``
          signal handlers), json fields mutated in place (with
          ``partial_updates=True``) and ``onupdate`` fields,
        * otherwise all columns. With the default ``partial_updates=None`` a
          ``DeprecationWarning`` is emitted when kwargs are passed and other
          columns are written too, as the default changes in a future
          release.

        Sends pre_update and post_update signals.

        Sets model save status to True.

        Example::

            album = await Album.objects.fields(["id", "name"]).get(id=1)
            album.name = "Jazz"
            await album.update()  # writes name, not year (not loaded)
            await Album.objects.get(id=1)  # Album(id=1, name="Jazz", year=1990)

            await album.update(name="Blues", _columns=["name"])  # name only
            await album.update(_columns=["year"])
            # ModelPersistenceError: Album was loaded without year, ...

        :param _columns: list of columns to update
        :type _columns: Optional[list[str]]
        :param _partial: write only changed fields (``True``) or all columns
            (``False``), ``None`` follows ``partial_updates`` of the config
        :type _partial: Optional[bool]
        :raises ModelPersistenceError: If the pk column is not set, or
            ``_columns`` names a field the model was loaded without

        :param kwargs: list of fields to update as field=value pairs
        :type kwargs: Any
        :return: updated Model
        :rtype: Model
        """
        self.verify_writable()
        explicit_fields = self.__setattr_fields__ | kwargs.keys()
        auto_onupdate = self._onupdate_fields - explicit_fields
        values = self.populate_onupdate_value(
            dict(kwargs), explicit_fields=explicit_fields
        )
        if values:
            self.update_from_dict(values)

        if self.persisted_key is None:
            raise ModelPersistenceError(
                "You cannot update not saved model! Use save or upsert method."
            )

        await self._emit_signal("pre_update", instance=self, passed_args=kwargs)
        self_fields = self._extract_model_db_fields()
        unloaded = self._unloaded_fields()
        if unloaded:
            if _columns:
                self.verify_columns_loaded(columns=_columns)
            self_fields = self._select_update_columns(
                self_fields=self_fields,
                field_names=self.ormar_config.model_fields.keys() - unloaded,
            )
        key_fields = {
            value_key
            for field in self.ormar_config.pk.fields
            for value_key in self.value_keys(field_name=field)
        }
        key_moved = self.persisted_key != self.pk
        if not key_moved:
            for field in key_fields:
                self_fields.pop(field, None)
        self_fields = self._fields_to_update(
            self_fields=self_fields,
            columns=_columns,
            partial=_partial,
            changed=self._changed_fields() - auto_onupdate,
            passed_kwargs=bool(kwargs),
            key_fields=key_fields if key_moved else set(),
        )
        if self_fields:
            self_fields = self.translate_columns_to_aliases(self_fields)
            template = row_template(
                statement=UpdateWrite,
                model_cls=type(self),
                values=self_fields,
                pk=self.persisted_key,
            )
            await self._execute_query(expr=template.statement, params=template.params)
        self.set_save_status(True)
        self._reset_change_tracking()
        await self._emit_signal("post_update", instance=self)
        return self

    def _fields_to_update(  # noqa: CFQ002
        self,
        self_fields: builtins.dict[str, Any],
        columns: Optional[list[str]],
        partial: Optional[bool],
        changed: set[str],
        passed_kwargs: bool,
        key_fields: set[str],
    ) -> builtins.dict[str, Any]:
        """
        Selects the column values ``update()`` writes, see its docstring.

        :param self_fields: values of all columns of the model by field name
        :type self_fields: dict[str, Any]
        :param columns: ``_columns`` passed to ``update()``
        :type columns: Optional[list[str]]
        :param partial: ``_partial`` passed to ``update()``
        :type partial: Optional[bool]
        :param changed: fields changed since the last load or save
        :type changed: set[str]
        :param passed_kwargs: if ``update()`` received field values
        :type passed_kwargs: bool
        :param key_fields: primary key fields to write as the key moved
        :type key_fields: set[str]
        :return: values of the columns to write
        :rtype: dict[str, Any]
        """
        if columns:
            return self._select_update_columns(
                self_fields=self_fields, field_names=set(columns) | key_fields
            )
        if partial is None:
            partial = self.ormar_config.partial_updates
        if not changed or partial is False:
            return self_fields
        selected = self._select_update_columns(
            self_fields=self_fields, field_names=changed | key_fields
        )
        if partial:
            return selected
        if passed_kwargs and selected.keys() != self_fields.keys():
            warnings.warn(
                f"{self.get_name(lower=False)}.update(**kwargs) writes all columns "
                "of the row, not only the passed and changed fields, which reverts "
                "changes made in the database since the model was loaded. Set "
                "`partial_updates=True` in `OrmarConfig` to write only the changed "
                "fields (the default in a future release), `partial_updates=False` "
                "to keep writing all columns, or pass `_columns`.",
                DeprecationWarning,
                stacklevel=3,
            )
        return self_fields

    def verify_columns_loaded(self, columns: list[str]) -> None:
        """
        Checks that the columns named to be written were loaded or assigned:
        a field the model was loaded without (``fields()``,
        ``exclude_fields()``) holds ``None``, not the value in the database.
        Used by ``update(_columns=...)`` and ``bulk_update(columns=...)``
        before writing.

        Example::

            album = await Album.objects.fields(["id", "name"]).get(id=1)
            album.verify_columns_loaded(columns=["name"])  # None, loaded
            album.verify_columns_loaded(columns=["year"])
            # ModelPersistenceError: Album was loaded without year, so it
            # holds None instead of the values in the database. ...
            album.year = 2000
            album.verify_columns_loaded(columns=["year"])  # None, assigned

        :param columns: field or column names to write
        :type columns: list[str]
        :raises ModelPersistenceError: if a named field is not loaded
        :return: None
        :rtype: None
        """
        unloaded = self._unloaded_fields()
        if not unloaded:
            return
        not_loaded = unloaded.intersection(
            self.get_column_name_from_alias(alias=name) for name in columns
        )
        if not_loaded:
            raise ModelPersistenceError(
                f"{self.get_name(lower=False)} was loaded without "
                f"{', '.join(sorted(not_loaded))}, so it holds None instead of the "
                "values in the database. Assign them or load() the model before "
                "writing them."
            )

    def _select_update_columns(
        self, self_fields: builtins.dict[str, Any], field_names: set[str]
    ) -> builtins.dict[str, Any]:
        """
        Keeps the values of the given fields (by field or column name; a foreign
        key stored in several columns keeps all of them, a column it shares
        with other fields under the key that column is kept under, see
        ``value_keys``) and of ``onupdate`` fields.

        :param self_fields: values of the model columns by field name
        :type self_fields: dict[str, Any]
        :param field_names: names of fields to keep
        :type field_names: set[str]
        :return: values of the selected columns
        :rtype: dict[str, Any]
        """
        model_fields = self.ormar_config.model_fields
        selected = set(field_names) | self._onupdate_fields
        for name in field_names:
            selected.update(self.get_column_aliases(field_name=name))
            field = model_fields.get(name)
            if field is not None and field.kind.holds_columns:
                selected.update(self.value_keys(field_name=name))
        return {k: v for k, v in self_fields.items() if k in selected}

    async def delete(self) -> int:
        """
        Removes the Model instance from the database.

        Sends pre_delete and post_delete signals.

        Sets model save status to False.

        Note it does not delete the Model itself (python object).
        So you can delete and later save (since pk is deleted no conflict will arise)
        or update and the Model will be saved in database again.

        :return: number of deleted rows (for some backends)
        :rtype: int
        """
        self.verify_writable()
        await self._emit_signal("pre_delete", instance=self)
        template = row_template(
            statement=DeleteWrite, model_cls=type(self), pk=self.persisted_key
        )
        result = await self._execute_query(
            expr=template.statement, params=template.params
        )
        self._mark_deleted()
        await self._emit_signal("post_delete", instance=self)
        return result

    async def _load_by_set_fields(self) -> dict[str, Any]:
        """
        Load the row of a key-only model referenced by a unique non-pk field
        (``ForeignKey(to_field=...)``): it has no primary key, so the row is
        looked up by its set own fields.

        :raises NoMatch: if no row matches
        :return: values of the row by field name
        :rtype: dict[str, Any]
        """
        own_fields = self.extract_db_own_fields()
        lookup = {
            name: value
            for name, value in self.__dict__.items()
            if name in own_fields and value is not None
        }
        found = await type(self).objects.get(**lookup)
        values = {
            name: found.__dict__[name] for name in own_fields & found.__dict__.keys()
        }
        for name in self._extract_db_related_names():
            values[name] = getattr(found, name)
        return values

    async def load(self: T) -> T:
        """
        Allow to refresh existing Models fields from database.
        Be careful as the related models can be overwritten by pk_only models in load.
        Does NOT refresh the related models fields if they were loaded before.

        :raises NoMatch: If given pk is not found in database.

        :return: reloaded Model
        :rtype: Model
        """
        if self.persisted_key is None and self.__pk_only__:
            kwargs = await self._load_by_set_fields()
        elif self.persisted_key is None:
            raise NoMatch(
                f"{self.get_name(lower=False)} has no primary key, it cannot be "
                "loaded from the database"
            )
        else:
            template = row_template(
                statement=RowSelectWrite, model_cls=type(self), pk=self.persisted_key
            )
            row = await self._execute_query(
                expr=template.statement, is_select=True, params=template.params
            )
            if not row:  # pragma nocover
                raise NoMatch(
                    "Instance was deleted from database and cannot be refreshed"
                )
            kwargs = self.translate_row_to_fields(row=dict(row))
            self.build_multi_column_keys(values=kwargs)
        if self.trusted_row_construction():
            own_names = kwargs.keys() - self.extract_related_names()
            loaded = {name: kwargs.pop(name) for name in own_names}
        else:
            # taken as they are, as in ``_construct_with_excluded``
            loaded = {}
            for name in self._loaded_json_fields:
                loaded[name] = kwargs.pop(name)
            for name in self._not_null_row_fields:
                if kwargs.get(name, name) is None:
                    loaded[name] = kwargs.pop(name)
        if loaded:
            self._set_loaded_values(values=loaded)
        self.update_from_dict(kwargs)
        self.set_save_status(True)
        self._reset_change_tracking()
        return self

    async def load_all(
        self: T,
        follow: bool = False,
        exclude: Union[list, str, set, dict, None] = None,
        order_by: Union[list, str, None] = None,
        max_depth: Optional[int] = None,
        follow_reverse: Union[bool, int] = 0,
    ) -> T:
        """
        Allow to refresh existing Models fields from database.
        Performs refresh of the related models fields.

        By default, loads only self and the directly related ones.

        If follow=True is set it loads also related models of related models.

        Own fields excluded with ``exclude`` are set to None, except the ones
        with nullable=False, which keep their current (also unsaved) values.
        The model and its related models are marked as saved; when such a
        field kept its value the model keeps the save status it had.
        Related models are attached as the query loaded them, so their excluded
        fields read None.

        To not get stuck in an infinite loop as related models also keep a relation
        to parent model visited models set is kept.

        That way already visited models that are nested are loaded, but the load do not
        follow them inside. So Model A -> Model B -> Model C -> Model A -> Model X
        will load second Model A but will never follow into Model X.
        Nested relations of those kind need to be loaded manually.

        Example::

            album = await Album.objects.get(name="Rock")
            album.tracks  # [], not loaded
            await album.load_all()
            album.tracks  # [Track(id=1, title="a", length=180, album=album)]

            await album.load_all(exclude=["year", "tracks__length"])
            album.year, album.tracks[0].length  # (None, None)

            # rank: int = ormar.Integer(default=0), NOT NULL
            album.rank = 5  # not saved
            await album.load_all(exclude="rank")
            album.rank, album.saved  # (5, False), kept and still unsaved
            await album.load_all()
            album.rank, album.saved  # (0, True)

        :param max_depth: number of relations to follow at most with
            follow=True, forward foreign keys ``DEFAULT_FOLLOW_DEPTH`` (5) deep by
            default
        :type max_depth: Optional[int]
        :param follow_reverse: number of first levels where follow=True also
            follows reverse and many to many relations, ``True`` = 1
        :type follow_reverse: Union[bool, int]
        :param order_by: columns by which models should be sorted
        :type order_by: Union[list, str]
        :raises NoMatch: If given pk is not found in database.

        :param exclude: related models to exclude
        :type exclude: Union[list, str, set, dict]
        :param follow: flag to trigger deep save -
        by default only directly related models are saved
        with follow=True also related models of related models are saved
        :type follow: bool
        :return: reloaded Model
        :rtype: Model
        """
        relations = list(self.extract_related_names())
        if follow:
            relations = self._follow_relation_paths(
                max_depth=max_depth, follow_reverse=follow_reverse
            )
        queryset = self.__class__.objects
        if exclude:
            queryset = queryset.exclude_fields(exclude)
        if order_by:
            queryset = queryset.order_by(order_by)
        instance = await queryset.select_related(relations).get(pk=self.persisted_key)
        self._orm.clear()
        related_names = self.extract_related_names()
        skipped_fields = set(related_names)
        if exclude:
            # excluded own fields hold None without validation, a not nullable
            # one keeps its current value instead of failing validation
            skipped_fields.update(
                field_name
                for field_name, field in self.ormar_config.model_fields.items()
                if not field.is_relation
                and not field.nullable
                and field_name not in instance.model_fields_set
            )
        kept_own_fields = skipped_fields - related_names
        # changes of the kept fields are not written yet, update() still has to
        kept_changes = kept_own_fields & self._changed_fields()
        was_saved = self.saved
        self._set_loaded_values(
            values={
                name: instance.__dict__[name]
                for name in self._reloaded_fields() - skipped_fields
            }
        )
        self._take_related_models(loaded=instance)
        # loaded: the lists assigned from the database are no edits by hand
        self._orm.forget_hand_edits()
        # as loaded, unless an excluded field kept a value of its own: then the
        # model keeps the status it had
        self.set_save_status(was_saved or not kept_own_fields)
        self._reset_change_tracking()
        self.__setattr_fields__.update(kept_changes)
        if instance.__ormar_unloaded__:
            object.__setattr__(
                self,
                "__ormar_unloaded__",
                self.__ormar_unloaded__.union(
                    instance.__ormar_unloaded__.difference(kept_own_fields)
                ),
            )
        return self

    @classmethod
    def _reloaded_fields(cls) -> set[str]:
        """
        Gives the fields ``load_all()`` takes from the loaded copy of the model:
        all but the pydantic fields kept out of dumps, which keep their value.

        Example::

            # columns: id, name; hits: int = pydantic.Field(default=0, exclude=True)
            Album._reloaded_fields()
            # -> {"id", "name"}

        :return: names of the fields
        :rtype: set[str]
        """
        columns = cls.ormar_config.model_fields
        return {
            name
            for name, field in cls.model_fields.items()
            if name in columns or not field.exclude
        }

    def _take_related_models(self, loaded: "Model") -> None:
        """
        Moves the related models of a freshly loaded copy of this model over to
        it, as the query loaded them: a dump would validate their excluded
        fields again. Only the related side is unlinked from the copy, which is
        dropped afterwards. Used by ``load_all()``.

        Example::

            loaded = await Album.objects.select_related("tracks").get(id=album.id)
            album._take_related_models(loaded=loaded)
            album.tracks[0].album is album
            # -> True

            album.tracks[0].saved
            # -> True

        :param loaded: copy of this model with its related models
        :type loaded: Model
        :return: None
        :rtype: None
        """
        for name in self.extract_related_names():
            related = getattr(loaded, name)
            models = list(related) if isinstance(related, list) else [related]
            back_name = self.ormar_config.model_fields[name].get_related_name()
            statuses = [(model, model.saved) for model in models if model is not None]
            for model, _ in statuses:
                model._orm.remove(name=back_name, child=loaded)
            setattr(self, name, models if isinstance(related, list) else related)
            # the rows hold this model's key already: moving the loaded models
            # over from the copy changes no foreign key, so they keep their status
            for model, saved in statuses:
                model.set_save_status(saved)
