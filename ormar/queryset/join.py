from typing import TYPE_CHECKING, Any, Optional, cast

import sqlalchemy
from sqlalchemy import TextClause, text

import ormar  # noqa I100
from ormar.exceptions import (
    ModelDefinitionError,
    QueryDefinitionError,
    RelationshipInstanceError,
)
from ormar.queryset.actions.order_action import order_actions_for
from ormar.relations.aliases import alias_for, prefixed_columns, prefixed_table

if TYPE_CHECKING:  # pragma no cover
    from ormar import ForeignKeyField, Model
    from ormar.fields.link import RelationLink
    from ormar.models.excludable import ExcludableItems
    from ormar.queryset import OrderAction


class SqlJoin:
    def __init__(  # noqa:  CFQ002
        self,
        used_aliases: list,
        select_from: sqlalchemy.sql.Select,
        columns: list[sqlalchemy.Column],
        excludable: "ExcludableItems",
        order_columns: Optional[list["OrderAction"]],
        sorted_orders: dict,
        main_model: type["Model"],
        relation_name: str,
        relation_str: str,
        related_models: Any = None,
        own_alias: str = "",
        already_sorted: Optional[dict] = None,
        inner_joins: frozenset[str] = frozenset(),
    ) -> None:
        self.relation_name = relation_name
        self.related_models = related_models or []
        self.select_from = select_from
        self.columns = columns
        self.excludable = excludable

        self.order_columns = order_columns
        self.sorted_orders = sorted_orders
        self.already_sorted = already_sorted or dict()

        self.main_model = main_model
        self.own_alias = own_alias
        self.used_aliases = used_aliases
        self.target_field = self.main_model.ormar_config.model_fields[
            self.relation_name
        ]

        self._next_model: Optional[type["Model"]] = None
        self.next_alias = ""

        self.relation_str = relation_str
        # relation paths joined with an inner join, the ones locked by
        # ``select_for_update(of=...)``, see ``QuerySet.select_for_update``
        self.inner_joins = inner_joins

    @property
    def next_model(self) -> type["Model"]:
        if not self._next_model:  # pragma: nocover
            raise RelationshipInstanceError(
                "Cannot link to related table if relation.to model is not set."
            )
        return self._next_model

    @next_model.setter
    def next_model(self, value: type["Model"]) -> None:
        self._next_model = value

    @property
    def to_table(self) -> sqlalchemy.Table:
        """
        Shortcut to table name of the next model
        :return: name of the target table
        :rtype: str
        """
        return self.next_model.ormar_config.table

    def _on_clause(self, link: "RelationLink", previous_alias: str) -> TextClause:
        """
        Combines every column pair of the link into the join condition, the
        target table aliased by its relation path::

            t1b26c7_albums.id = tracks.album

        :param link: columns connecting the previous table to the joined one
        :type link: RelationLink
        :param previous_alias: alias of previous table, empty for the main table
        :type previous_alias: str
        :return: clause combining all column pairs
        :rtype: sqlalchemy.text
        """
        dialect = self.main_model.ormar_config.database.dialect
        quoter = dialect.identifier_preparer.quote
        from_table_name = link.source.ormar_config.tablename
        to_table_name = self.to_table.name
        conditions = []
        for pair in link.pairs:
            left_part = (
                f"{quoter(f'{self.next_alias}_{to_table_name}')}"
                f".{quoter(pair.target_column)}"
            )
            if not previous_alias:
                right_part = f"{quoter(from_table_name)}.{quoter(pair.source_column)}"
            else:
                right_part = (
                    f"{quoter(f'{previous_alias}_{from_table_name}')}"
                    f".{pair.source_column}"
                )
            conditions.append(f"{left_part}={right_part}")
        return text(" AND ".join(conditions))

    def build_join(self) -> tuple[list, sqlalchemy.sql.Select, list, dict]:
        """
        Main external access point for building a join.
        Splits the join definition, updates fields and exclude_fields if needed,
        handles switching to through models for m2m relations, returns updated lists of
        used_aliases and sort_orders.

        :return: list of used aliases, select from, list of aliased columns, sort orders
        :rtype: tuple[list[str], Join, list[TextClause], dict]
        :raises RelationshipInstanceError: if a through model is selected directly
        """
        if self.target_field.is_through:
            raise RelationshipInstanceError(
                f"Relation '{self.relation_str}' points to a through model, "
                "select the many to many relation instead - "
                "the through model is loaded with it."
            )
        if self.target_field.is_multi:
            self._process_m2m_through_table()

        self.next_model = self.target_field.to
        self._forward_join(relation_path=self.relation_str)

        self._process_following_joins()

        return (self.used_aliases, self.select_from, self.columns, self.sorted_orders)

    def _forward_join(self, relation_path: str) -> None:
        """
        Process actual join, the joined table is aliased by its relation path.

        :param relation_path: path of the joined table from the query root model
        :type relation_path: str
        :raises QueryDefinitionError: if two joined tables would share an alias
        """
        self.next_alias = alias_for(relation_path)
        if self.next_alias in self.used_aliases:
            raise QueryDefinitionError(
                f"Alias '{self.next_alias}' of relation '{relation_path}' collides "
                "with an already joined relation."
            )
        self._process_join()

    def _process_following_joins(self) -> None:
        """
        Iterates through nested models to create subsequent joins.
        """
        for related_name in self.related_models:
            remainder = None
            if (
                isinstance(self.related_models, dict)
                and self.related_models[related_name]
            ):
                remainder = self.related_models[related_name]
            self._process_deeper_join(related_name=related_name, remainder=remainder)

    def _process_deeper_join(self, related_name: str, remainder: Any) -> None:
        """
        Creates nested recurrent instance of SqlJoin for each nested join table,
        updating needed return params here as a side effect.

        Updated are:

        * self.used_aliases,
        * self.select_from,
        * self.columns,
        * self.sorted_orders,

        :param related_name: name of the relation to follow
        :type related_name: str
        :param remainder: deeper tables if there are more nested joins
        :type remainder: Any
        """
        sql_join = SqlJoin(
            used_aliases=self.used_aliases,
            select_from=self.select_from,
            columns=self.columns,
            excludable=self.excludable,
            order_columns=self.order_columns,
            sorted_orders=self.sorted_orders,
            main_model=self.next_model,
            relation_name=related_name,
            related_models=remainder,
            relation_str="__".join([self.relation_str, related_name]),
            own_alias=self.next_alias,
            already_sorted=self.already_sorted,
            inner_joins=self.inner_joins,
        )
        (
            self.used_aliases,
            self.select_from,
            self.columns,
            self.sorted_orders,
        ) = sql_join.build_join()

    def _process_m2m_through_table(self) -> None:
        """
        Process Through table of the ManyToMany relation so that source table is
        linked to the through table (one additional join)

        Replaces needed parameters like:

        * self.next_model,
        * self.next_alias,
        * self.relation_name,
        * self.own_alias,
        * self.target_field

        To point to through model
        """
        new_part = self.target_field.through_target_field_name()  # type: ignore

        self.next_model = self.target_field.through
        self._forward_join(
            relation_path=f"{self.relation_str}__{self.target_field.through.get_name()}"
        )

        self.relation_name = new_part
        self.own_alias = self.next_alias
        self.target_field = self.next_model.ormar_config.model_fields[
            self.relation_name
        ]

    def _process_join(self) -> None:  # noqa: CFQ002
        """
        Resolves to and from column names and table names.

        Produces on_clause.

        Performs actual join updating select_from parameter.

        Adds aliases of required column to list of columns to include in query.

        Updates the used aliases list directly.

        Process order_by causes for non m2m relations.

        """
        relation_field = cast("ForeignKeyField", self.target_field)
        on_clause = self._on_clause(
            link=relation_field.link, previous_alias=self.own_alias
        )
        target_table = prefixed_table(alias=self.next_alias, table=self.to_table)
        self.select_from = sqlalchemy.sql.join(
            self.select_from,  # type: ignore
            target_table,
            on_clause,
            isouter=self.relation_str not in self.inner_joins,
        )

        self._get_order_bys()

        self_related_fields = self.next_model.own_table_columns(
            model=self.next_model,
            excludable=self.excludable,
            alias=self.next_alias,
            use_alias=True,
        )
        self.columns.extend(
            prefixed_columns(
                self.next_alias,
                target_table,  # type: ignore
                self_related_fields,
            )
        )
        self.used_aliases.append(self.next_alias)

    def _set_default_primary_key_order_by(self) -> None:
        for order_by in self.next_model.ormar_config.orders_by:
            for clause in order_actions_for(
                order_str=order_by, model_cls=self.next_model, alias=self.next_alias
            ):
                self.sorted_orders[clause] = clause.get_text_clause()

    def _verify_allowed_order_field(self, order_by: str) -> None:
        """
        Verifies if proper field string is used.
        :param order_by: string with order by definition
        :type order_by: str
        """
        parts = order_by.split("__")
        if len(parts) > 2 or parts[0] != self.target_field.through.get_name():
            raise ModelDefinitionError(
                "You can order the relation only by related or link table columns!"
            )

    def _get_alias_and_model(self, order_by: str) -> tuple[str, type["Model"]]:
        """
        Returns proper model and alias to be applied in the clause.

        :param order_by: string with order by definition
        :type order_by: str
        :return: alias and model to be used in clause
        :rtype: tuple[str, type["Model"]]
        """
        if self.target_field.is_multi and "__" in order_by:
            self._verify_allowed_order_field(order_by=order_by)
            return self.next_alias, self.target_field.owner
        return alias_for(self.relation_str), self.target_field.to

    def _get_order_bys(self) -> None:  # noqa: CCR001
        """
        Triggers construction of order bys if they are given.
        Otherwise by default each table is sorted by a primary key column asc.
        """
        alias = self.next_alias
        current_table_sorted = False
        if f"{alias}_{self.next_model.get_name()}" in self.already_sorted:
            current_table_sorted = True
        if self.order_columns:
            for condition in self.order_columns:
                if condition.check_if_filter_apply(
                    target_model=self.next_model, alias=alias
                ):
                    current_table_sorted = True
                    self.sorted_orders[condition] = condition.get_text_clause()
                    self.already_sorted[
                        f"{self.next_alias}_{self.next_model.get_name()}"
                    ] = condition
        if self.target_field.orders_by and not current_table_sorted:
            current_table_sorted = True
            for order_by in self.target_field.orders_by:
                alias, model = self._get_alias_and_model(order_by=order_by)
                for clause in order_actions_for(
                    order_str=order_by, model_cls=model, alias=alias
                ):
                    self.sorted_orders[clause] = clause.get_text_clause()
                    self.already_sorted[f"{alias}_{model.get_name()}"] = clause

        if not current_table_sorted and not self.target_field.is_multi:
            self._set_default_primary_key_order_by()
