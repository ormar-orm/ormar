import copy
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Mapping, Optional

import sqlalchemy
from sqlalchemy import text

from ormar.exceptions import QueryDefinitionError  # noqa: I100, I202
from ormar.queryset.actions.query_action import QueryAction
from ormar.queryset.expressions import Random
from ormar.queryset.utils import is_model_name

if TYPE_CHECKING:  # pragma: nocover
    from ormar import Model
    from ormar.queryset.annotations import Annotation


#: order string of a random order, as in Django
RANDOM_ORDER = "?"


@lru_cache(maxsize=2048)
def order_text_clause(expression: str) -> sqlalchemy.sql.expression.TextClause:
    """
    Builds a text clause for an ORDER BY expression, cached as text clauses are
    immutable and the same orderings (e.g. default pk sort) repeat on every query.

    :param expression: raw ORDER BY expression
    :type expression: str
    :return: text clause for the expression
    :rtype: sqlalchemy.sql.expression.TextClause
    """
    return text(expression)


class OrderAction(QueryAction):
    """
    Represents a single ORDER BY directive on a queryset.

    Created when ``order_by(...)`` or ``Field.asc()`` / ``Field.desc()`` is
    used, and internally to apply the default primary-key ordering.
    """

    def __init__(
        self,
        order_str: str,
        model_cls: type["Model"],
        alias: Optional[str] = None,
        nulls_ordering: Optional[str] = None,
    ) -> None:
        self.direction: str = ""
        super().__init__(query_str=order_str, model_cls=model_cls)
        self.is_source_model_order = False
        if alias:
            self.table_prefix = alias
        if self.source_model == self.target_model and "__" not in self.related_str:
            self.is_source_model_order = True
        self.nulls_ordering = nulls_ordering

    @property
    def field_alias(self) -> str:
        return self.target_model.get_column_alias(self.field_name)

    @property
    def field_aliases(self) -> tuple[str, ...]:
        """
        :return: columns the field is ordered by: its column, or every column
            of a foreign key stored in several columns
        :rtype: tuple[str, ...]
        """
        return self.target_model.get_column_aliases(field_name=self.field_name)

    def get_field_name_text(self) -> str:
        """
        Escapes characters if it's required.
        Substitutes values of the models if value is a ormar Model with its pk value.
        Compiles the clause.

        :return: complied and escaped clause
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        prefix = f"{self.table_prefix}_" if self.table_prefix else ""
        return f"{prefix}{self.table.name}.{self.field_alias}"

    def get_min_or_max(self) -> sqlalchemy.sql.expression.TextClause:
        """
        Used in limit sub queries where you need to use aggregated functions
        in order to order by columns not included in group by. For postgres bool
        field it's using bool_or function as aggregates does not work with this type
        of columns.

        :return: min or max function to order
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        prefix = f"{self.table_prefix}_" if self.table_prefix else ""
        config = self.target_model.ormar_config
        function = config.database.rules.ordering_aggregate(
            field_type=config.model_fields[self.field_name].__type__,
            descending=bool(self.direction),
        )
        suffix = " desc" if self.direction else ""
        return text(
            ", ".join(
                f"{function}({prefix}{self.table.name}.{alias}){suffix}"
                for alias in self.field_aliases
            )
        )

    def get_text_clause(self) -> sqlalchemy.sql.expression.TextClause:
        """
        Escapes characters if it's required.
        Substitutes values of the models if value is a ormar Model with its pk value.
        Compiles the clause.

        :return: complied and escaped clause
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        dialect = self.target_model.ormar_config.database.dialect
        quoter = dialect.identifier_preparer.quote
        prefix = f"{self.table_prefix}_" if self.table_prefix else ""
        table_name = quoter(f"{prefix}{self.table.name}")
        return order_text_clause(
            ", ".join(
                self._build_order_expression(f"{table_name}.{quoter(alias)}")
                for alias in self.field_aliases
            )
        )

    def result_labels(self) -> tuple[str, ...]:
        """
        Return the labels the ordered columns have in the select, so an order
        can be checked against and applied to the columns ``values()`` of a
        ``distinct()`` queryset returns. Columns of a joined table are
        labelled ``<alias>_<column>`` (see ``prefixed_columns``).

        Example::

            # Book.objects.select_related("author").order_by(
            #     ["-year", "author__name"]
            # ), after the select is built
            year_order.result_labels()  # -> ("year",)
            name_order.result_labels()  # -> ("t1feedee6f3_name",)

        :return: labels of the ordered columns in the select
        :rtype: tuple[str, ...]
        """
        prefix = f"{self.table_prefix}_" if self.table_prefix else ""
        return tuple(f"{prefix}{alias}" for alias in self.field_aliases)

    def result_columns(self) -> list[Any]:
        """
        Return the columns under the labels of ``result_labels``, which
        ``group_by()`` groups by.

        Example::

            # Book.objects.group_by(["year", "author__name"])
            year_order.result_columns()  # -> [books.year AS year]
            name_order.result_columns()
            # -> [t1feedee6f3_authors.name AS t1feedee6f3_name]

        :return: labelled columns
        :rtype: list[Any]
        """
        return [
            self.aliased_table.c[alias].label(label)
            for alias, label in zip(self.field_aliases, self.result_labels())
        ]

    def projected_clause(self, source: str) -> sqlalchemy.sql.expression.TextClause:
        """
        Return this order reading the columns of a derived table instead of
        the queried tables. ``values()`` of a ``distinct()`` queryset selects
        from such a table (see ``Query._project_values``).

        Example::

            year_order.projected_clause(source='"ormar_values"')
            # -> "ormar_values".year desc
            name_order.projected_clause(source='"ormar_values"')
            # -> "ormar_values".t1feedee6f3_name

        :param source: quoted name of a derived table holding the select's
            columns under their labels
        :type source: str
        :return: the order reading the columns of the derived table
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        quoter = self.source_model.ormar_config.database.dialect.identifier_preparer
        return order_text_clause(
            ", ".join(
                self._build_order_expression(f"{source}.{quoter.quote(label)}")
                for label in self.result_labels()
            )
        )

    def window_clause(self) -> Any:
        """
        Return the clause ordering a subquery that reads the same tables as
        the select, where the select's labels are not defined. Used in the
        window that numbers the rows of ``distinct(on=...)``.

        Example::

            year_order.window_clause()  # -> books.year desc
            name_order.window_clause()  # -> t1feedee6f3_authors.name

        :return: the clause ordering the subquery
        :rtype: Any
        """
        return self.get_text_clause()

    def _build_order_expression(self, full_column: str) -> str:
        """
        Builds the final ORDER BY expression for a fully-qualified column,
        optionally including a `NULLS FIRST`/`NULLS LAST` annotation (emulated
        by the dialect rules where the syntax is missing).

        :param full_column: fully-qualified, quoted column reference
        :type full_column: str
        :return: ORDER BY expression as raw SQL text
        :rtype: str
        """
        direction = f" {self.direction}" if self.direction else ""
        base = f"{full_column}{direction}"
        if self.nulls_ordering is None:
            return base
        return self.target_model.ormar_config.database.rules.nulls_order(
            full_column=full_column, ordered=base, nulls_ordering=self.nulls_ordering
        )

    def _split_value_into_parts(self, order_str: str) -> None:
        if order_str.startswith("-"):
            self.direction = "desc"
            order_str = order_str[1:]
        parts = order_str.split("__")
        self.field_name = parts[-1]
        self.related_parts = parts[:-1]

    @classmethod
    def from_model_defaults(cls, model_cls: type["Model"]) -> list["OrderAction"]:
        """
        Builds the default list of ``OrderAction`` instances from a model's
        ``OrmarConfig.orders_by`` (which always contains at least the primary
        key, populated by the metaclass).

        :param model_cls: model class whose defaults should be used
        :type model_cls: type["Model"]
        :return: list of default OrderAction instances for the model
        :rtype: list[OrderAction]
        """
        return [
            action
            for name in model_cls.ormar_config.orders_by
            for action in order_actions_for(order_str=str(name), model_cls=model_cls)
        ]

    def flipped(self) -> "OrderAction":
        """
        Returns a shallow copy of this order action with the sort direction
        and any `NULLS FIRST`/`NULLS LAST` annotation inverted.

        Used by reverse slicing to turn an ASC/DESC ordering into its mirror
        image so that ``LIMIT N`` fetches rows from the tail of the original
        ordering. Callers are responsible for reversing the result list in
        memory afterwards so the caller-visible ordering is preserved.

        :return: new OrderAction with flipped direction and nulls ordering
        :rtype: OrderAction
        """
        flipped = copy.copy(self)
        flipped.direction = "" if self.direction == "desc" else "desc"
        if self.nulls_ordering == "first":
            flipped.nulls_ordering = "last"
        elif self.nulls_ordering == "last":
            flipped.nulls_ordering = "first"
        return flipped

    def check_if_filter_apply(self, target_model: type["Model"], alias: str) -> bool:
        """
        Checks filter conditions to find if they apply to current join.

        :param target_model: model which is now processed
        :type target_model: type["Model"]
        :param alias: prefix of the relation
        :type alias: str
        :return: result of the check
        :rtype: bool
        """
        return target_model == self.target_model and alias == self.table_prefix


class RandomOrderAction(OrderAction):
    """
    Orders the rows of the queried model randomly, created for
    ``order_by("?")``. It reads no field, so it has no relation path, and like
    an order on the model's own field it replaces the default primary key
    order.
    """

    def __init__(self, model_cls: type["Model"]) -> None:
        super().__init__(order_str=RANDOM_ORDER, model_cls=model_cls)

    def _split_value_into_parts(self, order_str: str) -> None:
        self.field_name = ""
        self.related_parts = []

    def _random_order(self) -> str:
        return self.source_model.ormar_config.database.rules.random_order

    def get_field_name_text(self) -> str:
        """
        :return: the random function, which keys the ordering of the limited
            sub query of the main model
        :rtype: str
        """
        return self._random_order()

    def get_min_or_max(self) -> sqlalchemy.sql.expression.TextClause:
        """
        :return: the random function, it needs no aggregate in the grouped
            limit sub query
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        return self.get_text_clause()

    def get_text_clause(self) -> sqlalchemy.sql.expression.TextClause:
        """
        :return: the random function of the database dialect
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        return order_text_clause(self._random_order())

    def result_labels(self) -> tuple[str, ...]:
        """
        Return no labels, as a random order reads no column; it fits
        ``values()`` of a ``distinct()`` queryset whatever it returns.

        Example::

            random_order.result_labels()  # -> ()

        :return: no labels
        :rtype: tuple[str, ...]
        """
        return ()

    def projected_clause(self, source: str) -> sqlalchemy.sql.expression.TextClause:
        """
        Return the random order of the database; it reads no column, so the
        derived table does not change it.

        Example::

            random_order.projected_clause(source='"ormar_values"')
            # -> random()  (sqlite and PostgreSQL), rand() on MySQL

        :param source: quoted name of a derived table, unused
        :type source: str
        :return: the random function of the database dialect
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        return self.get_text_clause()


class AnnotationOrderAction(OrderAction):
    """
    Orders the rows of the queried model by an annotation, created for
    ``order_by("-active")`` naming one. Like an order on the model's own
    field it replaces the default primary key order. The select orders by
    the label of the annotation, the limited sub query of ``select_related``
    pagination by the expression itself.
    """

    def __init__(
        self, annotation: "Annotation", order_str: str, model_cls: type["Model"]
    ) -> None:
        """
        :param annotation: ordered annotation
        :type annotation: Annotation
        :param order_str: its name, ``-`` prefixed for descending order
        :type order_str: str
        :param model_cls: queried model
        :type model_cls: type[Model]
        """
        self.annotation = annotation
        super().__init__(order_str=order_str, model_cls=model_cls)

    def get_field_name_text(self) -> str:
        """
        :return: name of the annotation, which keys the ordering of the
            limited sub query of the main model
        :rtype: str
        """
        return self.annotation.name

    def get_min_or_max(self) -> Any:
        """
        :return: the expression wrapped in the dialect's ordering aggregate,
            as the limited sub query groups the rows by primary key
        :rtype: Any
        """
        clause = self.annotation.clause()
        function = self.source_model.ormar_config.database.rules.ordering_aggregate(
            field_type=bool if isinstance(clause.type, sqlalchemy.Boolean) else None,
            descending=bool(self.direction),
        )
        ordered = getattr(sqlalchemy.func, function)(clause)
        return ordered.desc() if self.direction else ordered

    def get_text_clause(self) -> sqlalchemy.sql.expression.TextClause:
        """
        :return: the quoted label of the annotation with the direction
        :rtype: sqlalchemy.sql.elements.TextClause
        """
        quoter = self.source_model.ormar_config.database.dialect.identifier_preparer
        return order_text_clause(
            self._build_order_expression(quoter.quote(self.annotation.name))
        )

    def result_labels(self) -> tuple[str, ...]:
        """
        Return the name of the annotation, which is its label in the select.

        Example::

            # Author.objects.annotate(book_count=Count("books"))
            #     .order_by("-book_count")
            book_count_order.result_labels()  # -> ("book_count",)

        :return: the name of the annotation
        :rtype: tuple[str, ...]
        """
        return (self.annotation.name,)

    def result_columns(self) -> list[Any]:
        """
        Return the annotated expression under the name of the annotation.

        Example::

            book_count_order.result_columns()
            # -> [coalesce((SELECT count(*) ...), 0) AS book_count]

        :return: the labelled expression
        :rtype: list[Any]
        """
        return [self.annotation.clause().label(self.annotation.name)]

    def window_clause(self) -> Any:
        """
        Return the annotated expression itself with the direction, as the
        annotation's label is not defined in the window subquery of
        ``distinct(on=...)``.

        Example::

            book_count_order.window_clause()
            # -> coalesce((SELECT count(*) AS count_1 FROM books AS books_1,
            #    authors WHERE books_1.author = authors.id), 0) DESC

        :return: the expression with the direction
        :rtype: Any
        """
        ordered = self.annotation.clause()
        return ordered.desc() if self.direction else ordered

    def check_if_filter_apply(self, target_model: type["Model"], alias: str) -> bool:
        """
        :param target_model: model of a joined table
        :type target_model: type[Model]
        :param alias: alias of the joined table
        :type alias: str
        :return: False, an annotation orders no joined table
        :rtype: bool
        """
        return False


class RandomOrder:
    """
    Random order of the queried model, the ``ormar.random()`` form of
    ``order_by("?")``.
    """

    def __repr__(self) -> str:
        return "ormar.random()"


def random() -> RandomOrder:
    """
    Order the rows randomly, same as ``"?"``::

        await User.objects.order_by(ormar.random()).limit(3).all()

    :return: random order to pass to ``order_by()``
    :rtype: RandomOrder
    """
    return RandomOrder()


def order_actions_for(
    order_str: str,
    model_cls: type["Model"],
    alias: Optional[str] = None,
    nulls_ordering: Optional[str] = None,
) -> list[OrderAction]:
    """
    Build the order actions for one order string, expanding ``pk`` (also after
    relations) into the primary key fields of the model it points at, in key
    order, and ``?`` into a random order::

        "-pk"         -> ["-tenant_id", "-number"]
        "-stock__pk"  -> ["-stock__code", "-stock__sku"]
        "shop__pk"    -> ["shop__id"]
        "?"           -> [RandomOrderAction]

    :param order_str: order string, ``-`` prefixed for descending order
    :type order_str: str
    :param model_cls: model the order string starts from
    :type model_cls: type[Model]
    :param alias: table alias of the ordered model, if already known
    :type alias: Optional[str]
    :param nulls_ordering: optional nulls placement, ``"first"`` or ``"last"``
    :type nulls_ordering: Optional[str]
    :return: order actions, one per key field for a ``pk`` order
    :rtype: list[OrderAction]
    """
    if order_str.lstrip("-") == RANDOM_ORDER:
        return [RandomOrderAction(model_cls=model_cls)]
    action = OrderAction(
        order_str=order_str,
        model_cls=model_cls,
        alias=alias,
        nulls_ordering=nulls_ordering,
    )
    if action.field_name != "pk":
        return [action]
    prefix = order_str[: -len("pk")]
    return [
        OrderAction(
            order_str=f"{prefix}{field}",
            model_cls=model_cls,
            alias=alias,
            nulls_ordering=nulls_ordering,
        )
        for field in action.target_model.ormar_config.pk.fields
    ]


def named_orders(
    order_str: str,
    model_cls: type["Model"],
    annotations: Mapping[str, "Annotation"],
) -> list[OrderAction]:
    """
    Build the order actions of an order string of ``order_by()``: the order
    by an annotation it names, else those of :func:`order_actions_for`.

    :param order_str: order string, ``-`` prefixed for descending order
    :type order_str: str
    :param model_cls: ordered model
    :type model_cls: type[Model]
    :param annotations: annotations of the queryset
    :type annotations: Mapping[str, Annotation]
    :raises QueryDefinitionError: if a name without relations is neither a
        field, a column nor an annotation, e.g. one annotated only after
        ``order_by()``
    :return: order actions
    :rtype: list[OrderAction]
    """
    name = order_str.lstrip("-")
    if name in annotations:
        return [
            AnnotationOrderAction(
                annotation=annotations[name], order_str=order_str, model_cls=model_cls
            )
        ]
    if (
        name
        and "__" not in name
        and name != RANDOM_ORDER
        and not is_model_name(model=model_cls, name=name)
    ):
        raise QueryDefinitionError(
            f"order_by('{order_str}'): {model_cls.get_name(lower=False)} has no "
            f"field, column or annotation '{name}'; annotate() has to come "
            f"before the order_by() naming it"
        )
    return order_actions_for(order_str=order_str, model_cls=model_cls)


def expand_pk_orders(
    model_cls: type["Model"],
    columns: list[Any],
    annotations: Optional[Mapping[str, "Annotation"]] = None,
) -> list[OrderAction]:
    """
    Turn an ``order_by`` list into order actions, expanding ``pk`` orders (also
    after relations and from ``Model.pk.asc()`` / ``Model.rel.pk.desc()``) into
    the primary key fields with :func:`order_actions_for` and names of
    annotations into their orders (see :func:`named_orders`).

    :param model_cls: ordered model
    :type model_cls: type[Model]
    :param columns: order strings, ``OrderAction``, ``RandomOrder`` or
        ``Random`` instances
    :type columns: list[Any]
    :param annotations: annotations of the queryset, by name
    :type annotations: Optional[Mapping[str, Annotation]]
    :raises QueryDefinitionError: if a name without relations is neither a
        field, a column nor an annotation
    :return: order actions with ``pk`` expanded
    :rtype: list[OrderAction]
    """
    expanded: list[OrderAction] = []
    for column in columns:
        if isinstance(column, (RandomOrder, Random)):
            expanded.append(RandomOrderAction(model_cls=model_cls))
        elif isinstance(column, str):
            expanded.extend(
                named_orders(
                    order_str=column,
                    model_cls=model_cls,
                    annotations=annotations or {},
                )
            )
        elif column.field_name == "pk":
            expanded.extend(
                order_actions_for(
                    order_str=column.query_str,
                    model_cls=model_cls,
                    nulls_ordering=column.nulls_ordering,
                )
            )
        else:
            expanded.append(column)
    return expanded
