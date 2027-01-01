"""
Parts of dates, times and timestamps filtered like fields of their own::

    Album.objects.filter(released__year__gte=1990)
    Play.objects.filter(played_at__date=datetime.date(2024, 5, 1))
"""

import datetime
import numbers
from typing import TYPE_CHECKING, Any, Optional

import sqlalchemy

from ormar.exceptions import QueryDefinitionError
from ormar.fields.base import BaseField
from ormar.queryset.expressions import DialectClause

if TYPE_CHECKING:  # pragma: no cover
    from ormar import Model


def sunday_based_day(column: Any) -> Any:
    """
    Read the day of the week from 0 for Sunday to 6 for Saturday. SQLite counts
    it from the time rounded to milliseconds, so the last microseconds of a day
    would belong to the next one: it is read from the date instead.

    Example::

        sunday_based_day(column=events.c.at)
        # PostgreSQL: EXTRACT(dow FROM events.at)
        # SQLite:     CAST(STRFTIME('%w', date(events.at)) AS INTEGER)

    :param column: filtered column
    :type column: Any
    :return: SQL expression of the day on PostgreSQL and SQLite
    :rtype: Any
    """
    return DialectClause(
        default=sqlalchemy.extract("dow", column),
        sqlite=sqlalchemy.extract("dow", sqlalchemy.func.date(column)),
    )


class DatePart(BaseField):  # type: ignore[misc]
    """
    Part of a date, time or timestamp field, filtered like an integer field of
    its own.

    Example::

        # Event.at = ormar.DateTime()
        Event.objects.filter(at__hour=3)
        # DatePart "hour" of a datetime field -> EXTRACT(hour FROM events.at)
    """

    # python and SQL type of the part, and the values it is compared with
    part_type: type = int
    sql_type: Any = sqlalchemy.Integer()
    compared_with: tuple[type, str] = (numbers.Number, "numbers")
    # comparisons written as bounds of the bare column, so an index on it is used
    bounded_operators: tuple[str, ...] = ()

    def __init__(self, name: str, field_type: type) -> None:
        """
        :param name: name of the part, e.g. ``year``
        :type name: str
        :param field_type: python type of the fields it is read from
        :type field_type: type
        """
        super().__init__(name=name, __type__=self.part_type, column_type=self.sql_type)
        self.field_type = field_type

    def filter_value(self, value: Any) -> Any:
        """
        Check a value the part is compared with. Databases disagree on a text
        or a bool compared with a number.

        Example::

            # part "year"
            part.filter_value(value=2020)  # -> 2020
            part.filter_value(value="2020")  # QueryDefinitionError

        :param value: compared value
        :type value: Any
        :raises QueryDefinitionError: if the part has no such value
        :return: value to bind
        :rtype: Any
        """
        python_type, name = self.compared_with
        if value is None or (
            isinstance(value, python_type) and not isinstance(value, bool)
        ):
            return value
        raise QueryDefinitionError(
            f"'{self.name}' of a {self.field_type.__name__} field is compared with "
            f"{name}, got {value!r}"
        )

    def converted_values(self, values: list, value_types: set[type]) -> list:
        """
        Convert the values of a list, each like ``filter_value``.

        Example::

            # part "date"
            part.converted_values(
                values=[datetime(2020, 5, 3, 22, 0)], value_types={datetime}
            )
            # -> [date(2020, 5, 3)]

        :param values: compared values
        :type values: list
        :param value_types: types of the values
        :type value_types: set[type]
        :return: values to bind
        :rtype: list
        """
        converted = [self.filter_value(value=value) for value in values]
        return super().converted_values(values=converted, value_types=value_types)

    def clause(self, column: Any) -> Any:
        """
        Read the part of a column.

        Example::

            # part "year"
            part.clause(column=events.c.at)
            # PostgreSQL, MySQL: EXTRACT(year FROM events.at)
            # SQLite:            CAST(STRFTIME('%Y', events.at) AS INTEGER)

        :param column: filtered column in the aliased table of its join
        :type column: Any
        :return: SQL expression of the part
        :rtype: Any
        """
        return sqlalchemy.extract(self.name, column)

    def days(self, value: Any) -> Optional[tuple[datetime.date, datetime.date]]:
        """
        Return the first day with a value of the part and the first one after it,
        for the parts with ``bounded_operators``.

        Example::

            # part "year"
            part.days(value=2020)  # -> (date(2020, 1, 1), date(2021, 1, 1))
            part.days(value=9999)  # -> None, there is no date in the year 10000

        :param value: compared value
        :type value: Any
        :return: the days, None for the other parts and when the calendar has no
            such days
        :rtype: Optional[tuple[datetime.date, datetime.date]]
        """
        return None

    def column_bounds(self, operator: str, value: Any) -> Optional[dict[str, Any]]:
        """
        Return the bounds of the column that match the same rows as the compared
        part, by their operators.

        Example::

            # part "year" of a date field
            part.column_bounds(operator="exact", value=2020)
            # -> {"gte": date(2020, 1, 1), "lt": date(2021, 1, 1)}
            part.column_bounds(operator="gt", value=2020)
            # -> {"gte": date(2021, 1, 1)}
            part.column_bounds(operator="ne", value=2020)  # -> None
            # part "date" of a datetime field
            part.column_bounds(operator="exact", value=date(2020, 5, 3))
            # -> {"gte": datetime(2020, 5, 3, 0, 0), "lt": datetime(2020, 5, 4, 0, 0)}

        :param operator: filter operator
        :type operator: str
        :param value: compared value
        :type value: Any
        :return: bounds by operator, None when the part itself is compared
        :rtype: Optional[dict[str, Any]]
        """
        days = self.days(value=value)
        if days is None or operator not in self.bounded_operators:
            return None
        first, following = days
        if self.field_type is datetime.datetime:
            first = datetime.datetime.combine(first, datetime.time.min)
            following = datetime.datetime.combine(following, datetime.time.min)
        return {
            "exact": {"gte": first, "lt": following},
            "gt": {"gte": following},
            "gte": {"gte": first},
            "lt": {"lt": first},
            "lte": {"lt": following},
        }[operator]


class YearPart(DatePart):  # type: ignore[misc]
    """
    Year, compared by bounds of the column: ``day >= 2020-01-01 AND day <
    2021-01-01``.
    """

    bounded_operators = ("exact", "gt", "gte", "lt", "lte")

    def days(self, value: Any) -> Optional[tuple[datetime.date, datetime.date]]:
        """
        :param value: compared value
        :type value: Any
        :return: the first days of the year and of the next one, None for a
            value that is no year of the calendar
        :rtype: Optional[tuple[datetime.date, datetime.date]]
        """
        if type(value) is not int or not datetime.MINYEAR <= value < datetime.MAXYEAR:
            return None
        return datetime.date(value, 1, 1), datetime.date(value + 1, 1, 1)


class DayPart(DatePart):  # type: ignore[misc]
    """
    Date of a timestamp, filtered like a date field. A datetime it is compared
    with means its day.
    """

    part_type = datetime.date
    sql_type = sqlalchemy.Date()
    compared_with = (datetime.date, "dates")
    bounded_operators = ("exact",)

    def filter_value(self, value: Any) -> Any:
        """
        Convert a value the date is compared with.

        Example::

            part.filter_value(value=datetime(2020, 5, 3, 22, 0))  # -> date(2020, 5, 3)

        :param value: compared value
        :type value: Any
        :raises QueryDefinitionError: if the value is no date
        :return: date to bind
        :rtype: Any
        """
        day = value.date() if isinstance(value, datetime.datetime) else value
        return super().filter_value(value=day)

    def clause(self, column: Any) -> Any:
        """
        Read the date.

        Example::

            part.clause(column=events.c.at)
            # PostgreSQL, MySQL: CAST(events.at AS DATE)
            # SQLite:            date(events.at)

        :param column: filtered column
        :type column: Any
        :return: SQL expression of the date
        :rtype: Any
        """
        return DialectClause(
            default=sqlalchemy.cast(expression=column, type_=sqlalchemy.Date()),
            sqlite=sqlalchemy.func.date(column, type_=sqlalchemy.Date()),
        )

    def days(self, value: Any) -> Optional[tuple[datetime.date, datetime.date]]:
        """
        :param value: compared value
        :type value: Any
        :return: the day and the next one, None for the last day and for None
        :rtype: Optional[tuple[datetime.date, datetime.date]]
        """
        if not isinstance(value, datetime.date) or value == datetime.date.max:
            return None
        return value, value + datetime.timedelta(days=1)


class SecondPart(DatePart):  # type: ignore[misc]
    """Seconds without their fraction, which only PostgreSQL gives."""

    def clause(self, column: Any) -> Any:
        """
        Read the seconds.

        Example::

            part.clause(column=events.c.at)
            # PostgreSQL: floor(EXTRACT(second FROM events.at))
            # MySQL:      EXTRACT(second FROM events.at)
            # SQLite:     CAST(STRFTIME('%S', events.at) AS INTEGER)

        :param column: filtered column
        :type column: Any
        :return: SQL expression of the seconds
        :rtype: Any
        """
        seconds = super().clause(column=column)
        return DialectClause(
            default=sqlalchemy.func.floor(seconds, type_=sqlalchemy.Integer()),
            sqlite=seconds,
            mysql=seconds,
        )


class WeekDayPart(DatePart):  # type: ignore[misc]
    """Day of the week from 1 for Sunday to 7 for Saturday."""

    def clause(self, column: Any) -> Any:
        """
        Read the day of the week.

        Example::

            part.clause(column=events.c.at)
            # PostgreSQL: EXTRACT(dow FROM events.at) + 1
            # MySQL:      dayofweek(events.at)

        :param column: filtered column
        :type column: Any
        :return: SQL expression of the day
        :rtype: Any
        """
        return DialectClause(
            default=sunday_based_day(column=column) + 1,
            mysql=sqlalchemy.func.dayofweek(column, type_=sqlalchemy.Integer()),
        )


class IsoWeekDayPart(DatePart):  # type: ignore[misc]
    """Day of the week from 1 for Monday to 7 for Sunday (ISO 8601)."""

    def clause(self, column: Any) -> Any:
        """
        Read the day of the week.

        Example::

            part.clause(column=events.c.at)
            # PostgreSQL: EXTRACT(isodow FROM events.at)
            # MySQL:      weekday(events.at) + 1
            # SQLite:     (<0 for Sunday to 6> + 6) % 7 + 1

        :param column: filtered column
        :type column: Any
        :return: SQL expression of the day
        :rtype: Any
        """
        return DialectClause(
            default=sqlalchemy.extract("isodow", column),
            sqlite=(sunday_based_day(column=column) + 6) % 7 + 1,
            mysql=sqlalchemy.func.weekday(column, type_=sqlalchemy.Integer()) + 1,
        )


CALENDAR_PARTS: dict[str, type[DatePart]] = {
    "year": YearPart,
    "month": DatePart,
    "day": DatePart,
    "week_day": WeekDayPart,
    "iso_week_day": IsoWeekDayPart,
}
CLOCK_PARTS: dict[str, type[DatePart]] = {
    "hour": DatePart,
    "minute": DatePart,
    "second": SecondPart,
}
# parts by the python type of the field and the name
DATE_PARTS: dict[type, dict[str, DatePart]] = {
    field_type: {
        name: part_class(name=name, field_type=field_type)
        for name, part_class in parts.items()
    }
    for field_type, parts in (
        (datetime.date, CALENDAR_PARTS),
        (datetime.datetime, {**CALENDAR_PARTS, **CLOCK_PARTS, "date": DayPart}),
        (datetime.time, CLOCK_PARTS),
    )
}
DATE_PART_NAMES = frozenset(name for parts in DATE_PARTS.values() for name in parts)


def date_part_of(model: type["Model"], path: list[str]) -> Optional[DatePart]:
    """
    Return the date part a filter path, whose last part is the name of one (see
    ``DATE_PART_NAMES``), ends in, if the parts before it lead to a date, time or
    timestamp field. A field named like a
    part (``year``) is not taken for one.

    Example::

        # Event.day = ormar.Date(), Event.tm = ormar.Time()
        date_part_of(model=Event, path=["day", "year"])  # -> DatePart "year"
        date_part_of(model=Book, path=["author", "year"])  # -> None
        date_part_of(model=Event, path=["tm", "year"])
        # raises QueryDefinitionError: 'year' is no part of the time field
        # 'tm', it has hour, minute, second

    :param model: model the path starts from
    :type model: type[Model]
    :param path: field path of the filter key
    :type path: list[str]
    :raises QueryDefinitionError: if the field has other parts only or is
        encrypted
    :return: the part, None when the path names a field
    :rtype: Optional[DatePart]
    """
    *relations, field_name, part = path
    target = model
    for relation in relations:
        step = target.ormar_config.model_fields.get(relation)
        if step is None or not step.is_relation:
            return None
        target = step.to
    field = target.ormar_config.model_fields.get(
        target.get_column_name_from_alias(field_name)
    )
    if field is None or field.__type__ not in DATE_PARTS:
        return None
    parts = DATE_PARTS[field.__type__]
    if part not in parts:
        raise QueryDefinitionError(
            f"'{part}' is no part of the {field.__type__.__name__} field "
            f"'{field_name}', it has {', '.join(parts)}"
        )
    if field.encrypt_secret:
        raise QueryDefinitionError(
            f"'{field_name}' is encrypted, the database cannot read its '{part}'"
        )
    return parts[part]
