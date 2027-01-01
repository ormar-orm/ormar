"""
Parts of dates, times and timestamps filtered like fields of their own::

    Album.objects.filter(released__year__gte=1990)
    Play.objects.filter(played_at__date=datetime.date(2024, 5, 1))
"""

import datetime
from typing import TYPE_CHECKING, Any, Callable, Optional

import sqlalchemy

from ormar.exceptions import QueryDefinitionError
from ormar.fields.base import BaseField
from ormar.queryset.expressions import DialectClause

if TYPE_CHECKING:  # pragma: no cover
    from ormar import Model

CALENDAR_PARTS = ("year", "month", "day", "week_day", "iso_week_day")
CLOCK_PARTS = ("hour", "minute", "second")


def date_clause(column: Any) -> Any:
    """
    Read the date of a timestamp.

    Example::

        date_clause(column=events.c.at)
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


def second_clause(column: Any) -> Any:
    """
    Read the seconds without their fraction, which only PostgreSQL gives.

    Example::

        second_clause(column=events.c.at)
        # PostgreSQL: floor(EXTRACT(second FROM events.at))
        # MySQL:      EXTRACT(second FROM events.at)
        # SQLite:     CAST(STRFTIME('%S', events.at) AS INTEGER)

    :param column: filtered column
    :type column: Any
    :return: SQL expression of the seconds
    :rtype: Any
    """
    seconds = sqlalchemy.extract("second", column)
    return DialectClause(
        default=sqlalchemy.func.floor(seconds, type_=sqlalchemy.Integer()),
        sqlite=seconds,
        mysql=seconds,
    )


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


def week_day_clause(column: Any) -> Any:
    """
    Read the day of the week from 1 for Sunday to 7 for Saturday.

    Example::

        week_day_clause(column=events.c.at)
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


def iso_week_day_clause(column: Any) -> Any:
    """
    Read the day of the week from 1 for Monday to 7 for Sunday (ISO 8601).

    Example::

        iso_week_day_clause(column=events.c.at)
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


# parts the databases do not read by the same ``EXTRACT(<part> FROM column)``
PART_CLAUSES: dict[str, Callable[..., Any]] = {
    "date": date_clause,
    "second": second_clause,
    "week_day": week_day_clause,
    "iso_week_day": iso_week_day_clause,
}


def year_bounds(value: Any) -> Optional[tuple[datetime.date, datetime.date]]:
    """
    Return the first day of a year and of the next one.

    Example::

        year_bounds(value=2020)  # -> (date(2020, 1, 1), date(2021, 1, 1))
        year_bounds(value=9999)  # -> None, there is no date in the year 10000

    :param value: compared value
    :type value: Any
    :return: the days, None for a value that is no year of the calendar
    :rtype: Optional[tuple[datetime.date, datetime.date]]
    """
    if type(value) is not int or not datetime.MINYEAR <= value < datetime.MAXYEAR:
        return None
    return datetime.date(value, 1, 1), datetime.date(value + 1, 1, 1)


def day_bounds(value: Any) -> Optional[tuple[datetime.date, datetime.date]]:
    """
    Return a day and the next one.

    Example::

        day_bounds(value=date(2020, 5, 3))  # -> (date(2020, 5, 3), date(2020, 5, 4))
        day_bounds(value=date(9999, 12, 31))  # -> None, the last day there is

    :param value: compared value
    :type value: Any
    :return: the days, None for the last day and a value that is no date
    :rtype: Optional[tuple[datetime.date, datetime.date]]
    """
    if not isinstance(value, datetime.date) or value == datetime.date.max:
        return None
    return value, value + datetime.timedelta(days=1)


# filters written as bounds of the bare column, so an index on it can be used:
# the days a part covers and the operators comparing the column with them
PART_BOUNDS: dict[str, Callable[..., Any]] = {"year": year_bounds, "date": day_bounds}
BOUNDED_OPERATORS = {
    "year": ("exact", "gt", "gte", "lt", "lte"),
    "date": ("exact",),
}


class DatePart(BaseField):  # type: ignore[misc]
    """
    Part of a date, time or timestamp field, filtered like a field of its own.

    Example::

        # Event.at = ormar.DateTime()
        Event.objects.filter(at__hour=3)
        # DatePart "hour" of a datetime field -> EXTRACT(hour FROM events.at)
    """

    def __init__(self, name: str, field_type: type) -> None:
        """
        :param name: name of the part, e.g. ``year``
        :type name: str
        :param field_type: python type of the fields it is read from
        :type field_type: type
        """
        super().__init__(
            name=name,
            __type__=datetime.date if name == "date" else int,
            column_type=(sqlalchemy.Date() if name == "date" else sqlalchemy.Integer()),
        )
        self.field_type = field_type

    def filter_value(self, value: Any) -> Any:
        """
        Convert a value the part is compared with: a datetime compared with a
        date means its day, other values are bound as given.

        Example::

            # part "date"
            part.filter_value(value=datetime(2020, 5, 3, 22, 0))  # -> date(2020, 5, 3)
            # part "year"
            part.filter_value(value=2020)  # -> 2020

        :param value: compared value
        :type value: Any
        :return: value to bind
        :rtype: Any
        """
        if self.name == "date" and isinstance(value, datetime.datetime):
            return value.date()
        return super().filter_value(value=value)

    def filter_values(self, values: list) -> list:
        """
        Convert the values of an ``in`` filter, each like ``filter_value``.

        Example::

            # part "date"
            part.filter_values(values=[datetime(2020, 5, 3, 22, 0), None])
            # -> [date(2020, 5, 3)]

        :param values: compared values
        :type values: list
        :return: values to bind
        :rtype: list
        """
        listed = super().filter_values(values=values)
        return [self.filter_value(value=value) for value in listed]

    def clause(self, column: Any) -> Any:
        """
        Read the part of a column, as an integer, ``date`` as a date.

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
        if self.name in PART_CLAUSES:
            return PART_CLAUSES[self.name](column=column)
        return sqlalchemy.extract(self.name, column)

    def bounds_type(self) -> Any:
        """
        Return the type the bounds of the column are bound with. It has no time
        zone: PostgreSQL reads the bounds in the time zone of the session, like
        the parts, while asyncpg would read them in the one of the client.

        :return: SQL type of the bounds
        :rtype: Any
        """
        if self.field_type is datetime.datetime:
            return sqlalchemy.DateTime()
        return sqlalchemy.Date()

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
        if operator not in BOUNDED_OPERATORS.get(self.name, ()):
            return None
        days = PART_BOUNDS[self.name](value=value)
        if days is None:
            return None
        if self.field_type is datetime.datetime:
            midnight = datetime.time.min
            days = [datetime.datetime.combine(day, midnight) for day in days]
        first, following = days
        return {
            "exact": {"gte": first, "lt": following},
            "gt": {"gte": following},
            "gte": {"gte": first},
            "lt": {"lt": first},
            "lte": {"lt": following},
        }[operator]


# parts by the python type of the field and the name
DATE_PARTS: dict[type, dict[str, DatePart]] = {
    field_type: {name: DatePart(name=name, field_type=field_type) for name in names}
    for field_type, names in (
        (datetime.date, CALENDAR_PARTS),
        (datetime.datetime, (*CALENDAR_PARTS, *CLOCK_PARTS, "date")),
        (datetime.time, CLOCK_PARTS),
    )
}
DATE_PART_NAMES = frozenset(name for parts in DATE_PARTS.values() for name in parts)


def date_part_of(model: type["Model"], path: list[str]) -> Optional[DatePart]:
    """
    Return the date part a filter path ends in, if its last part names one and
    the parts before it a date, time or timestamp field. A field named like a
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
    :raises QueryDefinitionError: if the field has other parts only
    :return: the part, None when the path names a field
    :rtype: Optional[DatePart]
    """
    if len(path) < 2 or path[-1] not in DATE_PART_NAMES:
        return None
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
    return parts[part]
