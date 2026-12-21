# Adopted from pydantic
from typing import Optional


class OrmarDeprecationWarning(DeprecationWarning):
    """A Pydantic specific deprecation warning.

    This warning is raised when using deprecated functionality in Ormar.
    It provides information on when the deprecation was introduced and
    the expected version in which the corresponding functionality will be removed.

    Attributes:
        message: Description of the warning
        since: Ormar version in what the deprecation was introduced
        expected_removal: Ormar version in what the functionality will be removed
    """

    message: str
    since: tuple[int, int]
    expected_removal: tuple[int, int]

    def __init__(
        self,
        message: str,
        *args: object,
        since: tuple[int, int],
        expected_removal: Optional[tuple[int, int]] = None,
    ) -> None:  # pragma: no cover
        super().__init__(message, *args)
        self.message = message.rstrip(".")
        self.since = since
        self.expected_removal = (
            expected_removal if expected_removal is not None else (since[0] + 1, 0)
        )

    def __str__(self) -> str:  # pragma: no cover
        message = (
            f"{self.message}. Deprecated in Ormar V{self.since[0]}.{self.since[1]}"
            f" to be removed in V{self.expected_removal[0]}.{self.expected_removal[1]}."
        )
        if self.since == (0, 20):
            message += " See Ormar V0.20 Migration Guide at https://collerek.github.io/ormar/migration/"
        return message


class OrmarDeprecatedSince020(OrmarDeprecationWarning):
    """A specific `OrmarDeprecationWarning` subclass defining
    functionality deprecated since Ormar 0.20."""

    def __init__(self, message: str, *args: object) -> None:  # pragma: no cover
        super().__init__(message, *args, since=(0, 20), expected_removal=(0, 30))


class OrmarDefaultChangeSince031(OrmarDeprecationWarning):
    """
    An `OrmarDeprecationWarning` subclass for the ``not_null_defaults``
    default that changed in Ormar 0.32. It is no longer emitted and is kept so
    that warning filters naming it keep working.

    Example::

        warnings.filterwarnings("ignore", category=OrmarDefaultChangeSince031)
        # still valid, nothing to filter any more
        str(OrmarDefaultChangeSince031("Fields with a literal default are nullable"))
        # "Fields with a literal default are nullable. Deprecated in Ormar V0.31,
        # the default changes in V0.32."
    """

    def __init__(self, message: str, *args: object) -> None:
        super().__init__(message, *args, since=(0, 31))

    def __str__(self) -> str:
        return (
            f"{self.message}. Deprecated in Ormar V0.31, the default changes in V0.32."
        )


class OrmarAnnotationNullabilityWarning(UserWarning):
    """Warns that the annotation of a model field disagrees with its
    nullability: ``Optional`` on a NOT NULL field, or a bare type on a nullable
    one. The nullability comes from the field parameters, not the annotation.

    Example::

        class Album(ormar.Model):
            ormar_config = base_ormar_config.copy()

            id: int = ormar.Integer(primary_key=True)
            name: str = ormar.String(max_length=100, nullable=True)


        # OrmarAnnotationNullabilityWarning: Model Album: the annotation of
        # fields name says not None but the field is nullable. Make them agree:
        # change the annotation, or pass nullable= to the field (sql_nullable=
        # sets the column only).

        warnings.filterwarnings(
            "ignore", category=ormar.OrmarAnnotationNullabilityWarning
        )
        # models defined after this emit no warning
    """
