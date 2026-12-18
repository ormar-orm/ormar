"""Test-suite wide settings."""

from tests import cross_check


def pytest_configure(config):
    """Registers the suite-wide warning filters."""
    # test models mix annotations and nullability on purpose; the warning is
    # covered by tests/test_model_definition/test_annotation_nullability_warning.py
    config.addinivalue_line(
        "filterwarnings", "ignore::ormar.warnings.OrmarAnnotationNullabilityWarning"
    )


# Every template and trusted construction is also built the old way and compared.
cross_check.install()
