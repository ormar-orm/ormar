"""Test-suite wide settings."""

import warnings

import ormar
from tests import cross_check

# test models mix annotations and nullability on purpose; the warning is
# covered by tests/test_model_definition/test_annotation_nullability_warning.py
warnings.filterwarnings("ignore", category=ormar.OrmarAnnotationNullabilityWarning)

# Every template and trusted construction is also built the old way and compared.
cross_check.install()
