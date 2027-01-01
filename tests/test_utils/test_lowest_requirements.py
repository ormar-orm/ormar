import pytest
from scripts.lowest_requirements import lower_bound


@pytest.mark.parametrize(
    "constraint, expected",
    [
        pytest.param(">=2.11.9,<2.15", "2.11.9", id="no_spaces"),
        pytest.param(" >= 2.11.9 , < 2.15 ", "2.11.9", id="spaces"),
        pytest.param(">=2.11.9 <2.15", "2.11.9", id="space_separator"),
        pytest.param("<2.15,>=2.11.9", "2.11.9", id="upper_bound_first"),
        pytest.param(">=2.11.9", "2.11.9", id="no_upper_bound"),
    ],
)
def test_lower_bound(constraint, expected):
    assert lower_bound(constraint=constraint) == expected


@pytest.mark.parametrize(
    "constraint",
    ["^2.11", "~2.11", "~=2.11", "==2.11.9", "2.11.9", "*", "<2.15", ">=1.0 || >=2.0"]
    + [">=1.0,<2.0 || ^3.0", ">=1.0,>=2.0", ">=1.0,^2.0", ""],
)
def test_constraint_without_one_lower_bound_raises(constraint):
    with pytest.raises(ValueError, match="one lower bound"):
        lower_bound(constraint=constraint)
