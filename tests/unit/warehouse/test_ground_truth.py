"""How check-ground-truth grades a hidden truth (ADR-0035): in band passes; out of band fails,
unless the generator's own realized value is out of band too, when it only warns."""

import pytest

from hirestream.warehouse import ground_truth


@pytest.mark.parametrize(
    ("value", "realized", "status"),
    [
        (1.9, 1.96, "pass"),
        (1.6, 1.96, "pass"),  # a band is inclusive
        (2.5, 1.96, "fail"),  # the data held the effect, the warehouse lost it
        (2.5, 2.6, "warn"),  # the data never held it: nothing to recover
    ],
)
def test_a_hidden_truth_is_graded_against_what_the_data_held(
    value: float, realized: float, status: str
) -> None:
    found = ground_truth._banded("ht1", value, (1.6, 2.4), realized, "the ratio")
    assert found.status == status
    assert found.detail.startswith(f"the ratio: {value:.3f}, band [1.6, 2.4]")
