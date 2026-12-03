"""How check-ground-truth grades a hidden truth (ADR-0035): in band passes; out of band fails,
unless the generator's own realized value is out of band too, when it only warns."""

from typing import Any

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


# Movements (ADR-0041). The truth: 3 transfers and 5 promotions in January, 2 and 4 in February.
# HRIS held one February promotion back past the end. Three changes a snapshot may not show: a
# promotion in the first file, a January promotion a late export merged into a February row, and
# a February transfer that shared its day with another change.
WORKFORCE = {
    "transfers_by_month": {"2025-01": 3, "2025-02": 2},
    "promotions_by_month": {"2025-01": 5, "2025-02": 4},
}
HELD = [{"day": "2025-02-27", "employee_id": "E9", "kind": "promotion"}]
LISTED: list[dict[str, Any]] = [
    {"day": "2025-01-01", "employee_id": "E1", "kind": "promotion", "reason": "first_snapshot",
     "shown_on": None},
    {"day": "2025-01-30", "employee_id": "E2", "kind": "promotion", "reason": "late_export",
     "shown_on": "2025-02-02"},
    {"day": "2025-02-10", "employee_id": "E3", "kind": "transfer", "reason": "same_day",
     "shown_on": "2025-02-10"},
]  # fmt: skip
HRIS = {"unexported_changes": HELD, "may_not_show": LISTED}
SHOWN = {("E2", 20250202, "promotion"), ("E3", 20250210, "internal_transfer")}


@pytest.mark.parametrize(
    ("months", "moves", "status", "missed"),
    [
        # January: 3 transfers and 3 to 3 promotions (E1 and E2 listed, E2 dated in February).
        # February: 1 to 2 transfers (E3 listed) and 3 to 4 promotions (E2's row, less E9 held).
        ({"2025-01": (3, 3), "2025-02": (2, 4)}, SHOWN, "pass", ["E1"]),
        ({"2025-01": (3, 3), "2025-02": (1, 3)}, set(), "pass", ["E1", "E2", "E3"]),
        ({"2025-01": (3, 2), "2025-02": (2, 4)}, SHOWN, "fail", ["E1"]),  # one more missing
        ({"2025-01": (3, 4), "2025-02": (2, 3)}, SHOWN, "fail", ["E1"]),  # E2 in its own month
        ({"2025-01": (3, 3), "2025-02": (3, 4)}, SHOWN, "fail", ["E1"]),  # above the truth
    ],
)
def test_movements_are_bounded_by_what_a_snapshot_may_not_show(
    months: dict[str, tuple[int, int]],
    moves: set[tuple[str, int, str]],
    status: str,
    missed: list[str],
) -> None:
    found = ground_truth.movements(WORKFORCE, HRIS, months, moves)
    assert found.status == status
    named = found.detail.split("listed changes")[1]
    assert [c["employee_id"] for c in LISTED if c["employee_id"] in named] == missed
    assert f"no movement for {len(missed)} of the 3 listed changes" in found.detail
    if missed == ["E1"]:
        assert named == ": E1 promotion on 2025-01-01 (first_snapshot)"


def test_a_failed_month_shows_its_bounds() -> None:
    found = ground_truth.movements(WORKFORCE, HRIS, {"2025-01": (3, 2), "2025-02": (2, 4)}, SHOWN)
    assert "out of bounds: 2025-01: [3, 2] outside [3, 3] to [3, 3]" in found.detail


def test_without_a_list_movements_are_exact() -> None:
    """A ground truth before v5 lists nothing: less what HRIS held back, the counts must match."""
    v4 = {"unexported_changes": HELD}
    assert ground_truth.movements(WORKFORCE, v4, {"2025-02": (2, 3)}, set()).status == "pass"
    assert ground_truth.movements(WORKFORCE, v4, {"2025-02": (2, 2)}, set()).status == "fail"
    assert (
        ground_truth.movements(WORKFORCE, v4, {}, set()).detail == "no complete months to compare"
    )


def test_many_missed_changes_are_counted_past_the_named_ones() -> None:
    listed = [
        {"day": f"2025-01-{d:02d}", "employee_id": f"E{d}", "kind": "promotion",
         "reason": "same_day", "shown_on": f"2025-01-{d:02d}"}
        for d in range(1, 26)
    ]  # fmt: skip
    hris = {"unexported_changes": [], "may_not_show": listed}
    workforce = {"transfers_by_month": {}, "promotions_by_month": {"2025-01": 25}}
    found = ground_truth.movements(workforce, hris, {"2025-01": (0, 0)}, set())
    assert found.status == "pass"
    assert found.detail.endswith(
        f"E{ground_truth.NAMED} promotion on 2025-01-20 (same_day) and 5 more"
    )
