"""The warehouse against the generator's ground truth (SPEC §13.2, ADR-0035).

- **ATS counts are exact:** hires by start month, and offers accepted and declined by decision
  month, each by channel and internal.
- **Stream counts are within the injected loss:** the job board fact holds exactly the events
  silver should (the truth's `expected_silver_events`); the scheduling interviews fall short of
  the truth's scheduled events by at most the lines chaos made unusable.
- **Hidden truths are recovered in direction and band** (`calibration_targets.hidden_truth_bands`):
  HT1 from M05, HT2 from the first gate (whose counts are also exact), HT3 from dim_employee's
  role starts (ADR-0038), HT4 from M07. Where the generator's own realized effect misses its band
  or direction too, as on a preset too small to show it (tiny's HT3 and HT4), there is nothing
  to recover: that is a warning, not a failure.
- **Movements are bounded** (ADR-0041): M09's transfers and promotions by month are at most the
  truth's, less what HRIS still held back at the window's end, and short by no more than the
  changes the truth lists as ones a snapshot may not show as their own movement. The check names
  each listed change gold has no movement for.

The SQL runs on both warehouses, through `connect.Rows` (ADR-0066).
"""

from __future__ import annotations

import dataclasses
import itertools
import json
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal

from hirestream.warehouse.connect import Rows

if TYPE_CHECKING:
    from hirestream.generator.config import GeneratorConfig

Bands = Mapping[str, tuple[float, float]]
Status = Literal["pass", "fail", "warn", "not checked"]
BUCKETS: Final = ("<=30", "31-45", "46-60", ">60")  # HT4, as the generator names them
SAMPLE: Final = 5  # differences shown per check
NAMED: Final = 20  # listed changes named per check
MOVEMENT_TYPE: Final = {"transfer": "internal_transfer", "promotion": "promotion"}


@dataclass(frozen=True)
class Check:
    name: str
    status: Status
    detail: str


class TruthError(RuntimeError):
    """No ground truth to check against; the message says why."""


@dataclass(frozen=True)
class Truth:
    """A generator run's `ground_truth.json`."""

    run_id: str
    preset: str
    content: Mapping[str, Any]


def held(runs: Path, run_id: str | None) -> Truth:
    """The ground truth of a generator run in a local lake's `_runs/`: `run_id`'s, or the only
    one's. The live tail writes a held-back run's when it lands the window's last day
    (ADR-0052)."""
    found = sorted(p.parent.name for p in runs.glob("*/ground_truth.json")) if runs.is_dir() else []
    for path in sorted(runs.glob("*/manifest.json")) if runs.is_dir() else []:
        name = path.parent.name
        if name in found or run_id not in (None, name):
            continue
        manifest = json.loads(path.read_text(encoding="utf-8"))
        landed, end = manifest.get("landed_through"), manifest.get("window", {}).get("sim_end")
        if landed and end and landed < end:  # ISO dates: text order is date order
            raise TruthError(
                f"run {name} has landed through {landed} of a window that ends {end}; "
                "`hirestream generate live-tail` writes its ground truth when it lands the last "
                "day (ADR-0052)"
            )
    if run_id is None:
        if len(found) != 1:
            raise TruthError(
                f"name the run with --run-id; _runs/ holds {', '.join(found) or 'none'}"
            )
        run_id = found[0]
    if run_id not in found:
        raise TruthError(f"no ground truth for run {run_id}")
    content = json.loads((runs / run_id / "ground_truth.json").read_text(encoding="utf-8"))
    manifest = json.loads((runs / run_id / "manifest.json").read_text(encoding="utf-8"))
    return Truth(run_id, manifest["preset"], content)


def grading(config: GeneratorConfig) -> tuple[Bands, int]:
    """What `check` grades by: the hidden truths' bands, and HT3's days in a role."""
    targets = config.calibration_targets.hidden_truth_bands
    bands = {name: getattr(targets, name) for name in ("ht1", "ht2", "ht3")}
    return bands, config.workforce.mobility_propensity.tenure_in_role_threshold_days


def report(checks: Sequence[Check]) -> tuple[list[str], list[str]]:
    """The checks as lines to print, and the names of those that failed."""
    failed = [c.name for c in checks if c.status == "fail"]
    counts = {s: sum(c.status == s for c in checks) for s in ("pass", "warn", "not checked")}
    lines = [f"{c.name}: {c.status}: {c.detail}" for c in checks]
    lines.append(
        f"checks: {len(checks)} · pass {counts['pass']} · warn {counts['warn']} · "
        f"fail {len(failed)} · not checked {counts['not checked']}"
    )
    return lines, failed


def check(
    rows: Rows,
    truth: Mapping[str, Any],
    bands: Bands,
    long_in_role_days: int,
) -> list[Check]:
    """Every check. `long_in_role_days` is the generator's `tenure_in_role_threshold_days`: from
    that many days in a role on, HT3 counts an employee as long in it."""
    ats, hidden = truth["ats"], truth["hidden_truths"]
    return [
        _cells(rows, "ats.hires", _HIRES, ats["hires"], "hires"),
        _cells(rows, "ats.offers_accepted", _ACCEPTED, ats["offers_accepted"], "offers"),
        _cells(rows, "ats.offers_declined", _DECLINED, ats["offers_declined"], "offers"),
        _jobboard(rows, truth["streams"]["jobboard-web"]),
        _scheduling(rows, truth["streams"]["scheduling-service"]),
        _ht1(rows, bands["ht1"], hidden["ht1"]["ratio"]),
        _ht2(rows, hidden["ht2"], bands["ht2"]),
        _ht3(rows, hidden["ht3"], truth["window"], bands["ht3"], long_in_role_days),
        _ht4(rows, bool(hidden["ht4"]["monotonic"])),
        _movements(rows, truth["workforce"], truth["hris"]),
    ]


_HIRES: Final = """
SELECT d.month_start_date, c.channel, p.is_internal, count(*)
FROM gold.fct_application_pipeline AS p
JOIN gold.dim_date AS d ON d.date_key = p.start_date_key
JOIN gold.dim_source_channel AS c ON c.channel_key = p.channel_key
WHERE p.outcome = 'hired'
GROUP BY 1, 2, 3
"""
_DECIDED: Final = """
SELECT d.month_start_date, c.channel, p.is_internal, count(*)
FROM gold.fct_application_pipeline AS p
JOIN gold.dim_date AS d ON d.date_key = p.offer_decision_date_key
JOIN gold.dim_source_channel AS c ON c.channel_key = p.channel_key
WHERE p.outcome IN ({})
GROUP BY 1, 2, 3
"""
_ACCEPTED: Final = _DECIDED.format("'hired', 'no_start'")  # a no-start's offer was accepted
_DECLINED: Final = _DECIDED.format("'offer_declined'")


def _cells(rows: Rows, name: str, query: str, expected: Sequence[Any], unit: str) -> Check:
    want = {(r["month"], r["channel"], bool(r["internal"])): int(r["count"]) for r in expected}
    got = {(_month(m), c, bool(i)): int(n) for m, c, i, n in rows(query)}
    diff = sorted(k for k in set(want) | set(got) if want.get(k, 0) != got.get(k, 0))
    total = sum(want.values())
    if not diff:
        return Check(name, "pass", f"{len(want)} month-channel-internal cells, {total:,} {unit}")
    shown = ", ".join(f"{k}: {got.get(k, 0)} not {want.get(k, 0)}" for k in diff[:SAMPLE])
    return Check(name, "fail", f"{len(diff)} cells differ, e.g. {shown}")


def _jobboard(rows: Rows, stream: Mapping[str, Any]) -> Check:
    found = _one(rows, "SELECT count(*) FROM gold.fct_jobboard_event")
    expected = int(stream["expected_silver_events"])
    detail = f"{found:,} events, {expected:,} expected after the injected loss"
    return Check("streams.jobboard", "pass" if found == expected else "fail", detail)


def _scheduling(rows: Rows, stream: Mapping[str, Any]) -> Check:
    found = _one(rows, "SELECT count(DISTINCT interview_id) FROM gold.fct_interview")
    scheduled = int(stream["events_by_type"]["interview_scheduled"])
    lost = int(stream["unusable"])
    short = scheduled - found
    detail = (
        f"{found:,} interviews of {scheduled:,} scheduled: {short:,} short, at most {lost:,} lost"
    )
    return Check("streams.scheduling", "pass" if 0 <= short <= lost else "fail", detail)


def _ht1(rows: Rows, band: tuple[float, float], realized: float) -> Check:
    medians = {
        flag: _number(
            rows,
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY feedback_latency_hours)"
            " FROM metrics.m05_feedback_sla WHERE is_overloaded = %s",
            (flag,),
        )
        for flag in (True, False)
    }
    overloaded, normal = medians[True], medians[False]
    if overloaded is None or not normal:
        return Check("ht1", "fail", "no feedback to compare")
    ratio = overloaded / normal
    return _banded("ht1", ratio, band, realized, "median feedback latency, overloaded / normal")


_FIRST_GATE: Final = """
SELECT c.channel,
    sum(CASE WHEN p.recruiter_screen_date_key IS NOT NULL THEN 1 ELSE 0 END),
    sum(CASE WHEN p.recruiter_screen_date_key IS NOT NULL
        OR (p.outcome_stage = 'applied'
            AND p.outcome_reason IN ('not_selected', 'candidate_withdrew'))
        THEN 1 ELSE 0 END)
FROM gold.fct_application_pipeline AS p
JOIN gold.dim_source_channel AS c ON c.channel_key = p.channel_key
GROUP BY 1
"""


def _ht2(rows: Rows, truth: Mapping[str, Any], band: tuple[float, float]) -> Check:
    """The first gate: a decision at applied is an advance, `not_selected` or
    `candidate_withdrew`; closures aren't decisions (ADR-0015 §7)."""
    found = {c: (int(a), int(d)) for c, a, d in rows(_FIRST_GATE)}
    want = {c: (int(v["advanced"]), int(v["decided"])) for c, v in truth["by_channel"].items()}
    if found != want:
        diff = sorted(c for c in set(found) | set(want) if found.get(c) != want.get(c))
        return Check("ht2", "fail", f"first-gate counts differ for {', '.join(diff)}")
    rate = {c: a / d for c, (a, d) in found.items() if d}
    if "referral" not in rate or not rate.get("career_site"):
        return Check("ht2", "fail", "no first-gate decisions to compare")
    ratio = rate["referral"] / rate["career_site"]  # equal to the truth's, since the counts are
    return _banded(
        "ht2", ratio, band, ratio, "first-gate pass rate, referral / career_site; counts exact"
    )


# Each internal application by its employee's days in role on its date, from the version the
# fact resolved for that date. The unknown member has no role start, so its events are unresolved.
_HT3_APPLICATIONS: Final = """
SELECT
    sum(CASE WHEN v.role_start_date IS NULL THEN 1 ELSE 0 END),
    sum(CASE WHEN d.date - v.role_start_date >= %s::integer THEN 1 ELSE 0 END),
    sum(CASE WHEN d.date - v.role_start_date < %s::integer THEN 1 ELSE 0 END)
FROM gold.fct_jobboard_event AS e
JOIN gold.dim_date AS d ON d.date_key = e.event_date_key
LEFT JOIN gold.dim_employee AS v ON v.employee_sk = e.employee_sk
WHERE e.is_internal AND e.event_type = 'apply_submit'
"""
# Each active version's days in the window, split on the day its role turns long.
_HT3_DAYS: Final = """
WITH spans AS (
    SELECT
        greatest(effective_from, %s::date) AS s,
        least(effective_to, %s::date) AS e,
        role_start_date + %s::integer AS turns
    FROM gold.dim_employee
    WHERE employee_id IS NOT NULL AND employment_status = 'active'
)
SELECT
    sum(CASE WHEN turns IS NULL THEN 1 ELSE 0 END),
    sum(CASE WHEN turns IS NULL THEN 0 ELSE greatest(0, e - greatest(s, turns)) END),
    sum(CASE WHEN turns IS NULL THEN 0 ELSE greatest(0, least(e, turns) - s) END)
FROM spans
"""


@dataclass(frozen=True)
class Ht3Counts:
    applications: tuple[int, int]  # long, short in role
    employee_days: tuple[int, int]  # long, short
    unresolved: int  # applications whose employee had no version that day
    no_role_start: int  # active versions without a role start: not loaded since ADR-0038


def ht3_counts(rows: Rows, start: date, end: date, long_in_role_days: int) -> Ht3Counts:
    """HT3's counts in the warehouse: internal applications and active employee-days in
    [start, end], long or short in role, as the generator counts them (ADR-0038)."""
    days = long_in_role_days
    unresolved, apps_long, apps_short = _counts(rows, _HT3_APPLICATIONS, (days, days))
    stop = end + timedelta(days=1)
    missing, days_long, days_short = _counts(rows, _HT3_DAYS, (start, stop, days))
    return Ht3Counts((apps_long, apps_short), (days_long, days_short), unresolved, missing)


def _ht3(
    rows: Rows,
    truth: Mapping[str, Any],
    window: Mapping[str, str],
    band: tuple[float, float],
    long_in_role_days: int,
) -> Check:
    found = ht3_counts(
        rows,
        date.fromisoformat(window["sim_start"]),
        date.fromisoformat(window["sim_end"]),
        long_in_role_days,
    )
    if found.no_role_start:
        return Check(
            "ht3",
            "fail",
            f"{found.no_role_start:,} active versions have no role start: load dim_employee "
            "again from a gold build that has them (ADR-0038)",
        )
    (apps_long, apps_short), (days_long, days_short) = found.applications, found.employee_days
    want_apps, want_days = truth["applications"], truth["employee_days"]
    counts = (
        f"applications {apps_long:,} / {apps_short:,} over {days_long:,} / {days_short:,}"
        f" employee-days (truth {want_apps['long']:,} / {want_apps['short']:,} over"
        f" {want_days['long']:,} / {want_days['short']:,})"
    )
    if found.unresolved:
        counts += f"; {found.unresolved:,} unresolved"
    realized = truth["ratio"]
    if not (days_long and days_short and apps_short):
        status: Status = "warn" if realized is None else "fail"
        return Check("ht3", status, f"no ratio to compare: {counts}")
    ratio = (apps_long / days_long) / (apps_short / days_short)
    if realized is None:  # the truth's own had no short applications
        return Check("ht3", "warn", f"{ratio:.3f}, and the truth has no ratio: {counts}")
    graded = _banded(
        "ht3",
        ratio,
        band,
        float(realized),
        "internal applications per employee-day, long / short in role",
    )
    return dataclasses.replace(graded, detail=f"{graded.detail}; {counts}")


def _ht4(rows: Rows, realized: bool) -> Check:
    found = {
        b: (int(a), int(d))
        for b, a, d in rows(
            "SELECT days_to_offer, sum(accepted), sum(declined)"
            " FROM metrics.m07_offer_acceptance GROUP BY 1",
        )
    }
    rates = []
    for bucket in BUCKETS:  # in order; an empty bucket says nothing
        accepted, declined = found.get(bucket, (0, 0))
        if accepted + declined:
            rates.append((bucket, accepted / (accepted + declined)))
    falls = all(later <= earlier for (_, earlier), (_, later) in itertools.pairwise(rates))
    shown = ", ".join(f"{b} {r:.3f}" for b, r in rates)
    detail = f"offer acceptance by days to offer: {shown}"
    if rates and falls:
        return Check("ht4", "pass", detail)
    if not realized:  # the generator's own acceptance doesn't fall either: nothing to recover
        return Check("ht4", "warn", f"{detail}; the truth's doesn't fall at this size either")
    return Check("ht4", "fail", detail)


_M09: Final = (
    "SELECT month, sum(transfers), sum(promotions) FROM metrics.m09_internal_mobility GROUP BY 1"
)
_MOVES: Final = (
    "SELECT employee_id, movement_date_key, movement_type FROM gold.fct_employee_movement"
    " WHERE movement_type IN ('internal_transfer', 'promotion')"
)


def _movements(rows: Rows, workforce: Mapping[str, Any], hris: Mapping[str, Any]) -> Check:
    months = {_month(m): (int(t), int(p)) for m, t, p in rows(_M09)}
    moves = {(e, int(k), str(kind)) for e, k, kind in rows(_MOVES)}
    return movements(workforce, hris, months, moves)


def movements(
    workforce: Mapping[str, Any],
    hris: Mapping[str, Any],
    months: Mapping[str, tuple[int, int]],
    moves: set[tuple[str, int, str]],
) -> Check:
    """M09's (transfers, promotions) by month against the truth's (ADR-0041). `moves` holds
    gold's transfers and promotions as (employee_id, date key, movement type).

    A month may hold its own changes less what HRIS held back past the end: at least those the
    truth doesn't list, and at most those plus the listed changes gold dates in it, on the day
    of the row that shows them. A ground truth before v5 lists none, so the check is exact."""
    listed = [c for c in hris.get("may_not_show", []) if c["kind"] in MOVEMENT_TYPE]
    low: dict[str, list[int]] = {}
    for kind, key in (("transfer", "transfers_by_month"), ("promotion", "promotions_by_month")):
        for month, n in workforce[key].items():
            low.setdefault(month, [0, 0])[kind == "promotion"] += int(n)
    for change in [*hris["unexported_changes"], *listed]:
        if change["kind"] in MOVEMENT_TYPE:
            low.setdefault(change["day"][:7], [0, 0])[change["kind"] == "promotion"] -= 1
    slack: dict[str, list[int]] = {}
    for change in listed:
        if change["shown_on"] is not None:
            slack.setdefault(change["shown_on"][:7], [0, 0])[change["kind"] == "promotion"] += 1
    if not months:
        return Check("workforce", "fail", "no complete months to compare")
    outside = []
    for month in sorted(months):
        lo = low.get(month, [0, 0])
        hi = [n + more for n, more in zip(lo, slack.get(month, [0, 0]), strict=True)]
        if not all(a <= n <= b for a, n, b in zip(lo, months[month], hi, strict=True)):
            outside.append(f"{month}: {list(months[month])} outside {lo} to {hi}")
    missed = [
        c
        for c in listed
        if c["shown_on"] is None
        or (c["employee_id"], _date_key(c["shown_on"]), MOVEMENT_TYPE[c["kind"]]) not in moves
    ]
    names = ", ".join(
        f"{c['employee_id']} {c['kind']} on {c['day']} ({c['reason']})" for c in missed[:NAMED]
    )
    if len(missed) > NAMED:
        names += f" and {len(missed) - NAMED} more"
    gaps = f"gold has no movement for {len(missed)} of the {len(listed)} listed changes"
    gaps += f": {names}" if missed else ""
    if outside:
        shown = ", ".join(outside[:SAMPLE])
        detail = f"transfers and promotions out of bounds: {shown}; {gaps}"
        return Check("workforce", "fail", detail)
    return Check(
        "workforce",
        "pass",
        f"transfers and promotions in {len(months)} months within the truth's bounds; {gaps}",
    )


def _banded(
    name: str, value: float, band: tuple[float, float], realized: float, what: str
) -> Check:
    """In band passes. Out of band fails, unless the generator's realized value is out of band
    too: then the data doesn't hold the effect, and the miss is a warning."""
    low, high = band
    detail = f"{what}: {value:.3f}, band [{low}, {high}]"
    if low <= value <= high:
        return Check(name, "pass", detail)
    if not low <= realized <= high:
        return Check(name, "warn", f"{detail}; the truth's own is {realized:.3f}")
    return Check(name, "fail", detail)


def _one(rows: Rows, query: str) -> int:
    row = rows(query)[0]
    return int(row[0])


def _counts(rows: Rows, query: str, args: tuple[Any, ...]) -> list[int]:
    """One row of sums; a sum over no rows is 0."""
    return [int(n or 0) for n in rows(query, args)[0]]


def _number(rows: Rows, query: str, args: tuple[Any, ...]) -> float | None:
    value = rows(query, args)[0][0]
    return None if value is None else float(value)


def _month(value: date | str) -> str:
    return str(value)[:7]  # a date's text is ISO, as Redshift's is


def _date_key(day: str) -> int:
    return int(day.replace("-", ""))
