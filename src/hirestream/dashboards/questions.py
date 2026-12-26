"""The dashboards' questions and layout (SPEC §13.1, §14, ADR-0036): native SQL over the
`metrics` views, with the percentiles and ratios taken over the cut each card shows (ADR-0034).

Every WBR window ends at the last complete period as of the data's newest event, the views'
own "as of" (ADR-0034), never the wall clock, so a backfilled lake still shows its last weeks.
A week is complete once its Sunday is on or before that day, a month once its last day is. The
SQL is Postgres: Metabase stays local (SPEC §3), and the views underneath are the portable layer
that Redshift shares."""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import Any, Final, Literal

Display = Literal["line", "bar", "smartscalar", "table"]
Grain = Literal["week", "month"]

GRID_WIDTH: Final = 24
AS_OF: Final = "SELECT CAST(max(last_event_ts) AS DATE) AS d FROM gold.fct_application_pipeline"
# The last complete ISO week and month as of the data's newest day `d`.
LAST_WEEK: Final = "CAST(date_trunc('week', d + 1) AS DATE) - 7"
LAST_MONTH: Final = "CAST(date_trunc('month', d + 1) - INTERVAL '1 month' AS DATE)"
WEEKS: Final = 6
MONTHS: Final = 12
YEAR_AGO: Final = "_year_ago"


@dataclass(frozen=True)
class Card:
    """A native-SQL question. `name` is its identity in Metabase: the bootstrap matches by it.
    `title` replaces the name on a dashboard, where a tile is too narrow for it."""

    name: str
    sql: str
    display: Display
    description: str = ""
    title: str | None = None
    x: str | None = None
    y: tuple[str, ...] = ()
    percent: tuple[str, ...] = ()
    decimals: int | None = None
    labels: Mapping[str, str] = field(default_factory=dict)
    year_ago: str | None = None
    lower_is_better: bool = False
    width: int = 10
    height: int = 5

    def visualization_settings(self) -> dict[str, Any]:
        s: dict[str, Any] = {}
        if self.title:
            s["card.title"] = self.title
        if self.x is not None:
            s["graph.dimensions"] = [self.x]
        if self.y:
            s["graph.metrics"] = list(self.y)
        columns: dict[str, Any] = {}
        for col in self.y:
            if col in self.percent:
                columns[f'["name","{col}"]'] = {"number_style": "percent", "decimals": 1}
            elif self.decimals is not None:
                columns[f'["name","{col}"]'] = {"decimals": self.decimals}
        if columns:
            s["column_settings"] = columns
        if self.labels:
            s["series_settings"] = {col: {"title": t} for col, t in self.labels.items()}
        if self.display == "smartscalar":
            s["scalar.field"] = self.y[0]
            comparisons: list[dict[str, Any]] = [{"id": "previous", "type": "previousValue"}]
            if self.year_ago:
                comparisons.append(
                    {
                        "id": "year-ago",
                        "type": "anotherColumn",
                        "column": self.year_ago,
                        "label": "year ago",
                    }
                )
            s["scalar.comparisons"] = comparisons
            if self.lower_is_better:
                s["scalar.switch_positive_negative"] = True
        return s


@dataclass(frozen=True)
class Text:
    """A markdown card on a dashboard, with no question behind it."""

    markdown: str
    width: int = GRID_WIDTH
    height: int = 1


Item = Card | Text


@dataclass(frozen=True)
class Placed:
    item: Item
    row: int
    col: int


@dataclass(frozen=True)
class Dashboard:
    name: str
    description: str
    rows: tuple[tuple[Item, ...], ...]

    def cards(self) -> list[Card]:
        return [i for row in self.rows for i in row if isinstance(i, Card)]

    def placed(self) -> list[Placed]:
        """Each row's items left to right, a row as tall as its tallest item."""
        out: list[Placed] = []
        top = 0
        for row in self.rows:
            col = 0
            for item in row:
                if col + item.width > GRID_WIDTH:
                    raise ValueError(f"{self.name}: a row is wider than {GRID_WIDTH}")
                out.append(Placed(item, top, col))
                col += item.width
            top += max(i.height for i in row)
        return out


def _interval(n: int, unit: Grain) -> str:
    return f"INTERVAL '{7 * n} days'" if unit == "week" else f"INTERVAL '{n} months'"


def _window(col: str, n: int, unit: Grain) -> str:
    """`col` within the n periods that end at bounds' last_period."""
    return f"{col} <= b.last_period AND {col} > b.last_period - {_interval(n, unit)}"


def _ratio(num: str, den: str) -> str:
    return f"sum({num}) * 1.0 / NULLIF(sum({den}), 0)"


def _share(flag: str) -> str:
    return f"avg(CASE WHEN {flag} THEN 1.0 ELSE 0.0 END)"


def _p(q: float, col: str) -> str:
    return f"percentile_cont({q}) WITHIN GROUP (ORDER BY {col})"


def _bounds(end: str) -> str:
    return f"WITH as_of AS ({AS_OF}),\nbounds AS (SELECT {end} AS last_period FROM as_of)"


@dataclass(frozen=True)
class Series:
    """One WBR metric: a view, its week and month columns, and the values per period.

    `values` are (alias, aggregate over the view's rows `v`) in display order; the first is the
    KPI tile's, `tile` names it on the tile (4 columns: about a dozen characters), and `chart`
    names the ones the charts draw (default: all). `week_end` and `month_end` override where the
    windows end (M03's maturity). A metric with no `week` is monthly by definition (M08, M09):
    its tile compares months.
    """

    metric: str
    title: str
    view: str
    values: tuple[tuple[str, str], ...]
    week: str | None
    month: str
    note: str
    tile: str = ""
    chart: tuple[str, ...] | None = None
    where: str = ""
    week_end: str = LAST_WEEK
    month_end: str = LAST_MONTH
    percent: bool = False
    decimals: int | None = None
    labels: Mapping[str, str] = field(default_factory=dict)
    lower_is_better: bool = False
    extra: tuple[Item, ...] = ()

    @property
    def kpi(self) -> str:
        return self.values[0][0]

    def sql(self, grain: Grain) -> str:
        """The trailing periods of `grain`, each with the KPI's value a year before it (null
        until the data reaches that far back, as at dev, which holds one year)."""
        period = self.week if grain == "week" else self.month
        if period is None:
            raise ValueError(f"{self.metric} has no weekly grain")
        n = WEEKS if grain == "week" else MONTHS
        end = self.week_end if grain == "week" else self.month_end
        cols = "".join(f",\n        {expr} AS {alias}" for alias, expr in self.values)
        where = f"\n    WHERE {self.where}" if self.where else ""
        # 52 weeks back lands on the same ISO weekday; a month goes back a calendar year.
        if grain == "week":
            year_ago = f"s.{grain} - 364"
        else:
            year_ago = f"CAST(s.{grain} - INTERVAL '1 year' AS DATE)"
        picked = "".join(f", s.{alias}" for alias, _ in self.values)
        return (
            f"-- {self.metric} {self.title}: the trailing {n} complete {grain}s as of the data's\n"
            f"-- newest event, with the KPI a year before (ADR-0036).\n"
            f"{_bounds(end)},\n"
            f"series AS (\n    SELECT\n        {period} AS {grain}{cols}\n"
            f"    FROM metrics.{self.view} AS v{where}\n    GROUP BY {period}\n)\n"
            f"SELECT s.{grain}{picked}, y.{self.kpi} AS {self.kpi}{YEAR_AGO}\n"
            f"FROM series AS s\nCROSS JOIN bounds AS b\n"
            f"LEFT JOIN series AS y ON y.{grain} = {year_ago}\n"
            f"WHERE {_window(f's.{grain}', n, grain)}\nORDER BY s.{grain}"
        )

    def _chart(self, grain: Grain, width: int) -> Card:
        names = self.chart or tuple(alias for alias, _ in self.values)
        n, unit = (WEEKS, "weeks") if grain == "week" else (MONTHS, "months")
        return Card(
            name=f"{self.metric} {self.title}: trailing {n} {unit}",
            sql=self.sql(grain),
            display="line",
            title=f"Trailing {n} {unit}",
            x=grain,
            y=names,
            percent=names if self.percent else (),
            decimals=self.decimals,
            labels={k: v for k, v in self.labels.items() if k in names},
            width=width,
        )

    def cards(self) -> tuple[tuple[Item, ...], ...]:
        """Rows: a heading; the KPI tile, the weekly chart (if any) beside the monthly one; and
        the metric's extra cards, if any."""
        grain: Grain = "week" if self.week else "month"
        tile = Card(
            name=f"{self.metric} {self.title}: last complete {grain}",
            sql=self.sql(grain),
            display="smartscalar",
            description=f"The last complete {grain}, against the one before and a year before.",
            title=self.tile or self.labels.get(self.kpi, self.kpi),
            x=grain,
            y=(self.kpi,),
            percent=(self.kpi,) if self.percent else (),
            decimals=self.decimals,
            year_ago=f"{self.kpi}{YEAR_AGO}",
            lower_is_better=self.lower_is_better,
            width=4,
        )
        # 10 columns: narrower, Metabase hides a legend of five series (M03's).
        charts = (
            (self._chart("week", 10), self._chart("month", 10))
            if self.week
            else (self._chart("month", 20),)
        )
        rows: list[tuple[Item, ...]] = [
            (Text(f"### {self.metric} {self.title}\n{self.note}", height=2),),
            (tile, *charts),
        ]
        if self.extra:
            rows.append(self.extra)
        return tuple(rows)


def _trailing_months_card(
    name: str, view: str, period: str, select: str, group: str, **card: Any
) -> Card:
    """A cut of a metric over the trailing 12 complete months."""
    return Card(
        name=name,
        sql=(
            f"-- {name.split(':')[0]}, over the trailing {MONTHS} complete months (ADR-0036).\n"
            f"{_bounds(LAST_MONTH)}\n"
            f"SELECT\n    {select}\nFROM metrics.{view} AS v\nCROSS JOIN bounds AS b\n"
            f"WHERE {_window(period, MONTHS, 'month')}\nGROUP BY {group}\nORDER BY {group}"
        ),
        **card,
    )


M05_HT1: Final = _trailing_months_card(
    "M05 Median feedback hours, overloaded vs not (HT1): trailing 12 months",
    "m05_feedback_sla",
    "v.month",
    "CASE WHEN v.is_overloaded THEN 'overloaded' ELSE 'normal' END AS interviewer_week,\n"
    f"    {_p(0.5, 'v.feedback_latency_hours')} AS median_hours,\n"
    "    count(*) AS expected_feedback",
    "1",
    display="bar",
    title="Median feedback hours (HT1): trailing 12 months",
    x="interviewer_week",
    y=("median_hours",),
    decimals=1,
)

M07_HT4: Final = _trailing_months_card(
    "M07 Offer acceptance by days to offer (HT4): trailing 12 months",
    "m07_offer_acceptance",
    "v.decision_month",
    "v.days_to_offer,\n"
    f"    {_ratio('v.accepted', 'v.accepted + v.declined')} AS acceptance,\n"
    "    sum(v.accepted + v.declined) AS decisions",
    "v.days_to_offer",
    display="bar",
    title="Acceptance by days to offer (HT4): trailing 12 months",
    x="days_to_offer",
    y=("acceptance",),
    percent=("acceptance",),
)

# M03's newest mature cohort week, from the as-of day alone: the view's rule is
# week + 6 + 60 <= d, so a mature week with no applications still counts.
_M03_MATURE_WEEK: Final = "CAST(date_trunc('week', d - 66) AS DATE)"
_STEPS: Final = (
    # Labels name the stage reached: Metabase hides a legend that doesn't fit on one line.
    ("to_screen", "v.recruiter_screen", "v.applied", "screen"),
    ("to_phone", "v.phone_screen", "v.recruiter_screen", "phone"),
    ("to_onsite", "v.onsite", "v.phone_screen", "onsite"),
    ("to_offer", "v.offer", "v.onsite", "offer"),
    ("to_hired", "v.hired", "v.offer", "hired"),
)

WBR_SERIES: Final = (
    Series(
        metric="M01",
        title="Time to hire (days)",
        view="m01_time_to_hire",
        values=(("p50", _p(0.5, "v.days_to_hire")), ("p90", _p(0.9, "v.days_to_hire"))),
        week="v.decision_week",
        month="v.decision_month",
        note="Days from applying to accepting the offer, hired applications, by the "
        "decision's week or month. The tile is the p50; lower is better.",
        tile="p50 days",
        decimals=1,
        lower_is_better=True,
    ),
    Series(
        metric="M03",
        title="Stage conversion",
        view="m03_stage_conversion",
        values=(
            ("applied_to_hired", _ratio("v.hired", "v.applied")),
            *((alias, _ratio(num, den)) for alias, num, den, _ in _STEPS),
        ),
        tile="hire rate",
        chart=tuple(alias for alias, *_ in _STEPS),
        # An ISO week belongs to the month of its Thursday; a month is mature once the week
        # after the newest mature one falls in a later month.
        week="v.cohort_week",
        month="CAST(date_trunc('month', v.cohort_week + 3) AS DATE)",
        where="v.is_mature",
        week_end=_M03_MATURE_WEEK,
        month_end=(
            f"CAST(date_trunc('month', {_M03_MATURE_WEEK} + 10) - INTERVAL '1 month' AS DATE)"
        ),
        percent=True,
        labels={alias: label for alias, _, _, label in _STEPS},
        note="Applied-week cohorts 60+ days old (right-censoring), so its periods end earlier. "
        "Lines: reached S / reached S-1; the tile: applied → hired.",
    ),
    Series(
        metric="M05",
        title="Feedback SLA",
        view="m05_feedback_sla",
        values=(("within_48h", _share("v.within_48h")), ("within_24h", _share("v.within_24h"))),
        week="v.week",
        month="v.month",
        percent=True,
        labels={"within_48h": "within 48 h", "within_24h": "within 24 h"},
        note="Share of expected feedback (completed interview x interviewer) given within the "
        "SLA; missing feedback counts against it. The tile is 48 h.",
        extra=(
            M05_HT1,
            Text(
                "**HT1** (SPEC §13.2): interviewers over the weekly soft cap give feedback "
                "more slowly. The generator's band for the median ratio, overloaded / normal, "
                "is [1.6, 2.4]; `hirestream metrics check-ground-truth` grades it.",
                width=14,
                height=5,
            ),
        ),
    ),
    Series(
        metric="M07",
        title="Offer acceptance",
        view="m07_offer_acceptance",
        values=(("acceptance", _ratio("v.accepted", "v.accepted + v.declined")),),
        week="v.decision_week",
        month="v.decision_month",
        percent=True,
        note="Accepted / (accepted + declined), by the decision's week or month.",
        extra=(
            M07_HT4,
            Text(
                "**HT4** (SPEC §13.2): acceptance falls as the whole days from applying to "
                "the offer grow, across the buckets ≤ 30, 31 to 45, 46 to 60 and > 60. "
                "`hirestream metrics check-ground-truth` checks that it falls.",
                width=14,
                height=5,
            ),
        ),
    ),
    Series(
        metric="M08",
        title="Internal fill rate",
        view="m08_internal_fill_rate",
        values=(("internal_fill_rate", _ratio("v.internal_hires", "v.hires")),),
        week=None,
        month="v.start_month",
        tile="fill rate",
        percent=True,
        labels={"internal_fill_rate": "internal fill rate"},
        note="Internal starts / all starts in the month, counting starts that have happened. "
        "Monthly by definition, so the tile compares months.",
    ),
    Series(
        metric="M09",
        title="Internal mobility rate (annualized)",
        view="m09_internal_mobility",
        values=(
            ("transfer_rate", f"{_ratio('v.transfers', 'v.average_headcount')} * 12"),
            ("promotion_rate", f"{_ratio('v.promotions', 'v.average_headcount')} * 12"),
        ),
        week=None,
        month="v.month",
        tile="transfer rate",
        percent=True,
        labels={"transfer_rate": "internal transfers", "promotion_rate": "promotions"},
        note="Internal transfers / average active headcount x 12, and promotions the same. "
        "Monthly by definition; the tile is transfers.",
    ),
)


def _m10_funnel(grain: Grain) -> Card:
    n, unit = (WEEKS, "weeks") if grain == "week" else (MONTHS, "months")
    end = LAST_WEEK if grain == "week" else LAST_MONTH
    return Card(
        name=f"M10 Job board funnel: trailing {n} {unit}",
        sql=(
            f"-- M10 the job board funnel without bots, the trailing {n} complete {grain}s\n"
            "-- (ADR-0036).\n"
            f"{_bounds(end)}\n"
            f"SELECT\n    v.{grain},\n    sum(v.views) AS views,\n"
            "    sum(v.apply_starts) AS apply_starts,\n    sum(v.apply_submits) AS apply_submits\n"
            "FROM metrics.m10_jobboard_funnel AS v\nCROSS JOIN bounds AS b\n"
            f"WHERE {_window(f'v.{grain}', n, grain)}\nGROUP BY v.{grain}\nORDER BY v.{grain}"
        ),
        display="bar",
        title=f"Funnel, bots excluded: trailing {n} {unit}",
        x=grain,
        y=("views", "apply_starts", "apply_submits"),
        labels={"apply_starts": "apply starts", "apply_submits": "apply submits"},
        width=12,
    )


M10_RATES: Final = _trailing_months_card(
    "M10 Job board bot share and conversion: trailing 12 months",
    "m10_jobboard_funnel",
    "v.month",
    "v.month,\n"
    f"    {_ratio('v.bot_events', 'v.events')} AS bot_share,\n"
    "    sum(CASE WHEN v.is_internal THEN v.apply_submits ELSE 0 END) * 1.0\n"
    "        / NULLIF(sum(CASE WHEN v.is_internal THEN v.views ELSE 0 END), 0)"
    " AS internal_view_to_submit,\n"
    "    sum(CASE WHEN NOT v.is_internal THEN v.apply_submits ELSE 0 END) * 1.0\n"
    "        / NULLIF(sum(CASE WHEN NOT v.is_internal THEN v.views ELSE 0 END), 0)"
    " AS external_view_to_submit",
    "v.month",
    display="line",
    title="Bot share, and views to submits by internal or not: trailing 12 months",
    x="month",
    y=("bot_share", "internal_view_to_submit", "external_view_to_submit"),
    percent=("bot_share", "internal_view_to_submit", "external_view_to_submit"),
    labels={
        "bot_share": "bot share of events",
        "internal_view_to_submit": "internal: views → submits",
        "external_view_to_submit": "external: views → submits",
    },
    width=12,
    height=7,
)

M10_TOP_REQS: Final = Card(
    name="M10 Top requisitions by views: trailing 6 weeks",
    sql=(
        "-- M10 the 15 requisitions with the most job views (bots excluded) over the trailing\n"
        "-- 6 complete weeks (ADR-0036).\n"
        f"{_bounds(LAST_WEEK)}\n"
        "SELECT\n    v.req_id,\n    v.title,\n    v.org,\n    sum(v.views) AS views,\n"
        "    sum(v.apply_starts) AS apply_starts,\n    sum(v.apply_submits) AS apply_submits\n"
        "FROM metrics.m10_requisition_views AS v\nCROSS JOIN bounds AS b\n"
        f"WHERE {_window('v.week', WEEKS, 'week')}\n"
        "GROUP BY v.req_id, v.title, v.org\nORDER BY views DESC, v.req_id\nLIMIT 15"
    ),
    display="table",
    title="Top requisitions by views: trailing 6 weeks",
    width=12,
    height=7,
)


def wbr() -> Dashboard:
    rows: list[tuple[Item, ...]] = [
        (
            Text(
                "## HireStream WBR\nEach metric: its last complete period against the one "
                "before (and a year before, once the data holds one), the trailing 6 ISO weeks "
                "and the trailing 12 months, as of the data's newest event. Definitions: "
                "docs/METRICS.md.",
                height=3,
            ),
        )
    ]
    for s in WBR_SERIES:
        rows.extend(s.cards())
    rows.append(
        (
            Text(
                "### M10 Job board funnel\nJob views, apply starts and submits, bots excluded.",
                height=2,
            ),
        )
    )
    rows.append((_m10_funnel("week"), _m10_funnel("month")))
    rows.append((M10_RATES, M10_TOP_REQS))
    return Dashboard(
        name="HireStream WBR",
        description="Weekly business review: M01, M03, M05, M07, M08, M09 and M10 (SPEC §13.1).",
        rows=tuple(rows),
    )


def _latest(where: str = "") -> str:
    """Each check's latest run per gate, by when it ran: a gate can run a subset of its checks
    (`--checks`), so its latest run may hold few of them."""
    return (
        "WITH latest AS (\n"
        "    SELECT layer, check_id, run_id FROM (\n"
        "        SELECT layer, check_id, run_id,\n"
        "            row_number() OVER (\n"
        "                PARTITION BY layer, check_id ORDER BY max(executed_at) DESC, run_id DESC\n"
        "            ) AS n\n"
        f"        FROM metrics.m11_dq_results{where}\n"
        "        GROUP BY layer, check_id, run_id\n"
        "    ) AS ranked WHERE n = 1\n"
        ")\n"
    )


_JOIN_LATEST: Final = (
    "JOIN latest AS l ON l.layer = r.layer AND l.check_id = r.check_id AND l.run_id = r.run_id\n"
)

HEALTH_CARDS: Final = {
    "status": Card(
        name="M11 DQ checks by status: each check's latest result",
        sql=(
            "-- M11 per gate, each check's latest result by status (ADR-0036).\n"
            + _latest()
            + "SELECT r.layer,\n"
            "    sum(CASE WHEN r.status = 'pass' THEN 1 ELSE 0 END) AS pass,\n"
            "    sum(CASE WHEN r.status = 'warn' THEN 1 ELSE 0 END) AS warn,\n"
            "    sum(CASE WHEN r.status = 'fail' THEN 1 ELSE 0 END) AS fail,\n"
            "    max(r.executed_at) AS last_executed_at\n"
            "FROM metrics.m11_dq_results AS r\n"
            + _JOIN_LATEST
            + "GROUP BY r.layer\nORDER BY r.layer"
        ),
        display="table",
        width=12,
        height=5,
    ),
    "failures": Card(
        name="M11 Latest DQ failures and warnings",
        sql=(
            "-- M11 the 50 newest results that didn't pass, from each run's latest attempt\n"
            "-- (ADR-0036).\n"
            "SELECT r.executed_at, r.layer, r.run_id, r.check_id, r.status, r.table_name,\n"
            "    r.partition_value, r.observed_value, r.threshold\n"
            "FROM metrics.m11_dq_results AS r\n"
            "WHERE r.status <> 'pass'\n"
            "ORDER BY r.executed_at DESC, r.check_id\nLIMIT 50"
        ),
        display="table",
        width=12,
        height=5,
    ),
    "freshness": Card(
        name="M11 Freshness, quarantine and duplicate rates: latest results",
        sql=(
            "-- M11 per source, the latest freshness (hours), quarantine rate and duplicate rate,\n"
            "-- as the checks that measure them last found them (ADR-0036).\n"
            + _latest(" WHERE measure IS NOT NULL")
            + "SELECT r.source, r.measure, r.check_id, r.run_id, r.partition_value,\n"
            "    r.observed_value, r.threshold, r.status, r.executed_at\n"
            "FROM metrics.m11_dq_results AS r\n"
            + _JOIN_LATEST
            + "ORDER BY r.source, r.measure, r.partition_value"
        ),
        display="table",
        width=GRID_WIDTH,
        height=7,
    ),
    "loads": Card(
        name="M11 Warehouse load durations: latest load per table",
        sql=(
            "-- M11 each table's latest warehouse load: how long it took and what it did\n"
            "-- (ADR-0036).\n"
            "SELECT table_name, run_id, started_at, seconds, mode, status, partitions_loaded,\n"
            "    rows_staged, warehouse_rows\n"
            "FROM (\n"
            "    SELECT d.*,\n"
            "        row_number() OVER (PARTITION BY table_name ORDER BY started_at DESC) AS n\n"
            "    FROM metrics.m11_load_durations AS d\n"
            ") AS ranked\nWHERE n = 1\nORDER BY table_name"
        ),
        display="table",
        width=14,
        height=12,
    ),
    "runs": Card(
        name="M11 Pipeline runs: the latest 14",
        sql=(
            "-- M11 the 14 newest pipeline runs: how each ended, the step that stopped it, its\n"
            "-- gates' latest warnings and failures, and its seconds (ADR-0048).\n"
            "SELECT logical_date, run_id, mode, status, failed_step, steps_succeeded, steps,\n"
            "    dq_warnings, dq_failures, seconds, finished_at\n"
            "FROM metrics.m11_pipeline_runs\n"
            "ORDER BY finished_at DESC, run_id DESC\nLIMIT 14"
        ),
        display="table",
        width=GRID_WIDTH,
        height=6,
    ),
    "quarantine": Card(
        name="M11 Quarantine rate by reason: the latest 14 days",
        sql=(
            "-- M11 for each of the 14 newest logical dates, its latest run's quarantined lines\n"
            "-- per silver table and reason, and their share of the lines read (ADR-0048).\n"
            "WITH latest AS (\n"
            "    SELECT run_id FROM (\n"
            "        SELECT run_id,\n"
            "            row_number() OVER (\n"
            "                PARTITION BY logical_date ORDER BY finished_at DESC, run_id DESC\n"
            "            ) AS n,\n"
            "            dense_rank() OVER (ORDER BY logical_date DESC) AS day\n"
            "        FROM metrics.m11_pipeline_runs\n"
            "    ) AS ranked WHERE n = 1 AND day <= 14\n"
            ")\n"
            "SELECT q.logical_date, q.source, q.table_name, q.reason, q.quarantined, q.lines,\n"
            "    q.rate\n"
            "FROM metrics.m11_quarantine_by_reason AS q\n"
            "JOIN latest AS l ON l.run_id = q.run_id\n"
            "ORDER BY q.logical_date DESC, q.source, q.table_name, q.reason"
        ),
        display="table",
        width=GRID_WIDTH,
        height=7,
    ),
    "load_runs": Card(
        name="M11 Warehouse load seconds per run",
        sql=(
            "-- M11 every warehouse load run, oldest first: its tables' seconds summed, and how\n"
            "-- many of its tables failed verification (ADR-0036).\n"
            "SELECT run_id, sum(seconds) AS seconds, count(*) AS tables,\n"
            "    sum(CASE WHEN status = 'mismatch' THEN 1 ELSE 0 END) AS mismatches,\n"
            "    min(started_at) AS started_at\n"
            "FROM metrics.m11_load_durations\nGROUP BY run_id\nORDER BY min(started_at)"
        ),
        display="bar",
        x="run_id",
        y=("seconds",),
        decimals=2,
        width=10,
        height=12,
    ),
}


def pipeline_health() -> Dashboard:
    c = HEALTH_CARDS
    return Dashboard(
        name="Pipeline Health",
        description="M11: pipeline runs, freshness, quarantine and duplicate rates, quarantine "
        "by reason, DQ results and warehouse loads (SPEC §14).",
        rows=(
            (
                Text(
                    "## Pipeline Health (M11)\nEach DQ check's latest result, the newest "
                    "failures and warnings, and the warehouse loads. Freshness: hours from the "
                    "newest arrival to the end of the run's logical date, below zero when data "
                    "arrived after it (a backfilled lake). Each run's summary, and the "
                    "quarantine rate by reason of each day's latest run.",
                    height=4,
                ),
            ),
            (c["status"], c["failures"]),
            (c["runs"],),
            (c["freshness"],),
            (c["quarantine"],),
            (c["loads"], c["load_runs"]),
        ),
    )


def dashboards() -> tuple[Dashboard, ...]:
    return (wbr(), pipeline_health())
