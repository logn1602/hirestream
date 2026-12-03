"""The dashboards' questions and layout (SPEC §13.1, §14, ADR-0036). The SQL runs against
Postgres in tests/integration/test_metrics.py; these check the shape without a database."""

import re

import pytest

from hirestream.dashboards import questions
from hirestream.dashboards.questions import Card, Dashboard, Series, Text
from hirestream.warehouse import metrics

BOARDS = questions.dashboards()
CARDS = [c for d in BOARDS for c in d.cards()]


def test_the_two_dashboards_of_spec_14() -> None:
    assert [d.name for d in BOARDS] == ["HireStream WBR", "Pipeline Health"]


def test_question_names_are_unique_since_they_are_identities() -> None:
    names = [c.name for c in CARDS]
    assert len(names) == len(set(names))


def test_the_wbr_has_a_tile_and_both_windows_for_each_metric_of_spec_13_1() -> None:
    wbr = questions.wbr()
    for metric in ("M01", "M03", "M05", "M07"):
        names = {c.name for c in wbr.cards() if c.name.startswith(f"{metric} ")}
        assert any(n.endswith(": last complete week") for n in names), metric
        assert any(n.endswith(": trailing 6 weeks") for n in names), metric
        assert any(n.endswith(": trailing 12 months") for n in names), metric
    for metric in ("M08", "M09"):  # monthly by definition
        names = {c.name for c in wbr.cards() if c.name.startswith(f"{metric} ")}
        assert any(n.endswith(": last complete month") for n in names), metric
        assert not any("weeks" in n for n in names), metric
    assert any(c.name.startswith("M10 ") for c in wbr.cards())


def test_pipeline_health_shows_m11_and_the_latest_failures() -> None:
    names = [c.name for c in questions.pipeline_health().cards()]
    assert all(n.startswith("M11 ") for n in names)
    assert "M11 Latest DQ failures and warnings" in names


def test_every_question_reads_views_that_sql_metrics_defines() -> None:
    views = {metrics.view(p) for p in metrics.files()}
    for c in CARDS:
        used = set(re.findall(r"\bmetrics\.\w+", c.sql))
        assert used, c.name
        assert used <= views, (c.name, used - views)


@pytest.mark.parametrize("board", BOARDS, ids=lambda d: d.name)
def test_the_layout_fits_the_grid_without_overlaps(board: Dashboard) -> None:
    taken: set[tuple[int, int]] = set()
    for p in board.placed():
        assert p.col >= 0 and p.col + p.item.width <= questions.GRID_WIDTH
        cells = {
            (r, c)
            for r in range(p.row, p.row + p.item.height)
            for c in range(p.col, p.col + p.item.width)
        }
        assert not cells & taken, p
        taken |= cells


def test_a_row_wider_than_the_grid_is_refused() -> None:
    board = Dashboard("x", "", ((Text("a", width=20), Text("b", width=5)),))
    with pytest.raises(ValueError, match="wider"):
        board.placed()


def test_rows_stack_by_their_tallest_item() -> None:
    board = Dashboard("x", "", ((Text("a", width=4, height=2), Text("b", width=4)), (Text("c"),)))
    assert [(p.row, p.col) for p in board.placed()] == [(0, 0), (0, 4), (2, 0)]


SERIES = Series(
    metric="T1",
    title="Test",
    view="m07_offer_acceptance",
    values=(("rate", "sum(v.accepted) * 1.0 / NULLIF(sum(v.declined), 0)"), ("n", "count(*)")),
    week="v.decision_week",
    month="v.decision_month",
    note="A test series.",
    percent=True,
)


def test_a_series_windows_its_periods_and_joins_the_kpi_a_year_back() -> None:
    week, month = SERIES.sql("week"), SERIES.sql("month")
    assert questions.LAST_WEEK in week and "INTERVAL '42 days'" in week
    assert "s.week - 364" in week
    assert questions.LAST_MONTH in month and "INTERVAL '12 months'" in month
    assert "CAST(s.month - INTERVAL '1 year' AS DATE)" in month
    assert "y.rate AS rate_year_ago" in week


def test_a_series_makes_a_heading_a_tile_and_two_charts() -> None:
    heading, (tile, weekly, monthly) = SERIES.cards()
    assert isinstance(heading[0], Text) and "A test series." in heading[0].markdown
    assert isinstance(tile, Card) and tile.display == "smartscalar" and tile.y == ("rate",)
    assert isinstance(weekly, Card) and weekly.x == "week" and weekly.y == ("rate", "n")
    assert isinstance(monthly, Card) and monthly.x == "month"
    assert tile.width + weekly.width + monthly.width == questions.GRID_WIDTH


def test_a_monthly_series_has_no_weekly_grain() -> None:
    monthly = Series("T2", "Test", "m08_internal_fill_rate", (("r", "1"),), None, "v.m", "n")
    _, (tile, chart) = monthly.cards()
    assert isinstance(tile, Card) and tile.x == "month"
    assert isinstance(chart, Card) and chart.width == 20
    with pytest.raises(ValueError, match="no weekly grain"):
        monthly.sql("week")


def test_the_tile_compares_with_the_period_before_and_a_year_before() -> None:
    _, (tile, *_) = SERIES.cards()
    assert isinstance(tile, Card)
    s = tile.visualization_settings()
    assert s["scalar.field"] == "rate"
    assert [c["type"] for c in s["scalar.comparisons"]] == ["previousValue", "anotherColumn"]
    assert s["scalar.comparisons"][1]["column"] == "rate_year_ago"
    assert s["column_settings"]['["name","rate"]']["number_style"] == "percent"
    assert "scalar.switch_positive_negative" not in s


def test_lower_is_better_switches_the_tiles_colours() -> None:
    m01 = next(s for s in questions.WBR_SERIES if s.metric == "M01")
    _, (tile, *_) = m01.cards()
    assert isinstance(tile, Card)
    assert tile.visualization_settings()["scalar.switch_positive_negative"] is True


def test_chart_settings_carry_axes_formats_and_labels() -> None:
    card = Card(
        "x",
        "SELECT 1",
        "line",
        title="Short",
        x="week",
        y=("a", "b"),
        percent=("a",),
        decimals=1,
        labels={"a": "A"},
    )
    s = card.visualization_settings()
    assert s["card.title"] == "Short"
    assert s["graph.dimensions"] == ["week"] and s["graph.metrics"] == ["a", "b"]
    assert s["column_settings"] == {
        '["name","a"]': {"number_style": "percent", "decimals": 1},
        '["name","b"]': {"decimals": 1},
    }
    assert s["series_settings"] == {"a": {"title": "A"}}
    assert Card("t", "SELECT 1", "table").visualization_settings() == {}
