# ADR-0036: The Metabase dashboards: a bootstrap that owns its collection, windows at the data's as-of

- **Status:** Accepted
- **Date:** 2026-12-02
- **Task:** T2.14

## Context
- **SPEC §14:** `dashboards/metabase_bootstrap.py` is idempotent (matches objects by name) and
  uses the Metabase REST API, verified against the running version. It completes first-time
  setup, registers `warehouse-db`, creates native-SQL questions from `sql/metrics/*.sql`, and
  builds two dashboards:
  - **HireStream WBR:** 6-12 charts and KPI tiles for M01, M03, M05, M07, M08, M09, plus M10;
  - **Pipeline Health:** M11 and the latest DQ failures.
- **SPEC §13.1:** a 6-12 chart is the trailing 6 ISO weeks beside the trailing 12 months, with
  a KPI tile for the current week and its week-over-week delta, and year over year once 12+
  months of history exist.
- **ADR-0034:** percentile metrics are rows per unit and ratio metrics counts per period and
  cut, so a dashboard takes the percentile or the ratio over the cut it shows. The views' "as
  of" is the data's newest event, `max(last_event_ts)` of the pipeline fact.
- **The stack:** compose pins `metabase/metabase:v0.63.18.1`, its state in H2 on a volume,
  disposable because the bootstrap rebuilds it. Metabase is local only (SPEC §3).
- **The API, checked against a running v0.63.18.1 on 2026-12-02:**
  - `GET /api/session/properties` gives `has-user-setup` and, before setup, the setup token
    that `POST /api/setup` takes; `POST /api/session` signs in.
  - `POST /api/card` takes the legacy native `dataset_query` and stores it as MBQL 5 stages.
  - `PUT /api/dashboard/:id` with `dashcards` replaces the layout: an existing id is kept, a
    negative one creates a card, an absent one is removed.
  - The trend card (`smartscalar`) takes several `scalar.comparisons`, among them
    `previousValue` and `anotherColumn`.
  - `PUT /api/card/:id {"archived": true}` moves a question to the trash.
- **History:** dev holds 12 months (2025), full 18 (2025-01 to 2026-06).

## Decision
1. **The code is in the package:**
   - `hirestream.dashboards.questions` holds the questions' SQL and the layouts as data;
     `hirestream.dashboards.metabase` holds the REST client and the reconcile.
   - `hirestream dashboards bootstrap [--public-links]` and `make dashboards` run it;
     `dashboards/metabase_bootstrap.py`, SPEC's path, calls the same command.
   - The client is stdlib `urllib`: a dozen calls don't need a dependency.
   - Tests: unit tests against an in-memory Metabase that assigns ids and requires a session;
     integration tests run every question on the metrics fixture warehouse.
2. **Idempotent, and the repository wins:**
   - The collection (`HireStream`), the database (`HireStream warehouse`), the questions and
     the dashboards are matched by name, and two objects with one name are refused, not
     guessed between.
   - Every run rewrites each question's SQL and settings and each dashboard's layout. Dashcards
     are reused by question (text cards by position), so their ids stay put.
   - The collection belongs to the bootstrap: a question or dashboard in it that the
     repository no longer defines, a renamed one say, is archived to the trash (restorable).
   - First-time setup runs only while Metabase has no user, creating the admin from
     `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD` (`.env`; `change-me` is refused).
   - The warehouse is registered as Metabase reaches it, inside the compose network:
     `warehouse-db:5432`.
3. **Native SQL over the views:**
   - The view files are DDL, so the questions are queries over the views they create. Each
     reads only `metrics.*`, and a test holds every view it names to `sql/metrics/`.
   - Each takes its percentiles and ratios over the cut it shows (ADR-0034).
   - The SQL is Postgres (`percentile_cont`, `date_trunc`, intervals): Metabase stays local and
     Redshift never runs it, so portability stays in the views.
4. **Windows end at the data's as-of, never the wall clock:**
   - The last complete ISO week is the last whose Sunday is on or before the as-of day, and the
     last complete month the last whose final day is. The trailing 6 weeks and 12 months end
     there, so a backfilled lake shows its last weeks, not empty charts.
   - M03 judges only mature cohorts. Its newest mature week comes from the as-of day,
     `date_trunc('week', as_of - 66)` (the view's rule is week + 6 + 60 <= as-of), so a mature
     week with no applications still counts. Its months group cohort weeks by their Thursday,
     the ISO rule, and a month is in once the week after the newest mature one falls in a
     later month.
5. **The WBR, per metric:** a heading with its definition; a KPI tile (4 columns) beside the
   6-week chart and the 12-month chart (10 columns each, the narrowest that keeps M03's legend
   of five series).
   - The tile is Metabase's trend card over the series: the last complete period, its change
     on the one before (relative change, as Metabase computes it), and its change on a year
     before from a `<kpi>_year_ago` column each query joins in. That column is null until the
     data reaches back a year, so year over year appears by itself once it does: at full for
     2026's periods, never at dev.
   - M08 and M09 are monthly by definition (starts and movements in a month), so their tile
     compares months beside a 12-month chart, with no weekly chart.
   - M01's tile shows a fall in green: lower is better.
   - M05 and M07 add the cuts of their hidden truths: HT1's median feedback hours, overloaded
     interviewer-weeks against the rest, and HT4's acceptance by days-to-offer bucket.
   - M10 shows the funnel by week and by month, the bot share and views-to-submits by internal
     or not, and the top requisitions by views over the trailing 6 weeks.
6. **Pipeline Health:**
   - each check's latest result per gate, counted by status (a gate can run a subset of its
     checks, so its latest run may hold few of them);
   - the 50 newest results that didn't pass;
   - freshness, quarantine and duplicate rates as the checks that measure them last found them;
   - each table's latest load, and the seconds of every load run.
   - The quarantine rate by reason waits for `ops.pipeline_runs` (T3.2).
7. **Screenshots:**
   - `--public-links` turns public sharing on and prints a no-login link per dashboard. It is
     off unless asked for, and the stack listens on 127.0.0.1 only.
   - Headless Chromium (Edge or Chrome) takes them from a fresh profile, with
     `--run-all-compositor-stages-before-draw` and reduced motion. Without those, a capture
     sometimes caught the grid mid-layout, cards overlapping.

## Alternatives considered
- **A `SELECT *` question per view:** the percentiles and ratios would then live in each card's
  GUI settings, outside the repository and untested.
- **GUI (MBQL) questions over synced tables:** they refer to table and field ids from
  Metabase's sync, which change whenever its volume is reset.
- **Windows relative to now():** an older lake, like any backfill, would render empty. The
  as-of rule is the views' own.
- **Delete what the repository no longer defines:** hard to undo. **Leave it:** every rename
  would leave a duplicate behind.
- **Week-over-week in percentage points, in a table card:** Metabase's trend card is its KPI
  tile and computes a relative change (1.5% to 1.1% reads as down 28.7%). The chart beside it
  shows the levels.
- **requests or httpx; Playwright for screenshots:** new dependencies, the second with a
  browser download, for a dozen calls and a manual docs step.

## Consequences
- `make dashboards` runs after `make up` and a load, and again after changing the questions.
  The views are plain, so new data needs no re-run.
- New `.env` keys: `METABASE_ADMIN_EMAIL` and `METABASE_ADMIN_PASSWORD`. Metabase keeps the admin
  of its first setup; to change them, reset its volume (RUNBOOK, Dashboards).
- A hand edit to one of the bootstrap's questions in Metabase is overwritten by the next run.
  Work of one's own belongs outside the HireStream collection.
- The screenshots in `docs/img/` show the dev warehouse on 2026-12-02 (as of 2026-01-01, last
  complete week 2025-12-22).
  - The latest warehouse gate result there is the T2.12b drill's X-04 failure (`dev-wh-2`): the
    reload fixed the table a second later, but the dev lake behind the warehouse has since been
    removed, so the gate couldn't be re-run.
  - Freshness below zero is the backfill: the newest arrivals landed 4 to 7 days after the
    run's logical date.
  - Retake them after T2.15's `make pipeline PRESET=dev`.
- T3.2 adds the quarantine rate by reason to Pipeline Health once `ops.pipeline_runs` exists.
