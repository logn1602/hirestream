-- M09 Internal mobility rate (docs/METRICS.md): per month, org and level, the internal transfers
-- and promotions out of that org and level, and its average active headcount over the month's
-- days. A rate is sum(transfers) / sum(average_headcount) * 12, annualized, and promotions the
-- same; both sums are additive across cuts. Months run from the first HRIS snapshot to the last
-- complete month as of the data's newest event.
DROP VIEW IF EXISTS metrics.m09_internal_mobility;
CREATE VIEW metrics.m09_internal_mobility AS
WITH as_of AS (SELECT CAST(max(last_event_ts) AS DATE) AS d FROM gold.fct_application_pipeline),
first_snapshot AS (SELECT min(_first_seen_date) AS d FROM gold.dim_employee),
open_month AS (  -- the first month not yet complete: the one holding the day after as_of
    SELECT dd.month_start_date AS m FROM gold.dim_date AS dd CROSS JOIN as_of AS a
    WHERE dd.date = a.d + 1
),
days AS (
    SELECT dd.date, dd.month_start_date
    FROM gold.dim_date AS dd
    CROSS JOIN first_snapshot AS f
    CROSS JOIN open_month AS o
    WHERE dd.month_start_date >= f.d AND dd.month_start_date < o.m
),
month_days AS (SELECT month_start_date, count(*) AS n FROM days GROUP BY month_start_date),
headcount AS (
    SELECT d.month_start_date AS month, e.org, e.job_level, count(*) AS employee_days
    FROM days AS d
    JOIN gold.dim_employee AS e
        ON e.effective_from <= d.date AND d.date < e.effective_to AND e.employment_status = 'active'
    GROUP BY d.month_start_date, e.org, e.job_level
),
moves AS (
    SELECT
        dd.month_start_date AS month,
        mv.from_org AS org,
        mv.from_job_level AS job_level,
        sum(CASE WHEN mv.movement_type = 'internal_transfer' THEN 1 ELSE 0 END) AS transfers,
        sum(CASE WHEN mv.movement_type = 'promotion' THEN 1 ELSE 0 END) AS promotions
    FROM gold.fct_employee_movement AS mv
    JOIN gold.dim_date AS dd ON dd.date_key = mv.movement_date_key
    WHERE mv.movement_type IN ('internal_transfer', 'promotion')
    GROUP BY dd.month_start_date, mv.from_org, mv.from_job_level
)
SELECT
    coalesce(h.month, m.month) AS month,
    coalesce(h.org, m.org) AS org,
    coalesce(h.job_level, m.job_level) AS job_level,
    coalesce(h.employee_days, 0) * 1.0 / md.n AS average_headcount,
    coalesce(m.transfers, 0) AS transfers,
    coalesce(m.promotions, 0) AS promotions
FROM headcount AS h
FULL JOIN moves AS m ON m.month = h.month AND m.org = h.org AND m.job_level = h.job_level
JOIN month_days AS md ON md.month_start_date = coalesce(h.month, m.month);
