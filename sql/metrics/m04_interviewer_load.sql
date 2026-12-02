-- M04 Interviewer load (docs/METRICS.md): a row per interviewer and ISO week with interviews,
-- their count that week leaving cancellations out, as fct_interview counts it against the soft
-- cap (ADR-0028). p50, p90 and max, and the share over the cap, come from these rows. The org is
-- the interviewer's that week.
DROP VIEW IF EXISTS metrics.m04_interviewer_load;
CREATE VIEW metrics.m04_interviewer_load AS
SELECT
    i.interviewer_employee_id,
    d.week_start_date AS week,
    max(e.org) AS org,
    max(i.interviewer_weekly_load) AS interviews,
    max(CASE WHEN i.is_overloaded THEN 1 ELSE 0 END) = 1 AS is_overloaded
FROM gold.fct_interview AS i
JOIN gold.dim_date AS d ON d.date_key = i.scheduled_date_key
JOIN gold.dim_employee AS e ON e.employee_sk = i.interviewer_employee_sk
WHERE i.final_status <> 'cancelled'
GROUP BY i.interviewer_employee_id, d.week_start_date;
