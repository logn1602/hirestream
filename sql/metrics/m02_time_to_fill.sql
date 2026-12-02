-- M02 Time to fill (docs/METRICS.md): a row per filled requisition that isn't evergreen, the days
-- from opening to its final accepted offer (ADR-0015), dated by that day.
DROP VIEW IF EXISTS metrics.m02_time_to_fill;
CREATE VIEW metrics.m02_time_to_fill AS
SELECT
    r.req_id,
    r.opened_date,
    r.closed_date AS filled_on,
    d.week_start_date AS fill_week,
    d.month_start_date AS fill_month,
    r.org,
    r.role_family,
    r.closed_date - r.opened_date AS days_to_fill
FROM gold.dim_requisition AS r
JOIN gold.dim_date AS d ON d.date = r.closed_date
WHERE r.status = 'filled' AND NOT r.is_evergreen;
