-- M08 Internal fill rate (docs/METRICS.md): per start month and org, the hires who started and
-- how many were internal. The rate is internal_hires / hires (ADR-0015's internal starts / all).
-- A start after the data's newest event hasn't happened yet, so it isn't counted.
DROP VIEW IF EXISTS metrics.m08_internal_fill_rate;
CREATE VIEW metrics.m08_internal_fill_rate AS
WITH as_of AS (SELECT CAST(max(last_event_ts) AS DATE) AS d FROM gold.fct_application_pipeline)
SELECT
    d.month_start_date AS start_month,
    r.org,
    count(*) AS hires,
    sum(CASE WHEN p.is_internal THEN 1 ELSE 0 END) AS internal_hires
FROM gold.fct_application_pipeline AS p
JOIN gold.dim_date AS d ON d.date_key = p.start_date_key
JOIN gold.dim_requisition AS r ON r.requisition_sk = p.requisition_sk
CROSS JOIN as_of AS a
WHERE p.outcome = 'hired' AND d.date <= a.d
GROUP BY d.month_start_date, r.org;
