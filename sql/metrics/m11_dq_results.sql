-- M11 Pipeline health's checks (docs/METRICS.md): every DQ result of each run's latest attempt
-- per gate (ADR-0030, ADR-0033), with the source it judged and, for the checks M11 reports, what
-- its observed value measures: freshness in hours, quarantine and duplicate rates.
DROP VIEW IF EXISTS metrics.m11_dq_results;
CREATE VIEW metrics.m11_dq_results AS
WITH latest AS (
    SELECT run_id, layer, max(attempt) AS attempt FROM ops.dq_results GROUP BY run_id, layer
)
SELECT
    r.run_id,
    r.layer,
    r.attempt,
    r.check_id,
    r.table_name,
    r.partition_value,
    r.status,
    r.observed_value,
    r.threshold,
    r.executed_at,
    CASE
        WHEN r.check_id LIKE 'S-SCH-%' THEN 'scheduling'
        WHEN r.check_id LIKE 'S-JB-%' THEN 'jobboard'
        WHEN r.check_id LIKE 'S-ATS-%' THEN 'ats'
        WHEN r.check_id LIKE 'S-HR-%' THEN 'hris'
        WHEN r.check_id LIKE 'G-%' THEN 'gold'
        ELSE 'across sources'
    END AS source,
    CASE
        WHEN r.check_id IN ('S-SCH-05', 'S-JB-05') THEN 'freshness_hours'
        WHEN r.check_id IN ('S-SCH-02', 'S-JB-02') THEN 'quarantine_rate'
        WHEN r.check_id = 'S-JB-07' THEN 'duplicate_rate'
    END AS measure
FROM ops.dq_results AS r
JOIN latest AS l ON l.run_id = r.run_id AND l.layer = r.layer AND l.attempt = r.attempt;
