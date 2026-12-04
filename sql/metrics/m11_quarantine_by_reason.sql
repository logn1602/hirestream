-- M11 Pipeline health's quarantine rate by reason (docs/METRICS.md, ADR-0048): per run, silver
-- table and reason code, the lines quarantined against the lines the silver run read. A table
-- with nothing quarantined has no row.
DROP VIEW IF EXISTS metrics.m11_quarantine_by_reason;
CREATE VIEW metrics.m11_quarantine_by_reason AS
SELECT
    r.run_id,
    r.logical_date,
    r.mode,
    s.source,
    s.table_name,
    q.reason,
    q.quarantined,
    s.lines,
    CASE WHEN s.lines > 0 THEN CAST(q.quarantined AS double precision) / s.lines END AS rate
FROM ops.pipeline_runs AS r
JOIN ops.pipeline_run_silver AS s ON s.run_id = r.run_id
JOIN ops.pipeline_run_quarantine AS q
    ON q.run_id = s.run_id AND q.source = s.source AND q.table_name = s.table_name;
