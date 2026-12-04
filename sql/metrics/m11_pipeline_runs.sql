-- M11 Pipeline health's runs (docs/METRICS.md, ADR-0048): every pipeline run's summary, how it
-- ended, the step that stopped it, its gates' latest results, and how long it took.
DROP VIEW IF EXISTS metrics.m11_pipeline_runs;
CREATE VIEW metrics.m11_pipeline_runs AS
SELECT
    run_id,
    logical_date,
    mode,
    status,
    failed_step,
    steps,
    steps_succeeded,
    dq_warnings,
    dq_failures,
    started_at,
    finished_at,
    extract(EPOCH FROM finished_at) - extract(EPOCH FROM started_at) AS seconds
FROM ops.pipeline_runs;
