-- M11 Pipeline health's loads (docs/METRICS.md): every warehouse load attempt per table
-- (ADR-0032), with how long it took and what it did.
DROP VIEW IF EXISTS metrics.m11_load_durations;
CREATE VIEW metrics.m11_load_durations AS
SELECT
    run_id,
    table_name,
    started_at,
    extract(EPOCH FROM finished_at) - extract(EPOCH FROM started_at) AS seconds,
    mode,
    status,
    partitions_loaded,
    rows_staged,
    warehouse_rows
FROM ops.load_audit;
