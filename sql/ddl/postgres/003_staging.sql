-- Load targets (SPEC §11 step 2): one per gold table, its columns copied from it. Unlogged, since
-- a load refills them from Parquet whenever it needs them, and without indexes, so COPY is
-- as fast as it gets.

CREATE UNLOGGED TABLE IF NOT EXISTS staging.dim_date (LIKE gold.dim_date);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.dim_source_channel (LIKE gold.dim_source_channel);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.dim_requisition (LIKE gold.dim_requisition);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.dim_candidate (LIKE gold.dim_candidate);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.dim_employee (LIKE gold.dim_employee);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.fct_employee_movement (LIKE gold.fct_employee_movement);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.fct_application_pipeline (LIKE gold.fct_application_pipeline);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.fct_interview (LIKE gold.fct_interview);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.fct_jobboard_event (LIKE gold.fct_jobboard_event);
CREATE UNLOGGED TABLE IF NOT EXISTS staging.agg_jobboard_req_daily (LIKE gold.agg_jobboard_req_daily);

-- Staging tables made before a gold column was added gain it the same way (ADR-0038).
ALTER TABLE staging.dim_employee ADD COLUMN IF NOT EXISTS role_start_date date;
