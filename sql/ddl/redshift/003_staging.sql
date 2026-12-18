-- Load targets (SPEC §11 step 2, ADR-0062): one per gold table, which COPY fills from the table's
-- Parquet. COPY matches Parquet columns by position, so each staging table has the files'
-- columns in their order: a gold table's columns, but for a partitioned table's partition column,
-- which Spark keeps in the folder names, not the files. The load puts it back from the rows
-- (fct_jobboard_event.event_date_key is event_ts_utc's UTC date). BACKUP NO: a load refills them.

CREATE TABLE IF NOT EXISTS staging.dim_date (LIKE gold.dim_date) BACKUP NO;
CREATE TABLE IF NOT EXISTS staging.dim_source_channel (LIKE gold.dim_source_channel) BACKUP NO;
CREATE TABLE IF NOT EXISTS staging.dim_requisition (LIKE gold.dim_requisition) BACKUP NO;
CREATE TABLE IF NOT EXISTS staging.dim_candidate (LIKE gold.dim_candidate) BACKUP NO;
CREATE TABLE IF NOT EXISTS staging.dim_employee (LIKE gold.dim_employee) BACKUP NO;
CREATE TABLE IF NOT EXISTS staging.fct_employee_movement (LIKE gold.fct_employee_movement) BACKUP NO;
CREATE TABLE IF NOT EXISTS staging.fct_application_pipeline (LIKE gold.fct_application_pipeline) BACKUP NO;
CREATE TABLE IF NOT EXISTS staging.fct_interview (LIKE gold.fct_interview) BACKUP NO;

CREATE TABLE IF NOT EXISTS staging.fct_jobboard_event (
    event_id varchar(256) NOT NULL,
    event_ts_utc timestamptz,
    event_type varchar(256),
    session_id varchar(256),
    visitor_id varchar(256),
    employee_sk bigint,
    is_internal boolean NOT NULL,
    requisition_sk bigint,
    application_id varchar(256),
    page_type varchar(256),
    referrer_type varchar(256),
    device_type varchar(256),
    results_count bigint,
    position_in_results bigint,
    is_suspected_bot boolean NOT NULL,
    bot_rule varchar(256)
)
BACKUP NO;

CREATE TABLE IF NOT EXISTS staging.agg_jobboard_req_daily (LIKE gold.agg_jobboard_req_daily) BACKUP NO;
