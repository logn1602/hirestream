-- The gold tables (SPEC §10, §11): one per gold Parquet table, its columns in the same order and
-- with the same nullability, which tests/unit/warehouse/test_ddl.py holds them to. Primary keys
-- are the grains; B-tree indexes on foreign keys and the main date keys, to start (SPEC §11).
-- `hirestream load` applies the files of this folder in name order; every statement is idempotent.

CREATE TABLE IF NOT EXISTS gold.dim_date (
    date_key integer NOT NULL,
    date date,
    iso_year integer,
    iso_week integer,
    week_start_date date,
    month integer,
    quarter integer,
    year integer,
    month_start_date date,
    day_of_week integer,
    is_weekend boolean,
    PRIMARY KEY (date_key)
);

CREATE TABLE IF NOT EXISTS gold.dim_source_channel (
    channel_key bigint NOT NULL,
    channel text,
    channel_group text,
    PRIMARY KEY (channel_key)
);

CREATE TABLE IF NOT EXISTS gold.dim_requisition (
    requisition_sk bigint NOT NULL,
    req_id text,
    title text,
    role_family text,
    job_level text,
    org text,
    team text,
    location_city text,
    headcount integer,
    is_evergreen boolean,
    is_internal_only boolean,
    status text,
    opened_date date,
    closed_date date,
    hiring_manager_employee_id text,
    recruiter_employee_id text,
    days_open double precision,
    PRIMARY KEY (requisition_sk)
);

CREATE TABLE IF NOT EXISTS gold.dim_candidate (
    candidate_sk bigint NOT NULL,
    candidate_id text,
    is_internal boolean,
    employee_id text,
    location_city text,
    location_country text,
    email_hash text,
    first_applied_date date,
    PRIMARY KEY (candidate_sk)
);

CREATE TABLE IF NOT EXISTS gold.dim_employee (
    employee_sk bigint NOT NULL,
    employee_id text,
    org text,
    team text,
    role_family text,
    job_level text,
    manager_id text,
    location_city text,
    employment_status text,
    termination_date date,
    hire_date date,
    email_hash text,
    ats_candidate_id text,
    effective_from date,
    effective_to date,
    is_current boolean,
    version_number integer,
    record_hash bigint,
    is_inferred boolean,
    _first_seen_date date,
    role_start_date date,
    PRIMARY KEY (employee_sk)
);
-- A warehouse created before T2.16 gains the column here, last, as in the table above (ADR-0038).
ALTER TABLE gold.dim_employee ADD COLUMN IF NOT EXISTS role_start_date date;
CREATE INDEX IF NOT EXISTS dim_employee_employee_id ON gold.dim_employee (employee_id);

-- dim_interviewer (SPEC §10.2): dim_employee in the interviewer's role, which
-- fct_interview.interviewer_employee_sk joins. A view, so nothing loads or counts it. A column
-- dim_employee gains goes last here too: CREATE OR REPLACE VIEW can only add columns at the end.
CREATE OR REPLACE VIEW gold.dim_interviewer AS
SELECT
    employee_sk,
    employee_id,
    org,
    team,
    role_family,
    job_level,
    manager_id,
    location_city,
    employment_status,
    termination_date,
    hire_date,
    email_hash,
    ats_candidate_id,
    effective_from,
    effective_to,
    is_current,
    version_number,
    record_hash,
    is_inferred,
    _first_seen_date,
    role_start_date
FROM gold.dim_employee;

CREATE TABLE IF NOT EXISTS gold.fct_employee_movement (
    employee_id text NOT NULL,
    movement_date_key integer NOT NULL,
    movement_type text NOT NULL,
    from_org text,
    to_org text,
    from_team text,
    to_team text,
    from_job_level text,
    to_job_level text,
    from_manager_id text,
    to_manager_id text,
    from_location_city text,
    to_location_city text,
    org_changed boolean NOT NULL,
    team_changed boolean NOT NULL,
    level_changed boolean NOT NULL,
    manager_changed boolean NOT NULL,
    location_changed boolean NOT NULL,
    via_internal_application boolean NOT NULL,
    application_id text,
    from_employee_sk bigint,
    to_employee_sk bigint NOT NULL
);
CREATE INDEX IF NOT EXISTS fct_employee_movement_movement_date_key ON gold.fct_employee_movement (movement_date_key);
CREATE INDEX IF NOT EXISTS fct_employee_movement_from_employee_sk ON gold.fct_employee_movement (from_employee_sk);
CREATE INDEX IF NOT EXISTS fct_employee_movement_to_employee_sk ON gold.fct_employee_movement (to_employee_sk);

CREATE TABLE IF NOT EXISTS gold.fct_application_pipeline (
    application_id text NOT NULL,
    candidate_sk bigint NOT NULL,
    requisition_sk bigint NOT NULL,
    channel_key bigint NOT NULL,
    is_internal boolean,
    applied_date_key integer,
    recruiter_screen_date_key integer,
    phone_screen_date_key integer,
    onsite_date_key integer,
    offer_date_key integer,
    offer_decision_date_key integer,
    start_date_key integer,
    current_stage text,
    outcome text,
    outcome_stage text,
    outcome_reason text,
    days_applied_to_screen double precision,
    days_screen_to_phone double precision,
    days_phone_to_onsite double precision,
    days_onsite_to_offer double precision,
    days_applied_to_offer double precision,
    days_offer_to_decision double precision,
    days_applied_to_accept double precision,
    interview_count integer NOT NULL,
    feedback_pending_count integer NOT NULL,
    last_event_ts timestamptz,
    row_hash bigint NOT NULL,
    _updated_run_id text NOT NULL,
    PRIMARY KEY (application_id)
);
CREATE INDEX IF NOT EXISTS fct_application_pipeline_applied_date_key ON gold.fct_application_pipeline (applied_date_key);
CREATE INDEX IF NOT EXISTS fct_application_pipeline_start_date_key ON gold.fct_application_pipeline (start_date_key);
CREATE INDEX IF NOT EXISTS fct_application_pipeline_candidate_sk ON gold.fct_application_pipeline (candidate_sk);
CREATE INDEX IF NOT EXISTS fct_application_pipeline_requisition_sk ON gold.fct_application_pipeline (requisition_sk);
CREATE INDEX IF NOT EXISTS fct_application_pipeline_channel_key ON gold.fct_application_pipeline (channel_key);

CREATE TABLE IF NOT EXISTS gold.fct_interview (
    interview_id text NOT NULL,
    interviewer_employee_sk bigint NOT NULL,
    interviewer_employee_id text NOT NULL,
    application_id text,
    requisition_sk bigint NOT NULL,
    candidate_sk bigint NOT NULL,
    interview_type text,
    loop_id text,
    session_index bigint,
    interview_format text,
    original_scheduled_start_utc timestamptz,
    scheduled_start_utc timestamptz,
    scheduled_date_key integer,
    reschedule_count integer NOT NULL,
    final_status text NOT NULL,
    completed_at_utc timestamptz,
    feedback_submitted_at_utc timestamptz,
    feedback_latency_hours double precision,
    feedback_within_24h boolean,
    feedback_within_48h boolean,
    feedback_missing boolean,
    recommendation text,
    recommendation_updated boolean NOT NULL,
    interviewer_weekly_load integer NOT NULL,
    is_overloaded boolean NOT NULL,
    start_tz_inferred boolean,
    PRIMARY KEY (interview_id, interviewer_employee_id)
);
CREATE INDEX IF NOT EXISTS fct_interview_scheduled_date_key ON gold.fct_interview (scheduled_date_key);
CREATE INDEX IF NOT EXISTS fct_interview_interviewer_employee_sk ON gold.fct_interview (interviewer_employee_sk);
CREATE INDEX IF NOT EXISTS fct_interview_requisition_sk ON gold.fct_interview (requisition_sk);
CREATE INDEX IF NOT EXISTS fct_interview_candidate_sk ON gold.fct_interview (candidate_sk);

CREATE TABLE IF NOT EXISTS gold.fct_jobboard_event (
    event_id text NOT NULL,
    event_ts_utc timestamptz,
    event_type text,
    session_id text,
    visitor_id text,
    employee_sk bigint,
    is_internal boolean NOT NULL,
    requisition_sk bigint,
    application_id text,
    page_type text,
    referrer_type text,
    device_type text,
    results_count bigint,
    position_in_results bigint,
    is_suspected_bot boolean NOT NULL,
    bot_rule text,
    event_date_key integer NOT NULL,
    PRIMARY KEY (event_id)
);
CREATE INDEX IF NOT EXISTS fct_jobboard_event_event_date_key ON gold.fct_jobboard_event (event_date_key);
CREATE INDEX IF NOT EXISTS fct_jobboard_event_employee_sk ON gold.fct_jobboard_event (employee_sk);
CREATE INDEX IF NOT EXISTS fct_jobboard_event_requisition_sk ON gold.fct_jobboard_event (requisition_sk);

CREATE TABLE IF NOT EXISTS gold.agg_jobboard_req_daily (
    requisition_sk bigint NOT NULL,
    event_date_key integer NOT NULL,
    views bigint NOT NULL,
    unique_visitors bigint NOT NULL,
    internal_views bigint NOT NULL,
    saves bigint NOT NULL,
    apply_starts bigint NOT NULL,
    apply_submits bigint NOT NULL,
    bot_views_excluded bigint NOT NULL,
    PRIMARY KEY (requisition_sk, event_date_key)
);
CREATE INDEX IF NOT EXISTS agg_jobboard_req_daily_event_date_key ON gold.agg_jobboard_req_daily (event_date_key);
