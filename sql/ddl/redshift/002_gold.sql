-- The gold tables on Redshift Serverless (SPEC §11, ADR-0062): one per gold Parquet table, its
-- columns in the same order and with the same nullability, which
-- tests/unit/warehouse/test_redshift_ddl.py holds them to. The baseline SPEC asks for: DISTSTYLE
-- AUTO and no explicit sort keys; tuned variants are T5.3's. Strings are varchar(256) by name,
-- since Redshift makes TEXT one anyway and counts it in bytes: the widest gold string at dev is
-- 64 bytes, and COPY refuses a wider value instead of cutting it. Primary keys are the grains, as
-- in Postgres; Redshift doesn't enforce them, and the load's checks don't rely on it.
-- `hirestream cloud load` applies the files of this folder in name order; each statement is
-- idempotent. A namespace lives for one session (ADR-0059), so nothing here migrates.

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
)
DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS gold.dim_source_channel (
    channel_key bigint NOT NULL,
    channel varchar(256),
    channel_group varchar(256),
    PRIMARY KEY (channel_key)
)
DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS gold.dim_requisition (
    requisition_sk bigint NOT NULL,
    req_id varchar(256),
    title varchar(256),
    role_family varchar(256),
    job_level varchar(256),
    org varchar(256),
    team varchar(256),
    location_city varchar(256),
    headcount integer,
    is_evergreen boolean,
    is_internal_only boolean,
    status varchar(256),
    opened_date date,
    closed_date date,
    hiring_manager_employee_id varchar(256),
    recruiter_employee_id varchar(256),
    days_open double precision,
    PRIMARY KEY (requisition_sk)
)
DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS gold.dim_candidate (
    candidate_sk bigint NOT NULL,
    candidate_id varchar(256),
    is_internal boolean,
    employee_id varchar(256),
    location_city varchar(256),
    location_country varchar(256),
    email_hash varchar(256),
    first_applied_date date,
    PRIMARY KEY (candidate_sk)
)
DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS gold.dim_employee (
    employee_sk bigint NOT NULL,
    employee_id varchar(256),
    org varchar(256),
    team varchar(256),
    role_family varchar(256),
    job_level varchar(256),
    manager_id varchar(256),
    location_city varchar(256),
    employment_status varchar(256),
    termination_date date,
    hire_date date,
    email_hash varchar(256),
    ats_candidate_id varchar(256),
    effective_from date,
    effective_to date,
    is_current boolean,
    version_number integer,
    record_hash bigint,
    is_inferred boolean,
    _first_seen_date date,
    role_start_date date,
    PRIMARY KEY (employee_sk)
)
DISTSTYLE AUTO;

-- dim_interviewer (SPEC §10.2): dim_employee in the interviewer's role, which
-- fct_interview.interviewer_employee_sk joins. A view, so nothing loads or counts it.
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
    employee_id varchar(256) NOT NULL,
    movement_date_key integer NOT NULL,
    movement_type varchar(256) NOT NULL,
    from_org varchar(256),
    to_org varchar(256),
    from_team varchar(256),
    to_team varchar(256),
    from_job_level varchar(256),
    to_job_level varchar(256),
    from_manager_id varchar(256),
    to_manager_id varchar(256),
    from_location_city varchar(256),
    to_location_city varchar(256),
    org_changed boolean NOT NULL,
    team_changed boolean NOT NULL,
    level_changed boolean NOT NULL,
    manager_changed boolean NOT NULL,
    location_changed boolean NOT NULL,
    via_internal_application boolean NOT NULL,
    application_id varchar(256),
    from_employee_sk bigint,
    to_employee_sk bigint NOT NULL
)
DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS gold.fct_application_pipeline (
    application_id varchar(256) NOT NULL,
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
    current_stage varchar(256),
    outcome varchar(256),
    outcome_stage varchar(256),
    outcome_reason varchar(256),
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
    _updated_run_id varchar(256) NOT NULL,
    PRIMARY KEY (application_id)
)
DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS gold.fct_interview (
    interview_id varchar(256) NOT NULL,
    interviewer_employee_sk bigint NOT NULL,
    interviewer_employee_id varchar(256) NOT NULL,
    application_id varchar(256),
    requisition_sk bigint NOT NULL,
    candidate_sk bigint NOT NULL,
    interview_type varchar(256),
    loop_id varchar(256),
    session_index bigint,
    interview_format varchar(256),
    original_scheduled_start_utc timestamptz,
    scheduled_start_utc timestamptz,
    scheduled_date_key integer,
    reschedule_count integer NOT NULL,
    final_status varchar(256) NOT NULL,
    completed_at_utc timestamptz,
    feedback_submitted_at_utc timestamptz,
    feedback_latency_hours double precision,
    feedback_within_24h boolean,
    feedback_within_48h boolean,
    feedback_missing boolean,
    recommendation varchar(256),
    recommendation_updated boolean NOT NULL,
    interviewer_weekly_load integer NOT NULL,
    is_overloaded boolean NOT NULL,
    start_tz_inferred boolean,
    PRIMARY KEY (interview_id, interviewer_employee_id)
)
DISTSTYLE AUTO;

CREATE TABLE IF NOT EXISTS gold.fct_jobboard_event (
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
    bot_rule varchar(256),
    event_date_key integer NOT NULL,
    PRIMARY KEY (event_id)
)
DISTSTYLE AUTO;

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
)
DISTSTYLE AUTO;
