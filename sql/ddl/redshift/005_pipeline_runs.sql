-- Each pipeline run's summary on Redshift (SPEC §11, §15; ADR-0048, ADR-0066), as in Postgres,
-- published by `cloud summary`, which `cloud pipeline` ends with. A run publishes once per
-- attempt: a run continued or run again replaces its rows.

-- One row per run: how it ended, the step that stopped it, and its gates' latest results.
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id varchar(256) PRIMARY KEY,
    logical_date date NOT NULL,
    mode varchar(256) NOT NULL,
    status varchar(256) NOT NULL,  -- success, or failed when any step didn't succeed
    failed_step varchar(256),  -- the first step that failed (or, if none did, didn't succeed)
    steps integer NOT NULL,
    steps_succeeded integer NOT NULL,
    dq_warnings integer NOT NULL,  -- the run's latest attempt per gate
    dq_failures integer NOT NULL,
    started_at timestamptz,
    finished_at timestamptz NOT NULL
);

-- Every step of the chain with its state: success, failed, upstream_failed (not run after a
-- failure), or Airflow's other task states; not_run when Airflow had none.
CREATE TABLE IF NOT EXISTS ops.pipeline_run_steps (
    run_id varchar(256) NOT NULL,
    position integer NOT NULL,
    step varchar(256) NOT NULL,
    state varchar(256) NOT NULL,
    PRIMARY KEY (run_id, step)
);

-- What each silver run of the run read and wrote, as its record counts them (ADR-0031): lines
-- read (ATS: the baseline's rows), rows written, duplicates (HRIS: identical copies collapsed;
-- ATS: superseded) and lines quarantined.
CREATE TABLE IF NOT EXISTS ops.pipeline_run_silver (
    run_id varchar(256) NOT NULL,
    source varchar(256) NOT NULL,
    table_name varchar(256) NOT NULL,
    lines bigint NOT NULL,
    written bigint NOT NULL,
    duplicates bigint NOT NULL,
    quarantined bigint NOT NULL,
    PRIMARY KEY (run_id, source, table_name)
);

-- The quarantined lines of each silver run by reason code; only reasons with lines.
CREATE TABLE IF NOT EXISTS ops.pipeline_run_quarantine (
    run_id varchar(256) NOT NULL,
    source varchar(256) NOT NULL,
    table_name varchar(256) NOT NULL,
    reason varchar(256) NOT NULL,
    quarantined bigint NOT NULL,
    PRIMARY KEY (run_id, source, table_name, reason)
);
