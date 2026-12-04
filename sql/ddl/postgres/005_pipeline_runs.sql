-- Each pipeline run's summary (SPEC §11, §15; ADR-0048), written by `hirestream run summary`
-- (hirestream_daily's publish_run_summary, and the end of `run pipeline`). A run publishes once
-- per attempt: a cleared run replaces its rows.

-- One row per run: how it ended, the step that stopped it, and its gates' latest results.
CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id text PRIMARY KEY,
    logical_date date NOT NULL,
    mode text NOT NULL,
    status text NOT NULL,  -- success, or failed when any step didn't succeed
    failed_step text,  -- the first step that failed (or, if none did, didn't succeed)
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
    run_id text NOT NULL,
    position integer NOT NULL,
    step text NOT NULL,
    state text NOT NULL,
    PRIMARY KEY (run_id, step)
);

-- What each silver run of the run read and wrote, as its record counts them (ADR-0031): lines
-- read (ATS: the baseline's rows), rows written, duplicates (HRIS: identical copies collapsed;
-- ATS: superseded) and lines quarantined.
CREATE TABLE IF NOT EXISTS ops.pipeline_run_silver (
    run_id text NOT NULL,
    source text NOT NULL,
    table_name text NOT NULL,
    lines bigint NOT NULL,
    written bigint NOT NULL,
    duplicates bigint NOT NULL,
    quarantined bigint NOT NULL,
    PRIMARY KEY (run_id, source, table_name)
);

-- The quarantined lines of each silver run by reason code; only reasons with lines.
CREATE TABLE IF NOT EXISTS ops.pipeline_run_quarantine (
    run_id text NOT NULL,
    source text NOT NULL,
    table_name text NOT NULL,
    reason text NOT NULL,
    quarantined bigint NOT NULL,
    PRIMARY KEY (run_id, source, table_name, reason)
);
