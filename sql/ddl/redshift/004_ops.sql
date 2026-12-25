-- The load's records on Redshift (SPEC §11 step 4, ADR-0032, ADR-0062), as in Postgres. JSON is
-- kept as text: the load writes it and nothing in Redshift reads inside it.

-- What the warehouse holds of each gold table: per partition (a date key for a partitioned
-- table, '' for a whole table), the gold version and the fingerprint of the Parquet files it came
-- from. A load reloads only what differs from the live version's files.
CREATE TABLE IF NOT EXISTS ops.load_state (
    table_name varchar(256) NOT NULL,
    partition_value varchar(256) NOT NULL,
    gold_version varchar(256) NOT NULL,
    fingerprint varchar(256) NOT NULL,
    parquet_rows bigint NOT NULL,
    run_id varchar(256) NOT NULL,
    loaded_at timestamptz NOT NULL,
    PRIMARY KEY (table_name, partition_value)
);

-- One row per table per load attempt, kept: what was loaded, and whether the warehouse matched
-- the Parquet afterwards. A mismatch rolls the load back, then records itself here.
CREATE TABLE IF NOT EXISTS ops.load_audit (
    run_id varchar(256) NOT NULL,
    table_name varchar(256) NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz NOT NULL,
    gold_version varchar(256) NOT NULL,
    mode varchar(256) NOT NULL,
    status varchar(256) NOT NULL,
    partitions_loaded integer NOT NULL,
    partitions_dropped integer NOT NULL,
    rows_staged bigint NOT NULL,
    parquet_rows bigint NOT NULL,
    warehouse_rows bigint,
    checksum varchar(65535),
    detail varchar(65535),
    PRIMARY KEY (run_id, table_name, started_at)
);

-- Every DQ result the lake recorded (SPEC §12.1, ADR-0030), as in Postgres. COPY fills it by
-- position from one Parquet file (ADR-0066), so its columns' order is redshift_load's
-- DQ_TABLE_COLUMNS. A sample is cut to what varchar(65535) holds; the lake keeps it whole.
CREATE TABLE IF NOT EXISTS ops.dq_results (
    run_id varchar(256) NOT NULL,
    layer varchar(256) NOT NULL,
    attempt varchar(256) NOT NULL,
    check_id varchar(256) NOT NULL,
    table_name varchar(256) NOT NULL,
    partition_value varchar(256),
    status varchar(256) NOT NULL,
    observed_value double precision,
    threshold double precision,
    violations_sample varchar(65535),
    executed_at timestamptz NOT NULL,
    PRIMARY KEY (run_id, layer, attempt, check_id, table_name)
);

-- What a load's publish step found against what the Parquet holds (ADR-0062): the step writes a
-- row per check, then calls ops.require_checks, all in one transaction. A mismatch raises, which
-- rolls the whole step back, so gold keeps its last good rows. Postgres needs neither: its load
-- checks from Python inside an open transaction, which the Data API doesn't keep across calls.
CREATE TABLE IF NOT EXISTS ops.load_checks (
    run_id varchar(256) NOT NULL,
    table_name varchar(256) NOT NULL,
    label varchar(256) NOT NULL,
    found varchar(256),
    expected varchar(256) NOT NULL
);

-- The checks that failed, each as a sentence. A view, so that the procedure never names the column
-- found: inside PL/pgSQL that name is the FOUND variable, which Redshift puts in its place (T4.4b).
CREATE OR REPLACE VIEW ops.load_check_failures AS
SELECT
    run_id,
    table_name,
    label || ' is ' || coalesce(found, 'null') || ', expected ' || expected AS failure
FROM ops.load_checks
WHERE found IS NULL OR found <> expected;

CREATE OR REPLACE PROCEDURE ops.require_checks(load_run varchar(256), load_table varchar(256))
AS $$
DECLARE
    failed varchar(1024);
BEGIN
    SELECT INTO failed failure
    FROM ops.load_check_failures
    WHERE run_id = load_run AND table_name = load_table
    LIMIT 1;
    IF failed IS NOT NULL THEN
        RAISE EXCEPTION 'gold.% does not match its Parquet: %', load_table, failed;
    END IF;
END;
$$ LANGUAGE plpgsql;
