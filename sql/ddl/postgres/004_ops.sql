-- The load's records (SPEC §11 step 4, ADR-0032).

-- What the warehouse holds of each gold table: per partition (a date key for a partitioned
-- table, '' for a whole table), the gold version and the fingerprint of the Parquet files it came
-- from. A load reloads only what differs from the live version's files.
CREATE TABLE IF NOT EXISTS ops.load_state (
    table_name text NOT NULL,
    partition_value text NOT NULL,
    gold_version text NOT NULL,
    fingerprint text NOT NULL,
    parquet_rows bigint NOT NULL,
    run_id text NOT NULL,
    loaded_at timestamptz NOT NULL,
    PRIMARY KEY (table_name, partition_value)
);

-- One row per table per load attempt, kept: what was loaded, and whether the warehouse matched
-- the Parquet afterwards. A mismatch rolls the load back, then records itself here.
CREATE TABLE IF NOT EXISTS ops.load_audit (
    run_id text NOT NULL,
    table_name text NOT NULL,
    started_at timestamptz NOT NULL,
    finished_at timestamptz NOT NULL,
    gold_version text NOT NULL,
    mode text NOT NULL,
    status text NOT NULL,
    partitions_loaded integer NOT NULL,
    partitions_dropped integer NOT NULL,
    rows_staged bigint NOT NULL,
    parquet_rows bigint NOT NULL,
    warehouse_rows bigint,
    checksum jsonb,
    detail text,
    PRIMARY KEY (run_id, table_name, started_at)
);

-- Every DQ result the lake recorded (SPEC §12.1, ADR-0030), one row per check of an attempt,
-- loaded by `hirestream load` once the attempt's record exists (ADR-0033). The lake's `table`
-- and `partition` columns are named table_name and partition_value here.
CREATE TABLE IF NOT EXISTS ops.dq_results (
    run_id text NOT NULL,
    layer text NOT NULL,
    attempt text NOT NULL,
    check_id text NOT NULL,
    table_name text NOT NULL,
    partition_value text,
    status text NOT NULL,
    observed_value double precision,
    threshold double precision,
    violations_sample jsonb,
    executed_at timestamptz NOT NULL,
    PRIMARY KEY (run_id, layer, attempt, check_id, table_name)
);
