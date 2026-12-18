-- The warehouse's schemas on Redshift (SPEC §11, ADR-0062), as in Postgres: gold for the tables,
-- staging for load targets, ops for the load's own records, metrics for the views (T4.6).
-- Applied first by `hirestream cloud load`.

CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS metrics;
