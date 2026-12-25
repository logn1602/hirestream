-- The warehouse's schemas on Redshift (SPEC §11, ADR-0062), as in Postgres: gold for the tables,
-- staging for load targets, ops for the records of loads, gates and runs, metrics for the views
-- (ADR-0066). Applied first by every `hirestream cloud` command that writes to the warehouse.

CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS metrics;
