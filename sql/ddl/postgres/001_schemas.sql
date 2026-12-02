-- The warehouse's schemas (SPEC §11): gold for the tables, staging for load targets, ops for the
-- load's own records, metrics for the dashboards' views (T2.13). Applied first by `hirestream load`.

CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS ops;
CREATE SCHEMA IF NOT EXISTS metrics;
