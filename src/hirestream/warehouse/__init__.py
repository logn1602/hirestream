"""The warehouse (SPEC §11, ADR-0032): gold loaded into Postgres locally.

This runs on the CLI side, not in Spark: pyarrow reads gold's Parquet from a local lake and
psycopg loads it, so `hirestream load` starts no JVM. Redshift, the cloud warehouse, loads with
its own `COPY` from S3: `hirestream cloud load` (`hirestream.cloud.redshift_load`, ADR-0062),
which reads gold with the same pyarrow code.
"""
