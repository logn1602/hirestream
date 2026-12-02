"""Data quality (SPEC §12, ADR-0030): checks declared in `config/dq/checks.yaml`, run against the
lake's live tables, with results written to `ops/dq_results/`.

This package is Spark code, so it imports only the standard library and pyspark (ADR-0018). The
YAML is read, and alerts are sent, outside it: by `hirestream.config` and `hirestream.alerts`.
"""
