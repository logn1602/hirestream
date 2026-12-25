import ast
import json
from typing import Any

import pytest

from hirestream.cloud.jobspec import JobSpec, JobSpecError, entry_script

BASE: dict[str, Any] = {
    "job": "silver",
    "run_id": "r1",
    "as_of": "2025-03-02T00:00:00Z",
    "lake_root": "s3a://hirestream-lake-test",
    "region": "us-east-1",
    "shuffle_partitions": 48,
    "args": {"source": "ats", "mode": "bulk", "window_hours": 48},
    "pii_salt_parameter": "/hirestream/pii-salt",
}


def spec(**changes: Any) -> JobSpec:
    return JobSpec(**{**BASE, **changes})


def test_a_spec_survives_json_and_names_its_job() -> None:
    original = spec(spark_confs={"spark.sql.adaptive.enabled": "true"})
    assert JobSpec.from_json(original.to_json()) == original
    assert original.name == "silver-ats"
    assert spec(job="dq", args={"layer": "gold", "checks": []}).name == "dq-gold"
    counted = {"layer": "warehouse", "checks": [], "counts": {"dim_date": 3}}
    assert spec(job="dq", args=counted).name == "dq-warehouse"
    gold = {"tables": None, "mode": "full", "reprocess_days": 7, "interviewer_soft_cap": 4}
    assert spec(job="gold", args=gold).name == "gold"
    check = spec(job="check", args={}, pii_salt_parameter=None)
    assert JobSpec.from_json(check.to_json()) == check
    assert check.name == "check"


def test_the_json_is_sorted_and_compact() -> None:
    text = spec().to_json()
    assert text == json.dumps(json.loads(text), sort_keys=True, separators=(",", ":"))


def test_the_entry_script_holds_the_spec_and_calls_main() -> None:
    script = entry_script(spec())
    tree = ast.parse(script)
    assigned = {
        node.targets[0].id: ast.literal_eval(node.value)
        for node in tree.body
        if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
    }
    assert JobSpec.from_json(assigned["SPEC"]) == spec()
    assert "from hirestream.emr_main import main" in script
    assert "sys.exit(main(SPEC))" in script
    assert script.startswith("# Written by `hirestream cloud submit` for run r1, job silver-ats.")


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"version": 2}, "job spec version 2; this code reads 1"),
        ({"job": "load"}, "no job 'load'"),
        ({"args": {"source": "ats"}}, "silver job spec lacks mode, window_hours"),
        ({"job": "dq", "args": {"layer": "bronze", "checks": []}}, "no bronze gate; choose from"),
        ({"job": "dq", "args": {"layer": "warehouse", "checks": []}}, "lacks the warehouse's co"),
        ({"lake_root": "/Users/x/lake"}, "is not an s3a:// or file: URI"),
        ({"as_of": "2025-03-02T00:00:00+01:00"}, "is not UTC"),
        ({"shuffle_partitions": 0}, "must be positive"),
    ],
)
def test_a_spec_it_cant_run_is_refused(changes: dict[str, Any], message: str) -> None:
    with pytest.raises(JobSpecError, match=message):
        spec(**changes)


@pytest.mark.parametrize(
    ("text", "message"),
    [
        ("{not json", "job spec is not JSON"),
        ("[1, 2]", "not a JSON object"),
        (json.dumps({**BASE, "salt": "x"}), "unexpected keyword argument 'salt'"),
    ],
)
def test_text_that_isnt_a_spec_is_refused(text: str, message: str) -> None:
    with pytest.raises(JobSpecError, match=message):
        JobSpec.from_json(text)
