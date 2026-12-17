"""What `cloud.yaml` asks EMR for fits what HirestreamCompute allows (ADR-0059, ADR-0060), and
the names the CLI and the stacks share agree. infra/config.py is plain Python, so it is read
here without CDK."""

import math
import re
from pathlib import Path

from infra.config import EMR_MAX_MEMORY_GB, EMR_MAX_VCPU, PII_SALT_PARAMETER, REGION, TAGS

from hirestream.cloud import aws, salt
from hirestream.config import load_pipeline_config

REPO_CONFIG = Path(__file__).parents[3] / "config" / "pipeline"
# vCPU of a worker -> the memory EMR Serverless lets it have, in GB
WORKER_MEMORY = {1: (2, 8), 2: (4, 16), 4: (8, 30), 8: (16, 60), 16: (32, 120)}


def worker_gb(memory: str) -> int:
    """A worker's memory: Spark's setting plus EMR's 10% overhead, in whole GB."""
    match = re.fullmatch(r"([0-9]+)g", memory)
    assert match, memory
    return math.ceil(int(match[1]) * 1.1)


def test_a_job_at_full_size_fits_the_applications_cap() -> None:
    config = load_pipeline_config(
        "cloud", config_dir=REPO_CONFIG, environ={"HIRESTREAM_LAKE_ROOT": "s3a://b"}
    )
    emr = config.emr
    assert emr is not None
    vcpu = emr.driver_cores + emr.max_executors * emr.executor_cores
    memory = worker_gb(emr.driver_memory) + emr.max_executors * worker_gb(emr.executor_memory)
    assert (vcpu, memory) == (10, 40)  # COST.md's estimate prices this job
    assert vcpu <= EMR_MAX_VCPU and memory <= EMR_MAX_MEMORY_GB
    for cores, gb in (
        (emr.driver_cores, emr.driver_memory),
        (emr.executor_cores, emr.executor_memory),
    ):
        low, high = WORKER_MEMORY[cores]
        assert low <= worker_gb(gb) <= high, (cores, gb)
    assert config.spark.shuffle_partitions == 4 * emr.max_executors * emr.executor_cores


def test_only_the_cloud_sizes_emr_jobs() -> None:
    assert load_pipeline_config("local", config_dir=REPO_CONFIG, environ={}).emr is None


def test_the_cli_and_the_stacks_share_names() -> None:
    assert salt.PARAMETER == PII_SALT_PARAMETER
    assert aws.REGION == REGION
    assert aws.TAGS == TAGS
