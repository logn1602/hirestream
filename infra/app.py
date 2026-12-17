"""Build SPEC §16's six stacks. `make infra-synth` runs this through `cdk synth` (ADR-0058)."""

import aws_cdk as cdk

from infra.config import REGION, TAGS
from infra.stacks.compute import ComputeStack
from infra.stacks.github_oidc import GithubOidcStack
from infra.stacks.lake import LakeStack
from infra.stacks.monitoring import MonitoringStack
from infra.stacks.streaming import StreamingStack
from infra.stacks.warehouse import WarehouseStack


def build(app: cdk.App | None = None) -> cdk.App:
    """Add every stack to `app`, tag everything, and make every resource go with its stack."""
    app = app or cdk.App()
    # The Region is fixed and the account is not: no context lookups, so synth needs no
    # credentials, and `cdk deploy` fills the account in from the profile.
    env = cdk.Environment(region=REGION)
    GithubOidcStack(app, "HirestreamGithubOidc", env=env)
    lake = LakeStack(app, "HirestreamLake", env=env)
    StreamingStack(app, "HirestreamStreaming", lake_bucket=lake.lake_bucket, env=env)
    ComputeStack(
        app,
        "HirestreamCompute",
        lake_bucket=lake.lake_bucket,
        artifacts_bucket=lake.artifacts_bucket,
        env=env,
    )
    WarehouseStack(app, "HirestreamWarehouse", lake_bucket=lake.lake_bucket, env=env)
    MonitoringStack(app, "HirestreamMonitoring", env=env)
    for key, value in TAGS.items():
        cdk.Tags.of(app).add(key, value)
    # SPEC §16: `cdk destroy --all` leaves nothing behind.
    cdk.RemovalPolicies.of(app).destroy()
    return app


if __name__ == "__main__":
    build().synth()
