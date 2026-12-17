"""HirestreamCompute: the EMR Serverless Spark application and its job role (SPEC §16)."""

from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_emrserverless as emr
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3 as s3
from constructs import Construct

from hirestream.versions import EMR_RELEASE_LABEL
from infra.config import (
    EMR_IDLE_STOP_MINUTES,
    EMR_MAX_DISK_GB,
    EMR_MAX_MEMORY_GB,
    EMR_MAX_VCPU,
    PII_SALT_PARAMETER,
    PIPELINE_ROLE_PREFIX,
)

READ_ONLY_PREFIXES = ("bronze/*", "_runs/*")
"""What jobs only read: the landed sources and the generator's run manifest."""

READ_WRITE_PREFIXES = ("silver/*", "gold/*", "quarantine/*", "state/*", "ops/*")
"""What jobs write, and delete: silver and gold versions roll back by removing folders."""


class ComputeStack(cdk.Stack):
    def __init__(
        self,
        scope: Construct,
        construct_id: str,
        *,
        lake_bucket: s3.IBucket,
        artifacts_bucket: s3.IBucket,
        **kwargs: Any,
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)
        application = emr.CfnApplication(
            self,
            "Spark",
            name="hirestream",
            release_label=EMR_RELEASE_LABEL,  # ADR-0002
            type="Spark",
            architecture="ARM64",
            # Starts on the first job and stops when idle; no pre-initialized capacity, so an
            # idle application costs nothing.
            auto_start_configuration=emr.CfnApplication.AutoStartConfigurationProperty(
                enabled=True
            ),
            auto_stop_configuration=emr.CfnApplication.AutoStopConfigurationProperty(
                enabled=True, idle_timeout_minutes=EMR_IDLE_STOP_MINUTES
            ),
            # Everything the application runs at once, within the account's vCPU quota
            # (ADR-0003 G9): a runaway job queues instead of billing more workers.
            maximum_capacity=emr.CfnApplication.MaximumAllowedResourcesProperty(
                cpu=f"{EMR_MAX_VCPU} vCPU",
                memory=f"{EMR_MAX_MEMORY_GB} GB",
                disk=f"{EMR_MAX_DISK_GB} GB",
            ),
            monitoring_configuration=emr.CfnApplication.MonitoringConfigurationProperty(
                s3_monitoring_configuration=emr.CfnApplication.S3MonitoringConfigurationProperty(
                    log_uri=artifacts_bucket.s3_url_for_object("emr-logs/")
                )
            ),
        )
        self.job_role = iam.Role(
            self,
            "JobRole",
            role_name=f"{PIPELINE_ROLE_PREFIX}emr",  # may read bronze (HirestreamLake)
            description="Runs HireStream's Spark jobs on its EMR Serverless application",
            assumed_by=iam.ServicePrincipal(
                "emr-serverless.amazonaws.com",
                conditions={
                    "StringEquals": {"aws:SourceAccount": self.account},
                    "ArnLike": {"aws:SourceArn": application.attr_arn},
                },
            ),
        )
        for prefix in READ_ONLY_PREFIXES:
            lake_bucket.grant_read(self.job_role, prefix)
        for prefix in READ_WRITE_PREFIXES:
            lake_bucket.grant_read_write(self.job_role, prefix)
        artifacts_bucket.grant_read(self.job_role, "jobs/*")
        artifacts_bucket.grant_put(self.job_role, "emr-logs/*")
        # The salt the ATS and HRIS jobs hash emails with (ADR-0060). `make cloud-salt` writes it
        # outside CloudFormation, so its value is in no template. The AWS-managed aws/ssm key
        # lets any principal of the account that may read the parameter decrypt it through SSM,
        # so no KMS grant is needed.
        self.job_role.add_to_policy(
            iam.PolicyStatement(
                sid="ReadThePiiSalt",
                actions=["ssm:GetParameter"],
                resources=[
                    self.format_arn(
                        service="ssm",
                        resource="parameter",
                        resource_name=PII_SALT_PARAMETER.lstrip("/"),
                    )
                ],
            )
        )

        cdk.CfnOutput(self, "ApplicationId", value=application.attr_application_id)
        cdk.CfnOutput(self, "JobRoleArn", value=self.job_role.role_arn)
