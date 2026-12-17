"""HirestreamWarehouse: a VPC without NAT and Redshift Serverless (SPEC §16).

T4.2 adds the usage limit on RPU-hours.
"""

from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_ec2 as ec2
from aws_cdk import aws_iam as iam
from aws_cdk import aws_redshiftserverless as redshift
from aws_cdk import aws_s3 as s3
from constructs import Construct

from infra.config import AVAILABILITY_ZONES, REDSHIFT_BASE_RPU, REDSHIFT_MAX_RPU


class WarehouseStack(cdk.Stack):
    def __init__(
        self, scope: Construct, construct_id: str, *, lake_bucket: s3.IBucket, **kwargs: Any
    ) -> None:
        super().__init__(scope, construct_id, **kwargs)
        # Isolated subnets only: no internet gateway, no NAT gateway (they bill by the hour).
        # COPY reaches S3 through the gateway endpoint, which is free.
        vpc = ec2.Vpc(
            self,
            "Vpc",
            ip_addresses=ec2.IpAddresses.cidr("10.42.0.0/16"),
            availability_zones=list(AVAILABILITY_ZONES),
            nat_gateways=0,
            subnet_configuration=[
                ec2.SubnetConfiguration(
                    name="isolated", subnet_type=ec2.SubnetType.PRIVATE_ISOLATED, cidr_mask=24
                )
            ],
            gateway_endpoints={
                "S3": ec2.GatewayVpcEndpointOptions(service=ec2.GatewayVpcEndpointAwsService.S3)
            },
        )
        # No inbound rules: the loader and Query Editor v2 go through the Data API.
        security_group = ec2.SecurityGroup(
            self,
            "WorkgroupSecurityGroup",
            vpc=vpc,
            description="HireStream Redshift Serverless workgroup",
        )
        self.copy_role = iam.Role(
            self,
            "CopyRole",
            description="Lets Redshift COPY HireStream's gold tables from the lake",
            assumed_by=iam.ServicePrincipal("redshift.amazonaws.com"),
        )
        lake_bucket.grant_read(self.copy_role, "gold/*")

        namespace = redshift.CfnNamespace(
            self,
            "Namespace",
            namespace_name="hirestream",
            db_name="hirestream",
            admin_username="hirestream_admin",
            # Redshift keeps the password in Secrets Manager; nothing to pass or commit.
            manage_admin_password=True,
            iam_roles=[self.copy_role.role_arn],
            default_iam_role_arn=self.copy_role.role_arn,
        )
        workgroup = redshift.CfnWorkgroup(
            self,
            "Workgroup",
            workgroup_name="hirestream",
            namespace_name=namespace.ref,  # the name, and the dependency on the namespace
            base_capacity=REDSHIFT_BASE_RPU,
            max_capacity=REDSHIFT_MAX_RPU,
            publicly_accessible=False,
            enhanced_vpc_routing=True,  # COPY stays on the S3 gateway endpoint
            subnet_ids=vpc.select_subnets(subnet_type=ec2.SubnetType.PRIVATE_ISOLATED).subnet_ids,
            security_group_ids=[security_group.security_group_id],
        )

        cdk.CfnOutput(self, "WorkgroupName", value=workgroup.workgroup_name)
        cdk.CfnOutput(self, "NamespaceName", value=namespace.namespace_name)
        cdk.CfnOutput(self, "CopyRoleArn", value=self.copy_role.role_arn)
