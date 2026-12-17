"""HirestreamMonitoring: the alert topic and EMR job failures routed to it (SPEC §16).

T4.2 adds the budgets: $15 over a custom period and a $1/day tripwire, both alerting here.
"""

from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_sns as sns
from aws_cdk import aws_sns_subscriptions as subscriptions
from constructs import Construct


class MonitoringStack(cdk.Stack):
    def __init__(self, scope: Construct, construct_id: str, **kwargs: Any) -> None:
        super().__init__(scope, construct_id, **kwargs)
        # A deploy-time parameter, so the address is in no template, commit or CI log.
        alert_email = cdk.CfnParameter(
            self,
            "AlertEmail",
            type="String",
            no_echo=True,
            description="Where HireStream's alerts go (cdk deploy --parameters ...)",
        )
        self.topic = sns.Topic(self, "Alerts", topic_name="hirestream-alerts")
        self.topic.add_subscription(subscriptions.EmailSubscription(alert_email.value_as_string))
        events.Rule(
            self,
            "EmrJobFailed",
            description="A HireStream Spark job failed on EMR Serverless",
            event_pattern=events.EventPattern(
                source=["aws.emr-serverless"],
                detail_type=["EMR Serverless Job Run State Change"],
                detail={"state": ["FAILED"]},
            ),
            targets=[targets.SnsTopic(self.topic)],
        )

        cdk.CfnOutput(self, "AlertTopicArn", value=self.topic.topic_arn)
