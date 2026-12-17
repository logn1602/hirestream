"""HirestreamMonitoring: alerts, EMR job failures, and the budgets (SPEC §16, ADR-0059).

This stack stays deployed between cloud sessions, so the daily tripwire can notice anything a
session left running; a session destroys only Lake, Streaming, Compute and Warehouse.
"""

from datetime import UTC, datetime
from typing import Any

import aws_cdk as cdk
from aws_cdk import aws_budgets as budgets
from aws_cdk import aws_events as events
from aws_cdk import aws_events_targets as targets
from aws_cdk import aws_iam as iam
from aws_cdk import aws_sns as sns
from aws_cdk import aws_sns_subscriptions as subscriptions
from constructs import Construct

from infra.config import (
    BUDGET_ALERT_PERCENTS,
    BUDGET_END,
    BUDGET_START,
    BUDGET_TOTAL_USD,
    DAILY_TRIPWIRE_USD,
)

Budget = budgets.CfnBudget


def _epoch(day: str) -> str:
    """A budget's date as CloudFormation takes it: seconds since the epoch, at 00:00 UTC."""
    return str(int(datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp()))


def _actual_over(
    percent: int, subscribers: list[Budget.SubscriberProperty]
) -> Budget.NotificationWithSubscribersProperty:
    """An alert when the period's actual spend passes `percent` of the limit."""
    return Budget.NotificationWithSubscribersProperty(
        notification=Budget.NotificationProperty(
            notification_type="ACTUAL",
            comparison_operator="GREATER_THAN",
            threshold=percent,
            threshold_type="PERCENTAGE",
        ),
        subscribers=subscribers,
    )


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
        self._budgets(alert_email.value_as_string)

        cdk.CfnOutput(self, "AlertTopicArn", value=self.topic.topic_arn)

    def _budgets(self, alert_email: str) -> None:
        # Only this account's budgets may publish to the topic.
        self.topic.add_to_resource_policy(
            iam.PolicyStatement(
                sid="BudgetsPublish",
                principals=[iam.ServicePrincipal("budgets.amazonaws.com")],
                actions=["sns:Publish"],
                resources=[self.topic.topic_arn],
                conditions={
                    "StringEquals": {"aws:SourceAccount": self.account},
                    "ArnLike": {"aws:SourceArn": f"arn:{self.partition}:budgets::{self.account}:*"},
                },
            )
        )
        # The topic, and the address directly: a cost alert must not wait on someone having
        # confirmed the topic's email subscription.
        subscribers = [
            Budget.SubscriberProperty(subscription_type="SNS", address=self.topic.topic_arn),
            Budget.SubscriberProperty(subscription_type="EMAIL", address=alert_email),
        ]
        # Credits pay this account's bills, and a budget counts them by default: it would read
        # $0 until they ran out. Refunds are left out so a refund can't hide a day's spend.
        gross = Budget.CostTypesProperty(include_credit=False, include_refund=False)
        total = Budget(
            self,
            "Total",
            budget=Budget.BudgetDataProperty(
                budget_name="hirestream-total",
                budget_type="COST",
                time_unit="CUSTOM",
                time_period=Budget.TimePeriodProperty(
                    start=_epoch(BUDGET_START), end=_epoch(BUDGET_END)
                ),
                budget_limit=Budget.SpendProperty(amount=BUDGET_TOTAL_USD, unit="USD"),
                cost_types=gross,
            ),
            notifications_with_subscribers=[
                _actual_over(percent, subscribers) for percent in BUDGET_ALERT_PERCENTS
            ],
        )
        daily = Budget(
            self,
            "DailyTripwire",
            budget=Budget.BudgetDataProperty(
                budget_name="hirestream-daily-tripwire",
                budget_type="COST",
                time_unit="DAILY",
                budget_limit=Budget.SpendProperty(amount=DAILY_TRIPWIRE_USD, unit="USD"),
                cost_types=gross,
            ),
            notifications_with_subscribers=[_actual_over(100, subscribers)],
        )
        # Budgets checks it may publish when the budget is created: the topic policy goes first.
        for budget in (total, daily):
            budget.node.add_dependency(self.topic)
