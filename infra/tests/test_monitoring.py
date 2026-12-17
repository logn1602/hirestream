"""HirestreamMonitoring: the address arrives at deploy time; EMR job failures and spend reach
the topic and the address."""

from datetime import UTC, datetime
from typing import Any

from infra.config import (
    BUDGET_ALERT_PERCENTS,
    BUDGET_END,
    BUDGET_START,
    BUDGET_TOTAL_USD,
    DAILY_TRIPWIRE_USD,
    TAGS,
)
from infra.tests.conftest import joined, resources, template

STACK = "HirestreamMonitoring"


def test_alert_address_is_a_hidden_deploy_time_parameter(
    templates: dict[str, dict[str, Any]],
) -> None:
    parameter = templates[STACK]["Parameters"]["AlertEmail"]
    assert parameter["NoEcho"] is True
    assert "Default" not in parameter
    found = template(templates, STACK).find_resources("AWS::SNS::Subscription")
    (subscription,) = resources(found)
    assert subscription["Protocol"] == "email"
    assert subscription["Endpoint"] == {"Ref": "AlertEmail"}


def test_failed_emr_jobs_alert(templates: dict[str, dict[str, Any]]) -> None:
    (rule,) = resources(template(templates, STACK).find_resources("AWS::Events::Rule"))
    assert rule["EventPattern"] == {
        "source": ["aws.emr-serverless"],
        "detail-type": ["EMR Serverless Job Run State Change"],
        "detail": {"state": ["FAILED"]},
    }
    (target,) = rule["Targets"]
    assert joined(target["Arn"]).startswith("{Alerts")  # the topic's logical id


def _budgets(templates: dict[str, dict[str, Any]]) -> dict[str, dict[str, Any]]:
    """Each budget resource by its budget's name."""
    found = template(templates, STACK).find_resources("AWS::Budgets::Budget")
    return {b["Properties"]["Budget"]["BudgetName"]: dict(b) for b in found.values()}


def _epoch(day: str) -> str:
    return str(int(datetime.fromisoformat(day).replace(tzinfo=UTC).timestamp()))


def _topic(templates: dict[str, dict[str, Any]]) -> str:
    (logical_id,) = template(templates, STACK).find_resources("AWS::SNS::Topic")
    return logical_id


def test_a_total_budget_over_the_custom_period(templates: dict[str, dict[str, Any]]) -> None:
    budget = _budgets(templates)["hirestream-total"]["Properties"]["Budget"]
    assert budget["BudgetType"] == "COST"
    assert budget["TimeUnit"] == "CUSTOM"
    assert budget["TimePeriod"] == {"Start": _epoch(BUDGET_START), "End": _epoch(BUDGET_END)}
    assert budget["BudgetLimit"] == {"Amount": BUDGET_TOTAL_USD, "Unit": "USD"}


def test_a_daily_tripwire(templates: dict[str, dict[str, Any]]) -> None:
    budget = _budgets(templates)["hirestream-daily-tripwire"]["Properties"]["Budget"]
    assert budget["BudgetType"] == "COST"
    assert budget["TimeUnit"] == "DAILY"
    assert "TimePeriod" not in budget
    assert budget["BudgetLimit"] == {"Amount": DAILY_TRIPWIRE_USD, "Unit": "USD"}


def test_budgets_count_spend_before_credits(templates: dict[str, dict[str, Any]]) -> None:
    # With credits counted, the account's $100 of credits would hold spend at zero and no
    # threshold would ever be crossed.
    for name, budget in _budgets(templates).items():
        types = budget["Properties"]["Budget"]["CostTypes"]
        assert types["IncludeCredit"] is False, name
        assert types["IncludeRefund"] is False, name


def test_budgets_alert_on_actual_spend(templates: dict[str, dict[str, Any]]) -> None:
    expected = {
        "hirestream-total": sorted(BUDGET_ALERT_PERCENTS),
        "hirestream-daily-tripwire": [100],
    }
    for name, budget in _budgets(templates).items():
        notifications = budget["Properties"]["NotificationsWithSubscribers"]
        thresholds = []
        for n in notifications:
            assert n["Notification"]["NotificationType"] == "ACTUAL", name
            assert n["Notification"]["ComparisonOperator"] == "GREATER_THAN", name
            assert n["Notification"]["ThresholdType"] == "PERCENTAGE", name
            thresholds.append(n["Notification"]["Threshold"])
        assert sorted(thresholds) == expected[name]


def test_budgets_reach_the_topic_and_the_address(templates: dict[str, dict[str, Any]]) -> None:
    # The address directly too: an email subscription to the topic does nothing until it is
    # confirmed, and a budget's own email needs no confirmation.
    topic = _topic(templates)
    for name, budget in _budgets(templates).items():
        for n in budget["Properties"]["NotificationsWithSubscribers"]:
            subscribers = {s["SubscriptionType"]: s["Address"] for s in n["Subscribers"]}
            assert subscribers == {"SNS": {"Ref": topic}, "EMAIL": {"Ref": "AlertEmail"}}, name


def test_budgets_may_publish_to_the_topic_before_they_exist(
    templates: dict[str, dict[str, Any]],
) -> None:
    stack = template(templates, STACK)
    (policy_id, policy), *rest = stack.find_resources("AWS::SNS::TopicPolicy").items()
    assert not rest
    (statement,) = [
        s
        for s in policy["Properties"]["PolicyDocument"]["Statement"]
        if s.get("Sid") == "BudgetsPublish"
    ]
    assert statement["Effect"] == "Allow"
    assert statement["Principal"] == {"Service": "budgets.amazonaws.com"}
    assert statement["Action"] == "sns:Publish"
    assert statement["Condition"]["StringEquals"] == {
        "aws:SourceAccount": {"Ref": "AWS::AccountId"}
    }
    source = joined(statement["Condition"]["ArnLike"]["aws:SourceArn"])
    assert source == "arn:aws:budgets::{AWS::AccountId}:*"
    for name, budget in _budgets(templates).items():
        assert policy_id in budget["DependsOn"], name


def test_budgets_carry_the_tags(templates: dict[str, dict[str, Any]]) -> None:
    for name, budget in _budgets(templates).items():
        tags = {t["Key"]: t["Value"] for t in budget["Properties"]["ResourceTags"]}
        assert TAGS.items() <= tags.items(), name
