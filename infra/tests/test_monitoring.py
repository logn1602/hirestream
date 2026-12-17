"""HirestreamMonitoring: the address arrives at deploy time; EMR job failures reach the topic."""

from typing import Any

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
