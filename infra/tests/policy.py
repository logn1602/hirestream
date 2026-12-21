"""Just enough of IAM's evaluation to ask which of a policy's statements apply to a request.

It reads statements as the templates hold them, with every CloudFormation token written as
`{LogicalId.Attribute}` or `{AWS::AccountId}` (`conftest.joined`), and asks about requests written
the same way. A statement without a Principal is an identity policy's and applies to whoever holds
it. Anything it doesn't model (NotAction, NotPrincipal, an unknown condition operator, a condition
key the request doesn't give, but for a resource tag the resource doesn't carry) raises, so a test
can't pass by accident. IAM's policy simulator agreed with it on the lake's policy for an IAM user
(ADR-0059).
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from fnmatch import fnmatchcase
from typing import Any

from infra.tests.conftest import as_list, joined


@dataclass(frozen=True)
class Request:
    principal: str
    action: str
    resource: str
    secure_transport: bool = True
    tags: Mapping[str, str] = field(default_factory=dict)
    """The resource's tags, which conditions read as `aws:ResourceTag/<key>`."""

    def context(self) -> dict[str, str]:
        return {
            "aws:PrincipalArn": self.principal,
            "aws:SecureTransport": str(self.secure_transport).lower(),
            **{f"aws:ResourceTag/{key}": value for key, value in self.tags.items()},
        }


def _any_match(patterns: Iterable[str], value: str, *, ignore_case: bool = False) -> bool:
    if ignore_case:
        return any(fnmatchcase(value.lower(), p.lower()) for p in patterns)
    return any(fnmatchcase(value, p) for p in patterns)


def _principal_matches(principal: Any, arn: str) -> bool:
    if principal is None or principal == "*":  # None: an identity policy's statement
        return True
    if not isinstance(principal, dict) or set(principal) - {"AWS", "Service"}:
        raise NotImplementedError(f"principal {principal!r}")
    if "Service" in principal:
        return False  # requests here come from IAM users and roles
    return any(p == "*" or p == arn for p in (joined(v) for v in as_list(principal["AWS"])))


_POSITIVE = ("ArnEquals", "ArnLike", "StringEquals", "StringLike")


def _condition_holds(condition: Mapping[str, Any], context: Mapping[str, str]) -> bool:
    for operator, tests in condition.items():
        for key, expected in tests.items():
            if key not in context:
                if not key.startswith("aws:ResourceTag/") or operator not in _POSITIVE:
                    raise KeyError(f"the request gives no {key}")
                return False  # IAM: a tag the resource doesn't carry matches no value
            values = [joined(v) for v in as_list(expected)]
            actual = context[key]
            if operator == "Bool":
                holds = actual in [v.lower() for v in values]
            elif operator in ("ArnLike", "StringLike"):
                holds = _any_match(values, actual)
            elif operator in ("ArnNotLike", "StringNotLike"):
                holds = not _any_match(values, actual)
            elif operator in ("ArnEquals", "StringEquals"):
                holds = actual in values
            else:
                raise NotImplementedError(f"condition operator {operator}")
            if not holds:
                return False
    return True


def applies(statement: Mapping[str, Any], request: Request) -> bool:
    """Whether a statement's principal, action, resource and conditions all match."""
    unsupported = {"NotAction", "NotPrincipal", "NotResource"} & set(statement)
    if unsupported:
        raise NotImplementedError(", ".join(sorted(unsupported)))
    return (
        _principal_matches(statement.get("Principal"), request.principal)
        and _any_match(as_list(statement["Action"]), request.action, ignore_case=True)
        and _any_match([joined(r) for r in as_list(statement["Resource"])], request.resource)
        and _condition_holds(statement.get("Condition", {}), request.context())
    )


def _matching(statements: Iterable[Mapping[str, Any]], request: Request, effect: str) -> list[str]:
    return [
        str(s.get("Sid", n))
        for n, s in enumerate(statements)
        if s["Effect"] == effect and applies(s, request)
    ]


def denials(statements: Iterable[Mapping[str, Any]], request: Request) -> list[str]:
    """The Sid (or position) of every Deny statement that applies to the request."""
    return _matching(statements, request, "Deny")


def grants(statements: Iterable[Mapping[str, Any]], request: Request) -> list[str]:
    """The Sid (or position) of every Allow statement that applies to the request."""
    return _matching(statements, request, "Allow")
