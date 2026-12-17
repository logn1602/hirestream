"""The PII salt in SSM Parameter Store, for the jobs that hash emails on EMR (ADR-0060).

`make cloud-salt` copies `HIRESTREAM_PII_SALT` from `.env` into a SecureString parameter,
encrypted with the account's AWS-managed `aws/ssm` key. The value never passes through a
template, a log or a message: CDK only grants the job role `ssm:GetParameter` on this one name,
and every message here names the salt by its fingerprint. One salt per lake, forever (ADR-0022):
a parameter that holds another salt is replaced only when asked.
"""

from __future__ import annotations

import hmac
from typing import TYPE_CHECKING, Final, Literal

from botocore.exceptions import BotoCoreError, ClientError

from hirestream.cloud.aws import TAGS, CloudError
from hirestream.transforms.common.pii import PiiKey, PiiKeyError

if TYPE_CHECKING:
    from mypy_boto3_ssm import SSMClient

PARAMETER: Final = "/hirestream/pii-salt"  # infra/config.py PII_SALT_PARAMETER
Outcome = Literal["created", "unchanged", "replaced"]


def put_salt(ssm: SSMClient, key: PiiKey, *, name: str = PARAMETER, replace: bool) -> Outcome:
    current = _current(ssm, name)
    try:
        if current is None:
            ssm.put_parameter(
                Name=name,
                Value=key.salt,
                Type="SecureString",
                Description="HireStream's PII salt: one per lake, never changed (ADR-0022)",
                Tags=[{"Key": k, "Value": v} for k, v in TAGS.items()],
            )
            return "created"
        if hmac.compare_digest(current.salt.encode(), key.salt.encode()):
            return "unchanged"
        if not replace:
            raise CloudError(
                f"{name} holds another salt (fingerprint {current.fingerprint}; .env's is "
                f"{key.fingerprint}). Hashes made with one never match the other's, so a lake "
                "keeps one salt forever (ADR-0022); --replace only for a lake that hashed nothing"
            )
        ssm.put_parameter(Name=name, Value=key.salt, Type="SecureString", Overwrite=True)
        return "replaced"
    except (ClientError, BotoCoreError) as exc:
        raise CloudError(f"cannot write {name}: {_error_code(exc)}") from exc


def _current(ssm: SSMClient, name: str) -> PiiKey | None:
    try:
        value = ssm.get_parameter(Name=name, WithDecryption=True)["Parameter"]["Value"]
    except ssm.exceptions.ParameterNotFound:
        return None
    except (ClientError, BotoCoreError) as exc:
        raise CloudError(f"cannot read {name}: {_error_code(exc)}") from exc
    try:
        return PiiKey(value)
    except PiiKeyError as exc:  # its messages never include the salt
        raise CloudError(f"{name} holds an unusable salt: {exc}") from exc


def _error_code(exc: Exception) -> str:
    """The error's code, not its message: SSM's validation messages can quote the value sent."""
    if isinstance(exc, ClientError):
        return str(exc.response.get("Error", {}).get("Code", "an error"))
    return type(exc).__name__
