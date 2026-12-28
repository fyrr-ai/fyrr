"""One S3 bucket and an explicit, literal key prefix."""

import re

from .._files import FileScope
from .._profiles import Principal, profiles
from ..config import ORIGIN, ConfigError, ConfigModel, Secret, secret, setting

_REGION = r"^[a-z0-9][a-z0-9-]{0,62}$"
_BUCKET = r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$"


class Profile(Principal):
    access_key_id: Secret = secret(description="S3 access key ID")
    secret_access_key: Secret = secret(description="S3 secret access key")
    session_token: Secret | None = secret(description="Temporary session token", required=False)


class Role(ConfigModel):
    role_arn: str = setting(
        description="IAM role to assume",
        pattern=(
            r"^arn:aws(?:-cn|-us-gov)?:iam::[0-9]{12}:role/"
            r"(?:[A-Za-z0-9_+=,.@-]+/)*[A-Za-z0-9_+=,.@-]{1,64}$"
        ),
    )
    access_key_id: Secret = secret(description="IAM caller access key ID")
    secret_access_key: Secret = secret(description="IAM caller secret access key")
    external_id: Secret | None = secret(description="STS external ID", required=False)
    session_name: str = setting(
        description="STS role session name",
        default="fyrr-s3",
        pattern=r"^[A-Za-z0-9_+=,.@-]{2,64}$",
    )

    def __post_init__(self):
        if self.session_name.endswith("\n") or self.role_arn.endswith("\n"):
            raise ConfigError("settings.role", "unexpected newline")


class Settings(ConfigModel):
    profiles: list[Profile] = profiles()
    role: Role | None = setting(description="AWS STS AssumeRole login", default=None)
    access_key_id: Secret | None = secret(description="S3 access key ID", required=False)
    secret_access_key: Secret | None = secret(description="S3 secret access key", required=False)
    session_token: Secret | None = secret(description="Temporary session token", required=False)
    region: str = setting(description="Signing region", default="us-east-1", pattern=_REGION)
    api_endpoint: str | None = setting(
        description="Trusted path-style S3 origin, defaults to the regional AWS endpoint",
        default=None,
        pattern=ORIGIN,
    )

    def __post_init__(self):
        if not re.fullmatch(_REGION, self.region):
            raise ConfigError("settings.region", "invalid signing region")
        default = f"https://s3.{self.region}.amazonaws.com"
        if self.role and self.api_endpoint not in (None, default):
            raise ConfigError("settings.api_endpoint", "use the default AWS endpoint with role")
        if (self.role and (self.access_key_id or self.secret_access_key or self.session_token)) or (
            not self.role and not (self.access_key_id and self.secret_access_key)
        ):
            raise ConfigError("settings", "set either role or access_key_id and secret_access_key")
        if len({p.user_id for p in self.profiles}) != len(self.profiles):
            raise ConfigError("settings.profiles", "duplicate user ID")
        accounts = [self.role or self, *self.profiles]
        keys = [
            key for account in accounts for key in vars(account).values() if isinstance(key, Secret)
        ]
        if len(set(keys)) != len(keys):
            raise ConfigError("settings.profiles", "use dedicated credentials for each account")
        if self.api_endpoint is None:
            object.__setattr__(self, "api_endpoint", default)
        elif self.api_endpoint != self.api_endpoint.strip():
            raise ConfigError("settings.api_endpoint", "unexpected whitespace")


def valid_key(key: str) -> bool:
    # Preserve the exact key. Never let a proxy interpret it as a relative path.
    return (
        len(key.encode()) <= 1024
        and not re.search(r"[\\\x00-\x1f\x7f-\x9f]|%(25|2[eEfF]|5[cC])", key)
        and all(
            part and part not in (".", "..") and part == part.strip()
            for part in key.removesuffix("/").split("/")
        )
    )


class Scope(FileScope):
    bucket: str = setting(description="Bucket name", pattern=_BUCKET)
    prefix: str = setting(description="Nonempty key prefix, e.g. team/docs/", pattern=r"^.+$")

    def __post_init__(self):
        if ".." in self.bucket or not re.fullmatch(_BUCKET, self.bucket):
            raise ConfigError("scope.bucket", "invalid bucket name")
        if not valid_key(self.prefix):
            raise ConfigError("scope.prefix", "expected an explicit S3 prefix")
