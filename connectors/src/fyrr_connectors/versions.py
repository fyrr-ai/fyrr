"""Versions of the SDK and of the contracts it speaks.

The SDK version is semantic: a provider declares the oldest SDK it works with
(`min_sdk_version`), and fyrr refuses a provider whose minimum is in another
compatibility series (`sdk_series`) than the one it loads. The contract
versions are `major.minor` and must equal the Rust contracts (`schemas/*.json`,
`x-fyrr-schema-version`); the tests check it.
"""

import re

#: The SDK version; equals the `fyrr-connectors` distribution version.
SDK_VERSION = "0.1.5"
#: The connector contract (batches, cursors, Arrow document changes).
CONNECTOR_CONTRACT_VERSION = "1.4"
#: The provider metadata contract (`schemas/connector-provider.schema.json`).
PROVIDER_CONTRACT_VERSION = "2.0"
#: The entry point group providers register under.
ENTRY_POINT_GROUP = "fyrr.connectors"


def _sdk_release(version: str) -> tuple[int, int, int]:
    """The numeric release used by the writer, ignoring distribution suffixes."""
    match = re.match(r"([0-9]+)\.([0-9]+)(?:\.([0-9]+))?", version)
    if not match:
        raise ValueError("expected an SDK release with a major and minor number")
    return int(match[1]), int(match[2]), int(match[3] or 0)


def sdk_series(version: str) -> str:
    """Return the compatibility series of a `major.minor.patch` SDK version.

    Semantic Versioning decides compatibility by the leading non-zero
    component: `0.y.z` is series `0.y`, and `x.y.z` with `x > 0` is series `x`.
    """
    major, minor, _ = _sdk_release(version)
    return f"0.{minor}" if major == 0 else str(major)


#: The SDK series, the compatibility promise to providers.
SDK_SERIES = sdk_series(SDK_VERSION)


def contract_major(version: str = CONNECTOR_CONTRACT_VERSION) -> int:
    """Return the major number of a `major.minor` contract version."""
    major, minor = version.split(".")
    for part in (major, minor):
        if not re.fullmatch(r"0|[1-9][0-9]{0,4}", part) or int(part) > 65535:
            raise ValueError("contract versions are <major>.<minor> with numbers from 0 to 65535")
    return int(major)


def accepts(version: str) -> bool:
    """Whether this SDK reads a document of `version`: same major, any minor."""
    return contract_major(version) == contract_major()
