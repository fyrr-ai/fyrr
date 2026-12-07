"""Provider metadata, as Airflow's `get_provider_info`.

A provider distribution registers a callable under the `fyrr.connectors`
entry point group, named after the provider (the value of a source's
`type`):

    [project.entry-points."fyrr.connectors"]
    markdown-dir = "my_package:provider_info"

The callable returns `provider_info(...)`. fyrr validates the result against
the published provider schema and takes the provider's version from the
distribution, never from the metadata.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from .connector import Connector
from .versions import PROVIDER_CONTRACT_VERSION


def provider_info(
    *,
    name: str,
    connector: type[Connector[Any, Any]],
    min_sdk_version: str,
    connection_types: Sequence[str] = ("sync", "fixed"),
    description: str | None = None,
    revision_orders: bool = True,
) -> dict[str, Any]:
    """Metadata for one provider.

    `connection_types` are the permissions modes the connector supports:
    `sync` (it maps the source's permissions) and/or `fixed` (the source's
    configured readers apply). The sync kinds and the config schema come from
    the connector class (`Settings`, `Scope`, overridden methods).

    `revision_orders=False` declares that the connector never states a
    `revision_order`: within one content read, the change it sends last of a
    document published or pending when the read began wins, and a change with an
    order fails its batch. A document the read writes first, and with `True`, the
    default, every document, follows its revisions as they were before the read.
    """
    if not (isinstance(connector, type) and issubclass(connector, Connector)):
        raise TypeError("connector must be a Connector subclass")
    info: dict[str, Any] = {
        "schema_version": PROVIDER_CONTRACT_VERSION,
        "name": name,
    }
    if description is not None:
        info["description"] = description
    info.update(
        min_sdk_version=min_sdk_version,
        connection_types=list(connection_types),
        sync_kinds=[str(kind) for kind in connector.sync_kinds()],
        revision_orders=revision_orders,
        connector=f"{connector.__module__}:{connector.__qualname__}",
        config_schema={
            "settings": connector.Settings.json_schema(),
            "scope": connector.Scope.json_schema(),
        },
    )
    return info
