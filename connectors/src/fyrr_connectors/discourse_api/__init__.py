"""Discover authenticated Discourse without loading the HTTP client."""

from ..bundled import _cloud_info


def provider_info():
    return _cloud_info(
        "discourse-api", "DiscourseApi", "Discourse posts read with a single user's API key"
    ) | {
        "min_sdk_version": "0.1.5",
        "connection_types": ["fixed"],
        "sync_kinds": ["content", "reconcile"],
    }
