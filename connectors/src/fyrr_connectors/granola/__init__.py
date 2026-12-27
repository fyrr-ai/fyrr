"""Discover Granola without loading the HTTP client."""

from ..bundled import _cloud_info


def provider_info():
    return _cloud_info("granola", "Granola", "Granola meeting summaries and transcripts") | {
        "min_sdk_version": "0.1.5",
        "connection_types": ["fixed"],
        "sync_kinds": ["content", "reconcile"],
    }
