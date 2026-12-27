"""Bundled Gitea provider. Discovery does not load the HTTP client."""

from ..bundled import _cloud_info

__all__ = ["Gitea", "provider_info"]


def provider_info():
    return _cloud_info(
        "gitea",
        "Gitea",
        "Gitea issues, pull requests and repository files with fixed readers",
    ) | {
        "min_sdk_version": "0.1.5",
        "connection_types": ["fixed"],
        "sync_kinds": ["content", "reconcile"],
    }


def __getattr__(name: str):
    if name == "Gitea":
        from .connector import Gitea

        return Gitea
    raise AttributeError(name)
