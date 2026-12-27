"""Bundled Forgejo provider. Discovery does not load the HTTP client."""

from ..bundled import _cloud_info

__all__ = ["Forgejo", "provider_info"]


def provider_info():
    return _cloud_info(
        "forgejo",
        "Forgejo",
        "Forgejo issues, pull requests and repository files with fixed readers",
    ) | {
        "min_sdk_version": "0.1.5",
        "connection_types": ["fixed"],
        "sync_kinds": ["content", "reconcile"],
    }


def __getattr__(name: str):
    if name == "Forgejo":
        from .connector import Forgejo

        return Forgejo
    raise AttributeError(name)
