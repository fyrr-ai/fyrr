"""Bundled HubSpot provider. Discovery loads only its configuration."""

__all__ = ["HubSpot"]


def __getattr__(name):
    if name == "HubSpot":
        from .connector import HubSpot

        return HubSpot
    raise AttributeError(name)
