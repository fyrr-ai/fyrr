"""Bundled Zendesk provider. Discovery loads only its configuration."""

__all__ = ["Zendesk"]


def __getattr__(name):
    if name == "Zendesk":
        from .connector import Zendesk

        return Zendesk
    raise AttributeError(name)
