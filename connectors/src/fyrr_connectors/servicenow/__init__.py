"""Bundled ServiceNow provider. Discovery loads only its configuration."""

__all__ = ["ServiceNow"]


def __getattr__(name):
    if name == "ServiceNow":
        from .connector import ServiceNow

        return ServiceNow
    raise AttributeError(name)
