"""Bundled Salesforce provider. Discovery loads only its configuration."""

__all__ = ["Salesforce"]


def __getattr__(name):
    if name == "Salesforce":
        from .connector import Salesforce

        return Salesforce
    raise AttributeError(name)
