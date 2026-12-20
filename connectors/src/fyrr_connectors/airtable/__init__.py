"""Bundled Airtable provider. Discovery loads only its configuration."""

__all__ = ["Airtable"]


def __getattr__(name):
    if name == "Airtable":
        from .connector import Airtable

        return Airtable
    raise AttributeError(name)
