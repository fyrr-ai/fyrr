"""Bundled Outlook provider. Discovery loads only its configuration."""

__all__ = ["Outlook"]


def __getattr__(name):
    if name == "Outlook":
        from .connector import Outlook

        return Outlook
    raise AttributeError(name)
