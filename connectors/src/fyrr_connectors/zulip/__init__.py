"""Bundled Zulip provider. Discovery loads only its configuration."""

__all__ = ["Zulip"]


def __getattr__(name):
    if name == "Zulip":
        from .connector import Zulip

        return Zulip
    raise AttributeError(name)
