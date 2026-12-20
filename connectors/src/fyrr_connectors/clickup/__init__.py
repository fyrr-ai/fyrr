"""Bundled ClickUp provider. Discovery loads only its configuration."""

__all__ = ["ClickUp"]


def __getattr__(name):
    if name == "ClickUp":
        from .connector import ClickUp

        return ClickUp
    raise AttributeError(name)
