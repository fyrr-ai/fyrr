"""Bundled Discord provider. Discovery loads only its configuration."""

__all__ = ["Discord"]


def __getattr__(name):
    if name == "Discord":
        from .connector import Discord

        return Discord
    raise AttributeError(name)
