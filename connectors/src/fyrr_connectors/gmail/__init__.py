"""Bundled Gmail provider. Discovery loads only its configuration."""

__all__ = ["Gmail"]


def __getattr__(name):
    if name == "Gmail":
        from .connector import Gmail

        return Gmail
    raise AttributeError(name)
