"""Bundled Linear provider. Discovery loads only its configuration."""

__all__ = ["Linear"]


def __getattr__(name):
    if name == "Linear":
        from .connector import Linear

        return Linear
    raise AttributeError(name)
