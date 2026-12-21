"""Bundled Coda provider. Discovery loads only its configuration."""

__all__ = ["Coda"]


def __getattr__(name):
    if name == "Coda":
        from .connector import Coda

        return Coda
    raise AttributeError(name)
