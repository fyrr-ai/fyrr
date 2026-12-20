"""Bundled Asana provider. Discovery loads only its configuration."""

__all__ = ["Asana"]


def __getattr__(name):
    if name == "Asana":
        from .connector import Asana

        return Asana
    raise AttributeError(name)
