"""Bundled Outline provider. Discovery loads only its configuration."""

__all__ = ["Outline"]


def __getattr__(name):
    if name == "Outline":
        from .connector import Outline

        return Outline
    raise AttributeError(name)
