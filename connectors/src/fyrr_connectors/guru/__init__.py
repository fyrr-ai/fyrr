"""Bundled Guru provider. Discovery loads only its configuration."""

__all__ = ["Guru"]


def __getattr__(name):
    if name == "Guru":
        from .connector import Guru

        return Guru
    raise AttributeError(name)
