"""Discover SMB settings without loading the network client."""

__all__ = ["SMB"]


def __getattr__(name):
    if name == "SMB":
        from .connector import SMB

        return SMB
    raise AttributeError(name)
