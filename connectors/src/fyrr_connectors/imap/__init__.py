"""Bundled IMAP provider. Discovery loads only its configuration."""

__all__ = ["IMAP"]


def __getattr__(name):
    if name == "IMAP":
        from .connector import IMAP

        return IMAP
    raise AttributeError(name)
