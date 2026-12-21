"""Bundled BookStack provider. Discovery loads only its configuration."""

__all__ = ["BookStack"]


def __getattr__(name):
    if name == "BookStack":
        from .connector import BookStack

        return BookStack
    raise AttributeError(name)
