"""Bundled GitBook provider. Discovery loads only its configuration."""

__all__ = ["GitBook"]


def __getattr__(name):
    if name == "GitBook":
        from .connector import GitBook

        return GitBook
    raise AttributeError(name)
