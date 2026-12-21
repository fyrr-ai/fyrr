"""Public Discourse topics. Discovery loads only the configuration."""

__all__ = ["Discourse"]


def __getattr__(name):
    if name == "Discourse":
        from .connector import Discourse

        return Discourse
    raise AttributeError(name)
