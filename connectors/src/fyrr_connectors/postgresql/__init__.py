"""Bundled PostgreSQL provider. Discovery loads only its configuration."""

__all__ = ["PostgreSQL"]


def __getattr__(name):
    if name == "PostgreSQL":
        from .connector import PostgreSQL

        return PostgreSQL
    raise AttributeError(name)
