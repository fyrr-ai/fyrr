"""Discover S3 settings without importing the signing and HTTP libraries."""

__all__ = ["S3"]


def __getattr__(name):
    if name == "S3":
        from .connector import S3

        return S3
    raise AttributeError(name)
