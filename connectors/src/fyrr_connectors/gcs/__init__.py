"""Discover Google Cloud Storage settings without importing the HTTP client."""

__all__ = ["GCS"]


def __getattr__(name):
    if name == "GCS":
        from .connector import GCS

        return GCS
    raise AttributeError(name)
