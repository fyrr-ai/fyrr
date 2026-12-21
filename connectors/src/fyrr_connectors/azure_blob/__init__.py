"""Discover Azure Blob settings without importing the HTTP client."""

__all__ = ["AzureBlob"]


def __getattr__(name):
    if name == "AzureBlob":
        from .connector import AzureBlob

        return AzureBlob
    raise AttributeError(name)
