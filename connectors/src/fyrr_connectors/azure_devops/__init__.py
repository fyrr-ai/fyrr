"""Bundled Azure DevOps provider. Discovery loads only its configuration."""

__all__ = ["AzureDevOps"]


def __getattr__(name):
    if name == "AzureDevOps":
        from .connector import AzureDevOps

        return AzureDevOps
    raise AttributeError(name)
