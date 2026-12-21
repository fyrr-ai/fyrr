"""Public HTML pages. Discovery loads only the configuration."""

__all__ = ["Web"]


def __getattr__(name):
    if name == "Web":
        from .connector import Web

        return Web
    raise AttributeError(name)
