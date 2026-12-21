"""Public RSS and Atom feeds. Discovery loads only the configuration."""

__all__ = ["RSS"]


def __getattr__(name):
    if name == "RSS":
        from .connector import RSS

        return RSS
    raise AttributeError(name)
