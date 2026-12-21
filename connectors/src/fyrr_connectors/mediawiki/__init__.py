"""MediaWiki and Wikipedia share a provider. Discovery loads only its configuration."""

__all__ = ["MediaWiki"]


def __getattr__(name):
    if name == "MediaWiki":
        from .connector import MediaWiki

        return MediaWiki
    raise AttributeError(name)
