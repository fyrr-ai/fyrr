"""Bundled Snowflake provider. Discovery loads only its configuration."""

__all__ = ["Snowflake"]


def __getattr__(name):
    if name == "Snowflake":
        from .connector import Snowflake

        return Snowflake
    raise AttributeError(name)
