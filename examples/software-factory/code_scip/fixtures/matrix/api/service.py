try:
    import fast_ext  # type: ignore[import-not-found]  # noqa: F401
    from service import retry  # type: ignore[import-not-found]
except ImportError:
    from alternate import retry  # type: ignore[import-not-found]

__all__ = ["retry"]
