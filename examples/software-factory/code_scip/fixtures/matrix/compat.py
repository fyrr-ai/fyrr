try:
    from service import retry  # type: ignore[import-not-found]
except ImportError:
    from alternate import retry  # type: ignore[import-not-found]

__all__ = ["retry"]
