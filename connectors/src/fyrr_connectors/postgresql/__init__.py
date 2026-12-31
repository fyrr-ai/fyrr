from ..bundled import _lazy_connector

__all__ = ["PostgreSQL"]
__getattr__ = _lazy_connector(__name__)
