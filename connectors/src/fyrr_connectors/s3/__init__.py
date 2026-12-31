from ..bundled import _lazy_connector

__all__ = ["S3"]
__getattr__ = _lazy_connector(__name__)
