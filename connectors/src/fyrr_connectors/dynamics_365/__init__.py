from ..bundled import _lazy_connector

__all__ = ["Dynamics365"]
__getattr__ = _lazy_connector(__name__)
