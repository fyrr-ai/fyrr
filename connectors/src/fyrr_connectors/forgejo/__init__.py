from ..bundled import _lazy_connector
from ..bundled import forgejo as provider_info

__all__ = ["Forgejo", "provider_info"]
__getattr__ = _lazy_connector(__name__)
