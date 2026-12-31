from ..bundled import _lazy_connector
from ..bundled import gitea as provider_info

__all__ = ["Gitea", "provider_info"]
__getattr__ = _lazy_connector(__name__)
