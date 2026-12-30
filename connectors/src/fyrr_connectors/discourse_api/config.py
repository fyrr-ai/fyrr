"""Single-user Discourse API access."""

from ..config import Secret, secret, setting
from ..discourse.config import Scope as Scope
from ..discourse.config import Settings as ForumSettings


class Settings(ForumSettings):
    api_key: Secret = secret(description="Read-only API key for one non-staff user")
    # Match the absolute end in both Python ($ allows a final newline) and JSON Schema (no \Z).
    api_username: str = setting(
        description="Discourse username for the key", pattern=r"^[A-Za-z0-9_.-]+(?![\s\S])"
    )
