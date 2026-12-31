"""Worker-style revision view and acknowledgments for the stateful fake."""

from dataclasses import dataclass, field

from fake_http import BaseIndex

from fyrr_connectors.github.config import Scope, Settings
from fyrr_connectors.github.connector import GitHub


@dataclass
class Index(BaseIndex):
    _provider = GitHub
    _settings_cls = Settings
    _scope_cls = Scope
    _source_id = "github"

    readers: tuple[str, ...] = ("grp:staff", "usr:lead")
    scope: dict = field(default_factory=lambda: {"repositories": [{"id": 1, "branch": "main"}]})
    settings: dict = field(
        default_factory=lambda: {
            "app_id": 10,
            "installation_id": 20,
            "account_id": 30,
            "private_key": {"env": "FYRR_TEST_GITHUB_KEY"},
        }
    )
