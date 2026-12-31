from dataclasses import dataclass, field

from fake_http import BaseIndex

from fyrr_connectors.jira.config import Scope, Settings
from fyrr_connectors.jira.connector import Jira


@dataclass
class Index(BaseIndex):
    _provider = Jira
    _settings_cls = Settings
    _scope_cls = Scope
    _source_id = "jira"

    settings: dict = field(
        default_factory=lambda: {
            "site_url": "https://synthetic.atlassian.net",
            "cloud_id": "11111111-1111-4111-8111-111111111111",
            "api_token": {"env": "FYRR_TEST_JIRA_TOKEN"},
        }
    )
    scope: dict = field(default_factory=lambda: {"projects": [1]})
    refused: set[str] = field(default_factory=set)

    def _apply_change(self, change):
        key = change["root_id"]
        if change["op"] == "delete" or (key in self.refused and "!" in change["source_revision"]):
            self.revisions.pop(key, None)
            self.published.pop(key, None)
        elif key not in self.refused and not any(
            section["text"] == "\0" for section in change["sections"]
        ):
            self.revisions[key] = change["source_revision"].replace("!", ":", 1)
            self.published[key] = change
