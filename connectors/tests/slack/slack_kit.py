"""Writer-style publication/pending revisions and batch acknowledgments."""

from dataclasses import dataclass, field

from fake_http import BaseIndex

from fyrr_connectors.slack.config import Scope, Settings
from fyrr_connectors.slack.connector import Slack


@dataclass
class Index(BaseIndex):
    _provider = Slack
    _settings_cls = Settings
    _scope_cls = Scope
    _source_id = "slack"

    settings: dict = field(
        default_factory=lambda: {"token": {"env": "FYRR_TEST_SLACK_TOKEN"}, "workspace_id": "T001"}
    )
    scope: dict = field(default_factory=lambda: {"include": ["*"]})
    refused: set[str] = field(default_factory=set)

    def _apply_change(self, change):
        key = change["root_id"]
        if change["op"] == "delete":
            self.revisions.pop(key, None)
            self.published.pop(key, None)
        elif not any(
            "\0" in section["text"] or section["text"] in self.refused
            for section in change["sections"]
        ):
            self.revisions[key] = change["source_revision"].removeprefix("retire:")
            self.published[key] = change
        elif change["source_revision"].startswith("retire:"):
            self.revisions.pop(key, None)
            self.published.pop(key, None)
