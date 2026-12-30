"""Anonymous Help Center and an administrator's incremental ticket export.

https://developer.zendesk.com/api-reference/help_center/help-center-api/articles/#list-articles-in-section-by-locale
https://developer.zendesk.com/api-reference/ticketing/ticket-management/incremental_exports/
"""

import os
from contextlib import contextmanager
from dataclasses import asdict
from unittest.mock import patch

from fake_http import check_source

from fyrr_connectors import runtime, testkit

from ._provider import INDEXER, provider

SECTION, ARTICLE = 360004785313, 360012846291
PATH = f"/api/v2/help_center/en-us/sections/{SECTION}/articles.json"


@contextmanager
def fixture(work, marker):
    _check_export()
    site = "https://example.zendesk.com"
    article = {
        "id": ARTICLE,
        "url": f"{site}/api/v2/help_center/en-us/articles/{ARTICLE}.json",
        "html_url": f"{site}/hc/en-us/articles/{ARTICLE}-Notes",
        "author_id": 361284509174,
        "comments_disabled": False,
        "draft": False,
        "promoted": False,
        "position": 0,
        "vote_sum": 0,
        "vote_count": 0,
        "section_id": SECTION,
        "created_at": "2026-03-01T09:00:00Z",
        "updated_at": "2026-03-01T10:00:00Z",
        "edited_at": "2026-03-01T10:00:00Z",
        "title": "Notes",
        "source_locale": "en-us",
        "locale": "en-us",
        "outdated": False,
        "outdated_locales": [],
        "user_segment_id": None,
        "user_segment_ids": [],
        "permission_group_id": 1574283,
        "content_tag_ids": [],
        "label_names": [],
        "body": f"<p>{marker}</p>",
    }

    def answer(request):
        if (request.method, request.path) != ("GET", PATH):
            return 404, {}
        if request.query != {"page[size]": "100"}:
            return 400, {}
        # The list has only the articles that the visitor can view.
        articles = [article] if request.allowed else []
        cursor = "WzBd" if articles else None
        link = f"{site}{PATH}?page%5Bafter%5D={cursor}&page%5Bsize%5D=100" if articles else None
        return 200, {
            "articles": articles,
            "meta": {"has_more": False, "after_cursor": cursor, "before_cursor": cursor},
            "links": {"next": link, "prev": link and link.replace("after", "before")},
        }

    with provider(answer, anonymous=True) as service:
        settings = {"api_endpoint": service.endpoint}
        scope = {"locale": "en-us", "section_ids": [SECTION]}
        yield settings, scope, {}, "usr:public:live", service.revoke, service.restore


class Tickets:
    """Refuse the second export page once, then idle before a deletion and a private reply."""

    def __init__(self):
        self.calls = []
        self.refuse = True
        self.changed = False

    def __call__(self, request):
        if request.user != INDEXER or request.method != "GET":
            return 401, {}
        self.calls.append((request.path, request.query))
        if request.path == "/api/v2/incremental/tickets/cursor":
            opened = {"id": 42, "status": "open", "subject": "Access", "is_public": True}
            closed = dict(opened, id=43, status="closed")
            if request.query == {"start_time": "0", "support_type_scope": "all"}:
                return 200, {"tickets": [opened], "after_cursor": "a+/", "end_of_stream": False}
            if request.query == {"cursor": "a+/", "support_type_scope": "all"}:
                if self.refuse:
                    self.refuse = False
                    return 403, {"error": "Forbidden"}
                tickets = [closed, dict(closed, id=44, archived=True)]
                return 200, {"tickets": tickets, "after_cursor": "b", "end_of_stream": True}
            if request.query == {"cursor": "b", "support_type_scope": "all"}:
                tickets = [opened, {"id": 44, "status": "deleted"}] if self.changed else []
                after = "c" if self.changed else "b"
                return 200, {"tickets": tickets, "after_cursor": after, "end_of_stream": True}
        for identity in (42, 43, 44):
            if request.path == f"/api/v2/tickets/{identity}/comments" and request.query == {
                "page[size]": "100"
            }:
                comments = [
                    {"id": 1, "public": True, "plain_body": f"Question{identity}"},
                    {"id": 2, "public": False, "plain_body": "Internal"},
                    {
                        "id": 3,
                        "public": not self.changed,
                        "plain_body": f"Reply{identity}",
                        "attachments": [{"file_name": "Confidential"}],
                    },
                ]
                return 200, {"comments": comments, "meta": {"has_more": False}}
        return 400, {}


def _check_export():
    tickets = Tickets()
    with provider(tickets) as service, patch.dict(os.environ, service.env):
        source = {
            "settings": {"api_endpoint": service.endpoint, "access_token": {"env": INDEXER}},
            "scope": {"tickets": ["*"]},
            "permissions": "fixed",
            "readers": ["grp:support"],
        }
        refused = check_source("zendesk", source["settings"], source["scope"], "sync")
        assert refused["code"] == "source_config_invalid" and not tickets.calls
        connector = runtime.open_connector(
            dict(
                source, provider="zendesk", source_id="desk", limits=asdict(testkit.DEFAULT_LIMITS)
            )
        )
        stream = connector.content(None)
        first = next(stream)
        try:
            next(stream)
        except ValueError as error:
            assert error.args == ("http_failure",) and error.status == 403
        else:
            raise AssertionError("ignored export refusal")

        tickets.calls.clear()
        resumed = testkit.run_sync("zendesk", "content", cursor=first.cursor, **source)
        assert tickets.calls[0][1] == {"cursor": "a+/", "support_type_scope": "all"}
        rows = first.changes.to_pylist() + resumed.record_batches[0].to_pylist()
        assert [row["root_id"] for row in rows] == [f"zendesk:ticket:{i}" for i in (42, 43, 44)]
        for i, row in enumerate(rows, 42):
            assert [s["text"] for s in row["sections"]] == ["Access", f"Question{i}", f"Reply{i}"]
        tickets.calls.clear()
        idle = testkit.run_sync("zendesk", "content", cursor=resumed.cursor, **source)
        assert tickets.calls == [
            ("/api/v2/incremental/tickets/cursor", {"cursor": "b", "support_type_scope": "all"})
        ]
        tickets.changed = True
        delta = testkit.run_sync("zendesk", "content", cursor=idle.cursor, **source)
        changed, deleted = delta.record_batches[0].to_pylist()
        assert [s["text"] for s in changed["sections"]] == ["Access", "Question42"]
        assert (deleted["op"], deleted["root_id"]) == ("delete", "zendesk:ticket:44")
