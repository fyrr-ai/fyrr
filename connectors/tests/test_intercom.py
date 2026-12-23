"""Intercom Help Center scope and visibility through installed HTTP and Arrow."""

from dataclasses import asdict
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError


@pytest.fixture
def intercom(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_INTERCOM", "token")
    collection = {
        "id": "42",
        "workspace_id": "fyrr",
        "type": "collection",
        "url": "https://help.example.org/collections/42",
    }
    article = {
        "id": "7",
        "workspace_id": "fyrr",
        "type": "article",
        "parent_ids": [42],
        "state": "published",
        "help_center_audience": "everyone",
        "audience_ids": [],
        "has_unpublished_changes": False,
        "default_locale": "cs",
        "translated_content": {
            "cs": {"state": "published"},
            "en": {"state": "draft", "body": "draft translation"},
            "de": {"help_center_audience": "restricted", "body": "restricted translation"},
        },
        "title": "Přehled",
        "description": "Summary",
        "body": "<p>修正 &amp; 🦊</p>",
        "url": "https://help.example.org/articles/7",
        "updated_at": 1772344800,
    }
    excluded: list[dict] = [
        {"state": "draft"},
        {"help_center_audience": "restricted"},
        {"audience_ids": [123]},
        {"has_unpublished_changes": True},
        {"parent_ids": []},
        {"audience_ids": None},
        {"has_unpublished_changes": 0},
        {"translated_content": {"cs": {"state": "draft"}}},
        {"translated_content": {"cs": {"body": "another revision"}}},
        {"translated_content": {"cs": {"help_center_audience": "restricted"}}},
        {
            "help_center_audience": "restricted",
            "translated_content": {"cs": {"help_center_audience": "everyone"}},
        },
    ]
    rows = [{**article, "id": str(100 + i), **excluded[i % len(excluded)]} for i in range(50)]
    rows[0] = {**article, "id": "100"}
    del rows[0]["parent_ids"]
    pages = {"type": "pages", "page": 1, "per_page": 50, "total_pages": 2}
    first = {"type": "list", "pages": pages, "total_count": 51, "data": rows}
    last = {**first, "pages": {**pages, "page": 2}, "data": [article]}

    pages["next"] = "https://api.intercom.io/articles?page=2&per_page=50"

    class Handler(JsonHandler):
        def do_GET(self):
            if (
                self.headers.get("Authorization") != "Bearer token"
                or self.headers.get("Intercom-Version") != "2.19"
            ):
                return self.send_json(400, {})
            if self.path == "/help_center/collections/42":
                return self.send_json(200, collection)
            url = urlsplit(self.path)
            for page, response in enumerate((first, last), 1):
                if url.path == "/articles" and parse_qs(url.query) == {
                    "page": [str(page)],
                    "per_page": ["50"],
                }:
                    return self.send_json(200, response)
            self.send_json(400, {})

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "api_token": {"env": "FYRR_TEST_INTERCOM"}}
        scope = {"workspace_id": "fyrr", "collection_id": 42}

        def sync(kind):
            return testkit.run_sync(
                "intercom", kind, settings=settings, scope=scope, readers=["grp:team"]
            )

        yield (
            sync,
            dict(
                collection=collection,
                article=article,
                last=last,
                pages=pages,
                tail=last["pages"],
                settings=settings,
                scope=scope,
            ),
        )


def test_only_public_articles(intercom):
    sync, data = intercom
    [article] = sync("content").documents[0]["body"]["changes"]
    assert article["root_id"] == "intercom:fyrr:article:7"
    assert article["metadata"]["source_uri"] == "https://help.example.org/articles/7"
    assert article["sections"][0]["text"] == "Přehled\n\nSummary\n\n修正 & 🦊"
    assert article["readers"] == ["grp:team"]
    data["article"].update(description=None, body=None)
    [article] = sync("content").documents[0]["body"]["changes"]
    assert article["sections"][0]["text"] == "Přehled"
    data["article"]["help_center_audience"] = "all_users"
    result = sync("reconcile").documents[-1]["body"]
    assert result["complete"] and result["root_ids"] == []


@pytest.mark.parametrize(
    ("target", "change", "reason"),
    [
        ("collection", {"workspace_id": "other"}, "collection"),
        ("article", {"workspace_id": "other"}, "identity"),
        ("article", {"id": "100"}, "identity"),
        ("article", {"url": "https://other.example.org/articles/7"}, "article"),
        ("pages", {"total_pages": 1}, "pagination"),
        ("last", {"total_count": 52}, "pagination"),
        ("last", {"data": []}, "pagination"),
        ("last", {"partial": True}, "pagination"),
        ("pages", {"next": None}, "pagination"),
        ("pages", {"next": "https://api.intercom.io/articles?page=1"}, "pagination"),
        ("tail", {"next": "unexpected"}, "pagination"),
        ("article", {"parent_ids": [True]}, "parents"),
        ("article", {"parent_ids": None}, "parents"),
        ("article", {"errors": [{}]}, "identity"),
    ],
)
def test_invalid_help_center_scan(intercom, target, change, reason):
    sync, data = intercom
    data[target].update(change)
    with pytest.raises(ValueError, match=f"intercom_{reason}"):
        sync("reconcile")


def test_public_revision_grants(intercom):
    _, data = intercom
    settings = data["settings"]
    settings["profiles"] = [{"user_id": "bob"}, {"user_id": "alice"}]

    def scan(known):
        source = {
            "source_id": "help",
            "provider": "intercom",
            "permissions": "sync",
            "settings": settings,
            "scope": data["scope"],
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }
        chunks = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )

    [row] = next(scan({}).content(None)).changes.to_pylist()
    assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
    known = {row["root_id"]: row["source_revision"]}

    def check(*users):
        [grant] = next(scan(known).permissions(None)).documents
        assert grant.readers == tuple(f"usr:profile:help:{user}" for user in users)
        assert grant.permission_revision.startswith(
            f"fyrr:proof:v1:{row['source_revision']}:"
        ) == bool(users)
        members = next(scan(known).members(None)).users
        assert [member.id for member in members] == [f"profile:help:{user}" for user in users]

    check("alice", "bob")
    data["collection"]["help_center_audience"] = "restricted"
    check()
    del data["collection"]["help_center_audience"]
    settings["profiles"].pop(0)
    check("alice")
    default = data["article"]["translated_content"]["cs"]
    default["audience_ids"] = [12]
    check()
    default.clear()
    check("alice")
    data["article"]["body"] = "edited"
    check()
    data["article"]["body"] = "<p>修正 &amp; 🦊</p>"
    data["last"]["data"] = []
    with pytest.raises(ValueError, match="intercom_pagination_invalid"):
        next(scan(known).permissions(None))
    settings["profiles"] = []
    check()
    settings["profiles"] = [{"user_id": "a"}] * 2
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan(known)
    settings["profiles"] = [{"user_id": "a", "api_token": {"env": "FYRR_TEST_INTERCOM"}}]
    with pytest.raises(ConfigError):
        scan(known)
