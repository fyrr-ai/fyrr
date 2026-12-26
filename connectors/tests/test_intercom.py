"""Intercom Help Center scope and visibility through installed HTTP and Arrow."""

import json
import sys
from copy import deepcopy
from dataclasses import asdict
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from fake_http import JsonHandler, Serving
from jsonschema import Draft7Validator, FormatChecker, ValidationError, validators

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError


def _help_center():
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
            "cs": {"state": "published", "audience_ids": [], "has_unpublished_changes": False},
            "en": {"state": "draft", "body": "draft translation"},
            "de": {"audience_ids": [12], "body": "restricted translation"},
        },
        "title": "Přehled",
        "description": "Summary",
        "body": "<p>修正 &amp; 🦊</p>",
        "url": "https://help.example.org/articles/7",
        "updated_at": 1772344800,
    }
    default = article["translated_content"]["cs"]
    excluded: list[dict] = [
        {"state": "draft"},
        {"help_center_audience": "restricted"},
        {"audience_ids": [123]},
        {"has_unpublished_changes": True},
        {"parent_ids": []},
        {"audience_ids": None},
        {"translated_content": {"cs": {**default, "state": "draft"}}},
        {"translated_content": {"cs": {**default, "body": "another revision"}}},
        {"translated_content": {"cs": {**default, "audience_ids": [12]}}},
    ]
    rows = [{**article, "id": str(100 + i), **excluded[i % len(excluded)]} for i in range(50)]
    rows[0] = {**article, "id": "100"}
    del rows[0]["parent_ids"]
    pages = {"type": "pages", "page": 1, "per_page": 50, "total_pages": 2}
    first = {"type": "list", "pages": pages, "total_count": 51, "data": rows}
    article = deepcopy(article)
    last = {**first, "pages": {**pages, "page": 2}, "data": [article]}

    pages["next"] = "https://api.intercom.io/articles?page=2&per_page=50"

    paths = []
    error = {
        "type": "error.list",
        "request_id": "01234567-89ab-cdef-0123-456789abcdef",
        "errors": [{"code": "bad_request", "message": "Bad request", "data": {}}],
    }
    data = dict(
        collection=collection,
        article=article,
        first=first,
        last=last,
        pages=pages,
        tail=last["pages"],
        error=error,
    )

    class Handler(JsonHandler):
        def do_POST(self):
            assert self.path == "/fake/request_log"
            self.send_json(200, {"result": paths})

        def do_GET(self):
            paths.append(self.path)
            if (
                self.headers.get("Authorization") != "Bearer token"
                or self.headers.get("Intercom-Version") != "2.19"
            ):
                return self.send_json(400, error)
            if self.path == "/help_center/collections/42":
                return self.send_json(200, collection)
            if data.get("fail"):
                return self.send_json(400, error)
            url = urlsplit(self.path)
            for page, response in enumerate((first, last), 1):
                if url.path == "/articles" and parse_qs(url.query) == {
                    "page": [str(page)],
                    "per_page": ["50"],
                }:
                    return self.send_json(200, response)
            self.send_json(400, error)

    return Serving(Handler), data


@pytest.fixture
def intercom(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_INTERCOM", "token")
    server, data = _help_center()
    with server:
        settings = {"api_endpoint": server.endpoint, "api_token": {"env": "FYRR_TEST_INTERCOM"}}
        scope = {"workspace_id": "fyrr", "collection_id": 42}

        def sync(kind):
            return testkit.run_sync(
                "intercom", kind, settings=settings, scope=scope, readers=["grp:team"]
            )

        data.update(settings=settings, scope=scope)
        yield sync, data


SPEC = json.loads((Path(__file__).parent / "specs/intercom/articles.json").read_text())
SCHEMAS = SPEC["components"]["schemas"]
FORMATS = FormatChecker()


@FORMATS.checks("date-time")
def timestamp(value):
    # Intercom 2.19 declares every date-time here as integer Unix seconds.
    return type(value) is int


@FORMATS.checks("uri", raises=ValueError)
def uri(value):
    if not isinstance(value, str):
        return True
    url = urlsplit(value)
    return url.scheme == "https" and bool(url.hostname) and not any(c.isspace() for c in value)


def strict(schema):
    # Translate OpenAPI 3.0 nullable (including enums and references) to Draft 7.
    result = dict(schema)
    if "properties" in schema:
        result.update(type="object", additionalProperties=False)
        result["properties"] = {key: strict(field) for key, field in schema["properties"].items()}
    if "items" in schema:
        result["items"] = strict(schema["items"])
    if schema.get("nullable"):
        return {"anyOf": [result, {"type": "null"}]}
    return result


StrictValidator = validators.extend(
    Draft7Validator,
    type_checker=Draft7Validator.TYPE_CHECKER.redefine(
        "integer", lambda _, value: type(value) is int
    ),
)
VALIDATOR = StrictValidator(
    {"components": {"schemas": {k: strict(v) for k, v in SCHEMAS.items()}}},
    format_checker=FORMATS,
)


def validate(name, answer):
    VALIDATOR.evolve(schema={"$ref": f"#/components/schemas/{name}"}).validate(answer)


def variants(name, obj):
    schema = (
        SCHEMAS["error"]["properties"]["errors"]["items"] if name == "detail" else SCHEMAS[name]
    )
    assert obj.keys() == schema["properties"].keys()
    for key, field in schema["properties"].items():
        if key not in schema.get("required", []):
            yield key, False
        if field.get("nullable") or (
            "$ref" in field and SCHEMAS[field["$ref"].split("/")[-1]].get("nullable")
        ):
            yield key, True


def test_optional_fields(intercom, subtests, monkeypatch):
    sync, data = intercom
    collection, article = data["collection"], data["article"]
    group = {"type": "group_content", "name": "Návody", "description": "Help"}
    collection.update(
        name="Guides",
        description="Help",
        created_at=1,
        updated_at=2,
        icon="bookmark",
        order=0,
        default_locale="cs",
        parent_id="5",
        help_center_id=6,
        translated_content={"type": "group_translated_content", "cs": group, "de": {}, "en": {}},
    )
    reference = {"type": "admin", "id": "1"}
    tag = dict(type="tag", id="2", name="FAQ", archived=False, applied_at=1, applied_by=reference)
    article.update(
        content_id="11",
        body_markdown="修正",
        author_id=1,
        created_at=1,
        draft_updated_at=2,
        ai_chatbot_availability=True,
        ai_copilot_availability=True,
        ai_sales_agent_availability=True,
        created_by_id=1,
        updated_by_id=2,
        exclude_from_article_suggestions=False,
        scheduled_publish_at=3,
        scheduled_unpublish_at=4,
        folder_id=5,
        tags={"type": "tag.list", "tags": [tag]},
    )
    translations = article["translated_content"]
    translations["type"] = "article_translated_content"
    translations["cs"].update(
        {k: article[k] for k in SCHEMAS["article_content"]["properties"]}, type="article_content"
    )
    data["tail"]["prev"] = "https://api.intercom.io/articles?page=1&per_page=50"
    error = data["error"]
    detail = error["errors"][0]

    objects = (
        ("collection", collection),
        ("group_translated_content", collection["translated_content"]),
        ("group_content", group),
        ("article_list", data["first"]),
        ("pages_link", data["pages"]),
        ("article_list_item", article),
        ("article_translated_content", translations),
        ("article_content", translations["cs"]),
        ("tags", article["tags"]),
        ("tag", tag),
        ("reference", reference),
        ("error", error),
        ("detail", detail),
    )

    # An unverified source or missing result list cannot establish deletion.
    failures = {
        ("collection", "id"): "collection",
        ("collection", "workspace_id"): "collection",
        ("collection", "url"): "url",
        ("article_list", "data"): "pagination",
        ("article_list_item", "id"): "identity",
        ("article_list_item", "workspace_id"): "identity",
    }
    visibility = {"state", "audience_ids", "has_unpublished_changes"}
    excluded = {
        "article_list_item": visibility | {"parent_ids", "help_center_audience", "default_locale"},
        "article_content": visibility,
        "article_translated_content": {"cs"},
    }
    texts = {
        "title": "Article\n\nSummary\n\n修正 & 🦊",
        "description": "Přehled\n\n修正 & 🦊",
        "body": "Přehled\n\nSummary",
        "url": "\0",
    }
    for name, obj in objects:
        fields = obj | data["tail"] if name == "pages_link" else obj
        for key, null in variants(name, fields):
            with subtests.test(schema=name, field=key, null=null), monkeypatch.context() as patch:
                target = data["tail"] if key == "prev" else obj
                if null:
                    patch.setitem(target, key, None)
                else:
                    patch.delitem(target, key)
                if name in ("error", "detail"):
                    validate("error", error)
                    patch.setitem(data, "fail", True)
                    # No HTTP error can prove a complete listing.
                    with pytest.raises(ValueError, match="http_failure"):
                        sync("reconcile")
                    continue
                validate("collection", collection)
                if name in ("article_list", "pages_link"):
                    validate("article_list", data["first"])
                validate("article_list", data["last"])
                if reason := failures.get((name, key)):
                    with pytest.raises(ValueError, match=f"intercom_{reason}"):
                        sync("reconcile")
                    continue
                changes = [r for b in sync("content").documents for r in b["body"]["changes"]]
                if key in excluded.get(name, set()):
                    assert not changes
                    continue
                [row] = changes
                expected = "Přehled\n\nSummary\n\n修正 & 🦊"
                if name == "article_list_item":
                    expected = texts.get(key, expected)
                assert row["sections"] == [{"text": expected}]
                assert row["metadata"].get("updated_at") == (
                    "2026-03-01T06:00:00Z" if "updated_at" in article else None
                )


def test_simulated_answers(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "scripts"))
    from live_simulated import intercom

    with intercom.fixture(tmp_path, "東京") as (settings, scope, env, _, revoke, restore):
        headers = {"Authorization": f"Bearer {env[intercom.INDEXER]}", "Intercom-Version": "2.19"}

        def check(path, name, status=200):
            response = requests.get(
                settings["api_endpoint"] + path, headers=headers if status != 401 else {}, timeout=5
            )
            assert response.status_code == status
            validate(name, response.json())
            return response.json()

        path = f"/help_center/collections/{scope['collection_id']}"
        check(path, "collection")
        check(path, "error", 401)
        check("/help_center/collections/1", "error", 404)
        for action, audience in ((None, "everyone"), (revoke, "restricted"), (restore, "everyone")):
            if action:
                action()
            page = check("/articles?page=1&per_page=50", "article_list")
            assert page["data"][0]["help_center_audience"] == audience
        with pytest.raises(ValidationError):
            validate("article_list", {**page, "total_count": 1.0})


def test_only_public_articles(intercom):
    sync, data = intercom
    validate("collection", data["collection"])
    validate("article_list", data["first"])
    validate("article_list", data["last"])
    validate("error", data["error"])
    [article] = sync("content").documents[0]["body"]["changes"]
    assert article["root_id"] == "intercom:fyrr:article:7"
    assert article["metadata"]["source_uri"] == "https://help.example.org/articles/7"
    assert article["sections"][0]["text"] == "Přehled\n\nSummary\n\n修正 & 🦊"
    assert article["readers"] == ["grp:team"]
    data["article"].update(description=None, body=None)
    [article] = sync("content").documents[0]["body"]["changes"]
    assert article["sections"][0]["text"] == "Přehled"
    # Without a total anywhere even the final page could be truncated.
    del data["first"]["total_count"], data["last"]["total_count"]
    with pytest.raises(ValueError, match="intercom_pagination_invalid"):
        sync("reconcile")
    data["first"]["total_count"] = 51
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
        ("pages", {"total_pages": 3}, "pagination"),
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
    default["audience_ids"] = []
    default["help_center_audience"] = "restricted"
    check()
    default.clear()
    check()
    default.update(state="published", audience_ids=[], has_unpublished_changes=False)
    check("alice")
    data["article"]["has_unpublished_changes"] = 0
    check()
    data["article"]["has_unpublished_changes"] = False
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


if __name__ == "__main__":
    server, _ = _help_center()
    with server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
