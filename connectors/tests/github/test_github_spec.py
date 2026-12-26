"""GitHub's published response fields on the fake shared with live_simulated/github.py."""

import json
import re
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import requests
from fake_http import check_source
from github_kit import Index
from jsonschema import Draft7Validator, FormatChecker, ValidationError

from fyrr_connectors import testkit
from fyrr_connectors.github.client import API_VERSION, ApiError


def closed_schema(obj):
    # OpenAPI 3.0 nullable, plus closed objects so fixture typos cannot pass unnoticed.
    if obj.get("type") == "object":
        obj["additionalProperties"] = False
    if obj.get("nullable"):
        obj["type"] = [obj["type"], "null"]
    return obj


SPEC = json.loads(
    (Path(__file__).parents[1] / "specs/github/responses.json").read_text(),
    object_hook=closed_schema,
)
SCHEMAS = SPEC["components"]["schemas"]
ROUTES = {
    re.compile(re.sub(r"\{\w+\}", "[^/]+", path)): name for path, name in SPEC["responses"].items()
}
FORMATS = FormatChecker()


@FORMATS.checks("date-time", raises=ValueError)
def timestamp(value):
    if not isinstance(value, str):
        return True
    if not re.fullmatch(
        r"\d{4}-\d\d-\d\d[Tt](?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:\.\d+)?"
        r"(?:[Zz]|[+-](?:[01]\d|2[0-3]):[0-5]\d)",
        value,
        re.ASCII,
    ):
        return False
    return datetime.fromisoformat(value.upper()).tzinfo is not None


@FORMATS.checks("uri", raises=ValueError)
def uri(value):
    if not isinstance(value, str):
        return True
    url = urlsplit(value)
    return url.scheme in ("https", "http") and bool(url.hostname) and not re.search(r"\s", value)


VALIDATOR = Draft7Validator(SPEC, format_checker=FORMATS)


def response_schema(method, path, status):
    if status >= 400:
        return "basic-error"
    if re.fullmatch(r"/repositories/[0-9]+", path):
        return "full-repository"
    return next(v for route, v in ROUTES.items() if route.fullmatch(f"{method} {path}"))


def validate(name, body):
    schema = SCHEMAS[name.removesuffix("[]")]
    if name.endswith("[]"):
        schema = {"type": "array", "items": schema}
    VALIDATOR.evolve(schema=schema).validate(body)


def fields(schema, path=()):
    if ref := schema.get("$ref"):
        schema = SPEC
        for key in ref.split("/")[1:]:
            schema = schema[key]
    if schema.get("nullable"):
        yield path, True
    for variant in schema.get("oneOf", []):
        yield from fields(variant, path)
    if "items" in schema:
        yield from fields(schema["items"], (*path, 0))
    for key, child in schema.get("properties", {}).items():
        if key not in schema.get("required", []):
            yield (*path, key), False
        yield from fields(child, (*path, key))


GRANT_ERRORS = {
    ("installation", ("account",)): "installation_mismatch",
    ("installation-token", ("permissions",)): "token_permissions_invalid",
    ("full-repository", ("visibility",)): "repository_invalid",
    ("collaborator", ("permissions",)): "permissions_incomplete",
}


def check(github, target, field):
    index = Index(github, mode="sync")
    github.repos[1]["has_issues"] = target != "pull-request-simple"
    if target == "pull-request-simple":
        index.scope = {"repositories": [{"pattern": "*"}]}
    if field[0] == "permissions" and len(field) == 2:
        # The App and its token must both prove each requested scope.
        assert check_source("github", index.settings, index.scope, "sync") == {
            "t": "failed",
            "cause": "permission_missing",
            "permission": field[-1],
        }
    elif target == "inventory":
        # The source check only has the inventory to establish visibility.
        assert (
            check_source("github", index.settings, index.scope, "sync")["code"]
            == "github_repository_invalid"
        )
    elif (target, field) in GRANT_ERRORS:
        # A partial permission read must stop before the first grant.
        with pytest.raises(ValueError, match=GRANT_ERRORS[target, field]):
            next(index.run("permissions"))
    elif target == "basic-error":
        # Even without a message a refused inventory is not an empty installation.
        github.fail("/installation/repositories", 404)
        with pytest.raises(ApiError, match="github_http_404"):
            index.sync()
    elif field == ("submitted_at",):
        # A supposedly published review without submission evidence might be private.
        with pytest.raises(ValueError, match="github_review_invalid"):
            index.sync()
    else:
        index.sync()
        docs = {d["metadata"]["source_type"]: d for d in index.published.values()}
        file = docs["github-file"]
        assert "Přehled" in file["sections"][0]["text"]
        if target == "commit":
            key = "author" if field[1] == "author" else "updated_at"
            assert key not in file["metadata"]
        if target != "pull-request-simple":
            issue = index.published["github:repo:1:issue:101:1"]
            labels = ["bug"] if field == ("labels", 0, "name") else ["Úkol", "bug"]
            assert issue["metadata"]["labels"] == labels
            opening, reply = issue["sections"]
            assert ("東京" in opening["text"]) == ((target, field) != ("issue", ("body",)))
            assert ("Reply" in reply["text"]) == ((target, field) != ("issue-comment", ("body",)))
        if field == ("pull_request",):
            assert "github:repo:1:issue:2002:2" in index.published
        else:
            sections = docs["github-pr"]["sections"]
            assert "Review" in sections[1]["text"]
            assert (len(sections) == 3) == (field != ("pull_request_review_id",))


def test_optional_fields(github, monkeypatch, subtests):
    assert API_VERSION in SPEC["source"]
    for invalid in (
        {"extra": True},
        {"date": "2026-01-01 12:00:00Z"},
        {"date": "2026-02-30T12:00:00Z"},
        {"date": "2026-01-01T24:00:00Z"},
        {"date": "2026-01-01T12:00:00+12:60"},
    ):
        with pytest.raises(ValidationError):
            validate("commit", {"sha": "a" * 40, "commit": {"author": None, "committer": invalid}})
    github.topic(body="東京", labels=[{"name": "Úkol"}, "bug"])
    github.comment(body="Reply")
    github.topic(kind="pr", number=2, merged_at=github.stamp())
    github.comment(kind="pr", number=2, state="APPROVED", body="Review")
    github.comment(kind="pr", number=2, review_id=1, original_line=2, body="Inline")
    github.branch(1, {"A file.md": "Přehled"})
    github.collaborator(1, 41)
    github.mergeable, github.pushed_at = True, github.stamp()
    handle = github.handle
    seen = set()

    def checked(method, path, params, headers):
        status, body, result = handle(method, path, params, headers)
        name = response_schema(method, path, status)
        seen.add(name)
        if name.removesuffix("[]") == target:
            # Exercise the marker on an actual PR, other issue fields on the ordinary issue.
            for item in body if isinstance(body, list) else [body]:
                if target == "issue" and ("pull_request" in item) != (field == ("pull_request",)):
                    continue
                for key in field[:-1]:
                    item = item[key]
                assert field[-1] in item
                if null:
                    item[field[-1]] = None
                else:
                    del item[field[-1]]
                changed.append(name)
        validate(name, body)
        return status, body, result

    monkeypatch.setattr(github, "handle", checked)
    target = None
    index = Index(github, mode="sync")
    assert next(index.run("permissions")).container_grants[0].readers == ("usr:github.com:41",)
    assert len(index.sync()) == 3
    assert index.sync() == {}
    index.scope = {"repositories": [{"pattern": "*", "branch": "other"}]}
    assert index.listing()
    for target in sorted(
        {n.removesuffix("[]") for n in SPEC["responses"].values()} | {"basic-error"}
    ):
        for field, null in fields(SCHEMAS[target]):
            with subtests.test(schema=target, field=field, null=null):
                changed = []
                check(github, target, field)
                assert changed
    assert seen == set(SPEC["responses"].values()) | {"basic-error"}


def test_simulated_answers(monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[3] / "scripts"))
    from live_simulated import github

    send = requests.Session.send

    def checked(session, request, **kwargs):
        response = send(session, request, **kwargs)
        path = request.path_url.partition("?")[0]
        validate(response_schema(request.method, path, response.status_code), response.json())
        return response

    monkeypatch.setattr(requests.Session, "send", checked)
    with github.fixture(tmp_path, "東京") as (settings, scope, env, alice, revoke, restore):
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        options = dict(settings=settings, scope=scope, permissions="sync")
        result = testkit.run_sync("github", "content", **options)
        assert sum(len(batch["body"]["changes"]) for batch in result.documents) == 2
        for change in (None, revoke, restore):
            if change:
                change()
            result = testkit.run_sync("github", "permissions", **options)
            grant = result.documents[0]["body"]["container_grants"][0]
            assert (alice in grant["readers"]) == (change is not revoke)
