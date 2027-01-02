"""Gitea and Forgejo REST through the installed providers, OpenAPI specs and Arrow."""

from __future__ import annotations

import base64
import hashlib
import json
import re
from contextlib import contextmanager
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving
from jsonschema import Draft7Validator, FormatChecker

from fyrr_connectors import runtime, testkit
from fyrr_connectors.config import ConfigError

SCOPE = {"owner": "acme", "repository": "docs"}
PROVIDERS = ("gitea", "forgejo")
FORMATS = FormatChecker()


def _closed_schema(obj: dict) -> dict:
    if obj.get("type") == "object" and "additionalProperties" not in obj:
        obj["additionalProperties"] = False
    if obj.get("nullable"):
        obj["type"] = [obj["type"], "null"]
    return obj


@FORMATS.checks("date-time", raises=ValueError)
def _check_timestamp(value: object) -> bool:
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
def _check_uri(value: object) -> bool:
    if not isinstance(value, str):
        return True
    parsed = urlsplit(value)
    return (
        parsed.scheme in ("http", "https") and bool(parsed.hostname) and not re.search(r"\s", value)
    )


def _load_validator(provider: str):
    spec = json.loads(
        (Path(__file__).parent / f"specs/{provider}/responses.json").read_text(),
        object_hook=_closed_schema,
    )
    schemas = spec["components"]["schemas"]
    routes = {
        re.compile(re.sub(r"\{\w+\}", "[^/]+", path)): target
        for path, target in spec["responses"].items()
    }
    validator = Draft7Validator(spec, format_checker=FORMATS)

    def validate(path: str, status: int, body: object) -> None:
        if status >= 400:
            name = "basic-error"
        else:
            name = next(v for route, v in routes.items() if route.fullmatch(f"GET {path}"))
        schema = schemas[name.removesuffix("[]")]
        if name.endswith("[]"):
            schema = {"type": "array", "items": schema}
        validator.evolve(schema=schema).validate(body)

    return validate, spec, schemas


def _blob_sha(data: bytes, algorithm: str = "sha1") -> str:
    digest = hashlib.new(algorithm, usedforsecurity=False)
    digest.update(f"blob {len(data)}\0".encode())
    digest.update(data)
    return digest.hexdigest()


@contextmanager
def forge_fixture(provider: str, *, flavor: str | None = None):
    flavor = flavor or provider
    validator, _, _ = _load_validator(provider)
    calls: list[tuple[str, dict[str, list[str]]]] = []
    routes: dict[tuple[str, tuple[tuple[str, str], ...]], object] = {}

    class Handler(JsonHandler):
        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            calls.append((url.path, query))
            if (
                self.headers.get("Authorization") != "token test-token"
                or self.headers.get("Accept") != "application/json"
            ):
                return self.send_json(401, {"message": "unauthorized"})
            key = (url.path, tuple(sorted((k, ",".join(v)) for k, v in query.items())))
            entry = routes.get(key)
            if entry is None:
                return self.send_json(404, {"message": "not found"})
            if callable(entry):
                entry = entry()
            if isinstance(entry, list):
                entry = entry.pop(0)
            status, body, headers = entry
            clean_headers = {
                k: v() if callable(v) else v for k, v in headers.items() if v is not None
            }
            validator(url.path, status, body)
            self.send_json(status, body, clean_headers)

    with Serving(Handler) as server:
        origin = server.endpoint
        base = "/api/v1/repos/acme/docs"
        settings = {"token": {"env": "FYRR_TEST_FORGE"}, "api_endpoint": origin}

        def respond(subpath: str, body, *, params=None, status=200, **headers):
            full = f"{base}/{subpath}".rstrip("/")
            query_key = tuple(sorted((k, str(v)) for k, v in (params or {}).items()))
            routes[(full, query_key)] = (status, body, headers)

        def queue(subpath: str, items, *, params=None):
            full = f"{base}/{subpath}".rstrip("/")
            query_key = tuple(sorted((k, str(v)) for k, v in (params or {}).items()))
            routes[(full, query_key)] = items

        def issue_params(feed_type: str, page: int = 1) -> dict[str, object]:
            params: dict[str, object] = {
                "limit": 50,
                "page": page,
                "state": "all",
                "type": feed_type,
            }
            if flavor == "forgejo":
                params["sort"] = "oldest"
            return params

        repo = {
            "id": 42,
            "full_name": "acme/docs",
            "html_url": f"{origin}/acme/docs",
            "default_branch": "main",
            "empty": False,
            "has_issues": True,
            "has_pull_requests": True,
            "has_code": True,
            "internal_tracker": {"enable_time_tracker": True},
            "private": True,
            "archived": False,
        }
        issue = {
            "id": 101,
            "number": 1,
            "title": "Čas",
            "body": "修正",
            "state": "open",
            "html_url": f"{origin}/acme/docs/issues/1",
            "updated_at": "2026-03-01T10:00:00Z",
            "comments": 1,
            "user": {"id": 7, "login": "ada", "full_name": "Ada"},
            "pull_request": None,
        }
        pr = {
            "id": 202,
            "number": 2,
            "title": "Fix",
            "body": None,
            "state": "closed",
            "html_url": f"{origin}/acme/docs/pulls/2",
            "updated_at": "2026-03-02T11:00:00+02:00",
            "comments": 1,
            "user": {"id": 8, "login": "dev", "full_name": ""},
            "pull_request": {
                "merged": True,
                "merged_at": "2026-03-02T11:00:00+02:00",
                "draft": False,
                "html_url": f"{origin}/acme/docs/pulls/2",
            },
        }
        comment = {
            "id": 301,
            "body": "Řešení 🦊",
            "created_at": "2026-03-01T12:00:00Z",
            "html_url": f"{origin}/acme/docs/issues/1#issuecomment-301",
            "issue_url": f"{origin}/acme/docs/issues/1",
            "pull_request_url": "",
            "user": {"id": 9, "login": "jiri", "full_name": "Jiří 東京"},
        }
        pr_comment = {
            "id": 302,
            "body": "Ship it",
            "created_at": "2026-03-02T12:00:00Z",
            "html_url": f"{origin}/acme/docs/pulls/2#issuecomment-302",
            "issue_url": "",
            "pull_request_url": f"{origin}/acme/docs/pulls/2",
            "user": None,
        }
        review = {
            "id": 401,
            "body": "Looks good",
            "state": "COMMENT",
            "submitted_at": "2026-03-02T13:00:00Z",
            "html_url": f"{origin}/acme/docs/pulls/2#pullrequestreview-401",
            "pull_request_url": f"{origin}/acme/docs/pulls/2",
            "comments_count": 1,
            "user": {"id": 10, "login": "reviewer"},
        }
        review_comment = {
            "id": 501,
            "body": "Nice rename",
            "created_at": "2026-03-02T13:01:00Z",
            "html_url": f"{origin}/acme/docs/pulls/2/files#comment-501",
            "pull_request_url": f"{origin}/acme/docs/pulls/2",
            "pull_request_review_id": 401,
            "path": "README.md",
            "user": {"id": 10, "login": "reviewer"},
        }

        def add_blob(path: str, text: str, *, mode: str = "100644", algo: str = "sha1"):
            raw = text.encode()
            sha = _blob_sha(raw, algo)
            respond(
                f"git/blobs/{sha}",
                {
                    "sha": sha,
                    "encoding": "base64",
                    "content": base64.b64encode(raw).decode("ascii"),
                    "size": len(raw),
                },
            )
            return {"path": path, "sha": sha, "type": "blob", "mode": mode, "size": len(raw)}

        respond("", repo)
        respond(
            "issues",
            [issue],
            params=issue_params("issues"),
            **{"X-Total-Count": "1"},
        )
        respond(
            "issues",
            [pr],
            params=issue_params("pulls"),
            **{"X-Total-Count": "1"},
        )
        respond("issues/1/comments", [comment], **{"X-Total-Count": "1"})
        respond("issues/2/comments", [pr_comment], **{"X-Total-Count": "1"})
        respond(
            "pulls/2/reviews",
            [review],
            params={"limit": 50, "page": 1},
            **{"X-Total-Count": "1"},
        )
        respond("pulls/2/reviews/401/comments", [review_comment], **{"X-Total-Count": "1"})
        respond("branches/main", {"name": "main", "commit": {"id": "a" * 40}})
        guide = add_blob("docs/guide.md", "# Overview\nText\n## Details\nMore")
        respond(
            f"git/trees/{'a' * 40}",
            {
                "sha": "b" * 40,
                "page": 1,
                "total_count": 1,
                "truncated": False,
                "tree": [guide],
            },
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "1"},
        )

        yield {
            "settings": settings,
            "respond": respond,
            "queue": queue,
            "add_blob": add_blob,
            "issue_params": issue_params,
            "repo": repo,
            "issue": issue,
            "pr": pr,
            "comment": comment,
            "pr_comment": pr_comment,
            "review": review,
            "review_comment": review_comment,
            "guide": guide,
            "calls": calls,
            "origin": origin,
        }


@pytest.fixture
def env_token(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_FORGE", "test-token")


@pytest.mark.parametrize("provider", PROVIDERS)
def test_issues_prs_reviews_and_files(env_token, provider):
    with forge_fixture(provider) as fx:
        result = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "prose": True},
            permissions="fixed",
            readers=["grp:eng"],
        )
        rows = [row for part in result.documents for row in part["body"]["changes"]]
        assert [row["root_id"] for row in rows[:2]] == [
            f"{provider}:repo:42:issue:101",
            f"{provider}:repo:42:pr:202",
        ]
        issue_row, pr_row, file_row = rows
        assert issue_row["metadata"]["source_type"] == f"{provider}-issue"
        assert issue_row["metadata"]["source_uri"] == fx["issue"]["html_url"]
        assert issue_row["metadata"]["project"] == "acme/docs"
        assert issue_row["metadata"]["status"] == "open"
        assert "Jiří 東京 (2026-03-01):" in issue_row["sections"][0]["text"]
        assert fx["comment"]["html_url"] in issue_row["sections"][0]["text"]

        assert pr_row["metadata"]["source_type"] == f"{provider}-pr"
        assert pr_row["metadata"]["status"] == "merged"
        pr_text = pr_row["sections"][0]["text"]
        assert "unknown (2026-03-02):" in pr_text
        assert "reviewer (2026-03-02):" in pr_text
        assert "Nice rename" in pr_text

        assert file_row["metadata"]["source_type"] == f"{provider}-file"
        assert (
            file_row["metadata"]["source_uri"]
            == f"{fx['origin']}/acme/docs/src/branch/main/docs/guide.md"
        )
        assert [s["text"] for s in file_row["sections"]] == [
            "docs/guide.md\n\n# Overview\nText",
            "## Details\nMore",
        ]
        assert all(row["readers"] == ["grp:eng"] for row in rows)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_sync_permissions_refused(env_token, provider):
    with forge_fixture(provider) as fx:
        source = {
            "source_id": "docs",
            "provider": provider,
            "permissions": "sync",
            "settings": fx["settings"],
            "scope": SCOPE,
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }
        connector = runtime.open_connector(source)
        for kind in ("content", "reconcile"):
            with pytest.raises(ValueError, match="fixed_readers_required"):
                next(connector.run(kind, None))


@pytest.mark.parametrize("provider", PROVIDERS)
def test_forgejo_truncated_paginated_tree_and_blob_skip(env_token, provider, monkeypatch):
    with forge_fixture(provider) as fx:
        blobs = [fx["add_blob"](f"docs/p{i}.md", f"# Page {i}") for i in range(1001)]
        sha = "a" * 40
        # Forgejo sets truncated=True whenever total_count > per_page.
        fx["respond"](
            f"git/trees/{sha}",
            {
                "sha": "c" * 40,
                "page": 1,
                "total_count": 1001,
                "truncated": True,
                "tree": blobs[:1000],
            },
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "1001"},
        )
        fx["respond"](
            f"git/trees/{sha}",
            {
                "sha": "c" * 40,
                "page": 2,
                "total_count": 1001,
                "truncated": provider == "forgejo",
                "tree": blobs[1000:],
            },
            params={"page": 2, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "1001"},
        )
        source = {
            "source_id": "docs",
            "provider": provider,
            "permissions": "fixed",
            "readers": ["grp:eng"],
            "settings": fx["settings"],
            "scope": {**SCOPE, "issues": False, "pull_requests": False, "prose": True},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }
        with monkeypatch.context() as patch:
            patch.setattr("fyrr_connectors._http.MAX_ENTRIES", 1000)
            with pytest.raises(ValueError, match="document_limit"):
                list(runtime.open_connector(source).run("content", None))
        batches = list(runtime.open_connector(source).run("content", None))
        rows = [row for b in batches for row in b.changes.to_pylist()]
        known = {row["root_id"]: row["source_revision"] for row in rows}
        assert len(known) == 1001

        # Second scan skips all /git/blobs reads when tree and readers are unchanged.
        fx["calls"].clear()
        chunks = iter([list(known.items())])
        second = runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(chunks, []))
        )
        assert not list(second.run("content", None))
        assert not any("/git/blobs/" in path for path, _ in fx["calls"])


@pytest.mark.parametrize("provider", PROVIDERS)
def test_empty_tree_sha256_blobs_and_whitespace_delete(env_token, provider):
    with forge_fixture(provider) as fx:
        # Empty tree: both Gitea and Forgejo return tree=null, total_count=0.
        fx["respond"](
            f"git/trees/{'a' * 40}",
            {"sha": "e" * 40, "page": 1, "total_count": 0, "truncated": False, "tree": None},
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "0"},
        )
        empty_res = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "issues": False, "pull_requests": False, "prose": True},
            permissions="fixed",
            readers=["grp:eng"],
        )
        assert empty_res.documents == []

        # SHA-256 recursive entry plus zero-size tree hint do not block indexing.
        head = "d" * 64
        fx["respond"]("branches/main", {"name": "main", "commit": {"id": head}})
        sub = fx["add_blob"]("sub/code.py", "print('hi')\n", algo="sha256")
        # Only GitHub reads source files of this type.
        other = fx["add_blob"]("sub/code.cs", "class Code {}", algo="sha256")
        fx["respond"](
            f"git/trees/{head}",
            {
                "sha": "e" * 64,
                "page": 1,
                "total_count": 2,
                "truncated": False,
                "tree": [{**sub, "size": 0}, other],
            },
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "2"},
        )
        res = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "issues": False, "pull_requests": False, "prose": False, "code": True},
            permissions="fixed",
            readers=["grp:eng"],
        )
        [row] = [r for p in res.documents for r in p["body"]["changes"]]
        assert row["metadata"]["title"] == "sub/code.py"
        assert row["sections"][0]["text"] == "sub/code.py\n\nprint('hi')"

        # Emptying a previously indexed file to whitespace emits a delete on one walk.
        source = {
            "source_id": "docs",
            "provider": provider,
            "permissions": "fixed",
            "readers": ["grp:eng"],
            "settings": fx["settings"],
            "scope": {**SCOPE, "issues": False, "pull_requests": False, "code": True},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }
        known = {row["root_id"]: row["source_revision"]}
        blank = fx["add_blob"]("sub/code.py", "   \n\t\n", algo="sha256")
        fx["respond"](
            f"git/trees/{head}",
            {
                "sha": "e" * 64,
                "page": 1,
                "total_count": 1,
                "truncated": False,
                "tree": [blank],
            },
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "1"},
        )
        fx["calls"].clear()
        chunks = iter([list(known.items())])
        deleted_batches = list(
            runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(chunks, []))
            ).run("content", None)
        )
        assert [c["op"] for b in deleted_batches for c in b.changes.to_pylist()] == ["delete"]
        assert [p for p, _ in fx["calls"]].count(f"/api/v1/repos/acme/docs/git/trees/{head}") == 1


@pytest.mark.parametrize("provider", PROVIDERS)
def test_paging_and_delete_safety(env_token, provider):
    with forge_fixture(provider) as fx:
        source = {
            "source_id": "docs",
            "provider": provider,
            "permissions": "fixed",
            "readers": ["grp:eng"],
            "settings": fx["settings"],
            "scope": {**SCOPE, "prose": False, "pull_requests": False},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }
        batches = list(runtime.open_connector(source).run("content", None))
        known = {
            row["root_id"]: row["source_revision"] for b in batches for row in b.changes.to_pylist()
        }

        # Wrong parent URL fails closed.
        fx["respond"](
            "issues/1/comments",
            [{**fx["comment"], "issue_url": f"{fx['origin']}/acme/docs/issues/99"}],
            **{"X-Total-Count": "1"},
        )
        with pytest.raises(ValueError, match=f"{provider}_parent_mismatch"):
            testkit.run_sync(
                provider,
                "content",
                settings=fx["settings"],
                scope={**SCOPE, "pull_requests": False, "prose": False},
                permissions="fixed",
                readers=["grp:eng"],
            )
        fx["respond"]("issues/1/comments", [fx["comment"]], **{"X-Total-Count": "1"})

        # Hidden other-user PENDING review leaves X-Total-Count higher than visible rows;
        # Forgejo reviews without timeline comments send html_url="";
        # inline review comments arriving from a Go map sort stably by id.
        silent_review = {**fx["review"], "html_url": ""}
        pending_review = {
            "id": 402,
            "body": "Unpublished draft",
            "state": "PENDING",
            "submitted_at": None,
            "html_url": "",
            "pull_request_url": f"{fx['origin']}/acme/docs/pulls/2",
            "comments_count": 0,
            "user": {"id": 10, "login": "reviewer"},
        }
        rc_a = {**fx["review_comment"], "id": 501, "body": "First note"}
        rc_b = {
            **fx["review_comment"],
            "id": 502,
            "body": "Second note",
            "html_url": f"{fx['origin']}/acme/docs/pulls/2/files#comment-502",
        }
        fx["respond"](
            "pulls/2/reviews",
            [silent_review, pending_review],
            params={"limit": 50, "page": 1},
            **{"X-Total-Count": "3"},
        )
        fx["respond"](
            "pulls/2/reviews",
            [],
            params={"limit": 50, "page": 2},
            **{"X-Total-Count": "3"},
        )
        fx["queue"](
            "pulls/2/reviews/401/comments",
            [
                (200, [rc_b, rc_a], {"X-Total-Count": "2"}),
                (200, [rc_a, rc_b], {"X-Total-Count": "2"}),
            ],
        )
        run1 = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "issues": False, "prose": False},
            permissions="fixed",
            readers=["grp:eng"],
        )
        run2 = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "issues": False, "prose": False},
            permissions="fixed",
            readers=["grp:eng"],
        )
        [pr1] = [row for part in run1.documents for row in part["body"]["changes"]]
        [pr2] = [row for part in run2.documents for row in part["body"]["changes"]]
        assert pr1["source_revision"] == pr2["source_revision"]
        assert pr1["sections"][0]["text"].index("First note") < pr1["sections"][0]["text"].index(
            "Second note"
        )
        expected_review_url = f"{fx['origin']}/acme/docs/pulls/2#pullrequestreview-401"
        assert expected_review_url in pr1["sections"][0]["text"]
        assert "Unpublished draft" not in pr1["sections"][0]["text"]

        # Reviews continue past page 1 when a server caps items below 50 without a Link header.
        small_page_r1 = {**fx["review"], "id": 401, "body": "Review page 1a", "comments_count": 0}
        small_page_r2 = {**fx["review"], "id": 402, "body": "Review page 1b", "comments_count": 0}
        small_page_r3 = {**fx["review"], "id": 403, "body": "Review page 2", "comments_count": 0}
        fx["respond"](
            "pulls/2/reviews",
            [small_page_r1, small_page_r2],
            params={"limit": 50, "page": 1},
            **{"X-Total-Count": "4"},
        )
        fx["respond"](
            "pulls/2/reviews",
            [small_page_r3],
            params={"limit": 50, "page": 2},
            **{"X-Total-Count": "4"},
        )
        fx["respond"](
            "pulls/2/reviews",
            [],
            params={"limit": 50, "page": 3},
            **{"X-Total-Count": "4"},
        )
        small_run = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "issues": False, "prose": False},
            permissions="fixed",
            readers=["grp:eng"],
        )
        [small_pr] = [row for part in small_run.documents for row in part["body"]["changes"]]
        assert all(
            marker in small_pr["sections"][0]["text"]
            for marker in ("Review page 1a", "Review page 1b", "Review page 2")
        )

        # Multi-page issue list collects all pages before fetching issue comments,
        # and catches X-Total-Count drift between pages.
        issue_p1 = [{**fx["issue"], "id": 101, "number": 1, "comments": 1}] + [
            {**fx["issue"], "id": 100 + i, "number": i, "comments": 0} for i in range(2, 51)
        ]
        issue_p2 = [{**fx["issue"], "id": 151, "number": 51, "comments": 1}]
        fx["respond"](
            "issues",
            issue_p1,
            params=fx["issue_params"]("issues", 1),
            **{
                "X-Total-Count": "51",
                "Link": f'<{fx["origin"]}/api/v1/repos/acme/docs/issues?page=2>; rel="next"',
            },
        )
        fx["respond"](
            "issues",
            issue_p2,
            params=fx["issue_params"]("issues", 2),
            **{"X-Total-Count": "51"},
        )
        fx["respond"](
            "issues/1/comments",
            [{**fx["comment"], "id": 301, "issue_url": f"{fx['origin']}/acme/docs/issues/1"}],
            **{"X-Total-Count": "1"},
        )
        fx["respond"](
            "issues/51/comments",
            [{**fx["comment"], "id": 302, "issue_url": f"{fx['origin']}/acme/docs/issues/51"}],
            **{"X-Total-Count": "1"},
        )
        fx["calls"].clear()
        testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "pull_requests": False, "prose": False},
            permissions="fixed",
            readers=["grp:eng"],
        )
        issue_paths = [
            i for i, (p, _) in enumerate(fx["calls"]) if p == "/api/v1/repos/acme/docs/issues"
        ]
        comment_paths = [i for i, (p, _) in enumerate(fx["calls"]) if p.endswith("/comments")]
        assert len(issue_paths) == 2 and len(comment_paths) == 2
        assert max(issue_paths) < min(comment_paths)

        fx["respond"](
            "issues",
            issue_p2,
            params=fx["issue_params"]("issues", 2),
            **{"X-Total-Count": "52"},
        )
        with pytest.raises(ValueError, match=f"{provider}_paging_invalid"):
            testkit.run_sync(
                provider,
                "content",
                settings=fx["settings"],
                scope={**SCOPE, "pull_requests": False, "prose": False},
                permissions="fixed",
                readers=["grp:eng"],
            )

        # Foreign Link rel=next must fail closed.
        foreign = '<https://evil.invalid/api/v1/repos/acme/docs/issues?page=2>; rel="next"'
        fx["respond"](
            "issues",
            [fx["issue"]],
            params=fx["issue_params"]("issues"),
            **{"X-Total-Count": "2", "Link": foreign},
        )
        with pytest.raises(ValueError, match=f"{provider}_paging_invalid"):
            list(runtime.open_connector(source).run("reconcile", None))

        # A single transient empty walk never deletes existing documents.
        empty = (200, [], {"X-Total-Count": "0"})
        one = (200, [fx["issue"]], {"X-Total-Count": "1"})
        fx["queue"](
            "issues",
            [empty, one],
            params=fx["issue_params"]("issues"),
        )
        chunks = iter([list(known.items())])
        assert not list(
            runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(chunks, []))
            ).run("content", batches[-1].cursor)
        )

        # Two consecutive empty walks delete cleanly.
        fx["queue"](
            "issues",
            [empty, empty],
            params=fx["issue_params"]("issues"),
        )
        chunks = iter([list(known.items())])
        deleted = list(
            runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(chunks, []))
            ).run("content", batches[-1].cursor)
        )
        assert [c["op"] for b in deleted for c in b.changes.to_pylist()] == ["delete"]


@pytest.mark.parametrize("provider", PROVIDERS)
def test_gitea_nullable_blob_and_quarantine_and_rate_limit(env_token, provider):
    with forge_fixture(provider) as fx:
        # Bad blob digest fails closed.
        fx["respond"](
            f"git/blobs/{fx['guide']['sha']}",
            {
                "sha": fx["guide"]["sha"],
                "encoding": "base64",
                "content": base64.b64encode(b"tampered").decode(),
                "size": 8,
            },
        )
        with pytest.raises(ValueError, match=f"{provider}_blob_invalid"):
            testkit.run_sync(
                provider,
                "content",
                settings=fx["settings"],
                scope={**SCOPE, "issues": False, "pull_requests": False, "prose": True},
                permissions="fixed",
                readers=["grp:eng"],
            )

        # Blob over 10 MiB server limit is quarantined without downloading /git/blobs.
        huge_sha = "1" * 40
        fx["respond"](
            f"git/trees/{'a' * 40}",
            {
                "sha": "b" * 40,
                "page": 1,
                "total_count": 1,
                "truncated": False,
                "tree": [
                    {
                        "path": "docs/huge.md",
                        "sha": huge_sha,
                        "type": "blob",
                        "mode": "100644",
                        "size": 10_485_761,
                    }
                ],
            },
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "1"},
        )
        fx["calls"].clear()
        huge_source = {
            "source_id": "docs",
            "provider": provider,
            "permissions": "fixed",
            "readers": ["grp:eng"],
            "settings": fx["settings"],
            "scope": {**SCOPE, "issues": False, "pull_requests": False, "prose": True},
            "limits": {**asdict(testkit.DEFAULT_LIMITS), "document_max_bytes": 16 << 20},
        }
        huge_rows = [
            c
            for b in runtime.open_connector(huge_source).run("content", None)
            for c in b.changes.to_pylist()
        ]
        assert len(huge_rows) == 1
        assert [s["text"] for s in huge_rows[0]["sections"]] == ["\0"]
        assert huge_rows[0]["source_revision"].startswith("bad:")
        assert not any(f"/git/blobs/{huge_sha}" in path for path, _ in fx["calls"])

        # Incomplete multi-page tree (empty page 2 before total_count) fails closed.
        fx["respond"](
            f"git/trees/{'a' * 40}",
            {
                "sha": "b" * 40,
                "page": 1,
                "total_count": 2,
                "truncated": True,
                "tree": [
                    {
                        "path": "docs/guide.md",
                        "sha": fx["guide"]["sha"],
                        "type": "blob",
                        "mode": "100644",
                        "size": len(b"# Guide\n"),
                    }
                ],
            },
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "2"},
        )
        fx["respond"](
            f"git/trees/{'a' * 40}",
            {
                "sha": "b" * 40,
                "page": 2,
                "total_count": 2,
                "truncated": False,
                "tree": [],
            },
            params={"page": 2, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "2"},
        )
        with pytest.raises(ValueError, match=f"{provider}_tree_incomplete"):
            testkit.run_sync(
                provider,
                "content",
                settings=fx["settings"],
                scope={**SCOPE, "issues": False, "pull_requests": False, "prose": True},
                permissions="fixed",
                readers=["grp:eng"],
            )

        # Server-omitted oversized blob response (when tree omits size) also quarantines cleanly.
        omitted_sha = "2" * 40
        fx["respond"](
            f"git/trees/{'a' * 40}",
            {
                "sha": "b" * 40,
                "page": 1,
                "total_count": 1,
                "truncated": False,
                "tree": [
                    {
                        "path": "docs/omitted.md",
                        "sha": omitted_sha,
                        "type": "blob",
                        "mode": "100644",
                    }
                ],
            },
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "1"},
        )
        fx["respond"](
            f"git/blobs/{omitted_sha}",
            (
                {"sha": omitted_sha, "encoding": None, "content": None, "size": 500_000}
                if provider == "gitea"
                else {"sha": omitted_sha, "encoding": "base64", "content": "", "size": 500_000}
            ),
        )
        omitted_res = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "issues": False, "pull_requests": False, "prose": True},
            permissions="fixed",
            readers=["grp:eng"],
        )
        [omitted_row] = [r for p in omitted_res.documents for r in p["body"]["changes"]]
        assert omitted_row["sections"] == [{"text": "\0"}]
        assert omitted_row["source_revision"].startswith("bad:")

        # Invalid UTF-8 file is quarantined while issue survives, with 429 retry.
        bad_bytes = b"\xff\xfe\xfd"
        bad_sha = _blob_sha(bad_bytes)
        fx["respond"](
            f"git/blobs/{bad_sha}",
            {
                "sha": bad_sha,
                "encoding": "base64",
                "content": base64.b64encode(bad_bytes).decode(),
                "size": len(bad_bytes),
            },
        )
        fx["respond"](
            f"git/trees/{'a' * 40}",
            {
                "sha": "b" * 40,
                "page": 1,
                "total_count": 1,
                "truncated": False,
                "tree": [
                    {
                        "path": "docs/bad.md",
                        "sha": bad_sha,
                        "type": "blob",
                        "mode": "100644",
                        "size": 3,
                    }
                ],
            },
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "1"},
        )
        fx["queue"](
            "issues/1/comments",
            [
                (429, {"message": "slow down"}, {"Retry-After": "0"}),
                (200, [fx["comment"]], {"X-Total-Count": "1"}),
            ],
        )
        res = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "pull_requests": False, "prose": True},
            permissions="fixed",
            readers=["grp:eng"],
        )
        rows = [row for part in res.documents for row in part["body"]["changes"]]
        assert rows[1]["sections"] == [{"text": "\0"}]
        assert rows[1]["source_revision"].startswith("bad:")


def test_disabled_units_and_scope_validation(env_token):
    for provider in PROVIDERS:
        cfg = runtime.connector_class(runtime.provider_entry_point(provider).load()())
        with pytest.raises(ConfigError):
            cfg.Scope.parse(
                {**SCOPE, "issues": False, "pull_requests": False, "prose": False, "code": False}
            )
        with pytest.raises(ConfigError):
            cfg.Scope.parse({**SCOPE, "prose": False, "code": False, "branch": "main"})
        with pytest.raises(ConfigError):
            cfg.Scope.parse({"owner": "..", "repository": "docs"})

    # External issue tracker skips /issues even with has_issues=True;
    # has_code=False skips files and PR reviews while keeping PR comments.
    with forge_fixture("gitea") as fx:
        fx["repo"]["has_issues"] = False
        fx["repo"]["has_pull_requests"] = False
        fx["repo"]["empty"] = True
        res = testkit.run_sync(
            "gitea",
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "prose": True},
            permissions="fixed",
            readers=["grp:eng"],
        )
        assert res.documents == []

        fx["repo"]["has_issues"] = True
        fx["repo"]["has_pull_requests"] = True
        fx["repo"]["empty"] = False
        fx["repo"]["has_code"] = False
        fx["repo"]["internal_tracker"] = None
        fx["repo"]["external_tracker"] = {"external_tracker_url": "https://jira.example.test"}
        fx["respond"](
            "issues",
            {"message": "forbidden"},
            params=fx["issue_params"]("issues"),
            status=403,
        )
        fx["respond"](
            "pulls/2/reviews",
            {"message": "not found"},
            params={"limit": 50, "page": 1},
            status=404,
        )
        ext_res = testkit.run_sync(
            "gitea",
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "prose": True},
            permissions="fixed",
            readers=["grp:eng"],
        )
        [ext_pr] = [r for p in ext_res.documents for r in p["body"]["changes"]]
        assert ext_pr["root_id"] == "gitea:repo:42:pr:202"

        fx["repo"]["internal_tracker"] = {"enable_time_tracker": True}
        fx["repo"]["external_tracker"] = None
        fx["respond"](
            "issues",
            {"message": "forbidden"},
            params=fx["issue_params"]("issues"),
            status=403,
        )
        with pytest.raises(ValueError, match="http_failure"):
            testkit.run_sync(
                "gitea",
                "content",
                settings=fx["settings"],
                scope={**SCOPE, "prose": False, "pull_requests": False},
                permissions="fixed",
                readers=["grp:eng"],
            )


@pytest.mark.parametrize("provider", PROVIDERS)
def test_openapi_optional_and_nullable_fields(env_token, provider):
    with forge_fixture(provider) as fx:
        minimal_repo = {
            "id": 42,
            "full_name": "acme/docs",
            "html_url": f"{fx['origin']}/acme/docs",
            "default_branch": "main",
        }
        minimal_issue = {
            "id": 101,
            "number": 1,
            "title": "",
            "state": "open",
            "html_url": f"{fx['origin']}/acme/docs/issues/1",
            "updated_at": "2026-03-01T10:00:00Z",
        }
        minimal_pr = {
            "id": 202,
            "number": 2,
            "title": "",
            "body": None,
            "state": "open",
            "html_url": f"{fx['origin']}/acme/docs/pulls/2",
            "updated_at": "2026-03-02T11:00:00Z",
            "pull_request": {},
        }
        minimal_comment = {
            "id": 301,
            "body": "Comment without optional URLs",
            "created_at": "2026-03-01T12:00:00Z",
            "user": None,
        }
        minimal_review = {
            "id": 401,
            "body": None,
            "state": "COMMENT",
            "submitted_at": None,
            "comments_count": 0,
            "user": None,
        }
        minimal_blob = {
            "path": "README.md",
            "sha": fx["guide"]["sha"],
            "type": "blob",
            "mode": "100644",
        }
        fx["respond"]("", minimal_repo)
        fx["respond"](
            "issues",
            [minimal_issue],
            params=fx["issue_params"]("issues"),
            **{"X-Total-Count": "1"},
        )
        fx["respond"](
            "issues",
            [minimal_pr],
            params=fx["issue_params"]("pulls"),
            **{"X-Total-Count": "1"},
        )
        fx["respond"]("issues/1/comments", [minimal_comment], **{"X-Total-Count": "1"})
        fx["respond"]("issues/2/comments", [], **{"X-Total-Count": "0"})
        fx["respond"](
            "pulls/2/reviews",
            [minimal_review],
            params={"limit": 50, "page": 1},
            **{"X-Total-Count": "1"},
        )
        fx["respond"](
            f"git/trees/{'a' * 40}",
            {"sha": "b" * 40, "truncated": False, "total_count": 1, "tree": [minimal_blob]},
            params={"page": 1, "per_page": 1000, "recursive": "true"},
            **{"X-Total-Count": "1"},
        )
        res = testkit.run_sync(
            provider,
            "content",
            settings=fx["settings"],
            scope={**SCOPE, "prose": True},
            permissions="fixed",
            readers=["grp:eng"],
        )
        rows = [row for part in res.documents for row in part["body"]["changes"]]
        assert [row["metadata"]["title"] for row in rows] == ["#1", "#2", "README.md"]
        assert "unknown (2026-03-01):" in rows[0]["sections"][0]["text"]
        assert rows[1]["metadata"]["status"] == "open"
