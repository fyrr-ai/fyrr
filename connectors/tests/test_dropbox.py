"""Dropbox folder scans through the installed provider and a loopback API."""

import json
import sys
from dataclasses import asdict
from datetime import datetime
from hashlib import sha256
from itertools import product
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
import requests
from documents import PAGE_ONE, pdf, word
from fake_http import JsonHandler, Serving, WorldAdapter
from file_scans import check_quarantine, only_quarantined
from file_scans import scan as file_scan
from jsonschema import Draft7Validator, FormatChecker, validators

from fyrr_connectors import _http, _snapshot_http, host, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.dropbox import connector
from fyrr_connectors.dropbox.config import Scope

FOLDER = "/Team/Příručky"
LIST = "/2/files/list_folder"
DOWNLOAD = "/2/files/download"
BODY = "Žluťoučký 🦊".encode()


def file(name, **fields):
    return {
        ".tag": "file",
        "name": name,
        "path_lower": f"{FOLDER}/{name}".lower(),
        "client_modified": "2026-03-01T10:00:00Z",
        "server_modified": "2026-03-01T10:00:05Z",
        **fields,
    }


def metadata(entry):
    return {k: v for k, v in entry.items() if k != ".tag"}


def _serve():
    calls = []
    entry = file("Úvod.MD", id="id:a_B-1", rev="0123456789abc", size=len(BODY))
    first = {
        "entries": [
            folder(FOLDER + "/folder.txt", "folder"),
            sibling("ignore", "ignore.jpg"),
            dict(
                sibling("export", "export.md"),
                is_downloadable=False,
                export_info={"export_as": "pdf"},
            ),
            dict(sibling("link", "link.txt"), symlink_info={"target": "../private.txt"}),
        ],
        "cursor": "c+/=",
        "has_more": True,
    }
    last = {"entries": [entry], "cursor": "end", "has_more": False}
    download: dict = {"data": BODY, "metadata": {}, "status": 200}

    class Handler(JsonHandler):
        def do_POST(self):
            if self.path == "/fake/request_log":
                result = {
                    "downloads": sum(path == DOWNLOAD for path, _ in calls),
                    "total": len(calls),
                }
                calls.clear()
                return self.send_json(200, {"result": result})
            auth = self.headers.get("Authorization")
            if auth not in ("Bearer synthetic", "Bearer alice"):
                status = {"Bearer denied-marker": 403, "Bearer limited-marker": 429}
                return self.send_json(status.get(auth, 401), {"error": "response-marker"})
            if self.path == DOWNLOAD:
                calls.append((self.path, json.loads(self.headers["Dropbox-API-Arg"])))
                identity = calls[-1][1]["path"]
                if identity != entry["id"]:
                    other = next(row for row in last["entries"] if row["id"] == identity)
                    return self.send_json(
                        200, BODY, {"Dropbox-API-Result": json.dumps(metadata(other))}
                    )
                result = {**metadata(entry), **download["metadata"]}
                return self.send_json(
                    download["status"],
                    download["data"],
                    {
                        "Dropbox-API-Result": download.get("result", json.dumps(result)),
                        "Location": "/leak",
                    },
                )
            if self.path == "/leak":
                calls.append((self.path, {}))
                return self.send_json(200, {})
            calls.append((self.path, json.loads(self.read_body())))
            if self.path == LIST:
                return self.send_json(200, first)
            if self.path == LIST + "/continue":
                return self.send_json(200, last)
            self.send_json(404, {})

    return Serving(Handler), entry, last, download, calls


@pytest.fixture
def dropbox(monkeypatch):
    monkeypatch.setenv("FYRR_TEST_DROPBOX", "synthetic")
    service, entry, last, download, calls = _serve()
    with service as server:
        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "FYRR_TEST_DROPBOX"}}

        def run(kind="content", *, documents=False, endpoint=None):
            return testkit.run_sync(
                "dropbox",
                kind,
                settings={
                    "api_endpoint": endpoint or server.endpoint,
                    "access_token": {"env": "FYRR_TEST_DROPBOX"},
                },
                scope={"folder_path": FOLDER, "include_documents": documents},
            ).documents[-1]["body"]

        yield run, entry, last, download, calls, settings


def closed_schema(obj):
    if "properties" in obj and "type" in obj:
        obj["additionalProperties"] = False
    return obj


SPEC = json.loads(
    (Path(__file__).parent / "specs/dropbox/responses.json").read_text(),
    object_hook=closed_schema,
)
SCHEMAS = SPEC["components"]["schemas"]
FORMATS = FormatChecker()


@FORMATS.checks("dropbox-timestamp", raises=ValueError)
def timestamp(value):
    return not isinstance(value, str) or datetime.fromisoformat(value).tzinfo is not None


# Stone UInt64 excludes integral floats, just like the connector's size check.
StrictValidator = validators.extend(
    Draft7Validator,
    type_checker=Draft7Validator.TYPE_CHECKER.redefine(
        "integer", lambda _, value: type(value) is int
    ),
)
VALIDATOR = StrictValidator(SPEC, format_checker=FORMATS)


def validate(path, value):
    name = SPEC["operations"]["POST " + path]
    if path == DOWNLOAD:
        assert ".tag" not in value
    VALIDATOR.evolve(schema=SCHEMAS[name]).validate(value)


def test_simulated_answers(dropbox, monkeypatch, tmp_path):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "scripts"))
    from live_simulated import dropbox as simulated

    def check(url, token, folder_path, *, revoke=None):
        headers = {"Authorization": f"Bearer {token}"}
        args = {"path": folder_path, "recursive": False}
        path = LIST
        while True:
            response = requests.post(url + path, json=args, headers=headers, timeout=5)
            assert response.status_code == 200
            listing = response.json()
            validate(path, listing)
            if not listing["has_more"]:
                break
            assert path == LIST
            path, args = LIST + "/continue", {"cursor": listing["cursor"]}
        [item] = listing["entries"]
        download = {**headers, "Dropbox-API-Arg": json.dumps({"path": item["id"]})}
        response = requests.post(url + DOWNLOAD, headers=download, timeout=5)
        assert response.status_code == 200
        result = json.loads(response.headers["Dropbox-API-Result"])
        validate(DOWNLOAD, result)
        assert result == metadata(item) and len(response.content) == result["size"]
        if revoke:
            revoke()
            for route, auth, body in ((LIST, headers, args), (DOWNLOAD, download, None)):
                denied = requests.post(url + route, headers=auth, json=body, timeout=5)
                assert denied.status_code == 409
                VALIDATOR.evolve(schema=SCHEMAS["PathNotFound"]).validate(denied.json()["error"])

    with simulated.fixture(tmp_path, "東京") as (settings, scope, env, _, revoke, _):
        check(settings["api_endpoint"], env[simulated.ALICE], scope["folder_path"], revoke=revoke)
    check(dropbox[-1]["api_endpoint"], "synthetic", FOLDER)


def test_app_renewal(monkeypatch, caplog, capsys):
    caplog.set_level("DEBUG")
    secret, refresh = "marker-secret+&=", "marker-refresh+&="
    monkeypatch.setenv("SECRET", secret)
    monkeypatch.setenv("REFRESH", refresh)
    monkeypatch.setenv("ALICE", "marker-alice")
    monkeypatch.setenv("BOB", "marker-bob")
    app = dict(
        client_id="client", client_secret={"env": "SECRET"}, refresh_token={"env": "REFRESH"}
    )
    settings = {"app": app}
    entry = file("Úvod.MD", id="id:a_B-1", rev="0123456789abc", size=len(BODY))
    calls = []
    issued = []
    now = 0
    login = api = 200
    failure_path = LIST
    invalid = None
    original = _http.session

    def answer(request):
        nonlocal now
        assert request.method == "POST"
        auth = request.headers.get("Authorization")
        if request.url == "https://api.dropboxapi.com/oauth2/token":
            assert auth is None and "Cookie" not in request.headers
            assert "Dropbox-API-Arg" not in request.headers
            assert request.headers["Content-Type"] == "application/x-www-form-urlencoded"
            assert parse_qs(request.body) == {
                "grant_type": ["refresh_token"],
                "client_id": ["client"],
                "client_secret": [secret],
                "refresh_token": [refresh],
            }
            if login != 200:
                return login, {"error": secret}, {"Location": "https://other.example/leak"}
            if invalid is not None:
                return 200, invalid, {}
            token = f"marker-issued-{len(issued)}"
            issued.append("Bearer " + token)
            return 200, {"access_token": token, "expires_in": 100}, {}
        url = urlsplit(request.url)
        download = url.path == DOWNLOAD
        assert url.netloc == ("content.dropboxapi.com" if download else "api.dropboxapi.com")
        calls.append((url.path, auth))
        if api != 200 and url.path == failure_path:
            return api, {"error": auth}, {"Retry-After": "0"}
        if auth == "Bearer marker-alice" or len(issued) == 2 or (len(issued) == 3 and download):
            return 401, {"error": auth}, {}
        if download:
            assert json.loads(request.headers["Dropbox-API-Arg"]) == {"path": entry["id"]}
            return 200, BODY, {"Dropbox-API-Result": json.dumps(metadata(entry))}
        if url.path == LIST:
            if len(issued) == 1:
                now += 95
            return 200, {"entries": [], "cursor": "abc", "has_more": True}, {}
        assert url.path == LIST + "/continue" and json.loads(request.body) == {"cursor": "abc"}
        return 200, {"entries": [entry], "cursor": "end", "has_more": False}, {}

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        if headers is not None:
            opened.cookies.set("api", "marker-cookie")
        return opened

    monkeypatch.setattr(_http, "session", session)
    monkeypatch.setattr(_snapshot_http, "monotonic", lambda: now, raising=False)
    monkeypatch.setattr(_http.time, "sleep", lambda wait: None)
    monkeypatch.setattr("requests.sessions.get_netrc_auth", lambda url: ("user", "password"))
    [batch] = file_scan("dropbox", settings, SCOPE, {}, readers=[]).content(None)
    [row] = batch.changes.to_pylist()
    first, second, third, fourth = issued
    assert calls == [
        (LIST, first),
        (LIST + "/continue", second),
        (LIST + "/continue", third),
        (DOWNLOAD, third),
        (DOWNLOAD, fourth),
    ]
    output = [row, batch.cursor]
    calls.clear()
    profiles = [
        {"user_id": "alice", "access_token": {"env": "ALICE"}},
        {"user_id": "bob", "access_token": {"env": "BOB"}},
    ]
    known = {row["root_id"]: row["source_revision"]}
    source = file_scan("dropbox", settings | {"profiles": profiles}, SCOPE, known, readers=[])
    [grant] = next(source.permissions(None)).documents
    assert list(grant.readers) == ["usr:profile:docs:bob"]
    assert calls.count((DOWNLOAD, "Bearer marker-bob")) == 2
    assert calls.count((LIST, "Bearer marker-alice")) == 2
    assert len(issued) == 5
    monkeypatch.setenv("ALICE", refresh)
    with pytest.raises(ConfigError, match="dedicated token"):
        next(
            file_scan(
                "dropbox", settings | {"profiles": profiles}, SCOPE, known, readers=[]
            ).permissions(None)
        )

    for login, status, path, count, cause in [
        (307, 200, LIST, 0, "other"),
        (400, 200, LIST, 0, "credential_refused"),
        (401, 200, LIST, 0, "credential_refused"),
        (403, 200, LIST, 0, "permission_missing"),
        (429, 200, LIST, 0, "rate_limited"),
        (500, 200, LIST, 0, "other"),
        (503, 200, LIST, 0, "other"),
        (200, 401, LIST, 2, "credential_refused"),
        (200, 401, DOWNLOAD, 4, "credential_refused"),
        (200, 403, LIST, 1, "permission_missing"),
        (200, 429, LIST, 6, "rate_limited"),
        (200, 500, LIST, 6, "other"),
        (200, 503, LIST, 6, "other"),
    ]:
        api, failure_path = status, path
        calls.clear()
        with pytest.raises((_http.ApiError, ValueError)) as failure:
            next(file_scan("dropbox", settings, SCOPE, {}).content(None))
        report = host._failure(failure.value)
        assert len(calls) == count and report["cause"] == cause
        assert (report["code"] == "dropbox_token_refused") == (login in (400, 401))
        output.extend([str(failure.value), report])
    login = api = 200
    valid = {"access_token": "marker-issued", "expires_in": 100}
    for body in (
        b"marker-invalid",
        b" " * (64 << 10) + json.dumps(valid).encode(),
        [],
        {},
        valid | {"error": secret},
        valid | {"access_token": "bad token"},
        *(valid | {"expires_in": n} for n in (False, True, 0, -1, 2**31, "1", 1.5)),
    ):
        invalid = body
        with pytest.raises(ValueError, match=r"^dropbox_token_invalid$") as failure:
            next(file_scan("dropbox", settings, SCOPE, {}).content(None))
        output.extend([str(failure.value), host._failure(failure.value)])
    for config in (
        {},
        settings | {"access_token": {"env": "ALICE"}},
        settings | {"api_endpoint": "https://other.test"},
        settings | {"content_endpoint": "https://other.test"},
    ):
        with pytest.raises(ConfigError):
            file_scan("dropbox", config, SCOPE, {})
    output.extend([caplog.text, *capsys.readouterr()])
    assert "marker-" not in str(output)


def test_direct_files_and_rename(dropbox):
    run, entry, _, _, calls, _ = dropbox
    [change] = run()["changes"]
    assert calls == [
        (LIST, {"path": FOLDER, "recursive": False}),
        (LIST + "/continue", {"cursor": "c+/="}),
        (DOWNLOAD, {"path": "id:a_B-1"}),
    ]
    assert change["root_id"] == "dropbox:id:a_B-1"
    assert change["readers"] == ["grp:testkit"]
    assert change["metadata"] == {
        "title": "Úvod.MD",
        "source_uri": "dropbox:id:a_B-1",
        "source_type": "dropbox-file",
        "project": FOLDER,
        "labels": [],
    }
    assert change["sections"] == [{"text": "Úvod.MD\n\nŽluťoučký 🦊"}]
    entry.update(file("New.txt"))
    [renamed] = run()["changes"]
    assert renamed["root_id"] == change["root_id"]
    assert renamed["source_revision"] != change["source_revision"]
    listing = run("reconcile")
    assert listing["complete"] and listing["root_ids"] == [change["root_id"]]


@pytest.mark.parametrize(
    ("target", "change", "error"),
    [
        ("page", {"has_more": 0}, "dropbox_cursor_invalid"),
        ("page", {"has_more": True, "cursor": "c+/="}, "dropbox_cursor_invalid"),
        ("page", {"entries": None}, "dropbox_page_invalid"),
        ("entry", {"path_lower": "/other/úvod.md"}, "dropbox_entry_invalid"),
        ("entry", file("sub/úvod.md"), "dropbox_entry_invalid"),
        ("entry", {"size": True}, "dropbox_file_invalid"),
        ("entry", {"rev": ""}, "dropbox_file_invalid"),
        ("entry", {"id": "/other/file.txt"}, "dropbox_file_invalid"),
        ("metadata", {"rev": "abc123456"}, "dropbox_file_changed"),
        ("metadata", {"id": "id:other"}, "dropbox_file_changed"),
        ("metadata", {"path_lower": "/other/úvod.md"}, "dropbox_file_changed"),
        ("metadata", {"size": 0}, "dropbox_file_changed"),
        ("download", {"data": BODY[:-1]}, "dropbox_file_changed"),
        ("download", {"status": 307}, "http_failure"),
        ("metadata", {"symlink_info": {"target": "/other"}}, "dropbox_file_changed"),
        ("metadata", {"is_downloadable": False}, "dropbox_file_changed"),
    ],
)
def test_incomplete_listing(dropbox, target, change, error):
    run, entry, page, download, calls, _ = dropbox
    targets = {"page": page, "entry": entry, "download": download, "metadata": download["metadata"]}
    targets[target].update(change)
    with pytest.raises(ValueError, match=f"^{error}$"):
        run("reconcile")
    assert all(path != "/leak" for path, _ in calls)
    if target in ("page", "entry"):
        assert not any(path == DOWNLOAD for path, _ in calls)


SCOPE = {"folder_path": FOLDER}


def sibling(key, name=None):
    return file(name or key + ".txt", id="id:" + key, rev="123456789", size=len(BODY))


def test_reconcile_before_first_sync(dropbox):
    _, entry, _, download, calls, settings = dropbox
    [listing] = file_scan("dropbox", settings, SCOPE, {}).listing(None)
    assert listing.complete and list(listing.root_ids) == ["dropbox:" + entry["id"]]
    assert [path for path, _ in calls] == [LIST, LIST + "/continue"] * 2
    # Once a deletion is possible, an unindexed file must still prove readability.
    download["status"] = 409
    with pytest.raises(ValueError, match="http_failure"):
        next(file_scan("dropbox", settings, SCOPE, {"dropbox:id:gone": "old"}).listing(None))


@pytest.mark.parametrize("readers", [("grp:testkit",), ()], ids=["fixed", "sync"])
def test_trailing_space_keeps_published_file(dropbox, readers):
    _, entry, page, _, calls, settings = dropbox
    page["entries"].append(sibling("good"))
    known = {}

    def source():
        return file_scan("dropbox", settings, SCOPE, known, readers=readers)

    [initial] = source().content(None)
    known.update((r["root_id"], r["source_revision"]) for r in initial.changes.to_pylist())
    entry.update(file(entry["name"] + " "))
    calls.clear()
    [bad] = [row for batch in source().content(None) for row in batch.changes.to_pylist()]
    assert bad["op"] == "upsert" and bad["root_id"] == "dropbox:" + entry["id"]
    assert bad["source_revision"].startswith("invalid:")
    assert set(next(source().listing(None)).root_ids) == known.keys()
    assert not any(path == DOWNLOAD for path, _ in calls)


@pytest.mark.parametrize("name", ["sub/úvod.md", "a%2fb.txt", "a\\b.txt", "a\x00.txt", "ΟΣ.txt"])
def test_quarantine_keeps_file_ids(dropbox, name):
    _, entry, page, download, calls, settings = dropbox
    unsafe = sibling("blocked", name)
    if name == "ΟΣ.txt":
        unsafe["path_lower"] = FOLDER.lower() + "/ος.txt"
    page["entries"] = [sibling("first"), unsafe, entry, sibling("last")]
    download["status"] = 409
    check_quarantine(
        "dropbox",
        settings,
        SCOPE,
        calls,
        [LIST, LIST + "/continue", DOWNLOAD, DOWNLOAD, DOWNLOAD],
        lambda: download.update(status=200),
        lambda: download.update(status=409),
    )
    assert all(arg.get("path") != "id:blocked" for _, arg in calls)


def test_no_readable_files(dropbox):
    _, entry, _, download, calls, settings = dropbox
    download["data"] = b"\xff" * entry["size"]
    invalid = only_quarantined("dropbox", settings, SCOPE)
    entry["size"] = testkit.DEFAULT_LIMITS.document_max_bytes + 1
    calls.clear()
    large = only_quarantined("dropbox", settings, SCOPE)
    assert large["root_id"] == invalid["root_id"]
    assert not any(path == DOWNLOAD for path, _ in calls)


def test_retry_keeps_blank_checkpoint(dropbox):
    _, entry, page, download, calls, settings = dropbox
    download["data"] = b" " * entry["size"]
    page["entries"] = [entry, sibling("unsafe", "a%2fb.txt"), sibling("good")]
    known = {}
    [batch] = file_scan("dropbox", settings, SCOPE, known).content(None)
    bad, good = batch.changes.to_pylist()
    known[good["root_id"]] = good["source_revision"]
    calls.clear()
    resumed = file_scan("dropbox", settings, SCOPE, known).content(batch.cursor)
    assert [row for b in resumed for row in b.changes.to_pylist()] == [bad]
    assert [path for path, _ in calls] == [LIST, LIST + "/continue"]


@pytest.mark.parametrize(
    ("name", "data"),
    [("Úvod.MD", " \n\u3000".encode()), ("Úvod.MD", b""), ("Nový soubor.pdf", pdf(scan=True))],
    ids=["blank", "zero", "pdf"],
)
def test_blank_replacement_with_quarantine(dropbox, name, data, subtests):
    _, entry, page, download, calls, settings = dropbox
    scope = dict(SCOPE, include_documents=True)
    known = {}
    cursor = None

    def sync():
        nonlocal cursor
        calls.clear()
        rows = []
        for batch in file_scan("dropbox", settings, scope, known).content(cursor):
            cursor = batch.cursor
            rows.extend(batch.changes.to_pylist())
        return rows

    [original] = sync()
    root = original["root_id"]
    known[root] = original["source_revision"]
    entry.update(file(name), rev="999999999", size=len(data))
    download["data"] = data
    page["entries"].append(sibling("blocked", "a%2fb.txt"))
    with subtests.test("replacement"):
        bad, gone = sync()
        assert bad["source_revision"].startswith("invalid:")
        assert gone["op"] == "delete" and gone["root_id"] == root
        assert [path for path, _ in calls] == [LIST, LIST + "/continue", DOWNLOAD] * 2
    known.clear()
    with subtests.test("repeat"):
        [retry] = sync()
        assert retry["source_revision"].startswith("invalid:")
        assert [path for path, _ in calls] == [LIST, LIST + "/continue"] + (
            [] if data else [DOWNLOAD]
        )
    cursor = None
    with subtests.test("fresh scan"):
        [retry] = sync()
        assert retry["source_revision"].startswith("invalid:")
    download["status"] = 409
    known["dropbox:id:gone"] = "previous"
    for checkpoint in [None] if data else [None, cursor]:
        with pytest.raises(ValueError, match="no_readable_items"):
            for batch in file_scan("dropbox", settings, scope, known).content(checkpoint):
                assert "delete" not in batch.changes["op"].to_pylist()


def test_retry_when_only_failures_fill_a_batch(dropbox):
    _, entry, page, download, calls, settings = dropbox
    page["entries"] = [
        sibling(str(n), f"bad%2F{n}.txt") for n in range(testkit.DEFAULT_LIMITS.max_rows - 1)
    ] + [entry]
    download["status"] = 409
    known = {"dropbox:id:gone": "previous"}
    cursor = None
    with pytest.raises(ValueError, match="no_readable_items"):
        for batch in file_scan("dropbox", settings, SCOPE, known).content(None):
            cursor = batch.cursor
            assert "delete" not in batch.changes["op"].to_pylist()
    assert cursor and [arg["path"] for path, arg in calls if path == DOWNLOAD] == [entry["id"]]
    download["status"] = 200
    resumed = file_scan("dropbox", settings, SCOPE, known).content(cursor)
    rows = [r for b in resumed for r in b.changes.to_pylist()]
    assert rows[-2]["sections"][0]["text"].endswith(BODY.decode())
    assert rows[-1]["op"] == "delete"


def test_quarantined_replacement(dropbox, monkeypatch):
    _, entry, page, download, calls, settings = dropbox
    monkeypatch.setenv("ALICE", "alice")
    settings["profiles"] = [{"user_id": "alice", "access_token": {"env": "ALICE"}}]
    page["entries"] = [sibling("first"), entry, sibling("last")]
    known = {}

    def source():
        return file_scan("dropbox", settings, SCOPE, known, readers=())

    [initial] = source().content(None)
    known.update((r["root_id"], r["source_revision"]) for r in initial.changes.to_pylist())
    entry["rev"] = "999999999"
    root = "dropbox:" + entry["id"]
    for failure in ({"metadata": {"size": 0}}, {"result": "{"}, {"status": 404}):
        download.update(failure)
        [bad] = [row for b in source().content(None) for row in b.changes.to_pylist()]
        assert bad["root_id"] == root and bad["source_revision"].startswith("invalid:")
        assert not bad["readers"] and bad["permission_revision"] == "fyrr:require-proof:v1"
        assert set(next(source().listing(None)).root_ids) == known.keys()
        grants = next(source().permissions(None)).documents
        assert {g.root_id for g in grants if g.readers} == known.keys() - {root}
        download.pop("result", None)
        download.update(metadata={}, status=200)
    calls.clear()
    [restored] = next(source().content(None)).changes.to_pylist()
    assert restored["root_id"] == root and not restored["source_revision"].startswith("invalid:")
    assert len(calls) == 3


@pytest.mark.parametrize(
    ("status", "code"),
    [(401, "http_failure"), (429, "rate_header_invalid"), (503, "transient_failure")],
)
def test_resume_after_source_failure(dropbox, monkeypatch, status, code):
    _, entry, page, download, calls, settings = dropbox
    monkeypatch.setattr(_http.time, "sleep", lambda wait: None)
    middle = sibling("blocked", "a%2Fb.txt")
    page["entries"] = [sibling("first"), middle, entry, sibling("last")]
    download["status"] = status
    known = {"dropbox:id:gone": "previous"}
    batches = file_scan("dropbox", settings, SCOPE, known).content(None)
    batch = next(batches)
    first, blocked = batch.changes.to_pylist()
    assert blocked["source_revision"].startswith("invalid:")
    with pytest.raises(ValueError, match=code):
        next(batches)
    known[first["root_id"]] = first["source_revision"]
    download["status"] = 200
    calls.clear()
    resumed = file_scan("dropbox", settings, SCOPE, known).content(batch.cursor)
    rows = [r for b in resumed for r in b.changes.to_pylist()]
    assert [r["root_id"] for r in rows] == [
        "dropbox:id:a_B-1",
        "dropbox:id:last",
        "dropbox:id:gone",
    ]
    assert [arg["path"] for path, arg in calls if path == DOWNLOAD] == ["id:a_B-1", "id:last"]


def test_explicit_folder():
    assert not Scope.parse(SCOPE).include_subfolders
    assert Scope.parse({"include_subfolders": True}).folder_path is None
    for scope in ({}, {"include_subfolders": False}):
        with pytest.raises(ConfigError, match="folder_path"):
            Scope.parse(scope)
    for path in ("", "/", "Docs", "id:folder", "/Docs/", "/Docs//a", "/.", "/Docs/..", "/ "):
        with pytest.raises(ConfigError, match="folder_path"):
            Scope.parse({"folder_path": path})


def test_optional_documents(dropbox, monkeypatch):
    run, entry, page, download, calls, settings = dropbox
    entry.update(file("Notes.DOCX"))
    assert not run("reconcile")["root_ids"]
    assert not any(path == DOWNLOAD for path, _ in calls)
    for name, data, text in (
        ("Notes.DOCX", word("Žluťoučký 🦊"), "Notes.DOCX\n\nŽluťoučký 🦊"),
        ("Manual.pdf", pdf(), "Manual.pdf\n\n[Page 1]\nDocument number 42"),
        ("Bad.xlsx", b"broken", "\0"),
        ("Bad.pptx", b"broken", "\0"),
    ):
        entry.update(file(name), size=len(data))
        download["data"] = data
        if text == "\0":
            only_quarantined("dropbox", settings, dict(SCOPE, include_documents=True))
            page["entries"] = [sibling("first"), entry, sibling("last")]
        change = run(documents=True)["changes"][len(page["entries"]) // 2]
        page["entries"] = [entry]
        section = {"text": text}
        if name.endswith(".pdf"):
            section["location"] = PAGE_ONE
        assert change["sections"] == [section]
    download["data"] = word("")
    entry.update(file("Notes.DOCX"), size=len(download["data"]))
    with monkeypatch.context() as patch:
        patch.setattr(sys, "executable", "/bin/false")
        with pytest.raises(RuntimeError, match="document_worker_failed"):
            run(documents=True)
    assert not run("reconcile", documents=True)["root_ids"]


def test_reader_revisions(monkeypatch):
    views = {}
    profiles = []
    for user in ("primary", "alice", "bob"):
        env = "FYRR_DROPBOX_" + user.upper()
        monkeypatch.setenv(env, user)
        if user != "primary":
            profiles.append({"user_id": user, "access_token": {"env": env}})

    class Handler(JsonHandler):
        def do_POST(self):
            state = views[self.headers["Authorization"].removeprefix("Bearer ")]
            rev = "012345678a" if state == "new" else "0123456789"
            data = b"redacted" if state == "redacted" else BODY
            entry = file("Notes.txt", id="id:a", rev=rev, size=len(data))
            if self.path == LIST:
                items = [] if state == "absent" else [entry]
                return self.send_json(200, {"entries": items, "cursor": "a", "has_more": True})
            if self.path == LIST + "/continue":
                if state == "failed":
                    return self.send_json(403, {})
                return self.send_json(200, {"entries": [], "cursor": "b", "has_more": False})
            assert self.path == DOWNLOAD
            self.send_json(200, data, {"Dropbox-API-Result": json.dumps(metadata(entry))})

    with Serving(Handler) as server:
        source = {
            "provider": "dropbox",
            "source_id": "docs",
            "permissions": "sync",
            "settings": {
                "api_endpoint": server.endpoint,
                "access_token": {"env": "FYRR_DROPBOX_PRIMARY"},
                "profiles": profiles,
            },
            "scope": {"folder_path": FOLDER},
            "limits": asdict(testkit.DEFAULT_LIMITS),
        }

        def scan(known):
            pages = iter([list(known.items())])
            return runtime.open_connector(
                source, revision_view=(lambda roots: known, lambda: next(pages, []))
            )

        revisions = {}
        for state in ("old", "new"):
            views["primary"] = state
            [row] = next(scan({}).content(None)).changes.to_pylist()
            assert not row["readers"] and row["permission_revision"] == "fyrr:require-proof:v1"
            revisions[state] = row["source_revision"]
        assert revisions["old"] != revisions["new"]

        personal = ("old", "new", "redacted", "absent", "failed")
        for published, primary, alice, bob in product(revisions, revisions, personal, personal):
            views.update(primary=primary, alice=alice, bob=bob)
            known = {"dropbox:id:a": revisions[published]}
            [grant] = next(scan(known).permissions(None)).documents
            expected = tuple(
                f"usr:profile:docs:{user}"
                for user in ("alice", "bob")
                if views[user] == primary == published
            )
            assert grant.readers == expected
            assert grant.permission_revision.startswith(
                f"fyrr:proof:v1:{revisions[published]}:"
            ) == bool(expected)

        views.update(primary="new", alice="failed", bob="new")
        assert [u.id for u in next(scan(known).members(None)).users] == ["profile:docs:bob"]
        views["primary"] = "failed"
        with pytest.raises(ValueError, match="http_failure"):
            next(scan(known).permissions(None))
        profiles[1]["user_id"] = "alice"
        with pytest.raises(ConfigError, match="duplicate user ID"):
            scan(known)


CHILD = FOLDER + "/Tým 東京"
LEAF = CHILD + "/Manuals"


def folder(path, identity, **extra):
    return {
        ".tag": "folder",
        "name": path.rsplit("/", 1)[1],
        "id": "id:" + identity,
        "path_lower": path.lower(),
        "sharing_info": {"read_only": True, "no_access": False, "traverse_only": False},
        **extra,
    }


def nested(parent, key, name):
    return dict(sibling(key, name), path_lower=f"{parent}/{name}".lower())


def page(*items, cursor=None):
    return {"entries": list(items), "cursor": cursor or "end", "has_more": cursor is not None}


@pytest.fixture
def tree(monkeypatch):
    monkeypatch.setenv("PRIMARY", "primary")
    monkeypatch.setenv("PERSONAL", "personal")
    direct = sibling("direct")
    leaf = nested(LEAF, "leaf", "Čtení.md")
    pages = {
        FOLDER: page(direct, folder(CHILD, "child")),
        CHILD: page(folder(LEAF, "manuals")),
        LEAF: page(leaf),
    }
    downloads = {item["id"]: item for item in (direct, leaf)}
    personal = {}
    calls = []

    class Handler(JsonHandler):
        def do_POST(self):
            user = self.headers["Authorization"].removeprefix("Bearer ")
            if self.path == DOWNLOAD:
                key = json.loads(self.headers["Dropbox-API-Arg"])["path"]
                value = downloads.get(key)
            else:
                arg = json.loads(self.read_body())
                if self.path == LIST:
                    assert arg["recursive"] is False
                    key = arg["path"]
                else:
                    assert self.path == LIST + "/continue"
                    key = arg["cursor"]
                value = pages.get(key)
            calls.append((user, key))
            if user == "personal":
                value = personal.get(key, value)
            if isinstance(value, list):
                value = value.pop(0)
            if isinstance(value, int):
                return self.send_json(value, {})
            if value is None:
                return self.send_json(400, {})
            if self.path == DOWNLOAD:
                return self.send_json(
                    200, BODY, {"Dropbox-API-Result": json.dumps(metadata(value))}
                )
            self.send_json(200, value)

    with Serving(Handler) as server:
        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "PRIMARY"}}
        scope = dict(SCOPE, include_subfolders=True)
        known = {}

        def source(*, sync=False):
            calls.clear()
            if sync:
                settings["profiles"] = [{"user_id": "reader", "access_token": {"env": "PERSONAL"}}]
            return file_scan(
                "dropbox", settings, scope, known, readers=() if sync else ("grp:testkit",)
            )

        yield source, scope, known, pages, downloads, personal, calls


def variants(schema, obj, prefix=""):
    fields = schema["properties"]
    assert fields.keys() - {".tag"} == obj.keys() - {".tag"}
    for key, field in fields.items():
        # The Metadata union requires a tag. A download returns the bare struct.
        if key == ".tag":
            continue
        if key not in schema.get("required", []):
            yield prefix + key, obj, key, False
        if "null" in field.get("type", []):
            yield prefix + key, obj, key, True
        if "properties" in field and obj[key] is not None:
            yield from variants(field, obj[key], prefix + key + ".")


def test_optional_fields(tree, monkeypatch, subtests):
    source, _, known, pages, downloads, _, calls = tree
    pages[FOLDER]["entries"][0]["is_downloadable"] = True
    child = pages[CHILD]["entries"][0]
    child["sharing_info"].update(shared_folder_id="123", parent_shared_folder_id="12")
    entry = pages[LEAF]["entries"][0]
    entry.update(
        path_display=LEAF + "/" + entry["name"],
        sharing_info={"read_only": True, "parent_shared_folder_id": "123"},
        symlink_info=None,
        is_downloadable=True,
        export_info={"export_as": "pdf", "export_options": ["pdf"]},
        content_hash=sha256(sha256(BODY).digest()).hexdigest(),
    )
    result = downloads["id:leaf"] = metadata(entry)
    for listing in pages.values():
        validate(LIST, listing)
    validate(DOWNLOAD, result)

    def grants():
        return {
            doc.root_id: doc.readers for doc in next(source(sync=True).permissions(None)).documents
        }

    reader = ("usr:profile:docs:reader",)
    for target, schema, item in (
        ("folder", "FolderMetadata", child),
        ("file", "FileMetadata", entry),
        ("download", "FileMetadata", result),
    ):
        for field, obj, key, null in variants(SCHEMAS[schema], item):
            with (
                subtests.test(target=target, field=field, null=null),
                monkeypatch.context() as patch,
            ):
                known.clear()
                if null:
                    patch.setitem(obj, key, None)
                else:
                    patch.delitem(obj, key)
                if target == "download":
                    validate(DOWNLOAD, result)
                else:
                    validate(LIST, page(item))
                if key == "path_lower" and target != "download":
                    # An unmounted entry cannot prove scope. Never infer a deletion
                    # or start granting access from an incomplete primary listing.
                    for scan in ("content", "permissions", "listing"):
                        with pytest.raises(ValueError, match="dropbox_entry_invalid"):
                            list(getattr(source(sync=True), scan)(None))
                    continue
                [batch] = source(sync=True).content(None)
                direct, leaf = batch.changes.to_pylist()
                known.update((row["root_id"], row["source_revision"]) for row in (direct, leaf))
                if key == "path_lower":
                    # A move during download could change who can see this file.
                    assert leaf["source_revision"].startswith("invalid:")
                    assert leaf["sections"][0]["text"] == "\0"
                else:
                    assert leaf["sections"][0]["text"] == "Čtení.md\n\n" + BODY.decode()
                uncertain = target == "folder" and key in (
                    "sharing_info",
                    "no_access",
                    "traverse_only",
                )
                assert grants() == {
                    "dropbox:id:direct": reader,
                    "dropbox:id:leaf": () if uncertain or key == "path_lower" else reader,
                }
                if uncertain:
                    assert ("personal", LEAF) in calls and ("personal", "id:leaf") not in calls


def test_tree_moves_and_incomplete_walk(tree):
    source, scope, known, pages, downloads, _, calls = tree

    def sync():
        rows = [r for batch in source().content(None) for r in batch.changes.to_pylist()]
        for row in rows:
            if row["op"] == "delete":
                del known[row["root_id"]]
            else:
                known[row["root_id"]] = row["source_revision"]
        return [(r["op"], r["root_id"]) for r in rows]

    del scope["include_subfolders"]
    assert sync() == [("upsert", "dropbox:id:direct")]
    assert calls == [("primary", FOLDER), ("primary", "id:direct")]
    assert not sync() and calls == [("primary", FOLDER)]
    scope["include_subfolders"] = True
    assert sync() == [("upsert", "dropbox:id:leaf")]
    assert not sync() and len(calls) == 3
    moved = FOLDER + "/Renamed"
    pages[CHILD] = page()
    pages[FOLDER]["entries"].append(folder(moved, "manuals"))
    leaf = downloads["id:leaf"]
    leaf.update(nested(moved, "leaf", "Čtení.md"))
    pages[moved] = pages.pop(LEAF)
    assert sync() == [("upsert", "dropbox:id:leaf")]
    pages[moved] = page()
    leaf.update(nested(CHILD, "leaf", "New.md"))
    pages[CHILD] = page(leaf)
    assert sync() == [("upsert", "dropbox:id:leaf")]
    [listing] = source().listing(None)
    assert listing.complete and list(listing.root_ids) == sorted(known)
    pages[CHILD] = page(cursor="continue")
    for failure, code in (
        (403, "http_failure"),
        (409, "http_failure"),
        ({}, "dropbox_cursor_invalid"),
        (dict(page(), partial=True), "dropbox_page_invalid"),
    ):
        pages["continue"] = failure
        with pytest.raises(ValueError, match=code):
            next(source().content(None))
        with pytest.raises(ValueError, match=code):
            next(source().listing(None))
    pages["continue"] = [page(), 409]
    with pytest.raises(ValueError, match="http_failure"):
        next(source().content(None))
    pages["continue"] = page()
    assert sync() == [("delete", "dropbox:id:leaf")]
    assert len(calls) == 8

    del scope["folder_path"]
    pages[""] = page(folder("/Team", "team"))
    pages["/Team"] = page(folder(FOLDER, "start"))
    assert not sync() and calls[0] == ("primary", "")


def test_tree_links_and_limits(tree, monkeypatch):
    source, _, _, pages, _, _, calls = tree
    pages[LEAF]["entries"].extend(
        [
            folder(LEAF + "/link", "child", symlink_info={"target": FOLDER}),
            dict(nested(LEAF, "link", "link.txt"), symlink_info={"target": "/other"}),
            dict(nested(LEAF, "cloud", "export.md"), is_downloadable=False),
        ]
    )
    for module, name, maximum, code in (
        (connector, "MAX_DEPTH", 2, "dropbox_tree_limit"),
        (_http, "MAX_ENTRIES", 7, "dropbox_tree_limit"),
        (_http, "MAX_PAGES", 5, "request_limit"),
    ):
        with monkeypatch.context() as patch:
            patch.setattr(module, name, maximum)
            assert sum(b.changes.num_rows for b in source().content(None)) == 2
            assert len(calls) == 5
            patch.setattr(module, name, maximum - 1)
            with pytest.raises(ValueError, match=code):
                list(source().content(None))

    with monkeypatch.context() as patch:
        patch.setattr(_http, "MAX_PAGES", 2)
        pages[FOLDER]["entries"].append(folder(FOLDER + "/Another", "another"))
        with pytest.raises(ValueError, match="dropbox_tree_limit"):
            list(source().content(None))
        assert calls[-1] == ("primary", "id:direct")
        pages[FOLDER]["entries"].pop()

    for entry in (
        folder(LEAF, "child"),
        folder("/other/Manuals", "outside"),
        folder(CHILD + "/..", "parent"),
        folder(CHILD + "/unsafe%2Fname", "escape"),
        nested(CHILD + "2", "wrong", "Notes.txt"),
        {".tag": "deleted"},
    ):
        pages[CHILD] = page(entry)
        with pytest.raises(ValueError, match="dropbox_entry_invalid"):
            list(source().content(None))
        assert calls[-1] == ("primary", CHILD)


def test_tree_quarantine_and_resume(tree, monkeypatch):
    source, _, known, pages, downloads, _, calls = tree
    pages[CHILD]["entries"].extend(
        [nested(CHILD, "space", "bad.txt "), nested(CHILD, "slash", "a%2fb.md")]
    )
    monkeypatch.setattr(_http, "MAX_PAGES", 4)
    batches = source().content(None)
    first = next(batches)
    direct, space, slash = first.changes.to_pylist()
    assert all(r["source_revision"].startswith("invalid:") for r in (space, slash))
    assert [key for _, key in calls if key.startswith("id:")] == ["id:direct"]
    known[direct["root_id"]] = direct["source_revision"]
    with pytest.raises(ValueError, match="request_limit"):
        next(batches)
    [batch] = source().content(first.cursor)
    [leaf] = batch.changes.to_pylist()
    assert leaf["root_id"] == "dropbox:id:leaf"
    assert calls[-1] == ("primary", "id:leaf")
    known[leaf["root_id"]] = leaf["source_revision"]
    downloads["id:leaf"] = 409
    pages[LEAF]["entries"][0]["rev"] = "999999999"
    rows = [r for b in source().content(batch.cursor) for r in b.changes.to_pylist()]
    assert [r["root_id"] for r in rows] == [
        "dropbox:id:space",
        "dropbox:id:slash",
        "dropbox:id:leaf",
    ]
    assert all(r["source_revision"].startswith("invalid:") for r in rows)


def test_tree_readers(tree, subtests):
    source, _, known, pages, downloads, personal, calls = tree
    [batch] = source(sync=True).content(None)
    known.update((row["root_id"], row["source_revision"]) for row in batch.changes.to_pylist())

    def grants():
        return {
            doc.root_id: doc.readers for doc in next(source(sync=True).permissions(None)).documents
        }

    reader = ("usr:profile:docs:reader",)
    assert grants() == dict.fromkeys(known, reader)
    assert calls.count(("personal", "id:leaf")) == 2
    direct = {"dropbox:id:direct": reader, "dropbox:id:leaf": ()}
    for key in (LEAF, "id:leaf"):
        for status in (403, 404, 409):
            personal[key] = status
            assert grants() == direct
        del personal[key]
    personal[LEAF] = dict(pages[LEAF], has_more=True, cursor="late")
    personal["late"] = 409
    assert grants() == direct and ("personal", "id:leaf") not in calls
    personal.clear()
    personal[FOLDER] = page(
        pages[FOLDER]["entries"][0],
        folder(
            CHILD,
            "child",
            sharing_info={"read_only": True, "traverse_only": True, "no_access": False},
        ),
    )
    # A reader's private folders are outside the primary tree.
    for extra in (
        folder(
            FOLDER + "/plans%2F2026", "denied", sharing_info={"read_only": True, "no_access": True}
        ),
        folder(FOLDER + "/Old stuff ", "space"),
        folder(FOLDER + "/100%25", "percent"),
        folder(FOLDER + "/İK", "other", path_lower=FOLDER.lower() + "/ik"),
    ):
        personal[FOLDER]["entries"].append(extra)
        assert grants() == dict.fromkeys(known, reader)
        assert ("personal", FOLDER + "/" + extra["name"]) not in calls
        personal[FOLDER]["entries"].pop()
    personal[CHILD] = page(
        folder(LEAF, "manuals", sharing_info={"read_only": True, "no_access": True})
    )
    assert grants() == direct and ("personal", LEAF) not in calls
    personal[CHILD] = page(
        folder(
            LEAF,
            "manuals",
            sharing_info={"read_only": True, "traverse_only": True, "no_access": False},
        )
    )
    assert grants() == direct
    complete = folder(LEAF, "manuals")
    for incomplete in (
        folder(LEAF, "different"),
        folder(LEAF, "manuals", sharing_info=None),
        folder(LEAF, "manuals", sharing_info={"read_only": True, "no_access": False}),
        folder(LEAF, "manuals", sharing_info={"read_only": True, "traverse_only": False}),
    ):
        with subtests.test(conflicting=incomplete):
            # A second page cannot resolve an ambiguous listing for this reader.
            pages[CHILD] = page(complete)
            personal[CHILD] = page(incomplete, cursor="late")
            personal["late"] = page(complete)
            assert grants() == dict.fromkeys(known, ())
        for primary, reader_view in ((complete, incomplete), (incomplete, complete)):
            with subtests.test(primary=primary, reader=reader_view):
                pages[CHILD], personal[CHILD] = page(primary), page(reader_view)
                assert grants() == direct and ("personal", "id:leaf") not in calls
                assert (("personal", LEAF) in calls) == (primary["id"] == reader_view["id"])

    def mount(identity, shared):
        item = folder(LEAF, identity)
        item["sharing_info"]["shared_folder_id"] = shared
        return item

    for primary, reader_view in (
        (mount("manuals", "123"), mount("manuals", "456")),
        (mount("manuals", "123"), complete),
        (complete, mount("manuals", "123")),
    ):
        with subtests.test(primary=primary, reader=reader_view):
            pages[CHILD], personal[CHILD] = page(primary), page(reader_view)
            assert grants() == direct and ("personal", LEAF) not in calls

    pages[CHILD], personal[CHILD] = page(mount("primary", "123")), page(mount("reader", "123"))
    with subtests.test(mount="same shared folder"):
        assert grants() == dict.fromkeys(known, reader)

    # Also reject a repeated local ID at two different in-scope paths.
    other = CHILD + "/Other"
    pages[other] = page()
    pages[CHILD]["entries"].append(folder(other, "other"))
    personal[CHILD] = page(folder(other, "reader"), cursor="late")
    personal["late"] = page(mount("reader", "123"))
    with subtests.test(conflicting="repeated ID"):
        assert grants() == dict.fromkeys(known, ())

    # Private parents can contain a shared mount. Their files stay private.
    personal.clear()
    del pages[FOLDER]["entries"][1]["sharing_info"]
    private = downloads["id:private"] = nested(CHILD, "private", "Private.txt")
    pages[CHILD] = page(private, mount("primary", "123"))
    personal[CHILD] = page(private, mount("reader", "123"))
    [row] = next(source(sync=True).content(None)).changes.to_pylist()
    known[row["root_id"]] = row["source_revision"]
    for local in ("id:child", "id:private-parent"):
        with subtests.test(parent=local):
            root, parent = pages[FOLDER]["entries"]
            personal[FOLDER] = page(root, dict(parent, id=local))
            assert grants() == {**dict.fromkeys(known, reader), "dropbox:id:private": ()}
            assert ("personal", "id:private") not in calls
    for flag in ("no_access", "traverse_only"):
        pages[CHILD] = page(folder(LEAF, "manuals", sharing_info={"read_only": True, flag: True}))
        with pytest.raises(ValueError, match="dropbox_folder_unreadable"):
            next(source(sync=True).permissions(None))


@pytest.mark.parametrize(
    ("name", "lower"),
    [
        ("ΠΕΛΑΤΗΣ", "πελατησ"),
        ("İK", "ik"),
        ("STRAẞE", "straẞe"),
        ("ӀꙊ", "ӀꙊ"),
        ("ႠɁ", "ⴀʔ"),
    ],
)
def test_tree_path_lower(tree, name, lower):
    source, scope, known, pages, downloads, _, calls = tree
    del scope["folder_path"]
    parent = "/" + name
    pages[""] = page(folder(parent, "team", path_lower="/" + lower))
    entry = nested(parent, "leaf", name + ".md")
    entry["path_lower"] = f"/{lower}/{lower}.md"
    pages[parent] = page(entry)
    downloads["id:leaf"] = entry
    [batch] = source(sync=True).content(None)
    [row] = batch.changes.to_pylist()
    assert row["project"] == parent and row["sections"][0]["text"].endswith(BODY.decode())
    known[row["root_id"]] = row["source_revision"]
    [grant] = next(source(sync=True).permissions(None)).documents
    assert grant.readers == ("usr:profile:docs:reader",)
    assert calls.count(("personal", "id:leaf")) == 2


if __name__ == "__main__":
    with _serve()[0] as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
