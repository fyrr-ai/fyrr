"""Count requests across retries and delegated scans of folders with stable file IDs."""

import json
import sys
from urllib.parse import parse_qs, urlsplit

import pytest
from documents import PAGE_ONE, pdf, word
from fake_http import KeepAliveHandler, Serving
from file_scans import TALK, check_blank_retry, scan, talk_sections
from test_box import FILE as BOX
from test_dropbox import DOWNLOAD, FOLDER, LIST, file, metadata
from test_sharepoint import DRIVE, DRIVES, ITEM, LIBRARY, SITE, SITE_PATH, URL, USERS, library_files
from test_sharepoint import LIST as PAGES

from fyrr_connectors import _delegated, _http, _snapshot, testkit
from fyrr_connectors.arrow import Location, rows_to_json
from fyrr_connectors.validate import MAX_CURSOR_BYTES

SCOPES = {
    "box": {"folder_id": "42"},
    "dropbox": {"folder_path": FOLDER},
    "onedrive": LIBRARY,
    "sharepoint": {"site_id": SITE, "library": LIBRARY},
}


@pytest.fixture(params=SCOPES)
def folder(request, monkeypatch):
    provider = request.param
    monkeypatch.setenv("PRIMARY", "primary")
    monkeypatch.setenv("PERSONAL", "personal")
    calls = []
    denied = set()
    items = {}
    tree = False
    graph = library_files()[ITEM]
    bodies = {}
    offset = "2026-03-01T02:00:00-08:00"

    def populate(
        count,
        name="Úvod 東京.md",
        version="9",
        link=URL + "/guide",
        *,
        first_body=b"x",
        blank=(),
        empty=(),
        bad=(),
        blocked=0,
        other_version="9",
        local=False,
    ):
        bodies.clear()
        bodies["1"] = TALK if name.endswith("talk.vtt") else first_body
        bodies.update(dict.fromkeys(map(str, blank), b" "))
        bodies.update(dict.fromkeys(map(str, bad), b"\xff"))
        items.clear()
        for n in range(1, count + 1):
            key = str(n)
            title = name if n == 1 else f"{n}.txt"
            length = 0 if n in empty else len(TALK) if title.endswith("talk.vtt") else 1
            tag = version if n == 1 else other_version
            if provider == "box":
                item = dict(BOX, id=key, name=title, file_version={"id": tag}, size=length)
            elif provider == "dropbox":
                item = file(title, id="id:" + key, rev=tag * 64, size=length)
            else:
                item = dict(
                    graph,
                    id=key,
                    name=title,
                    size=length,
                    eTag=tag,
                    webUrl=link if n == 1 else URL + f"/{n}",
                )
                if n <= blocked:
                    item.update({"malware": {}} if n % 2 else {"size": 20 << 20})
            if local and provider != "dropbox":
                item["modified_at" if provider == "box" else "lastModifiedDateTime"] = offset
            items[key] = item
        return items

    class Handler(KeepAliveHandler):
        def listed(self, key):
            item = items[key]
            if provider != "dropbox" and self.headers["Authorization"] == "Bearer personal":
                field = "modified_at" if provider == "box" else "lastModifiedDateTime"
                return {**item, field: offset}
            return item

        def do_POST(self):
            body = self.read_body()
            if self.path == DOWNLOAD:
                key = json.loads(self.headers["Dropbox-API-Arg"])["path"][3:]
                return self.download(key, {"Dropbox-API-Result": json.dumps(metadata(items[key]))})
            assert self.path.startswith(LIST)
            self.page(int(json.loads(body).get("cursor", 0)))

        def do_GET(self):
            url = urlsplit(self.path)
            path = url.path
            if path.endswith("/content"):
                return self.download(path.split("/")[-2])
            calls.append(path)
            if path.endswith("/children"):
                if tree and path.endswith("/folder/children"):
                    child = dict(id="child", folder={}, parentReference=graph["parentReference"])
                    return self.send_json(200, {"value": [child]})
                for status in (401, 403):
                    if ("folder", status) in denied:
                        return self.send_json(status, {})
            if path == "/v1.0/me":
                return self.send_json(200, {"id": USERS["alice"], "accountEnabled": True})
            if path == SITE_PATH:
                return self.send_json(200, {"id": SITE, "webUrl": URL})
            if path == DRIVES:
                return self.send_json(200, {"value": [DRIVE]})
            if path == PAGES:
                return self.send_json(200, {"value": []})
            if path.endswith(("/items", "/children")):
                return self.page(int(parse_qs(url.query).get("marker", [0])[0]))
            self.send_json(200, self.listed(path.split("/")[-1]))

        def page(self, start):
            end = min(start + 1000, len(items))
            entries = [self.listed(key) for key in list(items)[start:end]]
            more = end < len(items)
            if provider == "box":
                page = dict(entries=entries, next_marker=str(end) if more else None)
            elif provider == "dropbox":
                calls.append(self.path)
                page = dict(entries=entries, cursor=str(end), has_more=more)
            else:
                page = {"value": entries}
                if more:
                    path = urlsplit(self.path).path
                    page["@odata.nextLink"] = f"{server.endpoint}{path}?marker={end}"
            self.send_json(200, page)

        def download(self, key, headers=None):
            calls.append(("download", key))
            if (self.headers["Authorization"], key) in denied:
                return self.send_json(404, {})
            for entry in denied:
                if isinstance(entry, tuple) and entry[0] == key:
                    if entry[1] == "short":
                        self.send_response_only(200)
                        self.send_header("Connection", "close")
                        return self.end_headers()
                    return self.send_json(entry[1], {}, {"Retry-After": "0"})
            if key in denied:
                return self.send_json(400, {})
            if self.headers["Authorization"] in denied:
                return self.send_json(403, {})
            self.send_json(200, bodies.get(key, b"x"), headers)

    with Serving(Handler) as server:
        settings = dict(api_endpoint=server.endpoint, access_token={"env": "PRIMARY"})
        known = {}

        def source(readers=("grp:testkit",), *, nested=False, **kwargs):
            nonlocal tree
            tree = nested
            scope = SCOPES[provider]
            if tree:
                library = dict(LIBRARY, include_subfolders=True)
                scope = library if provider == "onedrive" else {"site_id": SITE, "library": library}
            calls.clear()
            if not readers:
                settings["profiles"] = [
                    dict(user_id=USERS["alice"], access_token={"env": "PERSONAL"})
                ]
            return scan(provider, settings, scope, known, readers=readers, **kwargs)

        yield provider, populate, source, known, calls, denied


def test_file_documents_matrix(monkeypatch):
    """File.render across PDF/DOCX/XLSX/PPTX extraction, blank removal, quarantine and errors."""
    limits = testkit.DEFAULT_LIMITS
    for name, data, expected, location in (
        ("Manual.PDF", pdf(), "Manual.PDF\n\n[Page 1]\nDocument number 42", PAGE_ONE),
        ("Guide.docx", word("Příliš 東京"), "Guide.docx\n\nPříliš 東京", None),
        ("Empty.docx", word(""), None, None),
        ("Bad.docx", b"broken", "\0", None),
        ("Bad.XlSx", b"broken", "\0", None),
        ("Bad.pptx", b"broken", "\0", None),
    ):
        item = _snapshot.File(
            "demo:1",
            "demo-file",
            "https://example.test/1",
            name,
            version="1",
            size=len(data),
            read=lambda d=data: d,
        )
        rendered = item.render(("grp:staff",), limits)
        if expected is None:
            assert rendered is None
        else:
            assert rendered is not None
            assert rendered.sections[0].text == expected
            if location is not None:
                assert rendered.sections[0].location == Location(**location)
            if expected == "\0":
                assert rendered.source_revision.startswith("invalid:")
    item = _snapshot.File(
        "demo:1",
        "demo-file",
        "https://example.test/1",
        "Manual.pdf",
        version="1",
        size=len(pdf()),
        read=pdf,
    )
    for executable in ("/bin/false", "/missing/fyrr-doc-worker"):
        monkeypatch.setattr(sys, "executable", executable)
        with pytest.raises(RuntimeError, match="document_worker_failed"):
            item.render(("grp:staff",), limits)


def test_subtitles(folder):
    provider, populate, source, _, calls, _ = folder

    def content():
        return [row for batch in source().content(None) for row in rows_to_json(batch.changes)]

    populate(2, name="talk.vtt")
    talk, text = content()
    assert talk["sections"] == talk_sections("talk.vtt")
    assert text["sections"] == [{"text": "2.txt\n\nx"}]
    populate(2, name="empty.SRT", empty=[1])
    assert content() == [text]
    assert ("download", "1") not in calls
    if provider == "box":
        populate(1, name="\ud83dtalk.vtt")
        assert content()[0]["sections"] == talk_sections("?talk.vtt")


def test_file_revisions(folder, monkeypatch):
    provider, populate, source, known, calls, denied = folder
    lists = 4 if provider == "sharepoint" else 1
    graph = provider in ("onedrive", "sharepoint")
    read = 2 if graph else 1
    populate(1)

    def content(**kwargs):
        return [
            row for batch in source(**kwargs).content(None) for row in batch.changes.to_pylist()
        ]

    [first] = content(readers=[])
    root = first["root_id"]
    known[root] = first["source_revision"]
    assert not content(readers=[]) and len(calls) == lists
    for _ in range(2):
        [grant] = next(source([]).permissions(None)).documents
        assert grant.readers
    assert len(calls) == 2 * (2 * lists + graph + read)
    assert calls.count(("download", "1")) == 2
    populate(1, local=True)
    assert not content(readers=[]) and len(calls) == lists
    denied.add("Bearer personal")
    assert not next(source([]).permissions(None)).documents[0].readers
    denied.add("Bearer primary")
    if graph:
        assert not next(source([]).permissions(None)).documents[0].readers
    else:
        with pytest.raises(ValueError, match="http_failure"):
            next(source([]).permissions(None))
    denied.clear()
    assert not content(readers=[], full=True)
    assert len(calls) == lists + read
    # Permissions can run before the first content sync after an upgrade.
    legacy = {
        "box": "9-48425d2e45a1dbaa24a417673aa860b148a64217bdc52affb6f082bba552340b",
        "dropbox": "9" * 64 + ":96d137c57c1e6274f0e1e2f45c5ae2753409fcb9a39cdd985c66fbdef674e1ee",
        "onedrive": "ccd87e0499b59cd23d17cfa856967cf0e2687d287e0ec66a6f3981aa84a2c56e",
        "sharepoint": "753d62472d408a4b223886626c6620f6135830bfbc580a7525cd6e16f98f42c1",
    }[provider]
    known[root] = legacy
    [grant] = next(source([]).permissions(None)).documents
    assert grant.permission_revision.startswith(f"fyrr:proof:v1:{legacy}:")
    if graph:
        denied.add(("1", 451))
        assert not next(source([]).permissions(None)).documents[0].readers
        denied.clear()
    assert content(readers=[]) == [first] and len(calls) == lists + read
    known[root] = first["source_revision"]
    [fixed] = content()
    assert fixed["readers"] == ["grp:testkit"] and len(calls) == lists + read
    known[root] = fixed["source_revision"]
    [other] = content(readers=["grp:other"])
    assert other["readers"] == ["grp:other"] and len(calls) == lists + read
    with monkeypatch.context() as patch:
        patch.setattr(_snapshot, "EXTRACTION_VERSION", "next")
        assert content() and len(calls) == lists + read
    edits = [dict(version="8"), dict(version="8", name="New name.md")]
    if graph:
        edits.append(dict(edits[-1], link=URL + "/new"))
    # A new sibling is fetched once and stays untouched during the edits.
    populate(2)
    [sibling] = content()
    known[sibling["root_id"]] = sibling["source_revision"]
    for edit in edits:
        populate(2, **edit)
        [change] = content()
        assert change["root_id"] == root and len(calls) == lists + read
        known[root] = change["source_revision"]

    # A checkpoint can prove a blank without a download or a new batch.
    known.clear()
    populate(1, blank=[1])
    first_scan = source()
    [checkpoint] = first_scan.content(None)
    assert first_scan._without_text() == 1
    repeat = source()
    assert not list(repeat.content(checkpoint.cursor))
    assert repeat._without_text() == 1
    assert len(calls) == lists


@pytest.mark.parametrize("folder", ["dropbox", "onedrive", "sharepoint"], indirect=True)
def test_access_rechecks_pending_downloads(folder, monkeypatch):
    provider, populate, source, known, calls, denied = folder
    populate(3)
    for batch in source([]).content(None):
        known.update((r["root_id"], r["source_revision"]) for r in batch.changes.to_pylist())
    denied.update({("Bearer primary", "1"), ("Bearer primary", "2")})
    cursor = list(source([], full=True).content(None))[-1].cursor
    if provider != "dropbox":
        cursor += ":files3:::0"

    def grants():
        reader = source([], related_cursors=[cursor])
        return [bool(g.readers) for g in next(reader.permissions(None)).documents]

    assert grants() == [False, False, True]
    assert calls.count(("download", "3")) == 2
    monkeypatch.setattr(_snapshot, "BATCH_SECONDS", 0)
    retry = source([]).content(cursor)
    cursor = next(retry).cursor
    assert grants() == [False, False, True]
    for batch in retry:
        cursor = batch.cursor
    denied.clear()
    assert grants() == [True, True, True]
    assert [calls.count(("download", str(i))) for i in (1, 2, 3)] == [4, 4, 2]


@pytest.mark.parametrize("folder", ["dropbox", "onedrive", "sharepoint"], indirect=True)
def test_repeated_blank_confirmation(folder):
    _, populate, source, known, _, denied = folder
    populate(2)

    def blank():
        denied.clear()
        populate(2, blank=[1])

    check_blank_retry(
        source, known, blank, lambda: denied.add(("1", 423)), lambda: populate(2, first_body=b"y")
    )


@pytest.mark.parametrize("folder", ["dropbox", "onedrive", "sharepoint"], indirect=True)
@pytest.mark.parametrize("case", ["missing", "blank", "replacement"])
def test_retry_during_deletion_confirmation(folder, case):
    _, populate, source, known, calls, denied = folder
    items = populate(2)
    for batch in source([]).content(None):
        known.update((r["root_id"], r["source_revision"]) for r in batch.changes.to_pylist())
    denied.add(("Bearer primary", "1"))
    cursor = list(source([], full=True).content(None))[-1].cursor
    reader = source([], full=True)
    documents = reader.documents

    denied.clear()
    if case == "blank":
        populate(2, blank=[1])
    else:
        del items["1"]

    def walks():
        yield from documents()
        populate(2, first_body=b"y" if case == "replacement" else b"x")
        if case == "missing":
            denied.add(("Bearer primary", "1"))
        elif case == "blank":
            denied.add(("1", 423))

    reader.documents = walks
    batches = list(reader.content(cursor))
    assert not any(b.changes.num_rows for b in batches)
    if batches:
        cursor = batches[-1].cursor
    denied.clear()
    changes = [r for b in source([]).content(cursor) for r in b.changes.to_pylist()]
    assert ("download", "1") in calls
    if case == "replacement":
        [replacement] = changes
        assert replacement["sections"][0]["text"] == "Úvod 東京.md\n\ny"


@pytest.mark.parametrize("folder", ["dropbox", "onedrive", "sharepoint"], indirect=True)
def test_full_retry_batches(folder):
    provider, populate, source, known, calls, denied = folder
    items = populate(509)
    for batch in source([]).content(None):
        known.update((r["root_id"], r["source_revision"]) for r in batch.changes.to_pylist())
    denied.update(("Bearer primary", str(i)) for i in range(258, 509))
    cursor = list(source([], full=True).content(None))[-1].cursor
    denied.clear()
    denied.add(("Bearer primary", "1"))
    for i in range(2, 257):
        if provider == "dropbox":
            items[str(i)]["rev"] = "a" * 64
        else:
            items[str(i)]["eTag"] = "changed"
    batches = list(source([], full=True).content(cursor))
    assert max(len(b.cursor.encode()) for b in batches) <= MAX_CURSOR_BYTES
    # The first batch still has all 251 earlier downloads outstanding.
    assert batches[0].changes.num_rows == 256
    for i in [*range(2, 258), 509]:
        del items[str(i)]
    denied.update(("Bearer primary", key) for key in items)
    reader = source([], related_cursors=[batches[0].cursor])
    assert not next(reader.members(None)).users
    denied.clear()
    for i in range(258, 508):
        del items[str(i)]
    next(source([], related_cursors=[batches[-1].cursor]).members(None))
    assert [calls.count(("download", i)) for i in ("1", "508")] == [4, 2]


@pytest.mark.parametrize("folder", ["onedrive", "sharepoint"], indirect=True)
@pytest.mark.parametrize("nested", [False, True])
def test_graph_file_permissions(folder, nested, monkeypatch):
    _, populate, source, known, calls, denied = folder
    items = populate(3)
    if nested:
        for item in items.values():
            item["parentReference"] = {"driveId": "b!docs", "id": "child"}

    def api():
        return source([], nested=nested)

    def readable():
        return [bool(g.readers) for g in next(api().permissions(None)).documents]

    for batch in api().content(None):
        known.update((r["root_id"], r["source_revision"]) for r in batch.changes.to_pylist())
    assert readable() == [True, True, True]
    normal = calls.copy()
    assert calls.count(("download", "2")) == 2
    items["1"]["eTag"] = "new"
    for status in (302, 400, 403, 404, 409, 410, 412, 413, 416, 422, 423, 451, "short"):
        denied.add(("2", status))
        assert readable() == [False, False, True]
        assert len(next(api().members(None)).users) == 1
        denied.clear()
    items["1"]["eTag"] = "9"
    assert readable() == [True, True, True] and calls == normal

    monkeypatch.setattr("time.sleep", lambda _: None)
    for key, status in (
        ("2", 401),
        ("2", 429),
        ("2", 500),
        ("2", 502),
        ("2", 503),
        ("folder", 403),
    ):
        denied.add((key, status))
        with pytest.raises(ValueError, match=r"http_failure|rate_limited|transient_failure"):
            readable()
        denied.clear()


@pytest.mark.parametrize("folder", ["onedrive", "sharepoint"], indirect=True)
def test_graph_quarantine(folder, monkeypatch):
    provider, populate, source, known, calls, denied = folder
    lists = 4 if provider == "sharepoint" else 1
    items = populate(3)
    cursor = None

    def sync(full=False):
        nonlocal cursor
        rows = []
        for batch in source([], full=full).content(None if full else cursor):
            cursor = batch.cursor
            rows.extend(batch.changes.to_pylist())
        return rows

    first, middle, last = sync()
    assert len(calls) == lists + 6
    known.update((row["root_id"], row["source_revision"]) for row in (first, middle, last))
    assert not sync() and len(calls) == lists
    items["2"]["eTag"] = "new"
    items["3"]["eTag"] = "edited"
    denied.add(("2", 404))
    bad, edited = sync()
    assert bad["root_id"] == middle["root_id"] and bad["source_revision"].startswith("invalid:")
    assert not bad["readers"] and bad["permission_revision"] == "fyrr:require-proof:v1"
    assert edited["root_id"] == last["root_id"] and edited["sections"][0]["text"] != "\0"
    known[edited["root_id"]] = edited["source_revision"]
    assert set(next(source([]).listing(None)).root_ids) == known.keys()
    grants = next(source([]).permissions(None)).documents
    assert {g.root_id for g in grants if g.readers} == {first["root_id"], last["root_id"]}
    for status in (400, 403, 410, 412, 423):
        denied.clear()
        denied.add(("2", status))
        assert sync() == [bad] and len(calls) == lists + 1
    denied.clear()
    [restored] = sync()
    assert restored["root_id"] == middle["root_id"] and restored["sections"][0]["text"] != "\0"
    assert len(calls) == lists + 2
    known[restored["root_id"]] = restored["source_revision"]
    denied.add(("2", 404))
    assert sync(full=True) == [bad]
    assert sync() == [bad]
    denied.clear()
    assert not sync() and len(calls) == lists + 2
    assert not sync() and len(calls) == lists

    monkeypatch.setattr("time.sleep", lambda _: None)
    for status in (401, 429, 503):
        denied.clear()
        denied.add(("2", status))
        with pytest.raises(ValueError, match=r"http_failure|rate_limited|transient_failure"):
            sync(full=True)
    for status in (401, 403):
        denied.clear()
        denied.add(("folder", status))
        with pytest.raises(ValueError, match="http_failure"):
            sync()
        assert len(calls) == lists


@pytest.mark.parametrize("folder", ["onedrive", "sharepoint"], indirect=True)
@pytest.mark.parametrize("flush", [False, True])
def test_graph_repeated_failure_keeps_missing_files(folder, flush, monkeypatch):
    _, populate, source, known, calls, denied = folder
    items = populate(3)
    cursor = None

    def sync(full=False):
        nonlocal cursor
        for batch in source(full=full).content(None if full else cursor):
            cursor = batch.cursor
            yield from batch.changes.to_pylist()

    known.update((row["root_id"], row["source_revision"]) for row in sync())
    denied.add(("2", 404))
    [bad] = sync(full=True)
    assert bad["source_revision"].startswith("invalid:")
    del items["1"], items["3"]
    if flush:
        monkeypatch.setattr(_snapshot, "BATCH_SECONDS", 0)
    for _ in range(2):
        rows = []
        with pytest.raises(ValueError, match="http_failure"):
            rows.extend(sync())
        assert rows == [bad] and ("download", "2") in calls
    denied.clear()
    deletes = list(sync())
    assert ("download", "2") in calls
    assert {row["root_id"] for row in deletes if row["op"] == "delete"} == known.keys() - {
        bad["root_id"]
    }

    # A new empty text file needs no download. Check the edited file
    # before confirming either missing sibling, also on a resumed walk.
    items["2"]["eTag"] = "edited"
    items["4"] = dict(items["2"], id="4", name="empty.md", size=0)
    denied.add("Bearer primary")
    for _ in range(2):
        rows = []
        with pytest.raises(ValueError, match="http_failure"):
            rows.extend(sync())
        assert all(row["op"] != "delete" for row in rows)
        assert ("download", "2") in calls and ("download", "4") not in calls


@pytest.mark.parametrize("folder", ["onedrive", "sharepoint"], indirect=True)
@pytest.mark.parametrize("case", ["facets", "names", "ignored"])
def test_graph_listing_changes(folder, case):
    _, populate, source, known, calls, _ = folder
    items = populate(3)

    def sync():
        return [r for batch in source().content(None) for r in batch.changes.to_pylist()]

    known.update((row["root_id"], row["source_revision"]) for row in sync())
    if case == "facets":
        items["2"]["folder"] = {}
        with pytest.raises(ValueError, match="onedrive_item_invalid"):
            sync()
        items["2"]["file"] = None
        [gone] = sync()
        assert gone["op"] == "delete" and gone["root_id"].endswith(":2")
    elif case == "names":
        names = ["invoice%2F2024.txt", "　議事録.txt"]
        for key, name in enumerate(names, 1):
            items[str(key)].update(name=name, eTag="changed")
        assert [row["sections"][0]["text"] for row in sync()] == [n + "\n\nx" for n in names]
    else:
        populate(2, name="IMG%2F1.png")["2"]["name"] = "unused/path.png"
        rows = sync()
        assert {row["root_id"] for row in rows if row["op"] == "delete"} == known.keys()
        assert not any(isinstance(c, tuple) for c in calls)


@pytest.mark.parametrize("folder", ["onedrive", "sharepoint"], indirect=True)
def test_graph_unreadable_listing(folder):
    _, populate, source, known, calls, denied = folder
    items = populate(2, name="../hidden.md")
    denied.add(("2", 404))
    known["absent"] = "old"
    batches = source().content(None)
    rows = next(batches).changes.to_pylist()
    assert len(rows) == 2 and all(r["sections"][0]["text"] == "\0" for r in rows)
    assert ("download", "1") not in calls
    with pytest.raises(ValueError, match="http_failure"):
        for batch in batches:
            assert not batch.changes.num_rows
    with pytest.raises(ValueError, match="http_failure"):
        list(source().listing(None))
    items["1"]["name"] = "Čtení 東京.md"
    denied.clear()
    items["2"]["id"] = "1"
    with pytest.raises(ValueError, match="invalid_snapshot"):
        list(source().content(None))

    denied.add(("2", 404))
    populate(2, blank=[1])
    known.clear()
    cursor = None
    for full in (False, False, True):
        batches = list(source(full=full).content(None if full else cursor))
        [row] = [r for batch in batches for r in batch.changes.to_pylist()]
        assert row["root_id"].endswith(":2") and row["sections"][0]["text"] == "\0"
        if cursor and not full:
            assert ("download", "1") not in calls
        cursor = batches[-1].cursor
    assert next(source(full=True).listing(None)).root_ids == [row["root_id"]]


@pytest.mark.parametrize("folder", ["onedrive", "sharepoint"], indirect=True)
def test_graph_retries_fully_flushed_quarantine(folder, monkeypatch):
    _, populate, source, known, calls, denied = folder
    populate(1)
    [old] = next(source().content(None)).changes.to_pylist()
    known[old["root_id"]] = old["source_revision"]
    # Neither the replacement nor the new file has a published listing stamp.
    populate(2, version="new")
    denied.update({("1", 404), ("2", 404)})
    monkeypatch.setattr(_snapshot, "BATCH_SECONDS", 0)
    cursor = None
    rows = []
    with pytest.raises(ValueError, match="http_failure"):
        for batch in source().content(None):
            cursor = batch.cursor
            rows.extend(batch.changes.to_pylist())
    assert len(rows) == 2 and all(r["source_revision"].startswith("invalid:") for r in rows)
    denied.clear()
    rows = [r for batch in source().content(cursor) for r in batch.changes.to_pylist()]
    assert len(rows) == 2 and all(r["sections"][0]["text"] != "\0" for r in rows)
    assert [c for c in calls if isinstance(c, tuple)] == [("download", "1"), ("download", "2")]


@pytest.mark.parametrize("folder", ["onedrive", "sharepoint"], indirect=True)
@pytest.mark.parametrize("nested", [False, True])
def test_graph_resume_download_failure(folder, monkeypatch, nested):
    provider, populate, source, known, calls, denied = folder
    items = populate(4, blank=[1])
    if nested:
        for item in items.values():
            item["parentReference"] = {"driveId": "b!docs", "id": "child"}
    denied.add(("2", 412))
    monkeypatch.setattr(_http, "MAX_PAGES", 4 + nested + 3 * (provider == "sharepoint"))
    cursor = None
    with pytest.raises(ValueError, match="request_limit"):
        for batch in source(nested=nested).content(cursor):
            cursor = batch.cursor
            assert batch.changes.num_rows == 1
    assert cursor
    monkeypatch.setattr(_http, "MAX_PAGES", 10)
    for batch in source(nested=nested).content(cursor):
        cursor = batch.cursor
        for row in batch.changes.to_pylist():
            known[row["root_id"]] = row["source_revision"]
    assert len(known) == 2 and ("download", "2") not in calls
    denied.clear()
    rows = [r for batch in source(nested=nested).content(cursor) for r in batch.changes.to_pylist()]
    assert len(rows) == 1 and rows[0]["root_id"].endswith(":2")
    assert [c for c in calls if isinstance(c, tuple)] == [("download", "2")]


def test_resume_past_request_limit(folder):
    provider, populate, source, known, calls, _ = folder
    count = _http.MAX_PAGES + 1
    populate(count)
    cursor = None

    def sync():
        nonlocal cursor
        for batch in source().content(cursor):
            cursor = batch.cursor
            known.update(
                zip(
                    batch.changes["root_id"].to_pylist(),
                    batch.changes["source_revision"].to_pylist(),
                    strict=True,
                )
            )

    # Graph needs a metadata check after every download, so it takes three runs.
    for _ in range(2 if provider in ("onedrive", "sharepoint") else 1):
        before = len(known)
        with pytest.raises(ValueError, match="request_limit"):
            sync()
        assert len(calls) == _http.MAX_PAGES and before < len(known) < count
    sync()
    assert len(known) == count
    listing = list(source().listing(None))
    assert listing[-1].complete and sum(len(batch.root_ids) for batch in listing) == count
    assert not any(isinstance(call, tuple) for call in calls)

    if provider == "box":
        # No content row can carry progress until after 10,000 whitespace files.
        known.clear()
        cursor = None
        populate(count, blank=range(1, count))
        with pytest.raises(ValueError, match="request_limit"):
            sync()
        assert not known and cursor and len(cursor.encode()) <= MAX_CURSOR_BYTES
        sync()
        last = f"box:42:{count}"
        assert set(known) == {last}
        sync()
        assert not any(isinstance(call, tuple) for call in calls)
        # One formerly blank file gains text. The last file disappears.
        populate(count - 1, version="8", blank=range(2, count))
        rows = [r for batch in source().content(cursor) for r in batch.changes.to_pylist()]
        assert [(r["op"], r["root_id"]) for r in rows] == [
            ("upsert", "box:42:1"),
            ("delete", last),
        ]
        assert calls.count("/2.0/folders/42/items") == 20


@pytest.mark.parametrize(
    ("folder", "case"),
    [("box", case) for case in ("changed", "mixed", "quarantined", "slow", "blank-only", "full")]
    + [
        ("onedrive", "blocked"),
        ("sharepoint", "blocked"),
        ("onedrive", "refused"),
        ("onedrive", "many-refused"),
        ("onedrive", "replay-limit"),
        ("box", "replay-timeout"),
    ],
    indirect=["folder"],
)
def test_resume_without_indexed_text(folder, case, monkeypatch):
    provider, populate, source, known, calls, denied = folder
    count = _http.MAX_PAGES + 1
    cursor = None
    quarantined = []
    refused = set()

    def sync():
        nonlocal cursor
        for batch in source().content(cursor):
            cursor = batch.cursor
            assert len(cursor.encode()) <= MAX_CURSOR_BYTES
            for row in batch.changes.to_pylist():
                root = row["root_id"]
                if row["op"] == "delete":
                    del known[root]
                elif row["source_revision"].startswith("invalid:"):
                    quarantined.append(root)
                elif root not in refused:
                    # A writer-side embedding refusal leaves no durable revision.
                    known[root] = row["source_revision"]

    if case == "blocked":
        populate(count, blocked=count - 1)
        with pytest.raises(ValueError, match="request_limit"):
            sync()
        assert len(calls) == _http.MAX_PAGES and not known
        sync()
        assert len(quarantined) == len(set(quarantined)) == count - 1
        assert len(known) == 1 and ("download", str(count)) in calls
        sync()
        assert len(calls) == 11 + 3 * (provider == "sharepoint")
    elif case == "full":
        populate(257)
        sync()
        prior = range(1, 257)
        populate(257, version="8", other_version="8", bad=prior)
        denied.add("257")
        with pytest.raises(ValueError, match="http_failure"):
            sync()
        assert len(quarantined) == 256
        denied.clear()
        sync()
        assert len(quarantined) == 256
        assert [c for c in calls if isinstance(c, tuple)] == [("download", "257")]
    elif case in ("refused", "many-refused"):
        many = case == "many-refused"
        count = count if many else 6001
        files = range(5, 134) if many else [5]
        refused.update(f"onedrive:b!docs:{n}" for n in files)
        populate(count, blank=set(range(1, count)) - set(files))
        if many:
            known["onedrive:b!docs:5"] = "old"
            with pytest.raises(ValueError, match="request_limit"):
                sync()
        with pytest.raises(ValueError, match="request_limit"):
            sync()
        sync()
        assert f"onedrive:b!docs:{count}" in known
        if many:
            assert known["onedrive:b!docs:5"] == "old"
        sync()
        assert [c for c in calls if isinstance(c, tuple)] == [("download", str(n)) for n in files]
    elif case in ("replay-limit", "replay-timeout"):
        slow = case == "replay-timeout"
        n = 600 if slow else 5100
        # Fit the mandatory checkpoint but drop the optional readable mask.
        monkeypatch.setattr(_delegated, "MAX_CURSOR_BYTES", 160 if slow else 900)
        bad = [*range(1, n), n + 1]
        root = f"box:42:{n}" if slow else f"onedrive:b!docs:{n}"
        refused.add(root)
        populate(n + 1, bad=bad)
        if not slow:
            with pytest.raises(ValueError, match="request_limit"):
                sync()
        sync()
        assert not known and len(quarantined) == n
        refused.clear()
        # Extend the group while recovering the refused text, with the
        # optional mask still missing. Only a new quarantine changes the IDs.
        if slow:
            populate(n + 3, bad=[*bad, n + 3])
            monkeypatch.setattr(_snapshot, "monotonic", lambda: len(calls) * 0.2)
            batches = source().content(cursor)
            batch = next(batches)
            batches.close()
            assert not batch.changes.num_rows and 60 <= len(calls) * 0.2 < 75
            cursor = batch.cursor
        else:
            populate(n + 2, bad=bad, blank=[n + 2])
            with pytest.raises(ValueError, match="request_limit"):
                sync()
            assert len(calls) == _http.MAX_PAGES
        sync()
        assert root in known and ("download", "1") not in calls
        assert len(quarantined) == n + slow
        if slow:
            assert f"box:42:{n + 2}" in known and len(calls) * 0.2 < 75
        sync()
        assert not any(isinstance(call, tuple) for call in calls)
    elif case == "changed":
        # The first run's pending documents all turn blank before commit.
        populate(count)
        with pytest.raises(ValueError, match="request_limit"):
            sync()
        pending = len(known)
        populate(count, version="8", other_version="8", blank=range(1, pending + 1))
        for _ in range(2):
            with pytest.raises(ValueError, match="request_limit"):
                sync()
            assert "box:42:1" in known
        sync()
        assert len(known) == count - pending and "box:42:1" not in known
        assert calls.count("/2.0/folders/42/items") == 22
        populate(count, version="7", other_version="8", blank=range(2, pending + 1))
        sync()
        assert "box:42:1" in known
    elif case == "mixed":
        bad = [1, *range(90, count, 100)]
        populate(count, blank=range(1, count), bad=bad)
        with pytest.raises(ValueError, match="request_limit"):
            sync()
        sync()
        assert quarantined == [f"box:42:{n}" for n in bad]
        assert set(known) == {f"box:42:{count}"}
        populate(count, version="8", blank=range(2, count), bad=bad[1:])
        sync()
        assert "box:42:1" in known
    elif case == "quarantined":
        # A bad replacement keeps the last published text. A blank one
        # still needs a second read, even in the same checkpoint block.
        bad = range(1, 9990)
        prior = {f"box:42:{n}": "old" for n in bad}
        known.update(prior)
        known["box:42:9990"] = "old"
        populate(count, version="8", other_version="8", blank=range(1, 9991), bad=bad)
        with pytest.raises(ValueError, match="request_limit"):
            sync()
        sync()
        assert quarantined == list(prior)
        assert len(known) == count - 1 and prior.items() <= known.items()
        assert "box:42:9990" not in known and calls.count(("download", "9990")) == 1
        sync()
        assert len(calls) == 11 and quarantined == list(prior)
        populate(count, version="7", other_version="8", blank=range(2, 9991), bad=bad[1:])
        sync()
        assert known["box:42:1"] != "old"
        assert quarantined == list(prior)
    elif case == "slow":
        # One block alone takes longer than the 75-second worker deadline.
        populate(600, blank=range(1, 601))
        monkeypatch.setattr(_snapshot, "monotonic", lambda: len(calls) * 0.2)
        batches = source().content(None)
        batch = next(batches)
        assert not batch.changes.num_rows and 60 <= len(calls) * 0.2 < 75
        batches.close()
        cursor = batch.cursor
        sync()
        assert ("download", "1") not in calls and len(calls) * 0.2 < 75
        # Each walk fits in 75 seconds on its own, but not together.
        monkeypatch.setattr(_snapshot, "monotonic", lambda: len(calls) * 0.05)
        populate(900, blank=range(1, 901))
        known.update({f"box:42:{n}": "old" for n in range(1, 901)})
        batches = source().content(None)
        batch = next(batches)
        assert not batch.changes.num_rows and len(calls) * 0.05 < 75
        batches.close()
        cursor = batch.cursor
        sync()
        assert not known and calls.count(("download", "1")) == 1
    else:
        populate(1, blank=[1])
        sync()
        first = cursor
        populate(2, blank=[1, 2])
        sync()
        assert cursor and cursor != first and not known
        sync()
        assert len(calls) == 1
