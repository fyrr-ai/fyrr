"""Cloud recording scans through the installed Zoom provider and a loopback API."""

from dataclasses import asdict
from itertools import product
from typing import Any
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving, WorldAdapter

from fyrr_connectors import _http, runtime, testkit
from fyrr_connectors.config import ConfigError
from fyrr_connectors.zoom.config import Scope

SCOPE = {"host_id": "host1", "from_date": "2026-03-01", "to_date": "2026-03-10"}
BODY = (
    "\ufeffWEBVTT\r\n\r\n1\r\n00:00:00.000 --> 00:00:01.100\r\nEva: Příliš\r\nžlutý\r\n\r\n"
    "00:00:01.100 --> 00:00:02.500\r\nYuki: 東京\r\n"
).encode()
NEXT = "opaque+/="


@pytest.fixture
def zoom(monkeypatch):
    monkeypatch.setenv("FYRR_ZOOM_TOKEN", "synthetic")
    file = {
        "id": "file1",
        "meeting_id": "/abc+==",
        "status": "completed",
        "file_type": "TRANSCRIPT",
        "file_extension": "VTT",
        "recording_type": "audio_transcript",
        "file_size": len(BODY),
        "play_url": "https://zoom.us/rec/play/secret?pwd=hidden",
    }
    meeting = {
        "uuid": file["meeting_id"],
        "host_id": "host1",
        "type": 8,
        "topic": "Standup",
        "start_time": "2026-03-10T09:00:00Z",
        "recording_play_passcode": "hidden",
        "share_url": "https://zoom.us/rec/share/secret?pwd=hidden",
        "recording_count": 1,
        "recording_files": [file],
    }
    last = {
        "from": SCOPE["from_date"],
        "to": SCOPE["to_date"],
        "total_records": 2,
        "page_count": 2,
        "next_page_token": "",
        "meetings": [meeting],
    }
    other = dict(
        meeting, uuid="previous", recording_files=[{"file_type": "CC", "file_extension": "VTT"}]
    )
    first = dict(last, next_page_token=NEXT, meetings=[other])
    download: list[Any] = [200, BODY, {}]

    views = {"Bearer synthetic": (first, last, download)}
    calls = []

    class Handler(JsonHandler):
        def do_GET(self):
            auth = self.headers.get("Authorization")
            calls.append(auth)
            if auth not in views:
                return self.send_json(401, {})
            start, end, response = views[auth]
            url = urlsplit(self.path)
            if url.path == "/v2/users/host1/recordings":
                query = parse_qs(url.query, keep_blank_values=True)
                token = query.pop("next_page_token", [])
                if token in ([], [NEXT]) and query == {
                    "from": [SCOPE["from_date"]],
                    "to": [SCOPE["to_date"]],
                    "recording_source_type": ["cloud_recording_only"],
                }:
                    return self.send_json(200, end if token else start)
            if self.path == "/rec/download/good":
                return self.send_json(200, BODY)
            if self.path == "/rec/download/opaque.token":
                return self.send_json(*response)
            self.send_json(400, {})

    with Serving(Handler) as server:
        file["download_url"] = server.endpoint + "/rec/download/opaque.token"

        settings = {"api_endpoint": server.endpoint, "access_token": {"env": "FYRR_ZOOM_TOKEN"}}

        def run(kind="reconcile"):
            return testkit.run_sync(
                "zoom",
                kind,
                source_id="zoom-standup",
                scope=SCOPE,
                settings=settings,
            )

        yield run, first, last, meeting, file, download, views, settings, calls


def test_transcript_snapshot(zoom):
    run, first, _, _, _, download, *_ = zoom
    result = run("content")
    assert result.record_batches[0].num_rows == 1
    (row,) = result.documents[0]["body"]["changes"]
    assert row["root_id"] == "zoom:host1:/abc+==:file1"
    assert row["readers"] == ["grp:testkit"]
    assert row["sections"] == [{"text": "Standup\n\nEva: Příliš\nžlutý\nYuki: 東京"}]
    assert row["metadata"] == {
        "source_type": "zoom-transcript",
        "source_uri": "https://zoom.us/recording",
        "title": "Standup",
        "project": "host1",
        "updated_at": "2026-03-10T09:00:00Z",
        "labels": [],
    }
    download[1] = BODY.replace(b"Eva", b"Ada")
    (edited,) = run("content").documents[0]["body"]["changes"]
    assert edited["root_id"] == row["root_id"]
    assert edited["source_revision"] != row["source_revision"]
    first["meetings"][0]["type"] = 99  # Uploaded in the web portal.
    assert run().documents[-1]["body"]["root_ids"] == [row["root_id"]]
    first.update(total_records=0, page_count=0, meetings=[], next_page_token="")
    empty = run().documents[-1]["body"]
    assert empty["complete"] and empty["root_ids"] == []


def test_invalid_snapshot(zoom):
    run, first, last, meeting, file, download, *_ = zoom
    for target, patch, code in [
        (first, {"next_page_token": ""}, "page_invalid"),
        (last, {"next_page_token": NEXT}, "page_invalid"),
        (last, {"total_records": 3}, "page_invalid"),
        (last, {"page_count": 1}, "page_invalid"),
        (last, {"from": "2026-02-01"}, "page_invalid"),
        (meeting, {"uuid": "previous"}, "meeting_invalid"),
        (meeting, {"host_id": "other"}, "meeting_invalid"),
        (meeting, {"start_time": "2026-03-01T00:00:00+01:00"}, "meeting_invalid"),
        (meeting, {"type": 96}, "meeting_invalid"),
        (meeting, {"start_time": "bad"}, "meeting_invalid"),
        (meeting, {"uuid": None}, "meeting_invalid"),
        (file, {"id": None}, "file_invalid"),
        (meeting, {"recording_count": 2}, "meeting_invalid"),
        (file, {"meeting_id": "other"}, "file_invalid"),
        (file, {"status": "processing"}, "file_invalid"),
        (file, {"can_download": False}, "file_invalid"),
        (file, {"deleted_time": "2026-03-11T00:00:00Z"}, "file_invalid"),
        (file, {"file_type": "UNKNOWN"}, "file_invalid"),
        (file, {"file_size": len(BODY) + 1}, "size_mismatch"),
    ]:
        saved = target.copy()
        target.update(patch)
        with pytest.raises(ValueError, match=f"^zoom_{code}$"):
            run()
        target.clear()
        target.update(saved)
    for data in (b"<html>Sign in", b"WEBVTT\n\ninvalid", BODY[:-1] + b"\xff"):
        file["file_size"] = len(data)
        download[1] = data
        with pytest.raises(ValueError, match=r"^zoom_vtt_invalid$"):
            run()


def test_quarantine_transcript(zoom):
    run, _, _, meeting, file, download, views, *_ = zoom
    good = dict(file, download_url=file["download_url"].replace("opaque.token", "good"))
    meeting.update(
        recording_count=3, recording_files=[dict(good, id="a"), file, dict(good, id="z")]
    )
    for status, body, size in [
        (404, b"", 1),
        (410, b"", 1),
        (200, b"WEBVTT\n\ninvalid", 15),
        (200, b"", _http.MAX_RESPONSE + 1),
        (200, b"\xff", 1),
    ]:
        file["file_size"] = size
        download[:2] = status, body
        for _ in range(2):
            first, middle, last = run("content").documents[0]["body"]["changes"]
            assert middle["sections"] == [{"text": "\0"}]
            assert first["sections"] == last["sections"] != middle["sections"]
        assert run().documents[0]["body"]["root_ids"] == [
            r["root_id"] for r in (first, middle, last)
        ]
    for status, code in [(403, "http_failure"), (429, "rate_header_invalid")]:
        download[0] = status
        with pytest.raises(ValueError, match=f"^{code}$"):
            run("content")
    meeting.update(recording_count=1, recording_files=[file])
    download[0] = 200
    with pytest.raises(ValueError, match=r"^zoom_vtt_invalid$"):
        run("content")
    views.clear()
    with pytest.raises(ValueError, match=r"^http_failure$"):
        run("content")


def test_download_boundary(zoom, monkeypatch):
    run, _, _, _, file, download, *_ = zoom
    url = file["download_url"]
    for path in ("..", "%2e%2e", "../x", "token?pwd=hidden", "a#frag", "a\\b"):
        file["download_url"] = url.replace("opaque.token", path)
        with pytest.raises(ValueError, match=r"^zoom_download_invalid$"):
            run()
    file["download_url"] = "https://zoom.us.invalid/rec/download/opaque.token"
    with pytest.raises(ValueError, match=r"^invalid_download_origin$"):
        run()
    file["download_url"] = url
    download[:] = [302, b"", {"Location": "https://zoom.us.invalid/file"}]
    with pytest.raises(ValueError, match=r"^invalid_download_redirect$"):
        run()

    # Exercise a signed URL without making a network request to Zoom.
    signed = "https://cdn.zoom.us/signed?key=test"
    download[:] = [302, b"", {"Location": signed, "Set-Cookie": "session=test"}]
    original = _http.session
    requests = []

    def answer(request):
        requests.append(request)
        return 200, BODY, {}

    def session(headers=None):
        opened = original(headers)
        opened.mount("https://", WorldAdapter(answer))
        return opened

    monkeypatch.setattr(_http, "session", session)
    run("content")
    [request] = requests
    assert request.url == signed
    assert "Authorization" not in request.headers and "Cookie" not in request.headers


def test_explicit_scope():
    for patch in (
        {"host_id": "me"},
        {"host_id": "host1\n"},
        {"host_id": "user@example.org"},
        {"from_date": "2026-02-29"},
        {"from_date": "2026-03-11"},
        {"to_date": "2026-04-01"},
    ):
        with pytest.raises(ConfigError):
            Scope.parse({**SCOPE, **patch})


def test_delegated_transcripts(zoom, monkeypatch):
    _, first, last, meeting, file, download, views, settings, calls = zoom
    profiles = []
    for user in ("alice", "bob"):
        env = "FYRR_ZOOM_" + user.upper()
        monkeypatch.setenv(env, user)
        profiles.append({"user_id": user, "access_token": {"env": env}})
    settings["profiles"] = profiles
    source = {
        "source_id": "eng",
        "provider": "zoom",
        "permissions": "sync",
        "settings": settings,
        "scope": SCOPE,
        "limits": asdict(testkit.DEFAULT_LIMITS),
    }
    # The first transcript remains visible in a valid subset. A broken second
    # page must instead discard even the first transcript for that reader.
    second = dict(meeting, uuid="second", recording_files=[dict(file, meeting_id="second")])
    start = dict(first, meetings=[meeting])
    end = dict(last, meetings=[second])
    states = {
        "full": (start, end, download),
        "bad": (start, dict(end, meetings=[dict(second, topic="")]), download),
        "edited": (start, end, [200, BODY.replace(b"Eva", b"Ada"), {}]),
        "subset": (start, first | {"next_page_token": ""}, download),
        "partial": (start, {}, download),
        "missing": (start, dict(end, meetings=[dict(second, uuid=None)]), download),
    }
    views["Bearer bob"] = states["full"]
    revisions = {}
    for version in ("full", "edited"):
        views["Bearer synthetic"] = states[version]
        [batch] = runtime.open_connector(source).content(None)
        rows = batch.changes.to_pylist()
        assert all(
            not r["readers"] and r["permission_revision"] == "fyrr:require-proof:v1" for r in rows
        )
        revisions[version] = {r["root_id"]: r["source_revision"] for r in rows}
    one, two = revisions["full"]
    assert all(revisions["full"][r] != revisions["edited"][r] for r in (one, two))
    assert calls == ["Bearer synthetic"] * 8

    def scan(version="full"):
        known = revisions[version]
        pages = iter([list(known.items())])
        return runtime.open_connector(
            source, revision_view=(lambda roots: known, lambda: next(pages, []))
        )

    # Reference views by root and rendered version, independent of revision hashes.
    visible = {
        "full": {one: "full", two: "full"},
        "edited": {one: "edited", two: "edited"},
        "subset": {one: "full"},
        "bad": {one: "full"},
        "partial": {},
        "missing": {},
    }
    for primary, alice, published in product(
        ("full", "edited", "subset", "bad"), states, revisions
    ):
        views["Bearer synthetic"] = states[primary]
        views["Bearer alice"] = states[alice]
        [batch] = scan(published).permissions(None)
        assert [grant.root_id for grant in batch.documents] == sorted((one, two))
        for grant in batch.documents:
            root = grant.root_id
            expected = tuple(
                f"usr:profile:eng:{user}"
                for user, state in (("alice", alice), ("bob", "full"))
                if visible[state].get(root) == visible[primary].get(root) == published
            )
            assert grant.readers == expected
            proof = f"fyrr:proof:v1:{revisions[published][root]}:"
            assert grant.permission_revision.startswith(proof) == bool(expected)

    views["Bearer synthetic"] = states["partial"]
    with pytest.raises(ValueError, match="zoom_page_invalid"):
        next(scan().permissions(None))
    views["Bearer synthetic"] = states["full"]
    views["Bearer alice"] = states["partial"]
    assert [user.id for user in next(scan().members(None)).users] == ["profile:eng:bob"]
    # An incomplete second meeting cannot prove its published transcript is gone.
    video = {"file_type": "MP4", "id": file["id"], "meeting_id": second["uuid"]}
    for patch, code in [
        ({"error": True}, "meeting"),
        ({"partial": True}, "meeting"),
        ({"truncated": True}, "meeting"),
        ({"recording_files": [video | {"meeting_id": "other"}]}, "file"),
        ({"recording_files": [video | {"recording_type": "audio_transcript"}]}, "file"),
        ({"recording_files": [video | {"file_extension": "vtt"}]}, "file"),
        ({"recording_files": [], "participant_audio_files": second["recording_files"]}, "meeting"),
        ({"recording_files": [], "participant_audio_files": [{"file_extension": "VTT"}]}, "file"),
        ({"recording_files": [], "participant_audio_files": [{"error": True}]}, "meeting"),
        ({"recording_files": [], "participant_audio_files": [{"meeting_id": "other"}]}, "file"),
        ({"recording_files": [video], "topic": " "}, "meeting"),
        ({"recording_files": [video | {"partial": True}]}, "meeting"),
        ({"recording_files": [second["recording_files"][0] | {"truncated": True}]}, "meeting"),
    ]:
        views["Bearer synthetic"] = (start, dict(end, meetings=[second | patch]), download)
        for method in ("content", "listing", "permissions"):
            with pytest.raises(ValueError, match=f"^zoom_{code}_invalid$"):
                next(getattr(scan(), method)(None))
    views["Bearer synthetic"] = states["subset"]
    [change] = next(scan().content(None)).changes.to_pylist()
    assert change["root_id"] == two and change["op"] == "delete"

    calls.clear()
    with monkeypatch.context() as patch:
        patch.setitem(profiles[0]["access_token"], "env", "FYRR_ZOOM_TOKEN")
        with pytest.raises(ConfigError, match="dedicated token"):
            scan()
    profiles[1]["user_id"] = "alice"
    with pytest.raises(ConfigError, match="duplicate user ID"):
        scan()
    assert not calls
