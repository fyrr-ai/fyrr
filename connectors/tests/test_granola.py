"""Synthetic responses checked against Granola API 1.8.0 on 2026-12-27.

https://docs.granola.ai/api-reference/openapi.json does not specify a license.
"""

import json
import sys
from dataclasses import asdict, replace
from urllib.parse import parse_qs, urlsplit

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import runtime, testkit

WHEN = "2026-01-27T15:30:00Z"
SCOPE = {"space_id": "spa_8kTq2mWxLp4Rz7", "folder_id": "fol_4y6LduVdwSKC27"}
LINK = "https://notes.granola.ai/d/f3e45e0f-24cc-480b-9a6c-8b1f5e3d7a2c"
USER = {"name": None, "email": "guest@example.org"}
SUMMARY = dict(
    id="not_1d3tmYTlCICgjy",
    object="note",
    title="Úterý",
    owner=USER,
    created_at=WHEN,
    updated_at=WHEN,
    deleted_at=None,
)
LINE = dict(speaker={"source": "microphone"}, text="東京 quartz", start_time=WHEN, end_time=WHEN)
NOTE = dict(
    SUMMARY,
    web_url=LINK,
    attendees=[USER],
    attachments=[],
    folder_membership=[],
    calendar_event=dict(
        event_title=None,
        invitees=[],
        organiser=None,
        calendar_event_id=None,
        scheduled_start_time=None,
        scheduled_end_time=None,
    ),
    summary_text="Budget",
    summary_markdown=None,
    private_notes_text="private",
    private_notes_markdown=None,
    transcript=[LINE],
)


def serve(notes, calls, *, broken=None):
    class Handler(JsonHandler):
        def do_POST(self):
            assert self.path == "/fake/request_log"
            self.send_json(200, {"result": calls})

        def do_GET(self):
            url = urlsplit(self.path)
            query = parse_qs(url.query)
            calls.append(self.path)
            if self.headers.get("Authorization") != "Bearer synthetic":
                return self.send_json(401, {})
            cursor = query.pop("cursor", [])
            i = int(cursor[0].removeprefix("a+b=")) if cursor else 0

            def page(key, items):
                more = i + 1 < len(items)
                data = {
                    key: items[i : i + 1],
                    "hasMore": more,
                    "cursor": f"a+b={i + 1}" if more else None,
                }
                if broken and broken[0] == key and i:
                    if broken[1] == 403:
                        return self.send_json(403, {"code": "FORBIDDEN"})
                    data.update(broken[1])
                self.send_json(200, data)

            if url.path == "/v1/notes":
                after = query.pop("updated_after", [""])[0]
                if query != {"page_size": ["30"], **{k: [v] for k, v in SCOPE.items()}}:
                    return self.send_json(400, {})
                return page(
                    "notes", [{k: n[k] for k in SUMMARY} for n in notes if n["updated_at"] > after]
                )
            key = url.path.split("/")[3]
            note = next(n for n in notes if n["id"] == key)
            if url.path == f"/v1/notes/{key}/transcript" and query == {"page_size": ["100"]}:
                return page("transcript", note["transcript"])
            if url.path == f"/v1/notes/{key}" and query == {"include": ["transcript"]}:
                if len(note["transcript"] or []) > 1:
                    return self.send_json(413, {"code": "TRANSCRIPT_TOO_LARGE"})
                return self.send_json(200, note)
            if url.path == f"/v1/notes/{key}" and not query:
                return self.send_json(200, dict(note, transcript=None))
            self.send_json(400, {})

    return Serving(Handler)


def test_notes(monkeypatch, subtests, request):
    monkeypatch.setenv("FYRR_GRANOLA_TOKEN", "synthetic")
    calls = []
    other = dict(NOTE, id="not_12345678901234", title=None, transcript=None)
    notes = [dict(NOTE, transcript=[LINE, dict(LINE, text="tulip")]), other]

    faults = []
    server = serve(notes, calls, broken=faults)
    request.addfinalizer(server.close)
    settings = dict(api_endpoint=server.endpoint, api_token={"env": "FYRR_GRANOLA_TOKEN"})

    def run(kind="content", broken=None, **options):
        faults[:] = broken or []
        try:
            return testkit.run_sync("granola", kind, settings=settings, scope=SCOPE, **options)
        finally:
            faults.clear()

    with pytest.raises(ValueError, match="invalid_page"):
        run("reconcile", ("notes", {"hasMore": 0}))
    with monkeypatch.context() as patch:
        patch.setattr("fyrr_connectors._http.MAX_PAGES", 1)
        with pytest.raises(ValueError, match="request_limit"):
            run("reconcile")
    first = run()
    one, two = first.documents[-1]["body"]["changes"]
    assert one["metadata"]["source_uri"] == LINK
    assert one["readers"] == ["grp:testkit"]
    assert one["sections"] == [{"text": "Úterý\n\nBudget\n\n東京 quartz\ntulip"}]
    assert two["sections"] == [{"text": "Budget"}]
    disabled = run(broken=("transcript", 403))
    assert disabled.documents[-1]["body"]["changes"][0]["sections"] == [{"text": "Úterý\n\nBudget"}]
    calls.clear()
    known = {row["root_id"]: row["source_revision"] for row in (one, two)}
    connector = runtime.open_connector(
        dict(
            source_id="meetings",
            provider="granola",
            permissions="fixed",
            settings=settings,
            readers=one["readers"],
            scope=SCOPE,
            limits=asdict(testkit.DEFAULT_LIMITS),
        ),
        revision_view=(lambda roots: known, None),
    )
    with subtests.test(case="unchanged overlap"):
        assert not list(connector.content(first.cursor))
        assert len(calls) == 7  # Two list pages, one inline note, one paged transcript.
    assert parse_qs(urlsplit(calls[0]).query)["updated_after"] == ["2026-01-27T15:29:59Z"]
    with subtests.test(case="same timestamp edit"):
        notes[0] = dict(NOTE, summary_text="Amended", transcript=[dict(LINE, text="plum")])
        [batch] = connector.content(first.cursor)
        [edit] = batch.changes.to_pylist()
        assert edit["sections"][0]["text"] == "Úterý\n\nAmended\n\nplum"
    notes[0] = dict(NOTE, updated_at="2026-01-27T15:40:00Z")
    other["web_url"] = "bad"
    [batch] = connector.content(first.cursor)
    edit, bad = batch.changes.to_pylist()
    assert edit["sections"][0]["text"] == "Úterý\n\nBudget\n\n東京 quartz"
    assert bad["sections"][0]["text"] == "\0"
    assert batch.cursor == first.cursor
    with subtests.test(case="same timestamp edit above a cursor held by quarantine"):
        known[edit["root_id"]] = edit["source_revision"]
        notes[0]["summary_text"] = "Revised"
        [retry] = connector.content(batch.cursor)
        revised, bad = retry.changes.to_pylist()
        assert revised["sections"][0]["text"] == "Úterý\n\nRevised\n\n東京 quartz"
        assert bad["sections"][0]["text"] == "\0"
        assert retry.cursor == first.cursor
    other["web_url"] = LINK
    other["deleted_at"] = WHEN
    removed = run().documents[-1]["body"]["changes"][-1]
    assert (removed["op"], removed["root_id"]) == ("delete", other["id"])
    assert run("reconcile").documents[-1]["body"]["root_ids"] == [one["root_id"]]
    with subtests.test(case="final list cursor"):
        assert run("reconcile", ("notes", {"cursor": "a+b=1"})).documents[-1]["body"]["complete"]
    with subtests.test(case="delete alongside quarantine"):
        notes[0] = dict(NOTE, title="Bad link", web_url="bad")
        [batch] = connector.content(first.cursor)
        bad, gone = batch.changes.to_pylist()
        assert bad["sections"][0]["text"] == "\0"
        assert (gone["op"], gone["root_id"]) == ("delete", other["id"])
    notes[0] = NOTE
    tombstone = dict(SUMMARY, id=other["id"], deleted_at=WHEN)
    for malformed in (
        *(
            {k: v for k, v in tombstone.items() if k != field}
            for field in ("title", "owner", "created_at")
        ),
        dict(tombstone, owner={"email": "guest@example.org"}),
        dict(tombstone, owner=dict(USER, email="invalid")),
        dict(tombstone, title=1),
        dict(tombstone, created_at="invalid"),
        dict(tombstone, updated_at="2026-01-27T15:30:12-24:00"),
        dict(tombstone, deleted_at="2026-01-27T15:30:12+00:99"),
    ):
        for kind in ("content", "reconcile"):
            with subtests.test(kind=kind, item=malformed), pytest.raises(ValueError):
                run(kind, ("notes", {"notes": [malformed]}))
    for fields in (
        {"hasMore": True},
        {"hasMore": 0},
        {"partial": True},
        {"notes": []},
        {"notes": [SUMMARY]},
        {"notes": [dict(SUMMARY, id=other["id"], deleted_at="bad")]},
    ):
        with subtests.test(fields=fields), pytest.raises(ValueError):
            run("reconcile", ("notes", fields))
    other["deleted_at"] = None
    for changes, broken in [
        ({"web_url": "https://notes.granola.ai@elsewhere.test/d/abc"}, None),
        ({"summary_text": "ž" * 60}, None),
        ({"transcript": [LINE, LINE]}, ("transcript", {"hasMore": True})),
        ({"transcript": [LINE, LINE]}, ("transcript", {"cursor": "extra"})),
    ]:
        with subtests.test(changes=changes):
            notes[0] = dict(NOTE, **changes)
            bad, good = run(
                broken=broken, limits=replace(testkit.DEFAULT_LIMITS, document_max_bytes=100)
            ).documents[-1]["body"]["changes"]
            assert bad["sections"] == [{"text": "\0"}]
            assert good["sections"] == two["sections"]


@pytest.mark.parametrize("max_rows", [1, 256])
@pytest.mark.parametrize("deleted", [False, True])
def test_content_batch_limits(monkeypatch, max_rows, deleted):
    monkeypatch.setenv("FYRR_GRANOLA_TOKEN", "synthetic")
    notes = [
        dict(NOTE, id=f"not_{i:014d}", deleted_at=WHEN if deleted else None)
        for i in range(max_rows + 1)
    ]
    with serve(notes, []) as server:
        result = testkit.run_sync(
            "granola",
            "content",
            scope=SCOPE,
            settings=dict(api_endpoint=server.endpoint, api_token={"env": "FYRR_GRANOLA_TOKEN"}),
            limits=replace(testkit.DEFAULT_LIMITS, max_rows=max_rows),
        )
    assert [len(batch) for batch in result.record_batches] == [max_rows, 1]
    assert result.documents[0]["cursor"]["end"] == "start"
    assert result.cursor != "start"


if __name__ == "__main__":
    with serve([NOTE], []) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
