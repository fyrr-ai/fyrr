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
        return testkit.run_sync("granola", kind, settings=settings, scope=SCOPE, **options)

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
    assert not list(connector.content(first.cursor))
    assert len(calls) == 2  # Two list pages, no details.
    assert parse_qs(urlsplit(calls[0]).query)["updated_after"] == ["2026-01-27T15:29:59Z"]
    notes[0] = dict(NOTE, updated_at="2026-01-27T15:40:00Z")
    [batch] = connector.content(first.cursor)
    [edit] = batch.changes.to_pylist()
    assert edit["sections"][0]["text"] == "Úterý\n\nBudget\n\n東京 quartz"
    other["deleted_at"] = WHEN
    removed = run().documents[-1]["body"]["changes"][-1]
    assert (removed["op"], removed["root_id"]) == ("delete", other["id"])
    assert run("reconcile").documents[-1]["body"]["root_ids"] == [one["root_id"]]
    for fields in (
        {"hasMore": True},
        {"hasMore": 0},
        {"partial": True},
        {"notes": []},
        {"cursor": "a+b=1"},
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
    ]:
        with subtests.test(changes=changes):
            notes[0] = dict(NOTE, **changes)
            bad, good = run(
                broken=broken, limits=replace(testkit.DEFAULT_LIMITS, document_max_bytes=100)
            ).documents[-1]["body"]["changes"]
            assert bad["sections"] == [{"text": "\0"}]
            assert good["sections"] == two["sections"]


if __name__ == "__main__":
    with serve([NOTE], []) as server:
        print(json.dumps({"endpoint": server.endpoint}), flush=True)
        sys.stdin.read()
