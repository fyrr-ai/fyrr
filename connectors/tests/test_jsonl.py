"""One complete export per source, including failures after a batch boundary."""

import logging
import runpy
from dataclasses import asdict, replace
from datetime import UTC, datetime
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest

from fyrr_connectors import host, runtime, testkit


def source(path, published):
    pages = iter([list(published.items())])
    return runtime.open_connector(
        {
            "source_id": "tickets",
            "provider": "jsonl",
            "permissions": "fixed",
            "readers": ["grp:support"],
            "scope": {"path": str(path)},
            "limits": asdict(replace(testkit.DEFAULT_LIMITS, max_rows=1)),
        },
        revision_view=(
            lambda roots: {key: published[key] for key in roots},
            lambda: next(pages, []),
        ),
    )


def test_onyx_export(tmp_path, monkeypatch, caplog):
    script = Path(__file__).parents[2] / "examples/move-from-onyx/export.py"
    export = runpy.run_path(str(script))
    snapshot = export["snapshot"]
    link = "https://tests.example.com/cases/view/42"
    text = SimpleNamespace(type="text", link=link, materialize_text=lambda: "Příliš 🦊")
    picture = SimpleNamespace(type="image")

    def case(key, *sections):
        return SimpleNamespace(
            id=key,
            file_id=None,
            title="Platby",
            doc_updated_at=datetime(2024, 1, 1, tzinfo=UTC),
            sections=sections,
            external_access=None,
            from_ingestion_api=False,
        )

    cases = [case("1", picture, text), case("2", text), case("3", picture)]
    counts = export["Counts"]()
    # Only the last newline takes the two UTF-8 lines over the limit.
    line = export["encode"](cases[1], counts, None)
    assert line.endswith(b"\n")
    monkeypatch.setitem(snapshot.__globals__, "MAX_BYTES", 2 * len(line) - 1)
    directory = tmp_path / "Nové případy"
    snapshot(directory, "private-42", lambda _: cases, counts)
    assert counts == export["Counts"](written=2, pictures=2, empty=1, parts=2)
    for part in (1, 2):
        path = directory / f"private-42-{part}.jsonl"
        result = testkit.run_sync(
            "jsonl",
            "content",
            source_id=f"cases-{part}",
            readers=["grp:finance"],
            scope={"path": str(path)},
        )
        (row,) = result.documents[0]["body"]["changes"]
        assert row["root_id"] == str(part)
        assert row["readers"] == ["grp:finance"]
        assert row["sections"][0]["text"] == "Platby\n\nPříliš 🦊"
        assert row["metadata"]["source_uri"] == link
        assert row["metadata"]["updated_at"] == "2024-01-01T00:00:00Z"

    failed = tmp_path / "failed"
    counts = export["Counts"]()
    with pytest.raises(export["Refused"]):
        snapshot(failed, "private-42", lambda _: [*cases, None, cases[0]], counts)
    assert counts.failed == 2
    assert not failed.exists()
    for skipped in (case("1"), case("1", picture)):
        for pair in ([skipped, cases[0]], [cases[0], skipped]):
            counts = export["Counts"]()
            with pytest.raises(export["Refused"]):
                snapshot(failed, "private-42", lambda _, pair=pair: pair, counts)
            assert counts.failed == counts.empty == 1
            assert not failed.exists()

    def dataset(stage):
        key = stage(BytesIO("jméno,částka\nŽofie,42\n".encode()), "text/csv")
        table = SimpleNamespace(type="tabular", csv_file_id=key, link="")
        yield case("4", text, table)

    snapshot(tmp_path / "tables", "private-61", dataset, export["Counts"]())
    result = testkit.run_sync(
        "jsonl", "content", scope={"path": str(tmp_path / "tables/private-61-1.jsonl")}
    )
    (row,) = result.documents[0]["body"]["changes"]
    assert row["sections"][0]["text"].endswith("jméno,částka\nŽofie,42\n")

    def unmatched(stage):
        stage(BytesIO(b"a,b"), "text/csv")
        yield cases[0]

    def swallowed(stage):
        closed = BytesIO()
        closed.close()
        with pytest.raises(export["TableError"]):
            stage(closed, "text/csv")
        yield cases[0]

    for load in (unmatched, swallowed):
        with pytest.raises(export["TableError"]):
            snapshot(failed, "private-42", load, export["Counts"]())
        assert not failed.exists()
    logger = logging.getLogger("onyx.utils.logger")

    def partial(_):
        yield cases[0]
        try:
            raise OSError
        except OSError as exc:
            logger.warning("Failed to fetch attachments for page %s: %s", 1, exc)

    attachment = "Error processing attachment %s: %s"
    confluence = "Attachment %s encountered error: %s"

    def reported(_, warning):
        yield cases[0]
        logger.warning(*warning)

    for warning in (
        ("Failed to fetch message email_id=%r; skipping", "2"),
        ("Skipping TestRail case because case id is missing or invalid: %s", None),
        ("Item without ID found, skipping",),
        ("Item %s details not found, skipping", "2"),
        (attachment, "a.csv", "Failed to download attachment: 500"),
        (attachment, {"unexpected": True}),
        (confluence, "a.txt", "Failed to process attachment: 404"),
        ("Jira bulk fetch returned %s of %s requested issues; skipped ids: %s", 1, 2, ["2"]),
        ("Zoom transcript for session %s occurrence %s has no download URL; skipping", "1", "2"),
    ):
        counts = export["Counts"]()
        with pytest.raises(export["Refused"]):
            snapshot(failed, "private-42", lambda _, w=warning: reported(_, w), counts)
        assert counts.failed == 1
        assert not failed.exists()
    with pytest.raises(export["Refused"]):
        snapshot(failed, "private-42", partial, export["Counts"]())

    def _process_page(_):
        yield cases[0]
        logger.warning(attachment, "a.zip", "Unsupported file type: a.zip")
        logger.warning(attachment, "b.txt", "No text extracted for b.txt")
        logger.warning(confluence, "b.txt", "No extractable text")
        logger.warning(
            "Skipping retrieval of %s because because page data is missing", "ri:blog-post"
        )

    counts = export["Counts"]()
    snapshot(tmp_path / "healthy", "private-42", _process_page, counts)
    assert counts.written == 1 and not counts.failed
    assert not any(record.name == logger.name for record in caplog.records)
    assert path.read_bytes() == line


def test_export(tmp_path):
    path = tmp_path / "staré lístky.jsonl"
    encoded = "https://%D9%85%D8%AB%D8%A7%D9%8424.example/4711"
    punycode = "https://xn--24-btdp0kd.example/4711"
    path.write_text(
        f'{{"id":"1","text":"old","url":"{encoded}"}}\n'
        f'{{"id":"2","text":"gone","url":"{punycode}"}}\n'
        '{"id":"3","text":"same"}\n'
    )
    result = testkit.run_sync(
        "jsonl", "content", source_id="tickets", readers=["grp:support"], scope={"path": str(path)}
    )
    initial = result.documents[0]["body"]["changes"]
    assert [row["metadata"]["source_uri"] for row in initial[:2]] == [encoded, punycode]
    published = {row["root_id"]: row["source_revision"] for row in initial}
    path.write_text(
        '{"id":"1","text":"Příliš 🦊","title":"Tiskárna","project":"IT","status":"open",'
        '"url":"https://tickets.example/1","updated_at":"2024-03-01T10:00:00+01:00"}\r\n'
        '{"id":"3","text":"same"}\n'
    )
    batches = source(path, published).content(None)
    first = next(batches)
    # Even the confirmation of a deletion must see the same validated file.
    path.write_bytes(b'{"id":"private')
    changes = [r for batch in (first, *batches) for r in batch.changes.to_pylist()]
    assert [(r["op"], r["root_id"]) for r in changes] == [("upsert", "1"), ("delete", "2")]
    row = changes[0]
    assert row["readers"] == ["grp:support"]
    assert row["sections"][0]["text"] == "Tiskárna\n\nPříliš 🦊"
    assert row["source_uri"] == "https://tickets.example/1"
    assert row["updated_at"].isoformat() == "2024-03-01T09:00:00+00:00"
    assert (row["title"], row["project"], row["status"]) == (
        "Tiskárna",
        "IT",
        "open",
    )
    path.write_text('{"id":"1","text":"🦊🦊🦊"}\n{"id":"2","text":"ok","url":"http://x.test"}\n')
    result = testkit.run_sync(
        "jsonl",
        "content",
        scope={"path": str(path)},
        limits=replace(testkit.DEFAULT_LIMITS, document_max_bytes=10),
    )
    assert [r["sections"][0]["text"] for r in result.documents[0]["body"]["changes"]] == [
        "\0",
        "2\n\nok",
    ]
    with pytest.raises(ValueError, match="fixed_readers_required"):
        testkit.run_sync("jsonl", "content", scope={"path": str(path)}, permissions="sync")


@pytest.mark.parametrize(
    "tail",
    [
        None,
        b"",
        b'{"id":"2","text":\n',
        b'{"id":"2","text":"private"}',
        b'{"id":"1","text":"private"}\n',
        b'{"id":"2","text":"ok","private":true}\n',
        b'{"id":"2"}\n',
        b'{"text":"private"}\n',
        b'{"id":2,"text":"private"}\n',
        b'{"id":"2","text":"","url":"file:///private"}\n',
        b'{"id":"2","text":"x","url":"https://"}\n',
        b'{"id":"badhost","text":"toner invalid","url":"http://bad|host.example/4711"}\n',
        b'{"id":"badescape","text":"toner invalid","url":"https://%zz/123"}\n',
        b'{"id":"2","text":"x","url":"https://tickets.example/%2"}\n',
        b'{"id":"2","text":"x","url":"http://999.1.1.1/"}\n',
        b'{"id":"2","text":"x","url":"http://0x100000000/4711"}\n',
        b'{"id":"2","text":"x","url":"http://tickets.0x/4711"}\n',
        b'{"id":"2","text":"x","updated_at":"2024-03-01"}\n',
        b'{"id":"2","text":"\\ud800"}\n',
        b'{"id":"2","text":"\xff"}\n',
        b'{"id":"2","id":"3","text":"private"}\n',
        b"[]\n",
        b"\n",
    ],
)
def test_incomplete_export_sends_no_changes_or_listing(tmp_path, tail):
    path = tmp_path / "export.jsonl"
    if tail is not None:
        path.write_bytes(b'{"id":"1","text":"private edit"}\n' + tail if tail else b"")
    for kind in ("content", "listing"):
        connector = source(path, {"1": "published", "2": "published"})
        with pytest.raises(ValueError) as failure:
            next(getattr(connector, kind)(None))
        error = failure.value
        assert str(error) == ("jsonl_invalid_line_2" if tail else "file_source_empty")
        assert host._failure(error)["code"] == str(error)


def test_export_limits(tmp_path, monkeypatch):
    path = tmp_path / "export.jsonl"
    line = b'{"id":"1","text":"ok"}\n'
    path.write_bytes(line + line.replace(b"1", b"2"))
    for name, limit in (("MAX_LINE", len(line)), ("MAX_FILE", 2 * len(line)), ("MAX_ENTRIES", 2)):
        with monkeypatch.context() as patch:
            connector = source(path, {"1": "published", "3": "published"})
            patch.setattr("fyrr_connectors.jsonl." + name, limit)
            assert len(list(connector.content(None))) == 3
            patch.setattr("fyrr_connectors.jsonl." + name, limit - 1)
            code = "document_limit" if name == "MAX_ENTRIES" else "jsonl_invalid_line_"
            with pytest.raises(ValueError, match=code):
                next(source(path, {"1": "published", "3": "published"}).content(None))
