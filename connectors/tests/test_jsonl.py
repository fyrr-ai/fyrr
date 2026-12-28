"""One complete export per source, including failures after a batch boundary."""

from dataclasses import asdict, replace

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
