"""Drive installed file providers with the writer's durable revision view."""

from dataclasses import asdict

from fyrr_connectors import _snapshot, runtime, testkit


def scan(provider, settings, scope, known, *, readers=("grp:testkit",), full=False):
    source = dict(
        source_id="docs",
        provider=provider,
        settings=settings,
        scope=scope,
        permissions="fixed" if readers else "sync",
        readers=readers,
        full=full,
        limits=asdict(testkit.DEFAULT_LIMITS),
    )
    batches = iter([list(known.items())])
    return runtime.open_connector(
        source, revision_view=(lambda roots: known, lambda: next(batches, []))
    )


def check_content(monkeypatch, provider, settings, scope, calls, lists, edit, rename):
    known = {}

    def run(**kwargs):
        calls.clear()
        batches = scan(provider, settings, scope, known, **kwargs).content(None)
        return [row for batch in batches for row in batch.changes.to_pylist()]

    [first] = run()
    root = first["root_id"]
    known[root] = first["source_revision"]
    assert len(calls) == lists + 1
    assert not run()
    assert len(calls) == lists
    assert not run(full=True)
    assert len(calls) == lists + 1
    [other] = run(readers=["grp:other"])
    assert other["readers"] == ["grp:other"] and len(calls) == lists + 1
    with monkeypatch.context() as patch:
        patch.setattr(_snapshot, "EXTRACTION_VERSION", "next")
        [fresh] = run()
        assert fresh["source_revision"] != known[root] and len(calls) == lists + 1
    edit()
    [changed] = run()
    assert changed["root_id"] == root and changed["source_revision"] != known[root]
    assert len(calls) == lists + 1
    known[root] = changed["source_revision"]
    rename()
    moved, gone = run()
    assert moved["root_id"] != root and moved["source_uri"] != first["source_uri"]
    assert gone["op"] == "delete" and gone["root_id"] == root
    assert len(calls) == 2 * (lists + 1)
