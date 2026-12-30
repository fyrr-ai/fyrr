"""Scope and incremental changes: what search hints at, what the walk finds,
and what happens when Notion changes in the middle of a sync."""

import json
import re

import pytest
from fake_notion import FakeNotion, block, ident
from notion_kit import Index

from fyrr_connectors.notion.changes import Cursor
from fyrr_connectors.validate import MAX_CURSOR_BYTES


def _note(words: str) -> list[dict]:
    return [block("paragraph", words)]


def _reads(notion: FakeNotion, name: str) -> int:
    """How often the page's own block list was asked for."""
    return notion.count(f"/blocks/{ident(name)}/children$")


def _family(notion: FakeNotion) -> None:
    notion.page("plan", "root", blocks=_note("Plan."))
    notion.page("mid", "root", blocks=_note("Middle."))
    notion.page("leaf", "mid", blocks=_note("Leaf."))


def test_only_pages_under_a_root_are_read(notion: FakeNotion, index: Index) -> None:
    _family(notion)
    notion.page("elsewhere", None, blocks=_note("Outside."))
    notion.page("under-elsewhere", "elsewhere", blocks=_note("Outside too."))
    assert sorted(index.sync()) == ["leaf", "mid", "plan"]
    notion.page("under-elsewhere", blocks=_note("Edited outside."))
    assert index.sync() == {}
    assert _reads(notion, "elsewhere") == 0 and _reads(notion, "under-elsewhere") == 0
    assert index.listing() == ["leaf", "mid", "plan", "root"]


def test_a_page_moved_out_of_the_roots_leaves_at_the_listing(
    notion: FakeNotion, index: Index
) -> None:
    _family(notion)
    index.sync()
    notion.move("mid", None)
    assert index.sync() == {}, "no upsert of a page outside the roots, and no delete yet"
    notion.page("leaf", blocks=_note("Edited after the move."))
    assert index.sync() == {}
    assert index.listing() == ["plan", "root"]


def test_a_subtree_moved_into_scope_is_published_whole(notion: FakeNotion, index: Index) -> None:
    _family(notion)
    notion.page("box", None, blocks=_note("Box."))
    notion.page("inner", "box")
    notion.page("deepest", "inner", blocks=_note("Deepest."))
    notion.database("records", "box")
    for number in range(5):
        notion.row(f"record-{number}", "records", title=f"Record {number}")
    index.sync()
    notion._clock += 600  # Hours pass: none of it is within the overlap any more.
    notion.move("box", "root")
    seen = index.sync()
    assert sorted(seen) == ["box", "deepest", *(f"record-{number}" for number in range(5))]
    assert json.loads(index.cursor)["walks"] == []
    assert index.sync() == {}
    assert _reads(notion, "deepest") >= 1, "unchanged descendants may be walked, not republished"


def test_the_watermark_moves_only_with_the_last_batch(notion: FakeNotion, index: Index) -> None:
    _family(notion)
    index.sync()
    before = json.loads(index.cursor)["since"]
    for name in ("plan", "mid", "leaf"):
        notion.page(name, blocks=_note(f"{name}, edited."))
    index.limits["max_rows"] = 1
    cursors = [json.loads(batch.cursor)["since"] for batch in index.run(cursor=index.cursor)]
    assert cursors == [before, before, notion.pages[ident("leaf")]["edited"]]

    run = index.run(cursor=index.cursor)
    assert sorted(index.apply(next(run))) == ["leaf"]
    run.close()
    assert json.loads(index.cursor)["since"] == before
    assert sorted(index.sync()) == ["mid", "plan"], "search is read again; the lookup skips leaf"


def test_a_reset_cursor_scans_again_without_duplicates_or_lost_deletes(
    notion: FakeNotion, index: Index
) -> None:
    _family(notion)
    index.sync()
    notion.search_trashed = False
    notion.trash("plan")
    notion.page("mid", blocks=_note("Edited."))
    index.cursor = None
    reads = _reads(notion, "leaf")
    assert sorted(index.sync()) == ["mid"], "what is current is not published again"
    assert _reads(notion, "leaf") == reads + 1, "but everything is walked again"
    assert index.listing() == ["leaf", "mid", "root"]


def test_the_cursor_holds_page_ids_and_a_timestamp_only(notion: FakeNotion, index: Index) -> None:
    notion.user("grace", "Grace Example <grace@example.com>")
    _family(notion)
    notion.page("signed", "root", blocks=_note("By Grace."), author="grace")
    index.limits["max_rows"] = 1
    cursors = [batch.cursor for batch in index.run()]
    assert len(cursors) == 4
    for cursor in cursors:
        state = json.loads(cursor)
        assert set(state) == {"v", "since", "roots", "walks", "path", "root_revisions"}
        assert set(state["root_revisions"]) <= set(state["roots"])
        assert all(re.fullmatch(r"[0-9a-f]{32}", rev) for rev in state["root_revisions"].values())
        assert "Example" not in cursor and "@" not in cursor and "staff" not in cursor
        assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:00\.000Z", state["since"])
        walks = [node for kind, node in state["walks"] if kind == "page"]
        assert len(walks) == len(state["walks"])
        assert {*state["roots"], *walks, *state["path"]} <= set(notion.pages)


@pytest.mark.parametrize(
    "cursor",
    [
        "",
        "{}",
        '{"v":2}',
        "[1]",
        '{"v":1,"since":7}',
        "no json",
        '{"v":2,"since":"","roots":"","path":"","walks":[0]}',
        '{"v":2,"since":"","roots":"YQ==","path":"","walks":[]}',
    ],
)
def test_an_invalid_cursor_is_refused(notion: FakeNotion, index: Index, cursor: str) -> None:
    with pytest.raises(ValueError, match="notion_cursor_invalid"):
        list(index.run(cursor=cursor))


def test_too_many_roots_for_the_cursor_fail_instead_of_being_cut(
    notion: FakeNotion, index: Index
) -> None:
    index.roots = [f"root-{number}" for number in range(800)]
    for root in index.roots:
        notion.page(root, None)
    with pytest.raises(ValueError, match="notion_cursor_too_large"):
        index.sync()
    assert index.cursor is None


@pytest.mark.parametrize("parent", [None, "private"])
def test_workspace_database_is_one_root(notion: FakeNotion, index: Index, parent: str | None):
    index.roots = ["*"]
    notion.page_size = 100
    notion.unshare("root")
    if parent:
        notion.hidden.add(notion.page(parent))
        notion.fail(lambda path, _: path == f"/v1/pages/{ident('private')}", 404, times=30)
    database = notion.database("tasks", parent, title="Team tasks")
    rows = [notion.row(f"task-{i}", "tasks") for i in range(2 if parent else 1001)]
    # Search names either the source alone or all but one row and no source.
    notion.hidden.update(rows if parent else [rows[-1], ident("tasks#0")])
    changes = index.sync()
    assert len(changes) == len(rows)
    assert changes[f"task-{len(rows) - 1}"]["metadata"]["project"] == "Team tasks"
    assert Cursor.decode(index.cursor).roots == [("database", database)]
    assert notion.count("/query$") == (1 if parent else 11)
    notion.requests.clear()
    assert index.sync() == {}
    assert notion.count("/pages/") <= 2
    assert notion.count("/query$") == 0
    assert index.listing() == index.published()
    assert notion.count("/query$") == (1 if parent else 11)


@pytest.mark.parametrize("status", [403, 404])
def test_workspace_excludes_unverifiable_descendants(notion: FakeNotion, index: Index, status: int):
    index.roots = ["*"]
    hr = notion.page("hr")
    payroll = notion.page("payroll", "hr")
    salaries = notion.page("salaries", "payroll", blocks=_note("Confidential."))
    notion.hidden.update([hr, payroll])
    notion.fail(lambda path, _: path == f"/v1/pages/{payroll}", status, times=30)
    index.exclude = [hr]
    assert index.sync() == {}
    notion.page("salaries", blocks=_note("Still confidential."))
    assert index.sync() == {}
    index.revisions[salaries] = "published"
    assert index.listing() == ["root"]
    assert _reads(notion, "salaries") == 0


def test_workspace_unknown_parent_respects_exclusions(
    notion: FakeNotion, index: Index, monkeypatch
):
    index.roots = ["*"]
    original = notion._page

    def page(node):
        result = original(node)
        if node == ident("agent"):
            result["parent"] = {"type": "agent_id", "agent_id": ident("owner")}
        return result

    monkeypatch.setattr(notion, "_page", page)
    notion.page("agent", blocks=_note("Shared."))
    notion.page("root", blocks=_note("Visible."))
    assert sorted(index.sync()) == ["agent", "root"]
    assert index.listing() == ["agent", "root"]
    index.exclude = [ident("private")]
    notion.page("agent", blocks=_note("Changed."))
    assert index.sync() == {}
    assert index.listing() == ["root"]


def test_workspace_removing_exclusion_walks_old_children(notion: FakeNotion, index: Index):
    index.roots = ["*"]
    index.exclude = [notion.page("old", "root", blocks=_note("Old."))]
    notion._clock += 600
    notion.page("root", blocks=_note("Recent."))
    assert list(index.sync()) == ["root"]
    index.exclude.clear()
    assert list(index.sync()) == ["old"]


@pytest.mark.parametrize("workspace", [False, True])
def test_five_hundred_roots_resume_sync_and_list(
    notion: FakeNotion, index: Index, workspace: bool
) -> None:
    notion.page_size = 100
    roots = ["root", *(f"root-{number}" for number in range(499))]
    index.roots = ["*"] if workspace else roots
    if workspace:
        index.exclude = [ident("private")]
    for i, root in enumerate(roots):
        if workspace and i % 2:
            notion.database(f"db-{i}", None)
            notion.row(root, f"db-{i}")
        else:
            notion.page(root, blocks=_note(f"{root}."))
    run = index.run()
    first = next(run)
    run.close()
    assert len(first.cursor.encode()) < MAX_CURSOR_BYTES
    if workspace:
        assert {kind for kind, _ in Cursor.decode(first.cursor).walks} == {"database", "page"}
    applied = index.apply(first)
    remaining = index.sync()
    assert applied.keys().isdisjoint(remaining)
    assert index.published() == sorted(roots)
    assert index.cursor and len(index.cursor.encode()) < MAX_CURSOR_BYTES
    assert index.sync() == {}
    assert index.listing() == sorted(roots)


def test_a_marker_beside_located_sections_keeps_each_batch_within_its_bytes(notion):
    """Alone, neither a page of located sections nor a quarantine marker holds
    a location bitmap; together each location column does, so their batch is
    larger than their sizes add up to. At one byte under it, they are two
    batches (#605)."""
    from notion_kit import Index

    notion.page_size = 100
    blocks = []
    for n in range(2_000):
        blocks += [block("heading_1", f"H{n}"), block("paragraph", f"T{n}.")]
    notion.page("located", "root", title="Located", blocks=blocks)
    notion.page("big", "root", title="Big", blocks=[block("paragraph", "x" * 70_000)])

    def batches(max_bytes):
        index = Index(notion)
        index.limits = {**index.limits, "max_bytes": max_bytes}
        return [b.changes for b in index.run() if b.changes.num_rows]

    (whole,) = batches(1 << 24)
    assert whole.num_rows == 2
    limit = whole.get_total_buffer_size() - 1
    sizes = [changes.get_total_buffer_size() for changes in batches(limit)]
    assert len(sizes) == 2 and max(sizes) <= limit


def test_a_page_search_shows_twice_is_deleted_once(notion: FakeNotion, index: Index) -> None:
    """A page edited while search is paged moves to its front and shifts the
    rest: a trashed page at the end of one answer opens the next one too."""
    index.lookup = False
    notion.search_trashed = True
    for name in ("x", "gone", "z"):
        notion.page(name, "root", blocks=_note(f"{name}."))
    index.sync()
    notion.trash("gone")
    notion.page("z", blocks=_note("Z, edited."))
    notion.after(
        lambda path, sent: path == "/v1/search" and "start_cursor" not in sent,
        lambda: notion.page("fresh", "root", blocks=_note("Fresh.")),
    )
    index.batches.clear()
    index.sync()
    deletes = [batch["gone"] for batch in index.batches if "gone" in batch]
    assert [change["op"] for change in deletes] == ["delete"]
