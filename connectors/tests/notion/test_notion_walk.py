"""The walk: a first sync that is killed and continues, the full-ID listing
that is complete or absent, and bounded work on a hostile workspace."""

import json
from datetime import timedelta

import pytest
from fake_notion import FakeNotion, block, ident
from notion_kit import Index, text

from fyrr_connectors._http import RetryPolicy
from fyrr_connectors.notion import tree
from fyrr_connectors.notion.client import ApiError, Client


def _note(words: str) -> list[dict]:
    return [block("paragraph", words)]


def _reads(notion: FakeNotion, name: str) -> int:
    return notion.count(f"/blocks/{ident(name)}/children$")


def _forest(notion: FakeNotion) -> list[str]:
    """Pages, nested pages and a wiki: rows with a database of two data sources
    among them; the names of the pages in walk order."""
    notion.page("a", "root", blocks=_note("A."))
    notion.page("a1", "a", blocks=_note("A1."))
    notion.page("a2", "a", blocks=_note("A2."))
    notion.page("b", "root", blocks=_note("B."))
    notion.page("b1", "b", blocks=_note("B1."))
    notion.database("rows", "root")
    for number in range(5):
        if number == 2:
            notion.database("inner", "rows", sources=2)
            notion.row("inner-0", "inner", title="Inner 0")
            notion.row("inner-1", "inner", source=1, title="Inner 1")
        notion.row(f"row-{number}", "rows", title=f"Row {number}")
    notion.page("under-row", "row-1", blocks=_note("Beneath a row."))
    pages, rows = ["a", "a1", "a2", "b", "b1"], ["row-0", "row-1", "under-row"]
    return [*pages, *rows, "inner-0", "inner-1", "row-2", "row-3", "row-4"]


def _first(index: Index, batches: int) -> list[str]:
    """Run a content sync and kill it after `batches` acknowledged batches."""
    run = index.run(cursor=index.cursor)
    names = [name for _ in range(batches) for name in index.apply(next(run))]
    run.close()
    return names


def _path(index: Index) -> list[str]:
    return [index.world.names[node] for node in json.loads(index.cursor)["path"]]


@pytest.mark.parametrize("killed_after", [1, 7, 9, 11])
def test_a_killed_first_sync_continues_where_it_stopped(
    notion: FakeNotion, index: Index, killed_after: int
) -> None:
    order = _forest(notion)
    index.limits["max_rows"] = 1
    assert _first(index, killed_after) == order[:killed_after]
    state = json.loads(index.cursor)
    assert state["walks"] == [["page", ident("root")]]
    spine = _path(index)
    assert spine[-1] == order[killed_after - 1]
    since = state["since"]

    before = {name: _reads(notion, name) for name in order}
    rest = index.sync()
    assert sorted(rest) == sorted(order[killed_after:])
    assert index.published() == sorted(order)
    # What was finished before the position is not read again: only the
    # pages on the way down to it are.
    again = {name for name in order if _reads(notion, name) > before[name]}
    assert again & set(order[:killed_after]) <= set(spine)
    final = json.loads(index.cursor)
    assert final["walks"] == [] and final["path"] == [] and final["since"] >= since
    assert index.sync() == {}


def test_a_continued_walk_reads_a_database_that_a_wiki_now_lists_before_its_position(
    notion: FakeNotion, index: Index
) -> None:
    order = _forest(notion)
    index.limits["max_rows"] = 1
    _first(index, 6)
    # Things created in one minute have no promised order: `inner` comes first now.
    rows = notion.sources[ident("rows#0")]["rows"]
    rows.sort(key=lambda row: row not in notion.sources)
    notion.hidden.update(map(ident, ("inner-0", "inner-1")))  # Search does not make up for it.
    assert sorted(index.sync()) == sorted(order[6:])
    # `inner` comes last. A full walk stops at row-0, which then vanishes: the wiki starts
    # again, and what is new beneath a published row of `inner` is found.
    rows.sort(key=lambda row: row in notion.sources)
    notion.hidden.clear()
    notion.page("leaf", "inner-1", blocks=_note("Leaf."))
    index.sync()
    notion.hidden.update(map(ident, ("leaf", "new")))
    notion.page("new", "leaf", blocks=_note("New."))
    notion.row("row-0", "rows", title="Row 0, edited")
    notion.row("row-1", "rows", title="Row 1, edited")
    index.cursor = None
    _first(index, 1)
    assert _path(index) == ["root", "rows", "row-0"]
    notion.remove("row-0")
    assert sorted(index.sync()) == ["leaf", "new", "row-1"]


def test_a_deep_walk_keeps_a_bounded_path(
    notion: FakeNotion, index: Index, monkeypatch: pytest.MonkeyPatch
) -> None:
    from fyrr_connectors.notion import connector

    monkeypatch.setattr(connector, "PATH_LEVELS", 3)
    parent = "root"
    for depth in range(6):
        notion.page(f"level-{depth}", parent, blocks=_note(f"Level {depth}."))
        parent = f"level-{depth}"
    index.limits["max_rows"] = 1
    _first(index, 5)
    assert _path(index) == ["root", "level-0", "level-1"]
    assert sorted(index.sync()) == ["level-5"], "it continues from the ancestor it kept"
    assert len(index.published()) == 6


@pytest.mark.parametrize("first", [True, False])
def test_a_failed_walk_retries_the_parent_and_its_unlisted_children(
    notion: FakeNotion, index: Index, first: bool
) -> None:
    notion.page("parent", "root" if first else None, blocks=_note("Parent."))
    notion.page("done", "parent", blocks=_note("Done."))
    notion.page("child", "parent", blocks=_note("Child."))
    notion.hidden.update(map(ident, ("child", "done")))
    if not first:
        index.sync()
        notion.move("parent", "root")
        notion.hidden.add(ident("root"))
    path = f"/v1/blocks/{ident('child')}/children"
    notion.fail(lambda url, _: url == path, 503, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync()
    assert index.published() == ["done"]
    assert list(index.sync()) == ["parent", "child"]


@pytest.mark.parametrize(
    ("missing", "status", "code"),
    [
        (f"blocks/{ident('unchanged/toggle')}/children", 404, "object_not_found"),
        (f"pages/{ident('child')}", 404, "object_not_found"),
        (f"blocks/{ident('child')}/children", 404, "object_not_found"),
        (f"blocks/{ident('unchanged/toggle')}", 404, "object_not_found"),
        (f"databases/{ident('tasks')}", 404, "object_not_found"),
        (f"data_sources/{ident('tasks#0')}/query", 404, "object_not_found"),
        (f"blocks/{ident('unchanged/toggle')}", 403, "restricted_resource"),
        (f"blocks/{ident('unchanged')}/children", 400, "validation_error"),
    ],
)
def test_a_missing_branch_keeps_its_edited_ancestor_for_retry(
    notion: FakeNotion, index: Index, missing: str, status: int, code: str
) -> None:
    notion.page("plan", "root", blocks=_note("Plan."))
    notion.page("unchanged", "plan", blocks=[block("toggle", "Open", name="toggle")])
    notion.page("child", "unchanged", under="toggle", blocks=_note("Child."))
    notion.database("tasks", "child")
    notion.row("inner", "tasks", title="Old")
    index.sync()
    cursor = index.cursor
    # Only the edit to plan leads to the changed row. The walk skips the
    # missing branch before an unrelated page fails the run.
    notion.hidden.update(map(ident, ("root", "unchanged", "child", "inner")))
    notion.page("later", "root", blocks=_note("Later."))
    notion.row("inner", "tasks", title="Edited")
    notion.page("plan", blocks=_note("Edited plan."))
    notion.page("done", "root", blocks=_note("Done."))
    notion.fail(lambda url, _: url == f"/v1/{missing}", status, code)
    path = f"/v1/blocks/{ident('later')}/children"
    notion.fail(lambda url, _: url == path, 503, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync()
    assert index.cursor == cursor
    partial = list(index.batches[-1])
    retry = index.sync()
    assert sorted(retry) == ["inner", "later", "plan"]
    assert "Edited" in text(retry["inner"])
    assert partial == ["done"]


def test_a_cached_missing_database_keeps_its_parent_for_retry(
    notion: FakeNotion, index: Index
) -> None:
    notion.page("plan", "root", blocks=_note("Plan."))
    notion.database("tasks", "plan")
    notion.row("inner", "tasks", title="Old")
    index.sync()
    notion.hidden.update(map(ident, ("root", "inner")))
    notion.page("later", "root", blocks=_note("Later."))
    notion.row("inner", "tasks", title="Edited")
    notion.page("plan", blocks=_note("Edited plan."))
    # Search checks the new row's parent before the walk from plan uses it.
    notion.row("probe", "tasks", title="Probe")
    database = f"/v1/databases/{ident('tasks')}"
    notion.fail(lambda url, _: url == database, 404, "object_not_found")
    path = f"/v1/blocks/{ident('later')}/children"
    notion.fail(lambda url, _: url == path, 503, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync()
    assert sorted(index.sync()) == ["inner", "later", "plan", "probe"]


def test_a_failed_database_only_holds_back_its_ancestors(notion: FakeNotion, index: Index) -> None:
    notion.page("root", blocks=_note("Root."))
    notion.page("plan", "root", blocks=_note("Plan."))
    notion.page("notes", "plan", blocks=_note("Notes."))
    notion.database("tasks", "root")
    notion.row("task", "tasks", title="Task")
    path = f"/v1/databases/{ident('tasks')}"
    notion.fail(lambda url, _: url == path, 503, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync()
    assert index.published() == ["notes", "plan"]
    assert sorted(index.sync()) == ["root", "task"]


def _copy_above_original() -> list[dict]:
    return [
        block("synced_block", synced_from="parent/original"),
        block("synced_block", "", block("toggle", "Open", name="container"), name="original"),
    ]


@pytest.mark.parametrize("copied", [False, True])
def test_a_failed_row_reordered_before_the_checkpoint_still_leads_to_its_child(
    notion: FakeNotion, index: Index, copied: bool
) -> None:
    notion.database("rows", "root")
    first = notion.row("first", "rows", title="First")
    blocks = _copy_above_original() if copied else []
    parent = notion.row("parent", "rows", title="Parent", blocks=blocks)
    notion.pages[parent]["created"] = notion.pages[first]["created"]
    if copied:
        notion.row("done", "rows", title="Done")
    else:
        notion.page("done", "parent", blocks=_note("Done."))
    notion.page("inner", "parent", under="container" if copied else "", blocks=_note("Inner."))
    notion.row("later", "rows", title="Later")
    notion.hidden.update(notion.pages)
    index.limits["max_rows"] = 1
    assert _first(index, 1) == ["first"]
    index.limits["max_rows"] = 100
    cursor = index.cursor
    # The copy leaves inner for the end of the run. The ordinary walk reads it now.
    failing = "later" if copied else "inner"
    path = f"/v1/blocks/{ident(failing)}/children"
    notion.fail(lambda url, _: url == path, 503, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync()
    assert index.cursor == cursor
    partial = index.published()
    notion.sources[ident("rows#0")]["rows"][:2] = [parent, first]
    index.sync()
    assert index.published() == ["done", "first", "inner", "later", "parent"]
    assert partial == ["done", "first"]


@pytest.mark.parametrize("first_read", ["synced copy", "nested 404"])
def test_search_retries_a_page_whose_first_read_missed_a_child(
    notion: FakeNotion, index: Index, first_read: str
) -> None:
    index.sync()
    notion.page("later", "root", blocks=_note("Later."))
    notion.page("done", "root", blocks=_note("Done."))
    if first_read == "nested 404":
        blocks = [block("toggle", "Open", block("paragraph", "Nested text."), name="container")]
        container = f"/v1/blocks/{ident('parent/container')}/children"
        notion.fail(lambda url, _: url == container, 404, "object_not_found")
    else:
        blocks = _copy_above_original()
    notion.page("parent", "root", blocks=blocks)
    notion.page("inner", "parent", under="container", blocks=_note("Inner."))
    notion.hidden.update(map(ident, ("root", "inner")))
    # Handing over parent flushes the previous batch of newer edits.
    index.limits["max_rows"] = 3
    for n in range(3):
        notion.page(f"new-{n}", "root", blocks=_note("New."))
    path = f"/v1/blocks/{ident('later')}/children"
    notion.fail(lambda url, _: url == path, 503, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync()
    partial = list(index.batches[-1])
    retry = index.sync()
    assert sorted(retry) == ["inner", "later", "parent"]
    if first_read == "nested 404":
        assert "Nested text." in text(retry["parent"])
    assert partial == ["done"]


@pytest.mark.parametrize("second_read", ["copy kept", "copy removed", "nested 404"])
def test_a_second_read_releases_the_parent_only_when_its_children_are_accounted_for(
    notion: FakeNotion, index: Index, second_read: str
) -> None:
    notion.page("q", "root", blocks=_note("Q."))
    notion.page("parent", "q", blocks=_copy_above_original())
    notion.page("x", "root", blocks=_note("X."))
    index.sync()
    notion.page("x", blocks=_note("Edited X."))
    notion.page("inner", "parent", under="container", blocks=_note("Inner."))
    notion.hidden.update(map(ident, ("root", "inner")))
    notion.page("q", blocks=_note("Edited Q."))

    def edit_parent() -> None:
        blocks = _copy_above_original()[1:] if second_read == "copy removed" else None
        notion.page("parent", title="Edited again", blocks=blocks)
        if second_read == "nested 404":
            container = f"/v1/blocks/{ident('parent/container')}/children"
            notion.fail(lambda url, _: url == container, 404, "object_not_found")

    # Search finds q first. Edit parent during that walk, before its own search hint.
    notion.after(
        lambda path, _: path == f"/v1/blocks/{ident('parent/original')}/children", edit_parent
    )
    path = f"/v1/blocks/{ident('x')}/children"
    notion.fail(lambda url, _: url == path, 503, times=RetryPolicy.attempts)
    with pytest.raises(ApiError):
        index.sync()
    if second_read == "copy removed":
        assert sorted(index.batches[-1]) == ["inner", "parent"]
        assert index.batches[-1]["parent"]["metadata"]["title"] == "Edited again"
        assert list(index.sync()) == ["x"]
    else:
        assert sorted(index.sync()) == ["inner", "parent", "x"]


def test_a_failing_child_leaves_search_free_to_find_newer_edits(
    notion: FakeNotion, index: Index
) -> None:
    notion.page("parent", "root", blocks=_note("Old."))
    notion.page("child", "parent", blocks=_note("Child."))
    index.sync()
    cursor = index.cursor
    notion.hidden.update(map(ident, ("root", "child")))
    path = f"/v1/blocks/{ident('child')}/children"
    notion.fail(lambda url, _: url == path, 503, times=3 * RetryPolicy.attempts)
    for n in range(3):
        notion.page("parent", blocks=_note(f"Edit {n}."))
        name = f"new-{n}"
        notion.page(name, "root", blocks=_note("New."))
        notion.page(f"leaf-{n}", name, blocks=_note("Leaf."))
        with pytest.raises(ApiError):
            index.sync()
        assert name in index.published()
        assert index.cursor == cursor
    assert list(index.sync()) == ["parent"]


def test_a_failed_read_anywhere_in_the_walk_leaves_no_complete_listing(
    notion: FakeNotion, index: Index
) -> None:
    _forest(notion)
    notion.page(
        "a",
        blocks=[block("toggle", "Open", block("paragraph", "Nested list."), name="nested")],
    )
    index.limits["max_rows"] = 2
    index.listing()
    requests = list(notion.requests)
    assert requests and any(path.endswith("/search") for _, path, _ in requests)
    for failing in requests:
        del notion.requests[:]
        same = lambda path, sent, failing=failing: (path, sent) == failing[1:]  # noqa: E731
        notion.fail(same, 500, times=RetryPolicy.attempts)
        parts = []
        with pytest.raises(ApiError):
            for part in index.run("reconcile"):
                parts.append(part)
        assert not any(part.complete or part.last for part in parts), failing[1]
    notion.fail(lambda path, _: path.endswith("/query"), 400, "validation_error")
    with pytest.raises(ApiError):
        index.listing()
    notion.fail(lambda path, _: "/blocks/" in path, 400, "validation_error")
    with pytest.raises(ApiError):
        index.listing()


def test_what_is_not_shared_is_not_listed_and_the_listing_stays_complete(
    notion: FakeNotion, index: Index
) -> None:
    order = _forest(notion)
    notion.unshare("a")
    notion.unshare("rows")
    assert index.listing() == ["b", "b1", "root"]
    notion.share("a")
    notion.share("rows")
    notion.unshare("inner")
    assert index.listing() == sorted(set(["root", *order]) - {"inner-0", "inner-1"})
    notion.share("inner")
    notion.unshare("row-1")
    assert index.listing() == sorted(set(["root", *order]) - {"row-1", "under-row"})


def test_a_wiki_answers_with_partial_trashed_and_unshared_data_sources(
    notion: FakeNotion, index: Index, monkeypatch: pytest.MonkeyPatch
) -> None:
    notion.database("wiki", "root")
    for name in ("shown", "trashed", "private"):
        notion.database(name, "wiki")
        notion.row(f"{name}-row", name, title=name)
    notion.row("last", "wiki", title="Last")
    notion.databases[ident("trashed")]["trashed"] = True
    notion.unshare("private")
    listed = ["last", "root", "shown-row"]
    assert index.listing() == listed
    original = notion._source

    def partial(source: str) -> dict:
        if notion.requests[-1][0] == "GET":
            return original(source)
        return {"object": "data_source", "id": source, "properties": {}}

    monkeypatch.setattr(notion, "_source", partial)
    assert index.listing() == listed
    notion.fail(lambda path, _: path.endswith(ident("shown#0")), 403, "restricted_resource")
    with pytest.raises(ApiError):
        index.listing()


def test_cycles_and_endless_chains_end(notion: FakeNotion, index: Index) -> None:
    notion.page("plan", "root", blocks=[block("toggle", "Loop", name="loop")])
    loop = notion._blocks[ident("plan/loop")]
    loop["children"] = [ident("plan/loop")]
    notion.database("rows", "plan")
    notion.row("row", "rows", title="Row")
    # The row holds the database it is a row of, and the page that holds that.
    notion.databases[ident("rows")]["parent"] = ("page", ident("row"))
    notion.pages[ident("plan")]["parent"] = ("page", ident("row"))
    notion.pages[ident("row")]["parent"] = ("page", ident("root"))
    # Two databases, each a wiki that holds the other.
    notion.database("inner", "rows")
    notion.row("inner-row", "inner", title="Inner")
    notion.sources[ident("inner#0")]["rows"].append(ident("rows#0"))
    assert sorted(index.sync()) == ["inner-row", "plan"]
    assert index.listing() == ["inner-row", "plan", "root", "row"]

    # Two pages outside the roots that are each other's parent.
    notion.page("yin", None, blocks=_note("Yin."))
    notion.page("yang", "yin", blocks=_note("Yang."))
    notion.pages[ident("yin")]["parent"] = ("page", ident("yang"))
    asked = len(notion.requests)
    assert index.sync() == {}
    assert len(notion.requests) - asked < 30, "empty pages may be revisited, but cycles terminate"


def test_a_parent_chain_longer_than_the_bound_is_out_of_scope(
    notion: FakeNotion, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(tree, "MAX_DEPTH", 5)
    parent = "root"
    for depth in range(8):
        notion.page(f"level-{depth}", parent)
        parent = f"level-{depth}"
    reader = tree.Tree(Client(notion.token, "https://api.notion.com"))
    reader.roots = frozenset({ident("root")})
    assert reader.root_of(ident("level-3")) == ident("root")
    assert reader.root_of(ident("level-7")) is None
    assert reader.root_of(ident("no such page")) is None


def test_an_id_that_is_no_notion_id_never_reaches_a_request(
    notion: FakeNotion, index: Index
) -> None:
    notion.page("plan", "root", blocks=_note("Plan."))
    real = notion._beneath

    def hostile(kind: str, node: str) -> list[dict]:
        return [{**found, "id": "../users/me"} for found in real(kind, node)]

    notion._beneath = hostile
    with pytest.raises(ValueError, match="notion_id_invalid"):
        index.sync()
    assert all("users" not in path for path in notion.paths())


def test_a_listing_reads_no_table_children_while_content_renders_every_row(notion, index):
    """A table holds only cells, never a page: a listing has no use for its
    rows, while the content export renders all of them (#629)."""
    rows = [block("table_row", cells=[f"r{n}", f"{n}"]) for n in range(7)]
    notion.page(
        "plan",
        "root",
        title="Plan",
        blocks=[block("paragraph", "Intro."), block("table", "", *rows, name="grid")],
    )
    notion.page("child", "plan", title="Child", blocks=[block("paragraph", "Below.")])
    table = f"blocks/{ident('plan/grid')}/children"
    assert index.listing() == ["child", "plan", "root"]
    assert notion.count(table) == 0
    changes = index.sync()
    assert all(f"r{n}" in text(changes["plan"]) for n in range(7))
    assert notion.count(table) == 4


def _nested(notion: FakeNotion) -> None:
    """Pages and a database inside blocks, a database's rows, a page beneath a row."""
    _forest(notion)
    notion.page(
        "c",
        "root",
        blocks=[
            block("toggle", "Open", name="t"),
            block("column_list", "", block("column", "", name="col"), name="cols"),
        ],
    )
    notion.page("in-toggle", "c", under="t", blocks=_note("In a toggle."))
    notion.page("deeper", "in-toggle", blocks=_note("Beneath it."))
    notion.page("in-column", "c", under="col", blocks=_note("In a column."))
    notion.database("toggled", "c", under="t")
    notion.row("toggled-row", "toggled", title="Toggled row")
    notion.page("under-toggled-row", "toggled-row", blocks=_note("Beneath a row."))


def _rows(names: list[str]) -> set[str]:
    """The pages beneath the wiki of `_forest`."""
    return {name for name in names if name.startswith(("row-", "inner-")) or name == "under-row"}


def test_rows_follow_a_database_moved_after_the_walk_found_it(
    notion: FakeNotion, index: Index
) -> None:
    order = _forest(notion)
    # The root's blocks list the database; it leaves the roots before its
    # rows are read.
    notion.after(lambda path, _: path == f"/v1/pages/{ident('a')}", lambda: notion.move("rows"))
    published = set(index.sync())
    assert published == set(order) - _rows(order)
    assert index.listing() == sorted(published | {"root"})


def _move_block(notion: FakeNotion, name: str, page: str) -> None:
    """Move a block, with what lies in it, to the end of another page."""
    block_id, page_id = ident(name), ident(page)
    record = notion._blocks[block_id]
    notion.pages[record["page"]]["blocks"].remove(block_id)
    record["parent"], record["page"] = ("page", page_id), page_id
    notion.pages[page_id]["blocks"].append(block_id)


BENEATH_TOGGLE = {"in-toggle", "deeper", "toggled-row", "under-toggled-row"}


def test_pages_in_a_block_follow_the_block_moved_after_the_walk_found_them(
    notion: FakeNotion, index: Index
) -> None:
    _nested(notion)
    notion.page("elsewhere", None, blocks=_note("Outside."))
    notion.after(
        lambda path, _: path == f"/v1/pages/{ident('in-toggle')}",
        lambda: _move_block(notion, "c/t", "elsewhere"),
    )
    published = set(index.sync())
    assert not published & BENEATH_TOGGLE
    assert "in-column" in published and "row-1" in published


@pytest.mark.parametrize("status", [403, 404])
def test_pages_in_a_block_that_can_no_longer_be_read_are_not_published(
    notion: FakeNotion, index: Index, status: int
) -> None:
    _nested(notion)
    notion.fail(lambda path, _: path == f"/v1/blocks/{ident('c/t')}", status, "x", times=99)
    published = set(index.sync())
    assert not published & BENEATH_TOGGLE
    assert "in-column" in published and "row-1" in published


@pytest.mark.parametrize("status", [403, 404])
def test_rows_of_a_database_that_can_no_longer_be_read_are_not_published(
    notion: FakeNotion, index: Index, status: int
) -> None:
    order = _forest(notion)
    if status == 404:
        notion.unshare("rows")
        assert set(index.sync()) == set(order) - _rows(order)
    else:
        # A database Notion refuses fails the walk.
        notion.fail(lambda path, _: path == f"/v1/databases/{ident('rows')}", 403, "x", times=99)
        with pytest.raises(ApiError):
            index.sync()
        assert not set(index.revisions) & {ident(name) for name in _rows(order)}


def test_a_page_moved_under_a_page_that_left_the_roots_is_not_published(
    notion: FakeNotion, index: Index
) -> None:
    """The walk placed `b` under the root and `a1` under `a`. Once `a1` is
    found under `b`, which has left the roots since, neither place holds."""
    order = _forest(notion)

    def move() -> None:
        notion.move("b")
        notion.move("a1", "b")

    notion.after(lambda path, _: path == f"/v1/blocks/{ident('a')}/children", move)
    published = set(index.sync())
    assert published == set(order) - {"a1", "b", "b1"}


def test_a_block_that_refuses_its_pages_stays_refused_after_the_parents_are_read_again(
    notion: FakeNotion, index: Index
) -> None:
    """The listing reads every parent again for each recent search hint, and
    the hint `c` reads its blocks again: the toggle refuses each time, so its
    pages are never listed."""
    notion.lead = timedelta(0)
    _nested(notion)
    notion.page("c")
    notion.fail(lambda path, _: path == f"/v1/blocks/{ident('c/t')}", 403, "x", times=10_000)
    listed = set(index.listing())
    assert not listed & BENEATH_TOGGLE
    assert {"c", "in-column", "row-1"} <= listed


def test_rows_follow_a_database_moved_between_its_rows(notion: FakeNotion, index: Index) -> None:
    order = _forest(notion)
    # The first answer holds row-0 and row-1; the database leaves the roots
    # once the second is read.
    notion.after(
        lambda path, sent: path.endswith("/query") and "start_cursor" in sent,
        lambda: notion.move("rows"),
    )
    published = set(index.sync())
    assert published == set(order) - {"inner-0", "inner-1", "row-2", "row-3", "row-4"}


def test_pages_in_a_block_follow_the_block_moved_between_them(
    notion: FakeNotion, index: Index
) -> None:
    notion.page("c", "root", blocks=[block("toggle", "Open", name="t")])
    notion.page("first", "c", under="t", blocks=_note("First."))
    notion.page("second", "c", under="t", blocks=_note("Second."))
    notion.page("elsewhere", None, blocks=_note("Outside."))
    notion.after(
        lambda path, _: path == f"/v1/blocks/{ident('first')}/children",
        lambda: _move_block(notion, "c/t", "elsewhere"),
    )
    published = set(index.sync())
    assert "first" in published and "second" not in published


def test_a_row_edited_while_its_database_was_briefly_unreadable_is_published(
    notion: FakeNotion, index: Index
) -> None:
    """The walk queued by the root's edit finds the database gone once; the
    row's own search hint still places it under the root."""
    _forest(notion)
    index.sync()
    notion.row("row-2", "rows", title="Row 2, edited")
    notion.page("root", blocks=_note("Root, edited."))
    notion.fail(lambda path, _: path == f"/v1/databases/{ident('rows')}", 404, "x", times=1)
    assert "row-2" in index.sync()


def _synced(notion: FakeNotion, copy_first: bool) -> None:
    """Page `c` holds a synced block whose original has a column and a toggle with
    a page in each, and a copy of it, before or after the original. Search shows
    nothing, so no hint leads to the pages: only the walk finds them."""
    notion.lag = True
    notion.hidden.add(ident("root"))
    original = block(
        "synced_block",
        "",
        block("paragraph", "Shared text."),
        block("column_list", "", block("column", "", name="col"), name="cols"),
        block("toggle", "Open", name="tg"),
        name="orig",
    )
    copy = block("synced_block", synced_from="c/orig", name="copy")
    notion.page("c", "root", blocks=[copy, original] if copy_first else [original, copy])
    notion.page("in-column", "c", under="col", blocks=_note("In a column."))
    notion.page("in-toggle", "c", under="tg", blocks=_note("In a toggle."))
    notion.page("deeper", "in-toggle", blocks=_note("Beneath it."))


@pytest.mark.parametrize("copy_first", [True, False])
def test_pages_under_a_synced_original_are_found_wherever_its_copy_is(
    notion: FakeNotion, index: Index, copy_first: bool
) -> None:
    _synced(notion, copy_first)
    published = index.sync()
    assert {"in-column", "in-toggle", "deeper"} <= set(published)
    # The page's text shows the synced blocks once, where the first of them is.
    assert text(published["c"]) == "c\n\nShared text.\n\nOpen"
    assert {"c", "in-column", "in-toggle", "deeper"} <= set(index.listing())


def test_a_page_only_a_synced_copy_shows_that_fails_leaves_the_run_as_main_would(
    notion: FakeNotion, index: Index
) -> None:
    # Main reads no page beneath the original in this run: a failure there
    # leaves that page to a later run, and ends nothing.
    _synced(notion, copy_first=True)
    notion.fail(lambda path, _: ident("in-column") in path, 403, "restricted_resource", 10)
    published = index.sync()
    assert {"c", "in-toggle", "deeper"} <= set(published)
    assert "in-column" not in published


def _copy_first(notion: FakeNotion, bulk: int = 0) -> tuple[str, str]:
    """`plan` shows a copy of its synced block before the original, whose toggle
    holds `target`, after a page `bulk` of that many paragraphs if any; `ordinary`
    hangs under the root. Search shows only `target`. The paths of the bodies of
    `target` and `ordinary`."""
    notion.page(
        "plan",
        "root",
        blocks=[
            block("synced_block", synced_from="plan/original"),
            block("synced_block", "", block("toggle", "Open", name="container"), name="original"),
        ],
    )
    if bulk:
        notion.page("bulk", "plan", under="container", blocks=_note("Bulk") * bulk)
    notion.page("target", "plan", under="container", blocks=_note("Target body"))
    notion.page("ordinary", "root", blocks=_note("Ordinary body"))
    notion.hidden.update(ident(name) for name in ("root", "plan", "ordinary"))
    return f"/v1/blocks/{ident('target')}/children", f"/v1/blocks/{ident('ordinary')}/children"


def _batches(index: Index) -> list[list[str]]:
    count = len(index.batches)
    index.sync()
    return [list(batch) for batch in index.batches[count:]]


@pytest.mark.parametrize("status", [503, 403])
def test_a_page_a_copy_shows_that_fails_once_is_published_when_search_leads_to_it(
    notion: FakeNotion, index: Index, status: int
) -> None:
    # The read of a page a copy showed is not one main makes: it changes no
    # later read of the run.
    target, ordinary = _copy_first(notion)
    seen = [False]
    notion.after(lambda path, _: path == ordinary, lambda: seen.__setitem__(0, True))
    notion.fail(
        lambda path, _: path == target and not seen[0], status, "x", times=RetryPolicy.attempts
    )
    assert _batches(index) == [["plan", "ordinary", "target"]]


def test_a_page_a_copy_shows_moves_no_watermark(notion: FakeNotion, index: Index) -> None:
    target, _ = _copy_first(notion)
    notion.hidden.add(ident("target"))
    notion.page("outside", blocks=_note("Outside scope"))
    notion.lead = timedelta(0)
    for name in ("target", "outside"):
        notion._edited(ident(name))
    notion.fail(lambda path, _: path == target, 503, "x", times=RetryPolicy.attempts)
    index.sync()
    assert json.loads(index.cursor or "")["since"] == "2026-01-01T00:15:00.000Z"


def test_a_page_a_copy_shows_takes_no_node_the_walk_needs(
    notion: FakeNotion, index: Index, monkeypatch: pytest.MonkeyPatch
) -> None:
    # `target` moves under `ordinary` while the walk reads `plan`.
    _copy_first(notion, bulk=100)
    notion.hidden.update(ident(name) for name in ("bulk", "target"))
    monkeypatch.setattr(tree, "MAX_NODES", 80)
    container = f"/v1/blocks/{ident('plan/container')}/children"
    notion.after(lambda path, _: path == container, lambda: notion.move("target", "ordinary"))
    assert "target" in {name for batch in _batches(index) for name in batch}


def test_a_page_a_copy_shows_comes_after_every_batch_of_the_run(
    notion: FakeNotion, index: Index
) -> None:
    _copy_first(notion)
    notion.hidden.add(ident("target"))
    index.limits["max_rows"] = 1
    notion.page("deleted", "root", blocks=_note("Published before"))
    index.revisions[ident("deleted")] = "0" * 32
    notion.trash("deleted")
    run = index.run(cursor=index.cursor)
    acknowledged = [list(index.apply(next(run))) for _ in range(4)]
    run.close()
    assert acknowledged == [["plan"], ["ordinary"], ["deleted"], ["target"]]


def test_a_page_a_copy_shows_is_read_after_the_run_and_unshared_is_not_published(
    notion: FakeNotion, index: Index
) -> None:
    _, ordinary = _copy_first(notion)
    notion.after(lambda path, _: path == ordinary, lambda: notion.unshare("target"))
    assert _batches(index) == [["plan", "ordinary"]]


def test_a_row_a_copy_shows_that_leaves_the_roots_is_not_published(
    notion: FakeNotion, index: Index
) -> None:
    # Its query answered while it was in scope; it moves out before it is read.
    notion.hidden.add(ident("root"))
    notion.lag = True
    notion.page(
        "plan",
        "root",
        blocks=[
            block("synced_block", synced_from="plan/original"),
            block("synced_block", "", block("toggle", "Open", name="container"), name="original"),
        ],
    )
    notion.page("outside", blocks=_note("Outside the roots"))
    database = notion.database("records", "plan", under="container")
    notion.row("target", "records", blocks=_note("A row"))
    source = notion.databases[database]["sources"][0]
    query = f"/v1/data_sources/{source}/query"
    notion.after(lambda path, _: path == query, lambda: notion.move("target", "outside"))
    assert "target" not in {name for batch in _batches(index) for name in batch}


def test_a_page_a_copy_shows_is_never_deleted_by_it(notion: FakeNotion, index: Index) -> None:
    # `target`, published, is emptied beneath an original after its copy.
    notion.hidden.add(ident("root"))
    notion.page("target", "root", blocks=_note("Published target"))
    index.sync()
    notion.page(
        "plan",
        "root",
        blocks=[
            block("synced_block", synced_from="plan/original"),
            block("synced_block", "", block("toggle", "Open", name="container"), name="original"),
        ],
    )
    notion.lag = True
    notion.move("target", "plan", "container")
    notion.page("target", title="", blocks=[])
    assert "target" not in {name for batch in _batches(index) for name in batch}
    assert "target" in index.published()


@pytest.mark.parametrize(("days", "kept"), [(30, False), (1_000_000, True), (2**32 - 1, True)])
def test_a_page_a_copy_shows_past_the_retention_is_not_handed_over(
    notion: FakeNotion, index: Index, days: int, kept: bool
) -> None:
    # The worker would make the upsert of a page edited that long ago a delete.
    _copy_first(notion)
    notion.hidden.add(ident("target"))
    index.limits["retention_days"] = days
    assert ("target" in {name for batch in _batches(index) for name in batch}) == kept
