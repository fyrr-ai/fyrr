"""The connector end to end on the fake Notion: content, changes, deletes,
quarantine and the full-ID listing."""

import json
import re
from pathlib import Path

import pytest
from fake_notion import FakeNotion, block, ident
from notion_kit import READERS, SETTINGS, Index, text

from fyrr_connectors import testkit
from fyrr_connectors.notion.client import ATTEMPTS, ApiError

GOLDEN = Path(__file__).parent / "golden"
QUARANTINED = [{"text": "\0"}]
#: Every call a Notion source may make: content, never a permission or a member list.
CONTENT_CALLS = re.compile(
    r"^/v1/(search|pages/[0-9a-f-]{36}|blocks/[0-9a-f-]{36}(/children)?|databases/[0-9a-f-]{36}"
    r"|data_sources/[0-9a-f-]{36}(/query)?)$"
)


def _world(notion: FakeNotion) -> None:
    notion.page(
        "plan",
        "root",
        title="Plan 2026",
        blocks=[
            block("paragraph", "Draft."),
            block("heading_1", "Goals"),
            block(
                "bulleted_list_item", "Ship the connector", block("to_do", "Tests", checked=True)
            ),
            block("numbered_list_item", "First"),
            block("numbered_list_item", "Second"),
            block(
                "toggle",
                "Details",
                block("paragraph", "Inside the toggle."),
                name="details",
            ),
            block("heading_2", "Numbers"),
            block(
                "table",
                "",
                block("table_row", cells=["item", "eur"]),
                block("table_row", cells=["rent", "1200"]),
            ),
            block(
                "column_list",
                "",
                block("column", "", block("paragraph", "Left.")),
                block("column", "", block("code", "x = 1", language="python")),
            ),
            block("bookmark", "Reference", url="https://example.com/spec"),
            block("image", "Architecture sketch"),
            block("unsupported"),
        ],
    )
    notion.page("risks", "plan", title="Risks", under="details", blocks=[block("quote", "Few.")])
    notion.database("tasks", "root", title="Tasks")
    notion.row(
        "task-login",
        "tasks",
        title="Fix the login",
        properties={
            "Stage": {"type": "status", "status": {"name": "Doing"}},
            "Tags": {"type": "multi_select", "multi_select": [{"name": "auth"}]},
        },
        blocks=[block("heading_1", "Steps"), block("paragraph", "Reproduce, then fix.")],
    )
    notion.row("task-empty", "tasks", title="Write the docs")
    notion.page("notes", "task-login", title="Notes", blocks=[block("paragraph", "Row sub-page.")])
    notion.page("elsewhere", None, title="Not under a root", blocks=[block("paragraph", "No.")])


def _scope(*roots: str) -> dict:
    return {"root_pages": [ident(root) for root in roots or ("root",)]}


def test_pages_and_rows_match_the_golden_output(notion: FakeNotion) -> None:
    _world(notion)
    result = testkit.run_sync(
        "notion", "content", settings=SETTINGS, scope=_scope(), readers=("grp:staff",)
    )
    testkit.assert_golden(result, GOLDEN / "content.json")
    listing = testkit.run_sync("notion", "reconcile", settings=SETTINGS, scope=_scope())
    assert not listing.documents[-1]["body"]["complete"], "testkit has no revision view"
    listed = sorted(notion.names[r] for part in listing.documents for r in part["body"]["root_ids"])
    assert listed == ["notes", "plan", "risks", "root", "task-empty", "task-login"]


def test_a_fixed_connection_admits_its_readers_and_reads_no_permissions(
    notion: FakeNotion, index: Index
) -> None:
    _world(notion)
    seen = index.sync()
    notion.page("plan", blocks=[block("paragraph", "Changed.")])
    seen.update(index.sync())
    index.listing()
    assert all(change["readers"] == READERS for change in seen.values())
    assert all("permission_revision" not in change for change in seen.values())
    assert all(
        "readers" not in section for change in seen.values() for section in change["sections"]
    )
    assert notion.requests and all(CONTENT_CALLS.match(path) for path in notion.paths())
    assert {method for method, _, _ in notion.requests} == {"GET", "POST"}
    assert notion.count("/users/") == 0
    with pytest.raises(ValueError, match="notion_permissions_fixed_only"):
        list(index.run(permissions="sync"))
    with pytest.raises(AssertionError):
        testkit.run_sync("notion", "permissions", settings=SETTINGS, scope=_scope())


def test_bad_pages_are_quarantined_and_the_sync_goes_on(notion: FakeNotion, index: Index) -> None:
    notion.page("fine", "root", blocks=[block("paragraph", "Published before.")])
    notion.page("broken", "root", blocks=[block("paragraph", "Good revision.")])
    index.sync()

    notion.page("huge", "root", blocks=[block("paragraph", "y" * 70_000)])
    notion.page("under-huge", "huge", blocks=[block("paragraph", "Still found.")])
    notion.page("broken", blocks=[block("paragraph", "Now unreadable.")])
    notion.page("last", "root", blocks=[block("paragraph", "Still published.")])
    children = f"/v1/blocks/{ident('broken')}/children"
    notion.fail(lambda path, _: path == children, 400, "validation_error")
    changes = index.sync()
    assert changes["huge"]["sections"] == QUARANTINED
    assert changes["broken"]["sections"] == QUARANTINED
    assert text(changes["last"]) == "last\n\nStill published."
    assert text(changes["under-huge"]) == "under-huge\n\nStill found."
    assert changes["huge"]["metadata"]["title"] == "huge"
    assert notion.sleeps == [], "a bad document is not retried"
    assert json.loads(index.cursor)["since"] == notion.pages[ident("last")]["edited"]

    notion.page("huge", blocks=[block("paragraph", "Small again.")])
    assert text(index.sync()["huge"]) == "huge\n\nSmall again."


@pytest.mark.usefixtures("notion")
def test_a_rate_limit_or_an_outage_fails_the_sync_and_keeps_the_cursor(
    notion: FakeNotion, index: Index
) -> None:
    _world(notion)
    index.sync()
    cursor = index.cursor
    notion.page("plan", blocks=[block("paragraph", "Changed.")])
    children = f"/v1/blocks/{ident('plan')}/children"
    notion.fail(lambda path, _: path == children, 429, "rate_limited", times=ATTEMPTS)
    with pytest.raises(ApiError) as caught:
        index.sync()
    assert caught.value.transient and index.cursor == cursor
    assert text(index.sync()["plan"]) == "Plan 2026\n\nChanged."


@pytest.mark.parametrize("status", [401, 403])
def test_a_token_that_may_not_read_fails_the_sync(
    notion: FakeNotion, index: Index, status: int
) -> None:
    _world(notion)
    index.sync()
    notion.page("plan", blocks=[block("paragraph", "Changed.")])
    children = f"/v1/blocks/{ident('plan')}/children"
    notion.fail(lambda path, _: path == children, status, "restricted_resource", times=99)
    with pytest.raises(ApiError):
        index.sync()
    with pytest.raises(ApiError):
        index.listing()


def test_a_root_that_cannot_be_read_fails_the_run(notion: FakeNotion, index: Index) -> None:
    _world(notion)
    index.sync()
    notion.unshare("root")
    with pytest.raises(ValueError, match="notion_root_unreadable"):
        index.sync()
    with pytest.raises(ValueError, match="notion_root_unreadable"):
        index.listing()
    notion.share("root")
    index.roots = ["root", "typo"]
    with pytest.raises(ValueError, match="notion_root_unreadable"):
        index.listing()


def test_a_root_must_be_a_notion_id(notion: FakeNotion, index: Index) -> None:
    source = {
        "source_id": "notion",
        "provider": "notion",
        "permissions": "fixed",
        "readers": READERS,
        "settings": SETTINGS,
        "scope": {"root_pages": ["../users"]},
        "limits": index.limits,
    }
    from fyrr_connectors import bundled, runtime

    with pytest.raises(ValueError, match="notion_id_invalid"):
        list(runtime.open_connector(source, bundled.notion()).run("content", None))
    assert notion.requests == []
    source["scope"] = {"root_pages": [ident("root").replace("-", "").upper()]}
    notion.page("plan", "root", blocks=[block("paragraph", "Found.")])
    batches = list(runtime.open_connector(source, bundled.notion()).run("content", None))
    assert batches[0].changes.num_rows == 1


def test_a_synced_copy_gives_text_but_not_the_pages_beneath_it(
    notion: FakeNotion, index: Index
) -> None:
    notion.page("outside", None, blocks=[block("synced_block", "", name="original")])
    notion.page("private", "outside", under="original", blocks=[block("paragraph", "Private.")])
    outside = notion.pages[ident("outside")]
    notion._write(
        "outside",
        [block("synced_block", "", block("paragraph", "Shared text."), name="original")],
    )
    assert outside["blocks"]
    notion.page("plan", "root", blocks=[block("synced_block", synced_from="outside/original")])
    seen = index.sync()
    assert sorted(seen) == ["plan"] and text(seen["plan"]) == "plan\n\nShared text."
    assert index.listing() == ["plan", "root"]


def test_a_standalone_page_title_is_indexed_and_a_row_title_is_not_repeated(
    notion: FakeNotion, index: Index
) -> None:
    notion.page("quokka", "root", title="Quokka marshaller", blocks=[block("paragraph", "Body.")])
    notion.page("same", "root", title="Same", blocks=[block("paragraph", "Same")])
    notion.page("bare", "root", title="Bare title", blocks=[])
    notion.page("long", "root", title="q" * 1500, blocks=[block("paragraph", "Body.")])
    notion.database("tasks", "root", title="Tasks")
    notion.row("task", "tasks", title="Row title", blocks=[block("paragraph", "Row body.")])
    changes = index.sync()
    assert text(changes["quokka"]) == "Quokka marshaller\n\nBody."
    assert changes["quokka"]["metadata"]["title"] == "Quokka marshaller"
    assert text(changes["long"]) == "q" * 1500 + "\n\nBody."
    assert len(changes["long"]["metadata"]["title"]) == 1024
    assert text(changes["same"]) == "Same"
    assert "bare" not in changes, "a page without text is not published"
    assert text(changes["task"]) == "Name: Row title\n---\nRow body."


def _hidden_child(notion: FakeNotion, under: str) -> None:
    """A page beneath block `under` of `plan` that search does not return: only
    a walk through the blocks finds it."""
    notion.page("kid", "plan", under=under, blocks=[block("paragraph", "Kid text.")])
    notion.hidden.add(ident("kid"))


def _original(*children: dict) -> dict:
    return block("synced_block", "", *children, name="original")


@pytest.mark.parametrize("copy_first", [True, False])
def test_a_page_under_a_synced_original_is_found_wherever_its_copy_is(
    notion: FakeNotion, index: Index, copy_first: bool
) -> None:
    toggle = block("toggle", "Details", block("paragraph", "Inside."), name="tg")
    original = _original(
        block("column_list", "", block("column", "", toggle, name="col"), name="cols")
    )
    copy = block("synced_block", synced_from="plan/original")
    notion.page("plan", "root", blocks=[copy, original] if copy_first else [original, copy])
    _hidden_child(notion, "tg")
    seen = index.sync()
    assert sorted(seen) == ["kid", "plan"]
    # The copy and the original show the same blocks once.
    assert text(seen["plan"]).count("Inside.") == 1
    assert index.listing() == ["kid", "plan", "root"]


@pytest.mark.parametrize("under", ["original", "col"])
def test_a_page_under_a_synced_original_or_a_column_is_found(
    notion: FakeNotion, index: Index, under: str
) -> None:
    columns = block("column_list", "", block("column", "", name="col"), name="cols")
    notion.page("plan", "root", blocks=[_original(block("paragraph", "Shared.")), columns])
    _hidden_child(notion, under)
    assert sorted(index.sync()) == ["kid", "plan"]
    assert index.listing() == ["kid", "plan", "root"]


def test_a_synced_copy_and_its_original_read_each_block_list_once(
    notion: FakeNotion, index: Index, monkeypatch: pytest.MonkeyPatch
) -> None:
    """No list is asked for twice, and no block is counted against the walk's
    budget twice. The copies after the first replay its list; the original
    reads its own list once, and replays the lists beneath it."""
    from fyrr_connectors.notion import tree

    charged = [0]
    take = tree.Tree._take

    def counted(self: tree.Tree) -> None:
        charged[0] += 1
        take(self)

    monkeypatch.setattr(tree.Tree, "_take", counted)
    toggles = [
        block("toggle", f"T{n}", block("paragraph", f"In {n}."), name=f"t{n}") for n in range(5)
    ]
    copies = [block("synced_block", synced_from="plan/original", name=f"c{n}") for n in range(3)]
    notion.page("plan", "root", blocks=[*copies, _original(*toggles)])
    _hidden_child(notion, "t4")

    def read(run: object) -> tuple[list[str], int]:
        notion.requests.clear()
        charged[0] = 0
        run()  # type: ignore[operator]
        lists = [
            json.dumps([path, arguments], sort_keys=True)
            for _, path, arguments in notion.requests
            if path.endswith("/children")
        ]
        return lists, charged[0]

    content, content_charged = read(index.sync)
    listing, listing_charged = read(index.listing)
    assert "kid" in index.published()
    assert len(content) == len(set(content)), "a block list read twice"
    # The content walk reads what the listing reads, and the first copy's list.
    first_copy = f"/v1/blocks/{ident('plan/c0')}/children"
    through_copies = [item for item in content if item not in listing]
    assert through_copies and all(first_copy in item for item in through_copies)
    assert sorted(set(content) - set(through_copies)) == sorted(listing)
    assert content_charged == listing_charged


@pytest.mark.parametrize("second_page", [False, True])
def test_a_copy_that_cannot_be_read_leaves_its_original_to_be_read(
    notion: FakeNotion, index: Index, second_page: bool
) -> None:
    """A copy's list that fails, on its first page or later, is not kept: the
    original reads its own list and still finds the page beneath it."""
    toggles = [
        block("toggle", f"T{n}", block("paragraph", f"In {n}."), name=f"t{n}") for n in range(5)
    ]
    copy = block("synced_block", synced_from="plan/original", name="copy")
    notion.page("plan", "root", blocks=[copy, _original(*toggles)])
    _hidden_child(notion, "t4")
    listed = f"/v1/blocks/{ident('plan/copy')}/children"
    notion.fail(
        lambda path, arguments: (
            path == listed and bool(arguments.get("start_cursor")) == second_page
        ),
        404,
        "object_not_found",
    )
    seen = index.sync()
    assert sorted(seen) == ["kid", "plan"]
    # What the copy showed before it failed is not given a second time.
    for n in range(5):
        assert text(seen["plan"]).count(f"T{n}") == text(seen["plan"]).count(f"In {n}.") == 1
    assert index.listing() == ["kid", "plan", "root"]


@pytest.mark.parametrize("paginated", [False, True])
def test_the_original_reads_its_own_list_after_a_copy_showed_an_older_one(
    notion: FakeNotion, index: Index, paginated: bool
) -> None:
    """A page restored under the original right after its copy's list was read
    is found: the original reads its own list, not the copy's."""
    toggles = [block("toggle", f"T{n}", name=f"t{n}") for n in range(3 if paginated else 1)]
    copy = block("synced_block", synced_from="plan/original", name="copy")
    notion.page("plan", "root", blocks=[copy, _original(*toggles)])
    _hidden_child(notion, "original")
    notion.trash("kid")
    listed = f"/v1/blocks/{ident('plan/copy')}/children"
    # The last page of the copy's list: the first when it has one.
    notion.after(
        lambda path, arguments: path == listed and bool(arguments.get("start_cursor")) == paginated,
        lambda: notion.restore("kid"),
    )
    assert sorted(index.sync()) == ["kid", "plan"]
    assert index.listing() == ["kid", "plan", "root"]


def test_a_nested_list_a_copy_read_in_part_is_read_again_by_the_original(
    notion: FakeNotion, index: Index
) -> None:
    """A toggle's list, the same block through a copy and the original, that
    failed on its second page during the copy's walk is not replayed in part."""
    toggle = block(
        "toggle", "Details", block("paragraph", "One."), block("paragraph", "Two."), name="tg"
    )
    copy = block("synced_block", synced_from="plan/original", name="copy")
    notion.page("plan", "root", blocks=[copy, _original(toggle)])
    _hidden_child(notion, "tg")  # the third entry of the toggle's list: its second page
    listed = f"/v1/blocks/{ident('plan/tg')}/children"
    notion.fail(
        lambda path, arguments: path == listed and bool(arguments.get("start_cursor")),
        404,
        "object_not_found",
    )
    seen = index.sync()
    assert sorted(seen) == ["kid", "plan"]
    assert [text(seen["plan"]).count(word) for word in ("One.", "Two.")] == [1, 1]


@pytest.mark.parametrize("kind", ["content", "reconcile"])
def test_a_plain_page_is_charged_for_every_entry_it_is_sent(
    notion: FakeNotion, index: Index, monkeypatch: pytest.MonkeyPatch, kind: str
) -> None:
    """Responses that send the same blocks page after page are charged for
    each entry: the walk stops at its node limit, as it does for new blocks."""
    from fyrr_connectors.notion import tree

    notion.page("plan", "root", blocks=[block("paragraph", "Body.")])
    hundred = [
        {
            "object": "block",
            "id": ident(f"plan/repeated-{n}"),
            "type": "paragraph",
            "has_children": False,
            "paragraph": {"rich_text": []},
        }
        for n in range(100)
    ]
    sent = [0]
    blocks = tree.Tree._blocks

    def repeated(self: tree.Tree, parent: str):  # type: ignore[no-untyped-def]
        if parent != ident("plan"):
            yield from blocks(self, parent)
            return
        for _ in range(1500):  # 150,000 entries, one response after another
            for item in hundred:
                sent[0] += 1
                yield item

    monkeypatch.setattr(tree.Tree, "_blocks", repeated)
    with pytest.raises(ValueError, match="notion_tree_limit"):
        list(index.run(kind))
    assert sent[0] <= tree.MAX_NODES + 1
