"""Cursor recovery, listing completeness and bounded document reads."""

import json

import pytest
from fake_notion import block, ident
from notion_kit import text

from fyrr_connectors import _http
from fyrr_connectors._http import RetryPolicy
from fyrr_connectors.notion.client import ApiError


@pytest.mark.parametrize("status", [403, 404, 503])
def test_ancestor_denial_is_out_of_scope_but_outage_raises(notion, index, status):
    notion.page("parent", "root")
    notion.page("leaf", "parent", blocks=[block("paragraph", "One.")])
    index.sync()
    notion._clock += 600
    notion.page("leaf", blocks=[block("paragraph", "Two.")])
    notion.fail(
        lambda path, _: path == f"/v1/pages/{ident('parent')}", status, times=RetryPolicy.attempts
    )
    if status == 503:
        with pytest.raises(ApiError):
            index.sync()
    else:
        assert index.sync() == {}


@pytest.mark.parametrize(
    "corruption",
    [
        "missing_has_more",
        "wrong_has_more",
        "invalid_entry",
        "missing_sources",
        "invalid_row",
        "row_without_database",
        "unknown_status",
        "null_status",
        "invalid_boundary",
    ],
)
def test_malformed_data_never_completes_a_listing(notion, index, monkeypatch, corruption):
    notion.database("tasks", "root")
    notion.row("row", "tasks", title="Row")
    original = notion._answer

    def answer(method, path, arguments):
        status, body = original(method, path, arguments)
        if path.endswith(f"{ident('root')}/children"):
            if corruption == "missing_has_more":
                body.pop("has_more")
            elif corruption == "wrong_has_more":
                body["has_more"] = "false"
            elif corruption == "invalid_entry":
                body["results"].append("bad entry")
        if "/databases/" in path and corruption == "missing_sources":
            body.pop("data_sources")
        if path.endswith("/query") and corruption == "invalid_row":
            body["results"][0]["object"] = "not-a-page"
        if path.endswith("/query") and corruption == "row_without_database":
            body["results"][0] |= {"object": "data_source", "parent": {"type": "workspace"}}
        if path.endswith("/query") and corruption == "unknown_status":
            body["request_status"] = {"type": "unknown"}
        if path.endswith("/query") and corruption == "null_status":
            body["request_status"] = None
        if path.endswith("/query") and corruption == "invalid_boundary":
            body["request_status"] = {"type": "incomplete"}
            body["results"][0]["created_time"] = "invalid"
        return status, body

    monkeypatch.setattr(notion, "_answer", answer)
    parts = []
    with pytest.raises(ValueError, match="notion_response_invalid"):
        for part in index.run("reconcile"):
            parts.append(part)
    assert not any(part.complete for part in parts)


@pytest.mark.parametrize("missing", [False, True])
def test_a_stalled_query_never_authorizes_deletion(notion, index, monkeypatch, missing):
    notion.database("tasks", "root")
    rows = [notion.row(f"task-{i}", "tasks") for i in range(5)]
    for row in rows:
        notion.pages[row]["created"] = notion.pages[rows[0]]["created"]
    notion.hidden.update(rows)
    index.sync()
    before = index.revisions.copy()
    assert set(before) == set(rows)
    notion.requests.clear()
    notion.query_limit = 4
    original = notion._answer

    def answer(method, path, arguments):
        status, body = original(method, path, arguments)
        if path.endswith("/query") and not body["has_more"]:
            # Only the first answer warns that this query is incomplete.
            body.pop("request_status")
        return status, body

    monkeypatch.setattr(notion, "_answer", answer)
    if missing:
        notion.fail(lambda path, args: path.endswith("/query") and "filter" in args, 404, times=2)
    index.limits["max_rows"] = 1
    parts = []
    with pytest.raises(ValueError, match="notion_paging_invalid"):
        parts.extend(index.run("reconcile"))
    assert parts and not any(part.last or part.complete for part in parts)
    assert notion.count("/query$") == (3 if missing else 4)
    index.cursor = None
    with pytest.raises(ValueError, match="notion_paging_invalid"):
        index.sync()
    assert index.revisions == before


@pytest.mark.parametrize("field", ["since", "roots", "walks", "path"])
def test_cursor_payloads_are_validated(notion, index, field):
    state = {"v": 1, "since": "", "roots": [], "walks": [], "path": []}
    if field == "since":
        state[field] = "private@example.test"
    elif field == "walks":
        state[field] = [["page", "private@example.test"]]
    else:
        state[field] = ["private@example.test"]
    with pytest.raises(ValueError, match="notion_cursor_invalid"):
        list(index.run(cursor=json.dumps(state)))


def test_error_codes_cannot_echo_payloads(notion, index):
    notion.fail(lambda _path, _args: True, 400, "private_payload_value")
    with pytest.raises(ApiError) as caught:
        index.sync()
    assert "private_payload_value" not in str(caught.value)


def test_traversal_limit_never_completes_a_listing(notion, index, monkeypatch):
    from fyrr_connectors.notion import tree

    index.roots = ["*"]
    monkeypatch.setattr(tree, "MAX_NODES", 3)
    for name in ("root", "other"):
        notion.page(name, blocks=[block("paragraph", "Text.")])
    assert sorted(index.sync()) == ["other", "root"]
    assert index.listing() == ["other", "root"]
    notion.page("child", "root", blocks=[block("paragraph", "Too much.")])
    parts = []
    with pytest.raises(ValueError, match="notion_tree_limit"):
        for part in index.run("reconcile"):
            parts.append(part)
    assert not any(part.complete for part in parts)


def test_unique_paging_cursors_are_still_bounded(notion, index, monkeypatch):
    for number in range(4):
        notion.page(f"p-{number}", "root")
    monkeypatch.setattr(_http, "MAX_PAGES", 1)
    with pytest.raises(ValueError, match="notion_listing_limit"):
        index.listing()


def test_transport_response_size_is_bounded(notion, index, monkeypatch):
    notion.page("plan", "root", blocks=[block("paragraph", "x" * 10_000)])
    monkeypatch.setattr(_http, "MAX_RESPONSE", 4096)
    with pytest.raises(ValueError, match="notion_response_limit"):
        index.sync()
    assert index.cursor is None


def test_text_limit_counts_exact_utf8_bytes_and_separators():
    from fyrr_connectors.notion.render import Oversized, Text

    def paragraph(value):
        return {"type": "paragraph", "paragraph": {"rich_text": [{"plain_text": value}]}}

    rendered = Text(6)
    rendered.block(0, paragraph("é"))
    rendered.block(0, paragraph("é"))
    assert rendered.sections()[0].text == "é\n\né"
    rendered = Text(5)
    rendered.block(0, paragraph("é"))
    rendered.block(0, paragraph("é"))
    with pytest.raises(Oversized):
        rendered.sections()


def test_many_section_locations_fit_the_actual_arrow_batch_bound(notion, index):
    from fyrr_connectors.arrow import rows_to_json

    for name in ("a", "b"):
        notion.page(name, "root", blocks=[block("heading_1", "x" * 80) for _ in range(20)])
    index.limits["max_bytes"] = 3000
    index.limits["document_max_bytes"] = 2900
    batches = list(index.run())
    assert all(batch.changes.get_total_buffer_size() <= 3000 for batch in batches)
    changes = [change for batch in batches for change in rows_to_json(batch.changes)]
    assert len(changes) == 2
    assert all(change["sections"] == [{"text": "\0"}] for change in changes)


def test_invalid_utf8_quarantines_one_document_and_keeps_walking(notion, index):
    notion.page("invalid", "root", blocks=[block("paragraph", "bad\ud800text")])
    notion.page("leaf", "invalid", blocks=[block("paragraph", "Child still found.")])
    notion.page("fine", "root", blocks=[block("paragraph", "Fine.")])
    seen = index.sync()
    assert seen["invalid"]["sections"] == [{"text": "\0"}]
    assert (
        text(seen["leaf"]) == "leaf\n\nChild still found." and text(seen["fine"]) == "fine\n\nFine."
    )
    assert json.loads(index.cursor)["walks"] == []
