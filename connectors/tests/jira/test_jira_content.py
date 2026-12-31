"""Fixed Cloud issue acquisition through the connector batch boundary."""

import pytest


def test_jira_content_golden(jira):
    from pathlib import Path

    from jira_kit import Index

    from fyrr_connectors import testkit
    from fyrr_connectors.jira.connector import Jira
    from fyrr_connectors.provider import provider_info

    paragraph = [
        {
            "type": "text",
            "text": "approved design",
            "marks": [{"type": "link", "attrs": {"href": "https://docs.invalid/d"}}],
        },
        {"type": "text", "text": " and "},
        {"type": "inlineCard", "attrs": {"url": "https://github.invalid/o/r/pull/7"}},
    ]
    jira.issue(
        101,
        description={
            "type": "doc",
            "version": 1,
            "content": [{"type": "paragraph", "content": paragraph}],
        },
        customfield_10042={
            "type": "doc",
            "version": 1,
            "content": [
                {"type": "paragraph", "content": [{"type": "text", "text": "Rejects bad"}]}
            ],
        },
        customfield_10043="Ship behind a flag",
        parent={"key": "P1-100", "fields": {"summary": "Not shown"}},
        issuelinks=[
            {
                "type": {"inward": "is blocked by", "outward": "blocks"},
                "outwardIssue": {"key": "P1-140"},
            },
            {
                "type": {"inward": "is blocked by", "outward": "blocks"},
                "inwardIssue": {"key": "P1-88"},
            },
        ],
    )
    jira.comment(101, 201, "Golden body.")
    info = provider_info(
        name="jira", connector=Jira, min_sdk_version="0.1.0", connection_types=("fixed",)
    )
    scope = {**Index(jira).scope, "fields": ["customfield_10042", "customfield_10043"]}
    result = testkit.run_sync(
        info, "content", permissions="fixed", settings=Index(jira).settings, scope=scope
    )
    testkit.assert_golden(result, Path(__file__).parent / "golden/content.json")


def test_jira_comments_name_their_author(jira, jira_index):
    jira.issue(101)
    jira.comment(101, 201, "Staff.")
    jira.comment(101, 202, "Customer.", author={"displayName": "Cora", "accountType": "customer"})
    del jira.comment(101, 203, "Anonymous.")["author"]
    jira.comment(101, 204, "Deleted author.", author=None)
    jira_index.scope["skip_comment_authors"] = ["U999"]
    sections = jira_index.sync()["jira:11111111-1111-4111-8111-111111111111:issue:101"]["sections"]
    assert [s["text"] for s in sections if s["location"]["kind"] == "comment"] == [
        "Fixture author:\nStaff.",
        "Cora (customer):\nCustomer.",
        "unknown:\nAnonymous.",
        "unknown:\nDeleted author.",
    ]


def test_jira_fixed_http_gateway_real_requests_and_null_fields(monkeypatch):
    import requests
    from fake_jira import FakeServer
    from jira_kit import Index

    from fyrr_connectors.jira import client

    fake = FakeServer()
    try:
        monkeypatch.setattr(client, "session", requests.Session)
        monkeypatch.setenv("FYRR_TEST_JIRA_TOKEN", fake.world.token)
        fake.world.issue(
            101,
            summary=" \t",
            description=None,
            status=None,
            issuetype={"id": "1"},
            reporter=None,
            labels=None,
        )
        index = Index(fake.world)
        index.settings["api_endpoint"] = fake.endpoint
        index.sync()
        (root,) = index.published
        assert index.published[root]["metadata"].get("title") is None
        assert index.published[root]["metadata"]["labels"] == []

        title = "Ř" * 254 + "🚀"
        fake.world.projects[1]["name"] = "  Vývoj\t" + "ž" * 600
        fake.world.edit(
            101,
            summary=title + " pokračování",
            status={"name": " In\x7f progress\t"},
            labels=[" z ", "a\tb", "a b", "", None],
        )
        index.sync()
        meta = index.published[root]["metadata"]
        assert meta["title"] == title
        assert meta["project"] == "Vývoj " + "ž" * 508
        assert meta["status"] == "In progress"
        assert meta["labels"] == ["a b", "z"]

        fake.world.projects[1]["name"] = ""
        fake.world.edit(101, summary="  Příliš\n  žlutý\t")
        index.sync()
        meta = index.published[root]["metadata"]
        assert meta["title"] == "Příliš žlutý"
        assert meta.get("project") is None
        fake.world.comment(101, 201, "fixture document 3")
        index.sync()
        fake.world.delete_comment(101, 201)
        fake.world.clock += 43201
        index.sync()
        fake.world.edit(101, description="oversized synthetic text " * 8)
        index.sync()
        assert index.listing() == set(index.published)
    finally:
        fake.close()


def test_jira_moved_issue_keeps_its_root_and_gets_the_new_key(jira, jira_index):
    jira.issue(
        101, summary="Login fails", priority={"name": "High"}, assignee={"displayName": "Řešitel"}
    )
    jira.comment(101, 201, "Příliš žluťoučký kůň. " * 800)
    first = jira_index.sync()
    root = "jira:11111111-1111-4111-8111-111111111111:issue:101"
    jira.edit(101)
    jira.issues[101]["key"] = "NEW-7"
    second = jira_index.sync()
    assert list(second) == [root]
    assert second[root]["attributes"] == [
        "jira.key=NEW-7",
        "type=Task",
        "priority=High",
        "assignee=Řešitel",
    ]
    assert second[root]["sections"][0]["text"] == "NEW-7 Login fails"
    assert second[root]["source_revision"] != first[root]["source_revision"]
    for change, key in [(first[root], "P1-101"), (second[root], "NEW-7")]:
        uri = f"{jira.site}/browse/{key}"
        assert change["metadata"]["source_uri"] == uri
        parts = [s["location"] for s in change["sections"] if s["location"]["kind"] == "comment"]
        assert parts == [
            {"kind": "comment", "label": f"{uri}?focusedCommentId=201", "index": index}
            for index in (0, 1)
        ]


def test_jira_links_are_not_published_with_synced_permissions(jira):
    # Jira hides a link from a reader who may not see the linked issue.
    import json

    from jira_kit import Index

    jira.issue(
        101,
        parent={"key": "P1-100"},
        issuelinks=[{"type": {"outward": "blocks"}, "outwardIssue": {"key": "PRIVATE-7"}}],
    )
    sections = Index(jira, mode="sync").sync()[
        "jira:11111111-1111-4111-8111-111111111111:issue:101"
    ]
    assert "PRIVATE-7" not in json.dumps(sections) and "P1-100" not in json.dumps(sections)


def test_jira_custom_fields_without_text_render_nothing(jira):
    from jira_kit import Index

    jira.issue(
        101,
        customfield_10001=None,
        customfield_10002="",
        customfield_10003={"value": "High", "id": "10000"},
        customfield_10004=[{"value": "a"}],
        customfield_10005=True,
        customfield_10006=3,
    )
    index = Index(jira)
    index.scope["fields"] = [f"customfield_1000{n}" for n in range(8)]
    sections = index.sync()["jira:11111111-1111-4111-8111-111111111111:issue:101"]["sections"]
    assert [
        (s["location"]["label"], s["text"]) for s in sections if "custom" in s["location"]["label"]
    ] == [("customfield_10006", "3")]


def test_jira_converts_each_change_a_bounded_number_of_times(jira, jira_index, monkeypatch):
    """32 documents in one batch: each change is encoded alone a few times, never
    again as part of every growing candidate batch (#605)."""
    from dataclasses import replace

    from fyrr_connectors import arrow

    # Every change converted to an Arrow row, by the provider or a helper.
    rows = []
    convert = arrow._row

    def counted(change):
        rows.append(1)
        return convert(change)

    monkeypatch.setattr(arrow, "_row", counted)
    jira_index.limits = replace(jira_index.limits, max_rows=32)
    for n in range(101, 133):
        jira.issue(n, summary=f"Úkol {n}: žluťoučký kůň")
    assert len(jira_index.sync()) == 32
    assert sum(rows) <= 4 * 32


def test_a_marker_beside_located_sections_keeps_each_batch_within_its_bytes(jira):
    """Alone, neither an issue of located comments nor a quarantine marker holds
    a location bitmap; together each location column does, so their batch is
    larger than their sizes add up to. At one byte under it, they are two
    batches (#605)."""
    from dataclasses import replace

    from jira_kit import Index

    jira.issue(101, summary="Located")
    for n in range(1_200):
        jira.comment(101, 1_000 + n, "c")
    jira.issue(102, summary="Bad", description="\0")

    def batches(max_bytes):
        index = Index(jira)
        index.limits = replace(index.limits, max_bytes=max_bytes, max_rows=256)
        return [batch.changes for batch in index.run() if batch.changes.num_rows]

    (whole,) = batches(1 << 24)
    assert whole.num_rows == 2
    limit = whole.get_total_buffer_size() - 1
    sizes = [changes.get_total_buffer_size() for changes in batches(limit)]
    assert len(sizes) == 2 and max(sizes) <= limit


@pytest.mark.parametrize("before", [16383, 16382, 16381, 16380])
def test_a_body_is_cut_into_parts_on_character_boundaries(before):
    """Parts of at most 16 KiB, a multibyte character never split."""
    from fyrr_connectors.jira.render import units

    body = "a" * before + "𝄞é" + "ж" * 9000
    parts = list(units(body.encode()))
    assert "".join(parts) == body
    assert all(len(part.encode()) <= 16384 for part in parts)
    assert len(parts[0].encode()) > 16384 - 4


@pytest.mark.parametrize("comment,published", [(700, True), (1300, False)])
def test_the_fields_and_comments_together_are_bounded(jira, jira_index, comment, published):
    """Each body fits the document bound alone; together, over it, the issue
    is quarantined."""
    from fake_jira import adf

    from fyrr_connectors.connector import Limits

    jira_index.limits = Limits(max_rows=100, max_bytes=1 << 20, document_max_bytes=2000)
    jira.issue(101, description=adf("é" * 400))
    jira.comment(101, 201, body="ж" * (comment // 2))
    jira_index.sync()
    root = jira_index.world.cloud.join(["jira:", ":issue:101"])
    assert (root in jira_index.published) == published
    assert root in jira_index.revisions or not published
