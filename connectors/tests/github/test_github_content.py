"""Fixed content, aggregates, revisions, quarantine and acknowledged cursors."""

import contextlib
import hashlib
import json
from dataclasses import replace

import pytest
from github_kit import Index

from fyrr_connectors import _http, testkit
from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.github import render
from fyrr_connectors.github.client import ApiError
from fyrr_connectors.github.connector import GitHub
from fyrr_connectors.github.feeds import ConversationRef, FeedKind, Repository
from fyrr_connectors.github.tree import FileRef
from fyrr_connectors.provider import provider_info


def test_issues_prs_prose_and_metadata(github, index):
    issue = github.topic(
        body="Issue body.", assignees=[{"login": "a"}, {"login": "b"}], type={"name": "Bug"}
    )
    github.comment(id=47, body="Issue comment.")
    github.topic(kind="pr", number=2, body="PR body.")
    github.comment(kind="pr", number=2, id=28, body="PR discussion.")
    review = github.comment(kind="pr", number=2, id=91, body="Submitted review.", state="APPROVED")
    github.comment(
        kind="pr",
        number=2,
        id=35,
        body="Inline comment.",
        review_id=review["id"],
        path="src/čaj 2.py",
    )
    draft = github.comment(kind="pr", number=2, body="Private draft.", state="PENDING")
    github.comment(kind="pr", number=2, body="Private inline draft.", review_id=draft["id"])
    github.branch(
        1, {"README": "Prose.", "README.py": "Code.", "module.rs": "Rust.", "photo.png": b"binary"}
    )
    changes = index.sync()
    assert len(changes) == 3
    for root, path, anchors in [
        ("github:repo:1:issue:101:1", "issues/1", ["issuecomment-47"]),
        (
            "github:repo:1:pr:1002:2",
            "pull/2",
            ["issuecomment-28", "pullrequestreview-91", "discussion_r35: src/čaj 2.py:3"],
        ),
    ]:
        doc = changes[root]
        uri = f"https://github.com/synthetic/repo-1/{path}"
        assert doc["metadata"]["source_uri"] == uri
        assert doc["sections"][0]["location"]["kind"] == "heading"
        assert [s["location"]["label"] for s in doc["sections"][1:]] == [
            f"{uri}#{anchor}" for anchor in anchors
        ]
    attrs = {c["metadata"]["source_type"]: c["attributes"] for c in changes.values()}
    assert attrs["github-issue"] == ["type=Bug", "assignee=a", "assignee=b"]
    assert attrs["github-pr"] == ["type=pull request"]
    combined = "\n".join(
        section["text"] for change in changes.values() for section in change["sections"]
    )
    for body in (
        "Issue body.",
        "Issue comment.",
        "PR body.",
        "PR discussion.",
        "Submitted review.",
        "Inline comment.",
        "Prose.",
    ):
        assert body in combined
    assert "Private" not in combined and "Code." not in combined and "Rust." not in combined
    assert all(change["readers"] == list(index.readers) for change in changes.values())
    assert all(change["metadata"]["author"] for change in changes.values())
    assert all(change["metadata"]["updated_at"] for change in changes.values())
    assert all("revision_order" not in change for change in changes.values())
    assert not any(
        "collaborators" in path or "/teams" in path or "/members" in path
        for _, path, _ in github.requests
    )
    assert index.sync() == {}
    assert index.listing() == set(changes)
    issue["assignees"].reverse()
    assert index.sync() == {}
    # Neither the assignment nor the type edit advances updated_at.
    issue["assignees"] = [{"login": "c"}]
    [assigned] = index.sync().values()
    assert assigned["attributes"] == ["type=Bug", "assignee=c"]
    issue["type"] = {"name": "Task"}
    [retyped] = index.sync().values()
    assert retyped["attributes"] == ["type=Task", "assignee=c"]


def test_comments_name_their_author_and_association(github, index):
    github.topic(kind="pr", number=2, body="PR body.")
    github.comment(kind="pr", number=2, body="Default.")
    github.comment(kind="pr", number=2, body="Drive-by.", author_association="NONE")
    github.comment(kind="pr", number=2, body="No association.", author_association=None)
    github.comment(kind="pr", number=2, body="Deleted.", user=None)
    github.comment(kind="pr", number=2, body="Ghost.", user={"login": "ghost"})
    review = github.comment(kind="pr", number=2, body="", state="APPROVED")
    github.comment(kind="pr", number=2, body="Inline.", review_id=review["id"])
    texts = [s["text"] for s in next(iter(index.sync().values()))["sections"]]
    assert texts[0] == "Synthetic pr 2\n\nPR body."
    assert texts[1:] == [
        "synthetic-commenter (member):\nDefault.",
        "synthetic-commenter (none):\nDrive-by.",
        "synthetic-commenter:\nNo association.",
        "unknown:\nDeleted.",
        "unknown:\nGhost.",
        "synthetic-commenter (member):",
        "synthetic-commenter (member):\nInline.",
    ]


def test_force_push_old_commit_and_file_delete(github, index):
    old = github.branch(1, {"old.md": "Old prose."})
    before = index.sync()
    files = {"..md": "Root.", "dir/..md": "Nested.", "new.md": "New prose."}
    github.branch(1, files)
    changed = index.sync()
    assert changed[file_root("old.md")]["op"] == "delete"
    for path, body in files.items():
        assert changed[file_root(path)]["sections"][0]["text"] == f"{path}\n\n{body}"
    github.heads[1, "main"] = old
    reverted = index.sync()
    assert set(index.published) == set(before)
    assert any(change["op"] == "upsert" for change in reverted.values())


def test_ack_and_replay_uses_pending_revision_view(github, index):
    for ordinal in range(1, 5):
        github.topic(number=ordinal)
    index.limits = replace(index.limits, max_rows=1)
    stream = index.run()
    first = next(stream)
    assert len(rows_to_json(first.changes)) == 1
    index.apply(first)
    prior = json.loads(index.cursor)
    assert prior["repos"]["1"]["since"] is None, "the pass watermark has not advanced"
    stream.close()
    changes = index.sync()
    assert len(index.published) == 4
    assert len([change for change in changes.values() if change["op"] == "upsert"]) == 3
    assert json.loads(index.cursor)["repos"]["1"]["since"]


def test_what_a_stopped_sync_had_passed_is_listed_again(github, index):
    """GitHub may list a change after a newer one: the walk after the one that was stopped goes
    back to an hour before that one began."""
    github._tick += 60
    for ordinal in (2, 3):
        github.topic(number=ordinal)
    index.limits = replace(index.limits, max_rows=1)
    index.apply(next(index.run()))
    github.topic(number=1, updated_at="2026-01-01T00:30:00+00:00")
    index.sync()
    assert ISSUE.format(102, 2) in index.published
    index.sync()
    assert len(index.published) == 3


@pytest.mark.parametrize(
    "bad",
    [
        "\0",
        pytest.param("x" * 4097, id="document-limit"),
        b"\xff",
        pytest.param("x" * 4096, id="blob-limit"),
    ],
)
def test_bad_or_oversized_document_does_not_stall(github, index, bad, monkeypatch):
    # A file at the document limit exceeds the HTTP limit once base64 encoded.
    monkeypatch.setattr(_http, "MAX_RESPONSE", 4096)
    index.limits = replace(index.limits, document_max_bytes=4096)
    github.branch(1, {"bad.md": bad, "good.md": "Good."})
    synced(index, [file_root("bad.md")], file_root("good.md"))


def test_edit_during_pull_paging_with_issues_disabled(github, index):
    index.scope = {"repositories": [{"pattern": "*"}]}
    github.repos[1]["has_issues"] = False
    github.page_size = 2
    for number in range(1, 5):
        github.topic(kind="pr", number=number)
    github.after(
        lambda _, path, params: path.endswith("/pulls") and params["page"] == "1",
        lambda: github.topic(kind="pr", number=1, body="Edited."),
    )
    assert len(index.sync()) == 4
    assert [params["sort"] for _, path, params in github.requests if path.endswith("/pulls")] == [
        "created",
        "created",
    ]


def test_quarantined_issue_does_not_restart_the_walk(github, index):
    index.scope = {"repositories": [{"pattern": "*"}]}
    github.topic(body="\0")
    for number in (2, 3):
        github.topic(kind="pr", number=number)
    github._tick += 180
    github.fail("/repos/synthetic/repo-1/pulls/3", 403)
    with pytest.raises(ApiError, match="403"):
        index.sync()
    assert len(index.published) == 1
    github.requests.clear()
    index.sync()
    assert len(index.published) == 2
    assert index.sync() == {}
    assert not any(path.endswith("/issues/1") for _, path, _ in github.requests)


def test_quarantine_keeps_last_good_revision(github, index):
    github.topic(body="Good.")
    index.sync()
    old = dict(index.published)
    github.topic(body="\0")
    assert next(iter(index.sync().values()))["sections"] == [{"text": "\0"}]
    assert index.published == old


def test_child_listing_failure_is_not_a_delete(github, index):
    github.topic()
    index.sync()
    old_cursor = index.cursor
    github.fail("/repos/synthetic/repo-1/issues/1/comments", 404)
    with pytest.raises(ApiError):
        index.sync()
    assert index.cursor == old_cursor and index.published
    # Nor does the rotation take the conversation for read.
    github._tick += 180
    index.sync()
    github._tick += 180
    github.fail("/repos/synthetic/repo-1/issues/1/comments", 404)
    with pytest.raises(ApiError):
        index.sync()
    assert json.loads(index.cursor)["repos"]["1"]["rotate"] == [0, 0] and index.published


def test_golden_sdk_arrow_and_cursors(github):
    from pathlib import Path

    github.topic(body="Golden body.")
    github.comment(body="Golden comment.")
    info = provider_info(
        name="github", connector=GitHub, min_sdk_version="0.1.0", connection_types=("fixed",)
    )
    result = testkit.run_sync(
        info,
        "content",
        permissions="fixed",
        settings=Index(github).settings,
        scope=Index(github).scope,
    )
    testkit.assert_golden(result, Path(__file__).parent / "golden/content.json")


def test_arrow_location_overflow_quarantines_and_continues(github, index):
    github.topic(number=1, body="Large metadata.")
    for _ in range(40):
        github.comment(number=1, body="Small text.")
    github.topic(number=2, body="Good.")
    index.limits = replace(index.limits, max_bytes=2600)
    batches = list(index.run())
    assert all(batch.changes.get_total_buffer_size() <= 2600 for batch in batches)
    changes = [change for batch in batches for change in rows_to_json(batch.changes)]
    assert len(changes) == 2
    assert changes[0]["sections"] == [{"text": "\0"}]
    assert changes[1]["sections"][0]["text"] == "Synthetic issue 2\n\nGood."


def test_oversized_aggregate_stops_accumulating_and_continues(github, index):
    github.topic(number=1, body="Body.")
    for _ in range(20):
        github.comment(number=1, body="x" * 40)
    github.topic(number=2, body="Good.")
    index.limits = replace(index.limits, document_max_bytes=64)
    changes = index.sync()
    assert changes["github:repo:1:issue:101:1"]["sections"] == [{"text": "\0"}]
    assert (
        changes["github:repo:1:issue:102:2"]["sections"][0]["text"] == "Synthetic issue 2\n\nGood."
    )
    reads = [params for _, path, params in github.requests if path.endswith("/issues/1/comments")]
    assert reads and all(int(params["page"]) == 1 for params in reads)


def test_a_failed_blob_keeps_only_files_the_repository_confirms(github, index):
    github.branch(1, {"a.md": "Old."})
    index.sync()
    commit = github.branch(1, {"a.md": "\n", "b č.md": "Přehled.", "c.md": "Later."})
    github.fail(REPO + "/git/blobs/" + github.commits[commit]["c.md"], 403)
    # The first check after the blob failure cannot confirm the repository.
    github.after(
        lambda _, path, params: path == REPO + "/commits" and params["path"] == "b č.md",
        lambda: github.fail("/repositories/1", 404),
    )
    with pytest.raises(ApiError, match="github_http_403"):
        index.sync()
    assert set(index.published) == {file_root("a.md")}
    github._faults.clear()
    github.fail(REPO + "/git/blobs/" + github.commits[commit]["c.md"], 403)
    with pytest.raises(ApiError, match="github_http_403"):
        index.sync()
    assert set(index.published) == {file_root("a.md"), file_root("b č.md")}
    assert {root: row["op"] for root, row in index.sync().items()} == {
        file_root("a.md"): "delete",
        file_root("c.md"): "upsert",
    }


def test_only_indexed_files_are_deleted_when_blank(github, index):
    blank = {"Blankfile.md": "  \n "}
    root = file_root("Blankfile.md")
    github.branch(1, blank)
    assert index.sync() == {}
    github.requests.clear()
    for _ in range(2):
        assert index.sync() == {}
    assert not any("/git/blobs/" in path for _, path, _ in github.requests)

    github.branch(1, {"Blankfile.md": "Prose."})
    assert index.sync()[root]["op"] == "upsert"
    github.branch(1, blank)
    assert index.sync()[root]["op"] == "delete"
    assert index.sync() == {}


def test_only_blank_blobs_beyond_the_cursor_limit_are_read_again(github, index):
    commit = github.branch(1, {f"{i:03}.md": " " * i for i in range(1, 130)})
    assert index.sync() == {}
    github.requests.clear()
    assert index.sync() == {}
    assert [path for _, path, _ in github.requests if "/git/blobs/" in path] == [
        REPO + "/git/blobs/" + github.commits[commit]["129.md"]
    ]


def test_changed_files_request_count(github, index, monkeypatch):
    files = {f"file-{number}.md": "Prose." for number in range(10)} | {"empty.md": ""}
    github.branch(1, files)
    with monkeypatch.context() as old:
        old.setattr(render, "FILE_FORMAT", "2")
        index.sync()
    blobs = sum("/git/blobs/" in path for _, path, _ in github.requests)
    commits = sum(path.endswith("/commits") for _, path, _ in github.requests)
    verification = sum(path == "/repositories/1" for _, path, _ in github.requests)
    print(
        f"synthetic requests: blob={blobs} history={commits} "
        f"repository={verification} total={len(github.requests)}"
    )
    assert blobs == commits == 10
    assert verification == 5
    assert len(github.requests) == 33
    # One commit, the latest, per changed file.
    pages = [params for _, path, params in github.requests if path.endswith("/commits")]
    assert {page["per_page"] for page in pages} == {"1"}

    # The old file stamp triggers one refresh even at the same commit.
    github.requests.clear()
    assert len(index.sync()) == 10
    assert index.sync() == {}
    assert sum("/git/blobs/" in path for _, path, _ in github.requests) == 10

    # A push has only the files it changes read again. One during a run is for the next.
    github.requests.clear()
    files |= {"file-3.md": "Changed.", "file-4.md": ""}
    pushed = github.branch(1, files)
    github.after(
        lambda method, path, params: "/git/trees/" in path,
        lambda: github.branch(1, files | {"file-5.md": "Changed."}),
    )
    first, second = index.sync(), index.sync()
    assert {root: change["op"] for root, change in first.items()} == {
        file_root("file-3.md"): "upsert",
        file_root("file-4.md"): "delete",
    }
    assert list(second) == [file_root("file-5.md")]
    assert sum("/git/blobs/" in path for _, path, _ in github.requests) == 3

    # One answer of a replica that is behind does not bring the older files back.
    newest, github.heads[1, "main"] = github.heads[1, "main"], pushed
    github.after(
        lambda method, path, params: "/branches/" in path,
        lambda: github.heads.update({(1, "main"): newest}),
    )
    assert index.sync() == {}

    # The repository's name is in the document of every file.
    github.repos[1]["full_name"] = "synthetic/renamed"
    projects = [change["metadata"]["project"] for change in index.sync().values()]
    assert projects == ["synthetic/renamed"] * 9


def test_source_files_are_read_again_once_and_resume(github, index, monkeypatch):
    index.mode = "sync"
    index.scope["repositories"][0].update(code=True)
    files = {f"{number}.py": "x = 1\r\n" for number in range(20)}
    github.branch(1, files | {"prose.md": "Not read again."})
    with monkeypatch.context() as old:
        # fyrr 0.2.1 dropped the line breaks of a file as one section.
        old.setattr(render, "SOURCE_FORMAT", "2")
        old.setattr(render, "SOURCE", set())
        assert len(index.sync()) == 21
    # A run that stops keeps what it read, and no file leaves the index meanwhile.
    blob = REPO + "/git/blobs/" + next(iter(github.commits[github.heads[1, "main"]].values()))
    passed, reads = iter(range(12)), []
    github.after(
        lambda method, path, params: path == blob and next(passed, None) is None,
        lambda: github.fail(REPO + "/commits", 400),
    )
    for stops in (True, False, False):
        github.requests.clear()
        with pytest.raises(ApiError) if stops else contextlib.nullcontext():
            index.sync()
        reads.append(sum(path == blob for _, path, _ in github.requests))
        assert len(index.published) == 21
        # Permissions alone never hide a file that is not read again yet.
        grants = [grant for batch in index.run("permissions") for grant in batch.documents]
        assert {grant.root_id for grant in grants if grant.containers} == index.published.keys()
    assert reads == [13, 8, 0]
    prose = index.published.pop(file_root("prose.md"))
    assert prose["sections"][0]["text"] == "prose.md\n\nNot read again."
    assert {d["sections"][0]["text"][-7:] for d in index.published.values()} == {"x = 1\r\n"}


def test_title_opens_the_first_section_so_it_is_searchable(github, index):
    github.topic(kind="pr", number=2, title="Quokka marshaller", body="PR body.")
    github.topic(number=3, title="Title only", body="")
    github.topic(number=4, title="Null body", body=None)
    changes = index.sync()
    pr = changes["github:repo:1:pr:1002:2"]["sections"]
    assert pr[0]["text"] == "Quokka marshaller\n\nPR body."
    assert pr[0]["location"]["label"] == "Quokka marshaller"
    for root, title in (
        ("github:repo:1:issue:103:3", "Title only"),
        ("github:repo:1:issue:104:4", "Null body"),
    ):
        assert [section["text"] for section in changes[root]["sections"]] == [title]


def test_title_counts_toward_the_document_limit(github, index):
    index.limits = replace(index.limits, document_max_bytes=64)
    github.topic(number=1, title="t" * 31, body="b" * 31)
    github.topic(number=2, title="t" * 30, body="b" * 40)
    github.branch(1, {"near.md": "Ž" * 26 + "\n## Detail"})
    changes = index.sync()
    # 31 + 2 + 31 bytes is exactly the limit and is kept.
    assert (
        changes["github:repo:1:issue:101:1"]["sections"][0]["text"] == "t" * 31 + "\n\n" + "b" * 31
    )
    assert changes["github:repo:1:issue:102:2"]["sections"] == [{"text": "\0"}]
    # The optional path must fit alongside every section.
    sections = changes[file_root("near.md")]["sections"]
    assert [s["text"] for s in sections] == ["Ž" * 26, "## Detail"]
    assert file_root("near.md") not in index.sync()


def test_title_counts_while_comment_pages_are_read(github, index):
    # Body and comments alone stay under the limit; with the title the first
    # comment page already exceeds it, so the second page is never requested.
    index.limits = replace(index.limits, document_max_bytes=64)
    github.topic(number=1, title="t" * 30, body="b" * 5)
    for _ in range(3):
        github.comment(number=1, body="c" * 15)
    changes = index.sync()
    assert changes["github:repo:1:issue:101:1"]["sections"] == [{"text": "\0"}]
    reads = [params for _, path, params in github.requests if path.endswith("/issues/1/comments")]
    assert reads and all(int(params["page"]) == 1 for params in reads)


QUARANTINED = [{"text": "\0"}]
ISSUE = "github:repo:1:issue:{}:{}"


def file_root(path):
    branch = hashlib.sha256(b"main").hexdigest()[:32]
    return f"github:repo:1:file:{branch}:{hashlib.sha256(path.encode()).hexdigest()}"


def synced(index, quarantined, good):
    """Sync once: exactly `quarantined` roots are quarantined, `good` is
    published and the repository frontier is the server time of this sync."""
    changes = index.sync()
    assert {root for root, change in changes.items() if change["sections"] == QUARANTINED} == set(
        quarantined
    )
    assert good in index.published
    assert json.loads(index.cursor)["repos"]["1"]["since"] == index.world.server_time()


def test_file_the_contract_rejects_is_quarantined_and_the_sync_continues(github, index):
    # Percent-encoded, the URI is 4,200 bytes: an exact-match key, never cut.
    path = "/".join(["\u00e9" * 100] * 7) + "/a.md"
    github.branch(1, {path: "Prose.", "good.md": "Good."})
    synced(index, [file_root(path)], file_root("good.md"))


@pytest.mark.parametrize(
    ("fields", "field", "expected"),
    [
        ({"title": "  Padded\t"}, "title", "Padded"),
        ({"title": "A\nB"}, "title", "A B"),
        (
            {"labels": [{"name": f"l{n}"} for n in range(33)]},
            "labels",
            [f"l{n}" for n in range(32)],
        ),
        ({"state": " open "}, "status", "open"),
    ],
    ids=["padded-title", "control-character", "33-labels", "padded-status"],
)
def test_display_values_are_fitted_and_the_sync_continues(github, index, fields, field, expected):
    github.topic(number=1, body="Body.", **fields)
    github.topic(number=2, body="Good.")
    synced(index, [], ISSUE.format(102, 2))
    assert index.published[ISSUE.format(101, 1)]["metadata"][field] == expected


def test_markdown_headings_are_fitted(github, index):
    distinct = {
        "İzmir.md": "# i\u0307zmir",
        "κόσμος.md": "# ΚΌΣΜΟΣ",
        "Füße.md": "# FÜSSE",
        "Straßenbahn.md": "# STRASSENBAHN",
        "Über.md": '---\ntitle: "\\u00dcber"\n---\nBody.',
        "Kočka.md": '---\ntitle: "Ko\\u010dka"\ntitle_slug: KočkaTest\n---\nBody.',
        "Escaped.md": '---\ntitle: "\\u0045scaped" # EscapedExample\n---\nBody.',
    }
    github.branch(
        1,
        {
            **distinct,
            "a.md": "Intro.\n#\n# Ta\tb\x01c\n# Title\nEnd.",
            "title.md": "\n# Title\n\nBody\n",
            "text.markdown": "\n# Přehled\n\nText\n",
            "same-title.md": "\ufeff---\ntitle: Same Title\n---\nBody.",
            "Guide_42.md": "Intro.\n# Guide 42 ###\nBody.",
            "docs/První kroky.md": "docs/První kroky.md\nBody.",
            "docs/Čas-plánu.md": "# Čas plánu\nBody.",
        },
    )
    changes = index.sync()
    assert {path: changes[file_root(path)]["sections"][0]["text"] for path in distinct} == {
        path: f"{path}\n\n{body}" for path, body in distinct.items()
    }
    for path, title, body in (("title.md", "Title", "Body"), ("text.markdown", "Přehled", "Text")):
        (section,) = index.published[file_root(path)]["sections"]
        prefix = "" if path == "title.md" else f"{path}\n\n"
        assert section["text"] == f"{prefix}# {title}\n\n{body}"
        assert section["location"] == {"kind": "heading", "label": f"{title} (line 2)", "index": 2}
    for path, first in (
        ("same-title.md", "---\ntitle: Same Title\n---\nBody."),
        ("Guide_42.md", "Intro."),
        ("docs/První kroky.md", "docs/První kroky.md\nBody."),
        ("docs/Čas-plánu.md", "docs\n\n# Čas plánu\nBody."),
    ):
        assert changes[file_root(path)]["sections"][0]["text"] == first
    labels = [s["location"]["label"] for s in index.published[file_root("a.md")]["sections"]]
    assert labels == ["a.md (line 1)", "Ta b c (line 3)", "Title (line 4)"]


def test_only_markdown_headings_outside_fenced_blocks_open_a_section(github, index):
    markdown = (
        "Intro.\n```sh\n# not a heading\n```\n#hashtag\n####### seven\n"
        "## Žluťoučký kůň ##\n~~~\n# fenced\n~~~\nText.\n# Last"
    )
    github.branch(1, {"a.md": markdown, "b.MARKDOWN": "x\n# B", "d.txt": "# T\nx"})
    index.sync()

    def sections(path):
        published = index.published[file_root(path)]["sections"]
        return [(s["location"]["label"], s["text"]) for s in published]

    assert sections("a.md") == [
        ("a.md (line 1)", "a.md\n\nIntro.\n```sh\n# not a heading\n```\n#hashtag\n####### seven"),
        ("Žluťoučký kůň ## (line 7)", "## Žluťoučký kůň ##\n~~~\n# fenced\n~~~\nText."),
        ("Last (line 12)", "# Last"),
    ]
    assert sections("b.MARKDOWN") == [("b.MARKDOWN (line 1)", "x"), ("B (line 2)", "# B")]
    assert sections("d.txt") == [("d.txt (line 1)", "d.txt\n\n# T\nx")]


def test_source_files_keep_their_bytes_in_short_pieces(github, index):
    block = "def čaj():\r\n    return '🍵🍵🍵'\r\n\r\n"
    files = {
        "crlf.py": "\ufeff" + block * 75,
        "lines.rs": "// žluťoučký kůň\n" * 200,
        "minified.js": "var č='🍵';" * 600,
        "one-word.json": "茶" * 3000 + "\n\n\nx",
        "spaces.kt": "a\n" + " \n" * 2000 + "b",
        "late.php": "\n" * 2100 + "<?php",
        "gap.ts": "let brew" + "\n" * 17500 + "let tea",
        # Only one character on each side leaves room for so much.
        "wide.ts": "let brew" + "\n" * 32760 + "let tea",
        "short.cs": "class Čaj {}",
    }
    github.branch(1, files | {"blank.go": "\ufeff\r\n \n", "main.tf": "x"})
    index.scope["repositories"][0].update(code=True)
    index.sync()
    assert set(index.published) == {file_root(path) for path in files}
    for path, source in files.items():
        sections = index.published[file_root(path)]["sections"]
        texts = [section["text"] for section in sections]
        assert texts[0].startswith(path + "\n\n")
        texts[0] = texts[0].removeprefix(path + "\n\n")
        assert "".join(texts) == source
        before = ""
        for number, (text, section) in enumerate(zip(texts, sections, strict=True), 1):
            assert section["location"] == {
                "kind": "line",
                "label": f"piece {number}",
                "index": 1 + before.count("\n"),
            }
            assert section["text"].strip()
            # A longer section is cut again by the writer.
            assert len(section["text"].encode()) <= 16384
            # Only blank space makes a piece longer.
            assert len(text.strip().encode()) <= render.PIECE_BYTES
            before += text
        ends = {"crlf.py": "\r\n\r\n", "lines.rs": "\n", "minified.js": ""}.get(path, "")
        assert all(text.endswith(ends) for text in texts)
        assert len(texts) <= 1 + 2 * len(source.encode()) // render.PIECE_BYTES
    # A file as large as a document may be has no room for the path.
    source = "\n" * 16000 + "x"
    assert [s.text for s in render.code_sections("a.py", source, len(source))] == [source]


def test_control_character_in_an_inline_comment_path_only_changes_the_label(github, index):
    github.topic(kind="pr", number=1, body="PR.")
    review = github.comment(kind="pr", number=1, body="Review.", state="COMMENTED")
    github.comment(kind="pr", number=1, body="Inline.", review_id=review["id"])["path"] = "a\n/b.py"
    github.topic(number=2, body="Good.")
    synced(index, [], ISSUE.format(102, 2))
    sections = index.published["github:repo:1:pr:1001:1"]["sections"]
    assert [section["text"] for section in sections][1:] == [
        "synthetic-commenter (member):\nReview.",
        "synthetic-commenter (member):\nInline.",
    ]
    assert sections[-1]["location"]["label"].endswith("discussion_r1: a /b.py:3")


def valid_document_revisions(renderer):
    repo = Repository(1, "synthetic/repo-1", "private", 5, "Organization", False)
    topic = {
        "title": "\u00e9" * 500,
        "body": "Body.",
        "state": "open",
        "labels": [{"name": "z"}, {"name": "a"}],
    }
    inline = {"kind": "inline", "id": 3, "body": "Inline.", "path": "src/a.py", "line": 7}
    ref = ConversationRef(1, FeedKind.PR, 1001, 1)

    def file(path, source):
        file_ref = FileRef(1, "main", path, "b" * 40, "c" * 40, len(source))
        return renderer.file(repo, file_ref, source.encode(), None, 1 << 16).revision

    return {
        "multibyte-title": renderer.conversation(
            repo, ref, topic, [inline], 1 << 16, known=PINNED_REVISIONS["multibyte-title"]
        ).revision,
        "heading-trailing-spaces": file("a.md", "Intro.\n# Title  \nText."),
        "long-path-label": file("\u00e9" * 300 + ".md", "Text."),
    }


# File revisions include the path in the first section. Conversation
# revisions are independent of the file format.
PINNED_REVISIONS = {
    "multibyte-title": "af2fe7a2717b636b2f3e39525c90b11e20175db1e9d14d6035080442146d606c",
    "heading-trailing-spaces": "f08b981978771f45d77583458b169d5c0f2ad367261e08d60ab5435329e7c06e",
    "long-path-label": "0e3b4c14f61eef3ad56225121e75ec9bfc750d734c72a644cc8bc37e0d4912d6",
}


def test_documents_the_contract_accepted_keep_their_revision():
    assert valid_document_revisions(render) == PINNED_REVISIONS


def test_github_converts_each_change_a_bounded_number_of_times(github, index, monkeypatch):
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
    index.limits = replace(index.limits, max_rows=32)
    for n in range(1, 33):
        github.topic(number=n, body=f"Úkol {n}: žluťoučký kůň")
    assert len(index.sync()) == 32
    assert sum(rows) <= 4 * 32


def test_a_marker_beside_located_sections_keeps_each_batch_within_its_bytes(github):
    """Alone, neither a file of located sections nor a quarantine marker holds a
    location bitmap; together each location column does, so their batch is
    larger than their sizes add up to. At one byte under it, they are two
    batches (#605)."""
    from github_kit import Index

    headings = "\n\n".join(f"# Heading {n}\n\nText {n}." for n in range(400))
    github.branch(1, {"a.md": headings, "b.md": "\0"})
    roomy = replace(Index(github).limits, document_max_bytes=1 << 20, max_bytes=1 << 24)
    (whole,) = [
        batch.changes for batch in Index(github, limits=roomy).run() if batch.changes.num_rows
    ]
    assert whole.num_rows == 2
    located = [s for s in rows_to_json(whole)[0]["sections"] if s.get("location")]
    assert located, "the file's sections carry locations"
    limit = whole.get_total_buffer_size() - 1
    tight = Index(github, limits=replace(roomy, max_bytes=limit))
    sizes = [
        batch.changes.get_total_buffer_size() for batch in tight.run() if batch.changes.num_rows
    ]
    assert len(sizes) == 2 and max(sizes) <= limit


REPO = "/repos/synthetic/repo-1"


def _changed_while_issue_2_is_read(github, index, change):
    """Issues 1 and 2 are listed again and due for refresh. `change` runs
    once issue 2 is read, after the feed read issue 1."""
    for number in (1, 2):
        github.topic(number=number, body=f"Body {number}.")
    index.sync()
    github._tick += 12 * 60
    for number in (1, 2):
        github.topic(number=number, body=f"Body {number}.")
    github.after(lambda method, path, params: path == REPO + "/issues/2", change)
    return index.sync()


def _remove(github, repo_id=1):
    for collection in (github.topics, github.comments, github.reviews, github.inline):
        collection.pop((repo_id, "issue", 1), None)


def test_older_issue_filters_change_when_the_rotation_reaches_it(github, index):
    issue = github.topic(assignees=[{"login": "a"}], type={"name": "Bug"})
    github.topic(number=2)
    github._tick += 120  # Both issues predate the first sync's one-hour overlap.
    assert len(index.sync()) == 2

    issue["assignees"][0]["login"] = "b"
    issue["type"]["name"] = "Task"
    github.requests.clear()
    assert index.sync() == {}  # The rotation visits only the unchanged issue.
    paths = {path for _, path, _ in github.requests}
    assert REPO + "/issues/2" in paths and REPO + "/issues/1" not in paths
    [updated] = index.sync().values()
    assert updated["root_id"] == ISSUE.format(101, 1)
    assert updated["attributes"] == ["type=Task", "assignee=b"]
    assert updated["metadata"]["updated_at"] == issue["updated_at"].replace("+00:00", "Z")


@pytest.mark.parametrize("change", ["edit", "delete", "move"])
def test_a_refresh_due_reads_a_conversation_a_feed_read_earlier(github, index, change):
    def apply():
        if change == "edit":
            github.topic(number=1, body="Edited.")
        else:
            _remove(github)
        if change == "move":
            github.repo(2)
            github.topic(repo_id=2, number=1, body="Body 1.")

    _changed_while_issue_2_is_read(github, index, apply)
    root = ISSUE.format(101, 1)
    if change == "edit":
        assert index.published[root]["sections"][0]["text"].endswith("Edited.")
    else:
        assert root not in index.published


@pytest.mark.parametrize(
    ("known", "limits", "size"),
    [(False, {"max_rows": 4}, 1), (True, {"max_rows": 1}, 1), (False, {"max_bytes": 6000}, 400)],
    ids=["new", "known", "new-and-large"],
)
def test_an_issue_that_changes_after_its_read_is_read_again(github, index, known, limits, size):
    """The feed lists it again on a later page. But fyrr takes a second change of a new
    document that was handed over only with the next run, also when it is the size of this
    change that hands over the first."""
    for number in range(1, 7):
        github.topic(number=number, body="Text. " * size if number == 3 else "Text.")
    if known:
        index.sync()
        github._tick += 180
        for number in range(1, 7):
            github.topic(number=number, body="New.")
    index.limits = replace(index.limits, **limits)

    def change():
        github.topic(number=2, body="Edited." * size)
        # The rotation reads this one in the first run.
        github.topics[1, "issue", 1]["body"] = "Edited, but not listed."

    github.after(lambda method, path, params: path == REPO + "/issues/3", change)
    batches = index.run(cursor=index.cursor)
    roots = [change["root_id"] for batch in batches for change in index.apply(batch)]
    assert [roots.count(ISSUE.format(100 + n, n)) for n in (1, 2)] == [1, 2 if known else 1]
    if not known:
        index.sync()
    text = index.published[ISSUE.format(102, 2)]["sections"][0]["text"]
    assert text.endswith("Edited.")


def test_a_listed_pull_request_that_answers_404_is_left_to_its_refresh(github, index):
    """The issue listing names a pull request by its number alone. One that
    answers 404 fails the run, as the listing's read of `/pulls/N` did, and
    stays published; its refresh, which knows its ID, deletes it once due."""
    for number in (1, 2, 3):
        github.topic(number=number)
    github.topic(kind="pr", number=4)
    index.sync()
    pr = "github:repo:1:pr:1004:4"
    github._tick += 15
    github.topic(kind="pr", number=4)
    github.fail(REPO + "/pulls/4", 404, times=2)
    # The rotation refreshes issue 2 in this run, not the pull request.
    with contextlib.suppress(ApiError):
        index.sync()
    assert pr in index.published


def test_a_moved_conversation_is_handed_over_as_its_delete_alone(github, index):
    """The feed reads issue 1, then it moves to another repository; its
    refresh finds it gone. The delete takes the place of the earlier upsert
    in the batch: the first batch handed over holds the delete, not the
    moved text."""

    def move():
        _remove(github)
        github.repo(2)
        github.topic(repo_id=2, number=1, body="Moved.")

    for number in (1, 2):
        github.topic(number=number, body=f"Body {number}.")
    index.sync()
    github._tick += 12 * 60
    for number in (1, 2):
        github.topic(number=number, body=f"Body {number}.")
    github.after(lambda method, path, params: path == REPO + "/issues/2", move)
    first = next(iter(index.run(cursor=index.cursor)))
    changes = {change["root_id"]: change["op"] for change in index.apply(first)}
    assert changes[ISSUE.format(101, 1)] == "delete"
    assert ISSUE.format(101, 1) not in index.published


def test_a_review_takes_its_place_by_submission(github, index):
    github.topic(kind="pr", number=1, body="PR.")
    github.comment(kind="pr", number=1, body="Before.")
    github.comment(kind="pr", number=1, body="Review.", state="COMMENTED")
    github.comment(kind="pr", number=1, body="After.")
    sections = next(iter(index.sync().values()))["sections"]
    assert [section["text"].split("\n")[-1] for section in sections[1:]] == [
        "Before.",
        "Review.",
        "After.",
    ]


@pytest.mark.parametrize("change", ["transfer", "private", "rename"])
def test_a_repository_that_changes_after_a_conversation_read_fails_the_run(github, index, change):
    """The repository changes right after the check that follows the issue's
    second canonical read. The reads after it see the change: the run fails
    before anything is handed over."""
    github.repo(1, visibility="public" if change == "private" else "private")
    index.scope["repositories"][0]["prose"] = False
    github.topic(number=1)
    issue_reads = []

    def after_second_read(method, path, params):
        if path == REPO + "/issues/1":
            issue_reads.append(1)
        return path == "/repositories/1" and len(issue_reads) == 2

    def apply():
        repo = github.repos[1]
        if change == "transfer":
            repo["owner"] = {"id": github.account_id + 1, "type": "Organization"}
        elif change == "private":
            repo["visibility"] = "private"
        else:
            repo["full_name"] = "synthetic/renamed"

    github.after(after_second_read, apply)
    with pytest.raises((ValueError, ApiError)):
        index.sync()
    assert index.published == {} and index.cursor is None


def test_twenty_large_issues_hand_a_moved_issues_delete_over_in_the_first_batch(github, index):
    """Within a 1 MiB batch, issue 1's delete takes the place of its upsert:
    the first batch handed over holds the delete."""
    for number in range(1, 21):
        github.topic(number=number, body="x" * 40_000)
    index.sync()
    github._tick += 12 * 60
    for number in range(1, 21):
        github.topic(number=number, body="x" * 40_000)

    def move():
        _remove(github)
        github.repo(2)
        github.topic(repo_id=2, number=1, body="Moved.")

    github.after(lambda method, path, params: path == REPO + "/issues/2", move)
    first = next(iter(index.run(cursor=index.cursor)))
    changes = {change["root_id"]: change["op"] for change in index.apply(first)}
    assert changes[ISSUE.format(101, 1)] == "delete"


def test_a_converted_issue_is_not_published_without_pull_requests(github, index):
    """With `pull_requests = false`, an issue that became a pull request is no
    longer published under its issue key: a comment on it reads the parent,
    which says it is a pull request."""
    index.scope["repositories"][0]["pull_requests"] = False
    github.topic(number=1, body="Was an issue.")
    github.topic(number=2)
    index.sync()
    github._tick += 15
    github.topics[1, "pr", 1] = github.topics.pop((1, "issue", 1))
    github.topic(kind="pr", number=1, body="Pull request only.")
    github.issue_ids[1, 1] = 101
    github.comment(kind="pr", number=1, body="Pull request comment.")
    index.sync()
    texts = [s["text"] for s in index.published[ISSUE.format(101, 1)]["sections"]]
    assert not any("Pull request" in text for text in texts)


def test_a_comment_deleted_during_a_read_is_not_handed_over(github, index):
    """The comment is deleted right after the first read of the comments; the
    second read differs, and the read that agrees with it is handed over.
    The rotation refreshes issue 1, not issue 2."""
    github.topic(number=1)
    github.topic(number=2)
    github.comment(number=2, body="Soon deleted.")
    github.after(
        lambda method, path, params: path == REPO + "/issues/2/comments",
        lambda: github.comments[1, "issue", 2].clear(),
    )
    changes = index.sync()
    texts = [s["text"] for s in changes[ISSUE.format(102, 2)]["sections"]]
    assert not any("Soon deleted." in text for text in texts)


@pytest.mark.parametrize("during", ["/issues/2", "/issues/1/comments"])
def test_an_issue_converted_during_a_run_stays_an_issue(github, index, during):
    """With `pull_requests = false`, issue 1 becomes a pull request while the
    parent of a comment on issue 2 is read, or during its own read. The text of
    the pull request is not handed over as the issue."""
    index.scope["repositories"][0]["pull_requests"] = False
    for number in (1, 2, 3):
        github.topic(number=number, body=f"Issue {number}.")
    index.sync()
    # A run past the listing's overlap: the next one names only what changes.
    github._tick += 180
    index.sync()
    github._tick += 180
    github.topic(number=1, body="Issue 1, edited.")
    github.comment(number=2, body="On issue 2.")

    def convert():
        github.topics[1, "pr", 1] = github.topics.pop((1, "issue", 1))
        github.topic(kind="pr", number=1, body="Pull request only.")
        github.issue_ids[1, 1] = 101

    reads = []

    def first_read(method, path, params):
        if path == REPO + during:
            reads.append(1)
        return path == REPO + during and len(reads) == 1

    github.after(first_read, convert)
    with contextlib.suppress(ValueError, ApiError):
        index.sync()
    texts = [s["text"] for s in index.published[ISSUE.format(101, 1)]["sections"]]
    assert not any("Pull request only." in text for text in texts)


@pytest.mark.parametrize(
    "change",
    [
        {"title": "New"},
        {"body": "New."},
        {"state": "closed"},
        {"labels": [{"name": "new"}]},
        {"user": {"id": 9, "login": "new"}},
        "pushed_at",
        "mergeable",
    ],
    ids=lambda change: change if isinstance(change, str) else next(iter(change)),
)
def test_a_pull_request_that_changes_during_its_read_is_handed_over_as_it_is_now(
    github, index, change
):
    """The change comes between two reads of the parent. A push to the repository
    or a mergeability job changes the payload, not the document. The rotation
    refreshes issue 1, not the pull request."""
    github.topic(number=1)
    github.topic(kind="pr", number=2)
    reads = []

    def second_read(method, path, params):
        if path == REPO + "/pulls/2/reviews":
            reads.append(1)
        return path == REPO + "/pulls/2/reviews" and len(reads) == 2

    def apply():
        if isinstance(change, str):
            setattr(github, change, "2026-01-02T00:00:00Z" if change == "pushed_at" else True)
        else:
            github.topic(kind="pr", number=2, **change)

    github.after(second_read, apply)
    published = index.sync()
    # The round that saw the document change does not count.
    rounds = [path for _, path, _ in github.requests if path == REPO + "/pulls/2/reviews"]
    assert len(rounds) == (2 if isinstance(change, str) else 4)
    assert published == Index(github).sync()


@pytest.mark.parametrize("comments", ["issues", "pulls"])
def test_a_comment_deleted_after_its_second_read_is_not_handed_over(github, index, comments):
    """Both reads of the comments hold it; only the count of the last parent
    says that it is gone. The rotation refreshes issue 1."""
    github.topic(number=1)
    github.topic(kind="pr", number=2)
    review = github.comment(kind="pr", number=2, body="Review.", state="COMMENTED")
    deleted = github.comments if comments == "issues" else github.inline
    github.comment(
        kind="pr",
        number=2,
        body="Soon gone.",
        review_id=review["id"] if comments == "pulls" else None,
    )
    path = REPO + f"/{comments}/2/comments"
    github.after(
        lambda *_: [read[1] for read in github.requests].count(path) == 2,
        deleted[1, "pr", 2].clear,
    )
    texts = [s["text"] for s in index.sync()["github:repo:1:pr:1002:2"]["sections"]]
    assert len(texts) == 2 and not any("Soon gone." in text for text in texts)


@pytest.mark.parametrize("body", ["shrinks", "grows"])
def test_a_document_that_fits_before_and_after_a_change_is_not_quarantined(github, index, body):
    """With the longer body the comment is over the limit; the two never are in
    the issue together. The change comes after the first read of the comments."""
    index.limits = replace(index.limits, document_max_bytes=128)
    small, large = "b" * 5, "b" * 110
    github.topic(number=1)
    github.topic(number=2, title="T", body=large if body == "shrinks" else small)
    if body == "grows":
        github.comment(number=2, body="c" * 30)

    def change():
        github.topic(number=2, title="T", body=small if body == "shrinks" else large)
        if body == "shrinks":
            github.comment(number=2, body="c" * 30)
        else:
            github.comments[1, "issue", 2].clear()

    github.after(lambda method, path, params: path == REPO + "/issues/2/comments", change)
    texts = [s["text"] for s in index.sync()[ISSUE.format(102, 2)]["sections"]]
    assert texts == (
        ["T\n\n" + small, "synthetic-commenter (member):\n" + "c" * 30]
        if body == "shrinks"
        else ["T\n\n" + large]
    )


def test_a_comment_gone_while_another_issue_is_read_is_not_handed_over(github, index):
    """Issue 1 has two new comments, issue 2 one between them. The first of
    issue 1's comments is deleted while issue 2's comments are read; the
    comment that remains names issue 1 again, and its read is handed over."""
    for number in (1, 2):
        github.topic(number=number)
    index.sync()
    github._tick += 180
    github.comment(number=1, body="Soon gone.")
    github.comment(number=2, body="On issue 2.")
    github.comment(number=1, body="Stays.")
    github.after(
        lambda method, path, params: path == REPO + "/issues/2/comments",
        lambda: github.comments[1, "issue", 1].pop(0),
    )
    index.sync()
    texts = [s["text"] for s in index.published[ISSUE.format(101, 1)]["sections"]]
    assert any("Stays." in text for text in texts)
    assert not any("Soon gone." in text for text in texts)


def test_branch_history_shares_the_file_head_and_bounds_changes(github, index):
    rule = index.scope["repositories"][0]
    rule.update(branch="release/řada", history_depth=3)
    left = github.branch(1, {}, message="")
    right = github.branch(1, {}, message="Side branch")
    github.page_size = 100
    head = github.branch(
        1,
        {"readme.md": "Pinned."},
        rule["branch"],
        parents=[left, right],
        message="Sloučení 東京\n\nWhy it vanished.",
        changes=[
            {"status": "removed", "filename": "old dir/čaj.rs", "patch": "omit this"},
            {"status": "renamed", "previous_filename": "old.txt", "filename": "new.txt"},
            *[{"status": "added", "filename": f"{n}.bin"} for n in range(99)],
        ],
    )
    github.after(
        lambda m, path, p: "/git/trees/" in path, lambda: github.branch(1, {}, rule["branch"])
    )
    changes = index.sync()
    prefix = "github:repo:1:commit:"
    assert len(changes) == 4 and prefix + right in changes and prefix + left in changes
    doc = changes[prefix + head]
    assert doc["readers"] == list(index.readers)
    assert doc["metadata"]["source_type"] == "github-commit"
    assert doc["metadata"]["source_uri"] == f"https://github.com/synthetic/repo-1/commit/{head}"
    body = doc["sections"][0]["text"]
    assert head[:12] in body.split()
    for part in (
        head,
        "Sloučení 東京\n\nWhy it vanished.",
        "old dir/čaj.rs",
        "old.txt",
        "new.txt",
        "97.bin",
        "truncated",
    ):
        assert part in body
    assert "98.bin" not in body and "omit this" not in body
    github.heads[1, rule["branch"]] = head
    github.requests.clear()
    assert index.sync() == {}
    assert not any(path.startswith(REPO + "/commits/") for _, path, _ in github.requests)
    rule["history_depth"] = 1
    assert index.listing() == set(changes) - {prefix + left, prefix + right}
    assert {k: v["op"] for k, v in index.sync().items()} == {
        prefix + left: "delete",
        prefix + right: "delete",
    }
    github.repos[1]["full_name"] = "synthetic/renamed"
    renamed = index.sync()[prefix + head]
    assert (
        renamed["metadata"]["source_uri"] == f"https://github.com/synthetic/renamed/commit/{head}"
    )
    other = github.branch(1, {}, rule["branch"])
    assert index.sync()[prefix + head]["op"] == "delete"
    assert set(index.published) == {prefix + other}
    rule["history_depth"] = 0
    assert index.sync()[prefix + other]["op"] == "delete"
