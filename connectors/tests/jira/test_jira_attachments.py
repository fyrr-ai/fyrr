"""Attached files through Jira's content, reconciliation and permission feeds."""

import json
import runpy
import subprocess
import unicodedata
from dataclasses import asdict, replace
from pathlib import Path
from unittest.mock import patch

import pytest
from fake_jira import WorldAdapter, adf

from fyrr_connectors import _http, runtime
from fyrr_connectors.arrow import rows_to_json


def downloads(jira):
    return [path for method, path, _ in jira.requests if method == "GET" and "/attachment/" in path]


def test_live_jira_attachment_log(monkeypatch, capsys):
    scripts = Path(__file__).parents[3] / "scripts"
    monkeypatch.syspath_prepend(str(scripts))
    live = runpy.run_path(str(scripts / "live-connectors"))
    passed = "PASS (synced, revoked, restored)"
    enabled = {"include_attachments": True}
    for name, scope, status, log in [
        ("jira", {}, passed, ""),
        ("jira", {"include_attachments": False}, passed, ""),
        ("jira", enabled, "FAIL (search isolation)", ""),
        ("jira", enabled, "PASS (fixed)", ""),
        ("confluence", enabled, passed, ""),
        ("jira", enabled, passed, "Jira Cloud attachment verified\n"),
    ]:
        for key in live["SYNCED"][name]:
            monkeypatch.setenv(f"FYRR_TEST_CONNECTOR_{name}_{key}".upper(), "synthetic")
        child = subprocess.CompletedProcess([], 0, json.dumps(status), "private")
        with patch("subprocess.run", return_value=child):
            assert live["probe"](None, name, {name: {"scope": scope}}, False, None) == status
        assert capsys.readouterr() == (log, "")


def test_jira_files_change_without_an_issue_edit(jira, jira_index):
    from documents import pdf, word

    jira.issue(100, attachment=[])
    fields = jira.issue(101, summary="Návod")["fields"]
    for i, (name, data) in enumerate(
        [
            ("read me.txt", "Příliš"),
            ("spec.pdf", pdf()),
            ("plán.docx", word("文書")),
            ("notes.md", "# Steps"),
            ("page.html", "<p>Example</p>"),
        ],
        1,
    ):
        jira.attachment(101, i, name, data)
    jira.clock += 600
    assert len(jira_index.sync()) == 2 and not downloads(jira)
    jira_index.scope["include_attachments"] = True
    jira_index.limits = replace(jira_index.limits, max_rows=2)
    rows = jira_index.sync()
    assert len(rows) == 5
    for row, item, text in zip(
        rows.values(),
        fields["attachment"],
        ["Příliš", "Document number 42", "文書", "# Steps", "Example"],
        strict=True,
    ):
        meta = row["metadata"]
        assert meta["source_type"] == "jira-attachment" and meta["project"] == "P1"
        assert meta["source_uri"] == jira.site + "/browse/P1-101"
        assert item["filename"] in meta["title"] and "P1-101 Návod" in meta["title"]
        assert text in row["sections"][0]["text"] and row["readers"] == ["grp:staff"]
    jira.requests.clear()
    assert not jira_index.sync() and jira_index.listing() == jira_index.published.keys()
    assert not downloads(jira)
    fields["attachment"].pop()
    fields["attachment"][0]["size"] = 3
    jira.files["1"] = b"new"
    jira.attachment(101, 6, "added.txt", "added")
    changes = jira_index.sync()
    assert sorted(c["op"] for c in changes.values()) == ["delete", "upsert", "upsert"]
    assert downloads(jira) == ["/attachment/content/1", "/attachment/content/6"]
    fields["attachment"].pop()
    assert not any(root.endswith(":6") for root in jira_index.listing())
    del fields["attachment"]
    with pytest.raises(ValueError, match="jira_response_invalid"):
        jira_index.listing()
    jira_index.scope["include_attachments"] = False
    assert len(jira_index.sync()) == 5 and len(jira_index.published) == 2


def test_jira_files_only_in_restricted_comments(jira, jira_index):
    jira_index.mode = "sync"
    jira_index.scope.update(
        include_attachments=True, skip_comment_authors=["bot"], fields=["customfield_1"]
    )
    jira.issue(101, description=adf("Also DOC.txt"), customfield_1="[^field.txt]")
    for i, name in enumerate(
        ["doc", "open", "field", "direct", "same", "same", "secret", "媒体"], 1
    ):
        jira.attachment(101, i, name + ".txt", str(i))
    comment = jira.comment(
        101,
        201,
        "doc.txt open.txt field.txt !same.txt! 媒",
        visibility={"type": "group", "identifier": "g1"},
        author={"accountId": "bot"},
    )
    comment["body"]["content"][0]["content"].append({"type": "text", "text": "体.TXT"})
    public = jira.comment(101, 202, "open.txt ")["body"]
    link = {"type": "link", "attrs": {"href": jira.site + "/secure/attachment/5/same.txt"}}
    public["content"][0]["content"].append({"type": "text", "text": "secret.txt", "marks": [link]})
    jira.comment(101, 203, "secret.txt", jsdPublic=False)
    jira.comment(101, 205, "https://other.invalid/rest/api/3/attachment/content/7")
    initial = {d.root_id: d for b in jira_index.run("permissions") for d in b.documents}
    jira_index.sync()
    parent = f"jira:{jira.cloud}:issue:101"

    def files():
        return {int(root.split(":")[-1]) for root in jira_index.published if root != parent}

    def grants():
        return {d.root_id: d for b in jira_index.run("permissions") for d in b.documents}

    assert files() == {1, 2, 3, 4, 5}
    records = grants()
    assert initial == records
    assert records.keys() == jira_index.published.keys() == jira_index.listing()
    for root in records.keys() - {parent}:
        assert records[root].containers == records[parent].containers
        assert records[root].permission_revision.startswith(
            "fyrr:proof:v1:" + jira_index.revisions[root] + ":"
        )
    comment["body"]["content"].append(
        {"type": "mediaGroup", "content": [{"type": "mediaInline", "attrs": {"id": "opaque"}}]}
    )
    for i in range(1, 9):
        media = "opaque" if i == 4 else "other"
        jira.fail(
            f"/attachment/content/{i}",
            303,
            times=3,
            headers={"Location": f"https://api.media.atlassian.com/file/{media}/binary"},
        )
    assert not grants()[f"jira:{jira.cloud}:attachment:101:4"].containers
    jira_index.sync()
    assert files() == {1, 2, 3, 5}
    jira.faults.clear()
    public["content"].append(
        {"type": "mediaSingle", "content": [{"type": "media", "attrs": {"id": "4"}}]}
    )
    jira_index.sync()
    assert 4 in files()
    public["content"].pop()
    comment["body"] = adf("See " + jira.site + "/rest/api/3/attachment/content/4")
    jira.comment(101, 204, "private", visibility={"type": "group", "identifier": "g1"})
    assert all(not d.readers and not d.containers for d in grants().values())
    jira_index.sync()
    assert 4 not in files()
    jira.levels[1][20] = [{"type": "group", "value": "g1"}]
    jira.edit(101, security={"id": "20"})
    records = grants()
    assert records[parent].readers and not records[parent].containers
    assert all(d.readers == records[parent].readers for d in records.values())
    jira.delete(101)
    assert all(not g.readers and not g.containers for g in grants().values())
    assert len(jira_index.sync()) == len(records) and not jira_index.published


@pytest.mark.parametrize(
    ("name", "reference"),
    [
        ("výkaz%20leden.txt", "výkaz%20leden.txt"),
        ("výkaz leden.txt", "_výkaz%20leden.txt_"),
        ("sleva 50%20.txt", "sleva 50%20.txt"),
        ("秘密.txt", "添付の秘密.txtを見てください"),
        ("秘密.txt", "请看秘密.txt文件"),
        ("비밀.txt", "비밀.txt를 보세요"),
        ("příloha.txt", unicodedata.normalize("NFD", "PŘÍLOHA.txt")),
        (unicodedata.normalize("NFD", "příloha.txt"), "PŘÍLOHA.txt"),
        ("my plan.txt", "my\u00a0plan.txt"),
        ("my plan.txt", "my  plan.txt"),
        ("my  plan.txt", "my plan.txt"),
        ("my plan.txt", "my \u00a0plan.txt"),
        ("my plan.txt", "my\tplan.txt"),
        (" report.txt", "report.txt"),
        ("\u00a0report.txt", "report.txt"),
        ("plan.txt", "№plan.txt"),
        ("secret.txt", "_secret.txt_"),
        ("secret.txt", "-secret.txt-"),
        ("secret.txt", "secret.txt.Nesdílet"),
        ("secret.txt", "①secret.txt"),
        ("secret.txt", "viz…secret.txt"),
        ("secret.txt", "secret.txt\N{FULLWIDTH HYPHEN-MINUS}社外秘"),
        ("secret.txt", "secret.txt™"),
        ("notes.txt", {"type": "expand", "attrs": {"title": "notes.txt"}}),
        ("notes.txt", {"type": "nestedExpand", "attrs": {"title": "notes.txt"}}),
        (
            "notes.txt",
            {
                "type": "inlineCard",
                "attrs": {"data": {"links": [{"url": "/rest/api/3/attachment/content/9"}]}},
            },
        ),
        ("notes.txt", "/rest/api/3/attachment/thumbnail/9"),
    ],
)
def test_jira_restricted_file_references(jira, jira_index, name, reference):
    jira_index.mode = "sync"
    jira_index.scope["include_attachments"] = True
    jira.issue(101, description=adf(f"_{name}_"))
    jira.attachment(101, 9, name, "private")
    comment = jira.comment(
        101, 201, "floorplan.txt", visibility={"type": "group", "identifier": "g1"}
    )
    jira_index.sync()
    root = f"jira:{jira.cloud}:attachment:101:9"
    assert root in jira_index.published

    if isinstance(reference, str):
        comment["body"] = adf(reference)
    else:
        comment["body"]["content"] = [reference]
        # Hidden card metadata in a public comment cannot prove a public mention.
        jira.comment(101, 202)["body"]["content"] = [reference]
    grants = {d.root_id: d for b in jira_index.run("permissions") for d in b.documents}
    assert not grants[root].readers and not grants[root].containers
    assert root not in jira_index.listing()
    assert jira_index.sync()[root]["op"] == "delete"


@pytest.mark.parametrize(
    ("visible", "hidden", "public", "label"),
    [
        ("výkaz%20leden.txt", "výkaz leden.txt", "link", "výkaz%20leden.txt"),
        ("výkaz%20leden.txt", "výkaz leden.txt", "card", None),
        ("výkaz%20leden.txt", "výkaz leden.txt", "description", None),
        ("výkaz%20leden.txt", "výkaz leden.txt", "comment", "výkaz%20leden.txt"),
        ("plan.txt", "myplan.txt", None, None),
        ("a.txt", "data.txt", None, None),
        ("report.pdf.md", "final-report.pdf.md", None, None),
        ("plan.txt", "plan.txt.md", None, None),
        ("plan.txt", "my_plan.txt", None, None),
        ("plan.txt", "nášplan.txt", None, None),
        ("plan.txt", "2026 plan.txt", None, None),
        ("plán.txt", "výročníplán.txt", None, None),
        ("Q3 report.txt", "report.txt", "comment", "Q3 report.txt"),
        ("Q3 report.txt", "report.txt", "link", "Q3 report.txt"),
        ("Q3 report.txt", "report.txt", "adjacent", "请看Q3 report.txt。"),
        ("Q3 report.txt", "report.txt", "adjacent", "添付Q3 report.txt を参照"),
        ("Q3 report.txt", "report.txt", "adjacent", "-Q3 report.txt"),
        ("Q3 report.txt", "report.txt", "adjacent", "_Q3 report.txt"),
        ("最新 報告.txt", "報告.txt", "adjacent", "添付最新 報告.txt"),
        ("report.txt Q3.txt", "report.txt", "adjacent", "report.txt Q3.txtを参照"),
        ("Q3 report.txt", "report.txt", "comment", "See Q3\u00a0report.txt"),
        ("Q3 report.txt", "report.txt", "comment", "See Q3  report.txt"),
        ("Q3 report.txt", "report.txt", "comment", "See Q3 \u00a0report.txt"),
        ("Q3 report.txt", "report.txt", "link", "Q3\u00a0report.txt"),
        ("Výkaz report.txt", "report.txt", "comment", "See Vy\u0301kaz report.txt"),
        ("Výkaz report.txt", "report.txt", "link", "Vy\u0301kaz report.txt"),
        ("Q3 report.txt", "report.txt", "link", "report.txt"),
        ("Q3 report.txt", "report.txt", "node", "report.txt"),
        ("Q3 report.txt", "report.txt", "media-link", "report.txt"),
        ("Q3 report.txt", "report.txt", "media", "report.txt"),
        ("Q3 report.txt", "report.txt", "external-jira", "report.txt"),
        ("Q3 report.txt", "report.txt", "external-media", "report.txt"),
    ],
)
def test_jira_distinguishes_similar_attachment_names(
    jira, jira_index, visible, hidden, public, label
):
    jira_index.mode = "sync"
    jira_index.scope["include_attachments"] = True
    fields = jira.issue(101)["fields"]
    media = "11111111-1111-4111-8111-111111111117"
    jira.attachment(101, 17, visible, "shared", mediaId=media)
    jira.attachment(101, 18, hidden, "private", mediaId="other")
    private = f"{hidden} /rest/api/3/attachment/content/18"
    if public and public != "adjacent":
        private += " " + visible
    if public == "description":
        fields["description"] = adf(visible)
    elif public:
        body = jira.comment(101, 201, label or visible)["body"]
        href = "/rest/api/3/attachment/content/17"
        if public in ("media-link", "external-media"):
            href = f"https://api.media.atlassian.com/file/{media}/binary"
        if public in ("link", "node", "media-link"):
            link = {"type": "link", "attrs": {"href": href}}
            children = body["content"][0]["content"]
            if public == "node":
                body["content"][0]["content"] = [dict(link, content=children)]
            else:
                children[0]["marks"] = [link]
        elif public == "media":
            body["content"] = [{"type": "media", "attrs": {"id": media, "alt": label}}]
        elif public in ("external-jira", "external-media"):
            attrs = {"type": "external", "url": href, "alt": label}
            body["content"] = [{"type": "media", "attrs": attrs}]
        elif public == "card":
            url = jira.site + "/secure/attachment/17/" + visible
            body["content"] = [{"type": "inlineCard", "attrs": {"url": url}}]
    jira.comment(101, 202, private, visibility={"type": "group", "identifier": "g1"})
    jira_index.sync()
    expected = {f"jira:{jira.cloud}:issue:101", f"jira:{jira.cloud}:attachment:101:17"}
    assert downloads(jira) == ["/attachment/content/17"]
    assert jira_index.published.keys() == jira_index.listing() == expected
    assert {d.root_id for b in jira_index.run("permissions") for d in b.documents} == expected


def test_jira_skips_replace_indexed_files(jira, jira_index):
    jira_index.scope["include_attachments"] = True
    fields = jira.issue(101)["fields"]
    for i in range(1, 4):
        jira.attachment(101, i, "old.txt", "old")
    jira_index.sync()
    fields["attachment"] = []
    jira.attachment(101, 1, "big.txt", "", size=65537)
    jira.attachment(101, 2, "image.bmp", "bytes")
    jira.attachment(101, 3, "blank.txt", " ")
    source = dict(
        provider="jira",
        source_id="jira",
        settings=jira_index.settings,
        scope=jira_index.scope,
        permissions="fixed",
        readers=jira_index.readers,
        limits=asdict(jira_index.limits),
    )
    pages = iter([list(jira_index.revisions.items())])
    skipped = {}
    run = runtime.run(
        source, "content", jira_index.cursor, (None, lambda: next(pages, [])), skipped=skipped
    )
    changes = []
    with pytest.raises(StopIteration) as done:
        while True:
            changes.extend(rows_to_json(next(run)[1]))
    assert [row["op"] for row in changes] == ["delete"] * 3
    assert done.value.value == 1 and skipped == {"too_large": 1, "unsupported_type": 1}


def test_jira_download_isolation_and_redirects(jira, jira_index, monkeypatch):
    jira_index.scope["include_attachments"] = True
    jira.issue(100, attachment=[])
    jira.issue(101, attachment=[])
    jira_index.sync()
    jira.delete(100)
    for i, status in enumerate((403, 404, 410), 1):
        jira.attachment(101, i, "lost.txt", "bad")
        jira.fail(f"/attachment/content/{i}", status)
    jira.attachment(101, 4, "ok.txt", "yes")

    def media(request):
        assert "Authorization" not in request.headers and "Cookie" not in request.headers
        return 200, b"yes", {}

    original = _http.session

    def anonymous():
        session = original()
        session.mount("https://", WorldAdapter(media))
        return session

    monkeypatch.setattr(_http, "session", anonymous)
    monkeypatch.setattr(
        "requests.sessions.get_netrc_auth",
        lambda url: ("user", "secret") if "api.media." in url else None,
    )
    jira.fail(
        "/attachment/content/4",
        303,
        headers={"Location": "https://api.media.atlassian.com/file/ok/binary"},
    )
    changes = jira_index.sync()
    assert sum(c["op"] == "delete" for c in changes.values()) == 1
    assert (
        sum(c["sections"][0]["text"] == "\0" for c in changes.values() if c["op"] == "upsert") == 3
    )
    assert len(jira_index.published) == 2
    jira.fail(
        "/attachment/content/1",
        303,
        headers={"Location": "https://api.media.atlassian.com.example/secret"},
    )
    with pytest.raises(ValueError, match="invalid_download_redirect"):
        jira_index.sync()
