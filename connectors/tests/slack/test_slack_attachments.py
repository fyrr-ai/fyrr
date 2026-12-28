"""Files change independently of the messages sharing them."""

from dataclasses import replace

import pytest
from documents import pdf, word
from fake_http import WorldAdapter

from fyrr_connectors import _http
from fyrr_connectors.slack.client import ApiError

ROOT = "slack:T001:C001:file:F001"


def downloads(slack):
    return [method for method, _ in slack.requests if method.startswith("/download/")]


def test_channel_files_without_a_message_edit(slack, slack_index):
    msg = slack.post(files=[{"id": "F001"}])
    slack.upload(1, "zápis 1.txt", "Příliš žluťoučký".encode())
    [parent] = slack_index.sync()
    assert not downloads(slack) and all(m != "files.list" for m, _ in slack.requests)
    slack_index.scope["include_attachments"] = True
    slack.upload(2, "text.pdf", pdf())
    slack.upload(3, "plán.docx", word("Příloha 🦊"))
    slack.upload(4, "four.md", b"# Notes")
    slack.upload(5, "five.html", b"<p>Five</p>")
    changes = slack_index.sync()
    assert parent not in changes and len(changes) == 5
    expected = ["Příliš", "Document number 42", "Příloha 🦊", "# Notes", "Five"]
    for row, text in zip(changes.values(), expected, strict=True):
        assert text in row["sections"][0]["text"] and row["readers"] == ["grp:staff"]
        assert row["metadata"]["source_type"] == "slack-attachment"
        assert row["metadata"]["project"] == "platform"
    meta = changes[ROOT]["metadata"]
    assert "#platform" in meta["title"] and "zápis 1.txt" in meta["title"]
    stamp = msg["ts"].replace(".", "")
    assert meta["source_uri"] == f"https://synthetic.slack.com/archives/C001/p{stamp}"
    slack.requests.clear()
    assert not slack_index.sync() and slack_index.listing() == set(slack_index.published)
    assert not downloads(slack)
    slack.files["C001"].pop("F001")
    slack.upload(4, "four.md", b"# Other", edit_timestamp=12)
    changes = slack_index.sync()
    assert changes[ROOT]["op"] == "delete" and downloads(slack) == ["/download/F004"]
    assert len(changes) == 2 and parent in slack_index.published
    slack_index.scope["include_attachments"] = False
    slack_index.sync()
    assert slack_index.published.keys() == {parent}


@pytest.mark.parametrize(
    "name,data,kind,text",
    [
        ("readme.md", b"Use the <form> element", "text/plain", "Use the <form>"),
        ("log.txt", b"Found <html>", "application/octet-stream", "Found <html>"),
        ("text.pdf", pdf() + b"\n% <form>\n", "application/pdf", "Document number 42"),
    ],
)
def test_markup_in_files(slack, slack_index, name, data, kind, text):
    slack_index.scope["include_attachments"] = True
    slack.upload(1, name, data)
    slack.download_headers = {"Content-Type": kind, "Content-Disposition": "attachment"}
    assert text in slack_index.sync()[ROOT]["sections"][0]["text"]


def test_snippets(slack, slack_index):
    slack_index.scope["include_attachments"] = True
    for i, suffix in enumerate(["csv", "txt", "md", "html"]):
        slack.upload(i, f"notes.{suffix}", b"Some notes", mode="snippet", mimetype="text/plain")
    slack.upload(4, mode="post")
    slack.upload(5, mode="external")
    changes = slack_index.sync()
    assert len(changes) == 4
    assert all("Some notes" in row["sections"][0]["text"] for row in changes.values())


def test_private_file_proof_and_unshare(slack, slack_index):
    slack_index.mode = "sync"
    slack_index.scope["include_attachments"] = True
    slack.channel("G002", "secret", private=True)
    slack.user("U002")
    slack.set_members("G002", ["U002"])
    slack.upload(1)
    private = slack.upload(1, channel="G002")
    key = ROOT.replace("C001", "G002")
    changes = slack_index.sync()
    assert changes.keys() == {ROOT, key}
    assert all(r["permission_revision"] == "fyrr:require-proof:v1" for r in changes.values())

    def access():
        batches = list(slack_index.run("permissions"))
        return (
            {g.root_id: g for b in batches for g in b.documents},
            {g.container_id: g.readers for b in batches for g in b.container_grants},
        )

    grants, channels = access()
    assert grants[ROOT].containers == ("slack:T001:channel:C001",)
    assert grants[key].containers == ("slack:T001:channel:G002",)
    assert channels[grants[key].containers[0]] == ("usr:slack.com:T001:U002",)
    slack.upload(2, name=None, mimetype="image/png")
    slack.upload(3, name=" ", mimetype=None)
    slack.upload(4, mimetype=None)
    slack.set_members("G002", [])
    assert not access()[1][grants[key].containers[0]]
    source = slack_index.connector()
    changes = [r for batch in source.content(slack_index.cursor) for r in slack_index.apply(batch)]
    assert source._unsupported_type == 2 and len(changes) == 1
    assert changes[0]["root_id"].endswith("F004")
    private["updated"] = 42
    assert not access()[0][key].containers
    slack_index.sync()
    assert access()[0][key].permission_revision.startswith(
        f"fyrr:proof:v1:{slack_index.revisions[key]}:"
    )
    slack.files["G002"].clear()
    assert not access()[0][key].containers and slack_index.listing() == {
        ROOT,
        changes[0]["root_id"],
    }
    assert slack_index.sync()[key]["op"] == "delete"
    slack.channels["C001"]["is_private"] = True
    assert access()[1][grants[ROOT].containers[0]] == ("usr:slack.com:T001:U001",)
    slack_index.scope["exclude"] = ["platform"]
    assert not access()[0][ROOT].containers


def test_file_filters_and_retention(slack, slack_index):
    slack_index.scope["include_attachments"] = True
    slack_index.limits = replace(slack_index.limits, retention_days=1)
    parent = slack.post(text="")
    slack.post(text="", thread=parent["ts"], bot=True, files=[slack.upload(1)])
    slack.upload(2, mode="tombstone")
    slack.upload(3, is_external=True)
    slack.upload(4, url_private_download=None)
    slack.post(text="", files=[slack.upload(5, created=1)])
    slack.upload(6, channels=["C002"])
    slack_index.sync()
    assert not slack_index.published and not downloads(slack)
    slack_index.scope["bots"] = True
    slack_index.sync()
    assert slack_index.published.keys() == {ROOT}
    slack.clock += 2 * 86400_000_000
    assert slack_index.sync()[ROOT]["op"] == "delete"


@pytest.mark.parametrize("limit", [65536, 32 << 20])
def test_file_skips_retire_old_text(slack, slack_index, limit):
    slack_index.scope["include_attachments"] = True
    slack_index.limits = replace(slack_index.limits, document_max_bytes=limit)
    for i in range(3):
        slack.upload(i)
    slack_index.sync()
    slack.upload(0, size=min(limit, 16 << 20) + 1)
    slack.upload(1, "image.bmp")
    slack.upload(2, data=b" ")
    source = slack_index.connector()
    changes = [r for batch in source.content(slack_index.cursor) for r in slack_index.apply(batch)]
    assert [row["op"] for row in changes] == ["delete"] * 3
    assert (source._without_text(), source._too_large, source._unsupported_type) == (1, 1, 1)


def test_file_failures_are_local_but_partial_lists_never_delete(slack, slack_index):
    slack_index.scope["include_attachments"] = True
    slack.upload(1)
    slack_index.sync()
    slack.files["C001"].clear()
    for method in ("files.list", "conversations.history"):
        slack.fail(method, "missing_scope")
        with pytest.raises(ApiError):
            slack_index.sync()
        assert ROOT in slack_index.published
    slack.upload(9, mode="tombstone")
    slack.upload(8, mode="tombstone")
    for i in range(2, 8):
        slack.upload(i)
    slack.after(lambda m, _: m == "files.list", lambda: slack.fail("files.list"))
    with pytest.raises(ApiError):
        slack_index.sync()
    assert ROOT in slack_index.published
    for i, status in enumerate([403, 404, 410], 2):
        slack.fail(f"/download/F{i:03}", status=status)
    slack.upload(5, size=2)
    slack.upload(6, size=4)
    changes = slack_index.sync()
    assert changes[ROOT]["op"] == "delete"
    assert (
        sum(r["sections"][0]["text"] == "\0" for r in changes.values() if r["op"] == "upsert") == 5
    )
    slack.upload(5)
    slack.upload(6)
    assert len(slack_index.published) == 1 and len(slack_index.sync()) == 5


def test_file_list_restarts_once_on_change(slack, slack_index):
    slack_index.scope["include_attachments"] = True
    slack_index.mode = "sync"
    for i in range(3):
        slack.upload(i)

    def first(method, params):
        return method == "files.list" and params["page"] == "1"

    slack.after(first, lambda: slack.upload(3))
    assert len(slack_index.sync()) == len(downloads(slack)) == 4
    slack.after(first, lambda: slack.upload(4))
    list(slack_index.run("permissions"))
    slack.after(first, lambda: slack.upload(5))
    slack.after(first, lambda: slack.upload(6))
    with pytest.raises(ApiError, match="slack_paging_invalid"):
        slack_index.sync()
    assert len(slack_index.published) == 4


def test_only_the_first_download_gets_credentials(slack, slack_index, monkeypatch):
    slack_index.scope["include_attachments"] = True
    row = slack.upload(1)
    signed = "https://files.slack.com/signed?secret=hidden"
    seen = []

    def final(request):
        assert "Cookie" not in request.headers and "Authorization" not in request.headers
        seen.append(request.url)
        return 200, b"abc", {}

    session = _http.session()
    session.mount("https://", WorldAdapter(final))
    monkeypatch.setattr(_http, "session", lambda: session)
    monkeypatch.setattr(
        "requests.sessions.get_netrc_auth",
        lambda url: ("user", "secret") if "files.slack.com" in url else None,
    )
    for status, url in [
        (301, signed),
        (307, signed),
        (308, signed),
        (302, signed.replace("https:", "http:")),
        (302, signed.replace(".com/", ".com.evil/")),
        (303, "https://slack.com/signin"),
    ]:
        slack.fail("/download/F001", status=status, headers={"Location": url})
        with pytest.raises(ValueError) as error:
            slack_index.sync()
        assert "hidden" not in str(error.value)
    assert not seen
    for status in (302, 303):
        row["updated"] = status
        slack.fail(
            "/download/F001",
            status=status,
            headers={"Location": signed, "Set-Cookie": "session=demo"},
        )
        output = str(slack_index.sync()) + slack_index.cursor
        assert "hidden" not in output and slack.token not in output
    assert seen == [signed, signed]
    slack.upload(2, "login.html", b"<html>Sign in to Slack</html>")
    with pytest.raises(ValueError):
        slack_index.sync()


@pytest.mark.parametrize(
    "kind,size",
    [("text/html", 37), ("text/html", 177), ("application/octet-stream", None)],
)
def test_login_instead_of_file(slack, slack_index, kind, size):
    slack_index.scope["include_attachments"] = True
    login = b" <!-- Slack -->\n<!doctype html><html><form>Sign in to Slack</form></html>"
    slack.upload(1, data=login, size=size or len(login))
    slack.download_headers = {"Content-Type": kind}
    with pytest.raises(ValueError, match="slack_response_invalid"):
        slack_index.sync()


def test_oversized_download_checks_login_before_quarantine(slack, slack_index):
    slack_index.scope["include_attachments"] = True
    slack.download_headers = {"Content-Type": "application/octet-stream"}
    length = slack_index.limits.document_max_bytes + 1
    slack.upload(1, data=b"x" * length, size=37)
    assert slack_index.sync()[ROOT]["sections"][0]["text"] == "\0"

    login = b"<!-- Slack -->\n<!doctype html><html><form>Sign in to Slack</form>"
    slack.upload(1, data=login.ljust(length), size=37)
    with pytest.raises(ValueError, match="slack_response_invalid"):
        slack_index.sync()
