"""Shared messages for the mail loopback servers."""

from dataclasses import replace
from itertools import product


def _person(address, name=""):
    return {"emailAddress": {"name": name, "address": address}}


def headers():
    """Wire headers, Graph fields, body and expected section for each message."""
    recipients = [f"r{i:03}@example.org" for i in range(500)]
    sender = ("From", "=?utf-8?Q?Ren=C3=A9?= <r@example.org>")
    graph = {"from": _person("r@example.org", "René")}
    hidden = ("Bcc", "hidden@example.org")
    private = {"bccRecipients": [_person(hidden[1])]}
    visible = [
        sender,
        ("tO", '東京 <z@example.org>, "Doe, Pat" <a@example.org>'),
        ("Cc", "team@example.org"),
        ("Date", "Sun, 31 Dec 2023 23:30:00 +0100"),
        hidden,
    ]
    fields = {
        **graph,
        "toRecipients": [_person("z@example.org", "東京"), _person("a@example.org", "Doe, Pat")],
        "ccRecipients": [_person("team@example.org")],
        "sentDateTime": "2023-12-31T22:30:00Z",
        **private,
    }
    yield (
        visible,
        fields,
        "Body",
        (
            'From: René <r@example.org>\nTo: "Doe, Pat" <a@example.org>, 東京 <z@example.org>\n'
            "Cc: team@example.org\nDate: 2023-12-31T22:30:00Z\n\nBody"
        ),
    )
    yield visible, fields, "", ""
    yield visible, fields, "\u200b ", ""
    yield (
        [sender, ("Date", "broken"), hidden],
        {**graph, "sentDateTime": "broken", **private},
        "Body",
        "From: René <r@example.org>\n\nBody",
    )
    yield (
        [("From", "=?utf-8?Q?bad=00name?= <r@example.org>"), ("Cc", "team@example.org")],
        {
            "from": _person("r@example.org", "bad\0name"),
            "ccRecipients": [_person("team@example.org")],
        },
        "Body",
        "Cc: team@example.org\n\nBody",
    )
    yield (
        [sender, ("From", "other@example.org"), ("Cc", "broken"), ("To", "team@example.org")],
        {
            "from": [graph["from"], _person("other@example.org")],
            "ccRecipients": [_person("broken")],
            "toRecipients": [_person("team@example.org")],
        },
        "Body",
        "To: team@example.org\n\nBody",
    )
    yield (
        [("To", ", ".join(reversed(recipients)))],
        {"toRecipients": [_person(addr) for addr in reversed(recipients)]},
        "Body",
        "To: " + ", ".join(recipients[:50]) + "\n\nBody",
    )


def bodies(part, multipart, damaged_html):
    html = part("text/html", "<p>Žluťoučký &amp; 東京</p>")
    blank_html = part("text/html", "<p>&nbsp;</p><script>hidden</script>")
    plain = part("text/plain", "  Plain  ")
    blanks = (
        "",
        "\r\n",
        " ",
        "\t",
        "\xa0",
        "\u2003",
        "\u200b",
        "\ufeff\r\n",
        "\u2060\xad\u200c\xa0",
    )
    for kind, blank in product(("alternative", "mixed"), blanks):
        yield multipart(kind, part("text/plain", blank), html), "Žluťoučký & 東京"
    for kind in ("alternative", "mixed"):
        yield multipart(kind, part("text/plain", " "), plain, html), "  Plain  "
    yield multipart("mixed", blank_html, plain), "  Plain  "
    yield multipart("mixed", part("text/html", "<div>&#8203;</div>"), plain), "  Plain  "
    yield multipart("alternative", html, part("text/html", "&zwnj;&nbsp;")), "Žluťoučký & 東京"
    yield multipart("alternative", part("text/plain", "\u200bA\u200c"), html), "\u200bA\u200c"
    yield multipart("alternative", html, blank_html), "Žluťoučký & 東京"
    yield multipart("alternative", damaged_html, plain), "  Plain  "
    yield multipart("alternative", multipart("mixed", damaged_html), plain), "  Plain  "
    yield multipart("alternative", multipart("mixed", html, plain), plain), "  Plain  "
    yield multipart("mixed", html, plain), "Žluťoučký & 東京"
    yield (
        multipart("mixed", multipart("alternative", part("text/plain", " "), blank_html), plain),
        "  Plain  ",
    )
    yield multipart("alternative", part("text/plain", "\t"), blank_html), ""


def check_repair(scan, known, root):
    # The previous renderer selected the space in the first message. Keep the
    # other message at its current revision throughout the upgrade.
    source = scan({})
    previous = replace(next(source.documents()), text=" ")
    old = previous.upsert((), source.context.limits.document_max_bytes).source_revision
    before = {**known, root: old}
    [batch] = scan(before).content("previous")
    [row] = batch.changes.to_pylist()
    assert row["root_id"] == root
    assert row["source_revision"] == known[root] != old
    assert row["sections"][0]["text"] == "Update\n\nFrom: Ops <ops@example.org>\n\n東京"
    assert not list(scan(known).content(batch.cursor))
