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

    for offset, expected in (
        ("-0000", "Date: 2024-02-29T12:34:56Z\n\nBody"),
        ("+0060", "Body"),
        ("-2400", "Body"),
        ("", "Body"),
    ):
        zone = offset[:3] + ":" + offset[3:] if offset else ""
        yield (
            [("Date", f"Thu, 29 Feb 2024 12:34:56 {offset}")],
            {"sentDateTime": f"2024-02-29T12:34:56{zone}"},
            "Body",
            expected,
        )
    yield (
        [("From", "John Q. Public <j@x.org>"), ("Cc", "Amazon.com <a@example.org>")],
        {
            "from": _person("j@x.org", "John Q. Public"),
            "ccRecipients": [_person("a@example.org", "Amazon.com")],
        },
        "Body",
        'From: "John Q. Public" <j@x.org>\nCc: "Amazon.com" <a@example.org>\n\nBody',
    )
    yield (
        [("From", '"=?utf-8?Q?Ren=C3=A9?=" <r@example.org>'), ("To", "a@x.org,, b@x.org")],
        {**graph, "toRecipients": [_person("a@x.org"), _person("b@x.org")]},
        "Body",
        "From: René <r@example.org>\nTo: a@x.org, b@x.org\n\nBody",
    )
    hana = _person("hananormal@example.org", "Hana")
    yield (
        [("To", "Zoë <zoë@example.org>, Hana <hananormal@example.org>")],
        {"toRecipients": [_person("zoë@example.org", "Zoë"), hana]},
        "Body",
        "To: Hana <hananormal@example.org>, Zoë <zoë@example.org>\n\nBody",
    )
    yield (
        [("Cc", "broken, bad\0name <a@x.org>, Hana <hananormal@example.org>")],
        {"ccRecipients": [_person("broken"), _person("a@x.org", "bad\0name"), None, hana]},
        "Body",
        "Cc: Hana <hananormal@example.org>\n\nBody",
    )
    yield (
        [("To", ", ".join(["a@x.org"] * 1025))],
        {"toRecipients": [_person("a@x.org")] * 1025},
        "Body",
        "Body",
    )
    for damaged in (
        "," * 100_000,
        "." * 100_000,
        "\\" * 32_000,
        "\r\n ".join(["\\" * 900] * 36),
        ("," * 63 + "x") * 500,
        '"' * 32_000,
        "a " * 16_000,
        "a," * 16_000,
    ):
        yield (
            [("To", damaged), ("Cc", "team@example.org")],
            {"toRecipients": [_person(damaged)], "ccRecipients": [_person("team@example.org")]},
            "Body",
            "Cc: team@example.org\n\nBody",
        )

    # Otherwise valid names exercise both limits without a wall-clock assertion.
    for name in (";" * 64, "東" * 11_000):
        yield (
            [("To", f'"{name}" <a@example.org>')],
            {"toRecipients": [_person("a@example.org", name)]},
            "Body",
            "Body",
        )

    for bad in ("bad..dots@example.org", "bad address@example.org", "a" * 1024 + "@x.org"):
        yield (
            [("From", bad), ("To", bad + ", Hana <hananormal@example.org>")],
            {"from": _person(bad), "toRecipients": [_person(bad), hana]},
            "Body",
            "To: Hana <hananormal@example.org>\n\nBody",
        )
    yield (
        [("To", "=?utf-8?Q?Acme=0A?= <acme@x.org>, Hana <hananormal@example.org>")],
        {"toRecipients": [_person("acme@x.org", "Acme\n"), hana]},
        "Body",
        "To: Hana <hananormal@example.org>\n\nBody",
    )
    yield (
        [("To", r'"A \", B" <a@x.org>, h@x.org (ops, (team, two))')],
        {"toRecipients": [_person("a@x.org", 'A ", B'), _person("h@x.org")]},
        "Body",
        'To: "A \\", B" <a@x.org>, h@x.org\n\nBody',
    )


def wire_headers():
    for stamp, expected in (
        ("12:34:5 +0060", "Body"),
        ("1:2:3 +0060", "Body"),
        ("12.34.56 +0060", "Body"),
        ("12:34:56 0060", "Body"),
        ("12:34:56 +\uff10\uff1060", "Body"),
        ("1:2:3 -0000", "Date: 2024-02-29T01:02:03Z\n\nBody"),
        ("01:02:03 EST", "Date: 2024-02-29T06:02:03Z\n\nBody"),
    ):
        yield [("Date", f"Thu, 29 Feb 2024 {stamp}")], "Body", expected
    yield [("Date", "Thu, 29 Feb 0000 12:34:56 +0000")], "Body", "Body"
    for sender, expected in (
        ("=?utf-8?Q?Ren=C3=A9?=<rene@x.org>", "René <rene@x.org>"),
        ("=?GB2312?B?1cXI/Q==?=<zhang@x.org>", "张三 <zhang@x.org>"),
        ("pat@x.org <pat@x.org>", "pat@x.org"),
        ("=?utf-8?B?UmVuw6k?= <rene@x.org>", "René <rene@x.org>"),
        ("=?utf-8?Q?Caf=C3?= =?utf-8?Q?=A9?= <cafe@x.org>", "Café <cafe@x.org>"),
        ("=?utf-8?Q?Doe,_Pat?= <pat@x.org>", '"Doe, Pat" <pat@x.org>'),
        ("=?unknown?Q?Name?= <pat@x.org>", "pat@x.org"),
    ):
        yield [("From", sender)], "Body", f"From: {expected}\n\nBody"
    members = "Eva <eva@example.org>, Hana <hana@x.org>"
    yield [("To", f"Team: {members};")], "Body", f"To: {members}\n\nBody"
    sender = 'Eva <"a<b"@example.org>'
    yield [("From", sender)], "Body", f"From: {sender}\n\nBody"
    broken = "Eva <eva@example.org>, mailto:bad..dots@example.org, Hana <hana@x.org>"
    yield [("To", broken)], "Body", f"To: {members}\n\nBody"
    yield [("To", "a@x.org, Re: B <b@x.org>")], "Body", "To: a@x.org, B <b@x.org>\n\nBody"
    yield [("From", "Sender <bad..dots@example.org> <pat@x.org>")], "Body", "Body"
    for bad in ("bad..dots@example.org", "bad address@example.org", "a@bad..domain"):
        yield [("From", f"Sender <{bad}>")], "Body", "Body"
    for raw, _, body, expected in headers():
        yield raw, body, expected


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
