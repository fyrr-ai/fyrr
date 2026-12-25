"""The same multipart messages for the IMAP and Gmail loopback servers."""

from dataclasses import replace
from itertools import product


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
    assert row["sections"][0]["text"] == "Update\n\n東京"
    assert not list(scan(known).content(batch.cursor))
