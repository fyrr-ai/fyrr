"""Window text is unescaped once, and windows published before that are still
recognized by the listing."""

import pytest

from fyrr_connectors.slack import render
from fyrr_connectors.slack.connector import root
from fyrr_connectors.slack.feeds import timestamp


@pytest.fixture
def rendered_twice(monkeypatch):
    """The connector as it rendered window text before: `mentions` on the
    parsed message and again in `render.document`."""
    original = render.document

    def twice(*args, rendered=False, **kwargs):
        return original(*args, **kwargs)

    monkeypatch.setattr(render, "document", twice)
    # Called to render once again.
    return lambda: monkeypatch.setattr(render, "document", original)


def window_text(index):
    return [
        section["text"]
        for key, change in index.published.items()
        if ":window:" in key
        for section in change["sections"]
    ]


def test_a_typed_entity_and_a_typed_mention_are_indexed_as_typed(slack, slack_index):
    # Slack escapes `&`, `<` and `>`: typed `&lt;` arrives as `&amp;lt;`, and a
    # typed `<@U001>` that is no mention arrives as `&lt;@U001&gt;`.
    slack.post(text="a &amp;lt; b, &lt;@U001&gt; and <@U001>")
    slack_index.sync()
    name = window_text(slack_index)[0].rsplit(" and ", 1)[1]
    assert name.startswith("@") and name != "@U001"
    assert window_text(slack_index) == [f"a &lt; b, <@U001> and {name}"]


def test_a_replacement_published_rendered_twice_still_drops_the_old_window(
    slack, slack_index, rendered_twice
):
    """The listing drops an old window whose messages a published replacement
    holds. A replacement published before text was rendered once has the
    revision of rendering it twice: it is recognized, as it was then, also when
    a message arrives during the listing."""
    first = slack.post(text="a &amp;lt; b")
    second = slack.post(text="c &amp;gt; d", seconds=10)
    # Eight newer windows: the older ones are no anchor of a run without a cursor.
    for _ in range(8):
        slack.post(text="Newer.", seconds=600)
    slack_index.sync()
    old = root("T001", "C001", "window", timestamp(first["ts"]))
    assert old in slack_index.revisions
    # The window's first message is deleted, and its ledger is lost: the next
    # content run publishes the window again under its second message, and the
    # old window waits for the listing.
    slack.remove("C001", first["ts"])
    slack_index.cursor = None
    slack_index.sync()
    window = root("T001", "C001", "window", timestamp(second["ts"]))
    assert {old, window} <= set(slack_index.revisions)
    rendered_twice()
    slack.after(
        lambda method, params: method == "conversations.history",
        lambda: slack.post(text="During the listing.", seconds=7200),
    )
    listed = slack_index.listing()
    assert window in listed
    assert old not in listed
