"""Window text rendered once, and windows published by earlier releases."""

from fyrr_connectors.connector import Limits
from fyrr_connectors.slack import connector
from fyrr_connectors.slack.connector import root
from fyrr_connectors.slack.feeds import timestamp


def bodies(published):
    return "\n".join(
        section["text"]
        for change in published.values()
        for section in change.get("sections", [])
        if ":window:" in change["root_id"]
    )


def rendered_twice(monkeypatch):
    """Windows rendered as earlier releases rendered them, twice, until the
    returned call renders them once again."""
    original = connector.Slack._change

    def twice(self, channel, kind, stamp, messages, twice=False):
        return original(self, channel, kind, stamp, messages, twice=True)

    monkeypatch.setattr(connector.Slack, "_change", twice)
    return lambda: monkeypatch.setattr(connector.Slack, "_change", original)


def test_a_typed_entity_and_a_typed_mention_are_indexed_as_typed(slack, slack_index):
    slack.post(text="a &amp;lt; b, &lt;@U001&gt; and <@U001>")
    slack_index.sync()
    assert bodies(slack_index.published) == "a &lt; b, <@U001> and @Fixture author"


def test_a_window_whose_single_render_is_over_the_bound_takes_the_text_rendered_twice(
    slack, slack_index
):
    """Rendered once, `&amp;lt;` is four bytes; rendered twice, one. Where only
    the twice rendered text fits, the window takes it instead of a quarantine,
    and an edit and a delete during a later run replace it as before."""
    slack_index.limits = Limits(max_rows=100, max_bytes=1 << 20, document_max_bytes=40)
    first = slack.post(text="&amp;lt;" * 8)
    second = slack.post(text="&amp;lt;" * 6, seconds=10)
    slack_index.sync()
    assert bodies(slack_index.published) == "<" * 8 + "\n" + "<" * 6
    slack.after(
        lambda method, params: method == "conversations.history",
        lambda: (slack.remove("C001", first["ts"]), slack.edit("C001", second["ts"], "Edited.")),
    )
    slack_index.sync()
    slack_index.sync()
    assert bodies(slack_index.published) == "Edited."


def test_a_replacement_published_rendered_twice_still_drops_the_old_window(
    slack, slack_index, monkeypatch
):
    """An earlier release publishes a window, then, its first message deleted
    and its ledger lost, the replacement under the second message: the old
    window waits for the listing, which drops it, also when a message arrives
    during the listing."""
    render_once = rendered_twice(monkeypatch)
    first = slack.post(text="a &amp;lt; b")
    second = slack.post(text="c &amp;gt; d", seconds=10)
    # Eight newer windows: the older ones are no anchor of a run without a cursor.
    for _ in range(8):
        slack.post(text="Newer.", seconds=600)
    slack_index.sync()
    old = root("T001", "C001", "window", timestamp(first["ts"]))
    assert old in slack_index.revisions
    slack.remove("C001", first["ts"])
    slack_index.cursor = None
    slack_index.sync()
    window = root("T001", "C001", "window", timestamp(second["ts"]))
    assert {old, window} <= set(slack_index.revisions)
    render_once()
    slack.after(
        lambda method, params: method == "conversations.history",
        lambda: slack.post(text="During the listing.", seconds=7200),
    )
    listed = slack_index.listing()
    assert window in listed
    assert old not in listed
