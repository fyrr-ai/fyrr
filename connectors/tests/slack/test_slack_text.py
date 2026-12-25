"""Window text rendered once, and what that changes."""

import pytest

from fyrr_connectors.connector import Limits


def bodies(published):
    return "\n".join(
        section["text"]
        for change in published.values()
        for section in change.get("sections", [])
        if ":window:" in change["root_id"]
    )


def test_a_typed_entity_and_a_typed_mention_are_indexed_as_typed(slack, slack_index):
    slack.post(text="a &amp;lt; b, &lt;@U001&gt; and <@U001>")
    slack_index.sync()
    assert bodies(slack_index.published) == "a &lt; b, <@U001> and @Fixture author"

    # A 512-byte cut landing on whitespace (including after a multi-byte prefix)
    # must strip trailing space so single-author metadata passes contract validation.
    slack.user("U002", profile={"display_name": "😀" * 127 + "abc z"})
    slack.post(text="Long user author.", user="U002", seconds=600)
    slack_index.scope = {**slack_index.scope, "bots": True}
    slack.post(
        text="Long bot author.",
        subtype="bot_message",
        bot_profile={"name": "ř" * 255 + "x 🚀"},
        seconds=1200,
    )
    changes = slack_index.sync()
    authors = {change["metadata"]["author"] for change in changes.values()}
    assert authors == {"😀" * 127 + "abc", "ř" * 255 + "x"}


def test_typed_mentions_within_the_bound_as_typed_are_published(slack, slack_index):
    """Six typed `<@U001>` are 42 bytes as typed and 90 rendered as mentions:
    with a 64-byte bound the window is published as typed, where rendering
    them twice quarantined it."""
    slack_index.limits = Limits(max_rows=100, max_bytes=1 << 20, document_max_bytes=64)
    slack.post(text="Příliš žluťoučký kůň")
    slack.post(text="&lt;@U001&gt;" * 6, seconds=600)
    slack_index.sync()
    assert bodies(slack_index.published) == "Příliš žluťoučký kůň\n" + "<@U001>" * 6


def test_a_thread_is_rendered_once_from_its_raw_messages(slack, slack_index):
    """A thread's messages come raw from its read and are rendered once by its
    document: an entity is unescaped once and a mention named."""
    parent = slack.post(text="Parent &amp;lt; p", reply_count=1)
    slack.post(text="Reply &amp;lt; r and <@U001>", thread=parent["ts"], seconds=1)
    slack_index.sync()
    texts = [
        section["text"]
        for change in slack_index.published.values()
        if ":thread:" in change["root_id"]
        for section in change["sections"]
    ]
    assert texts == ["Parent &lt; p", "Reply &lt; r and @Fixture author"]


@pytest.mark.parametrize(
    "mode,private", [("sync", "#channel"), ("fixed", "#vedení")], ids=["sync", "fixed"]
)
def test_a_channel_mention_shows_a_name_that_every_reader_may_see(
    slack, slack_index, mode, private
):
    """A public channel's name comes from the workspace's list, in scope or not. That of a
    private one shows only with `fixed`, where the readers read every channel of the source."""
    slack.channel("C002", "nasazení")
    slack.channel("C003", "vedení", private=True)
    slack.channel("C004", "rada", private=True)
    slack_index.mode = mode
    slack_index.scope = {"include": ["C001", "C003"]}
    text = "<#C001> <#C002> <#C002|old> <#C003> <#C003|vedení> <#C003|> <#C004|rada> <#C005|x>"
    shown = f"#platform #nasazení #nasazení {private} {private} {private} #channel #channel"
    parent = slack.post(text=text, reply_count=1)
    slack.post(text=text, thread=parent["ts"])
    slack.post(text=text, seconds=600)
    slack_index.sync()
    texts = [s["text"] for change in slack_index.published.values() for s in change["sections"]]
    assert texts == [shown] * 3


def test_a_channel_made_private_since_the_list_was_read_is_not_named(slack, slack_index):
    slack.channel("C002", "nasazení")
    slack_index.mode = "sync"
    slack.after(
        lambda method, params: method == "conversations.list",
        lambda: slack.channels["C002"].update(is_private=True),
    )
    slack.post(text="<#C002>")
    slack_index.sync()
    assert bodies(slack_index.published) == "#channel"
