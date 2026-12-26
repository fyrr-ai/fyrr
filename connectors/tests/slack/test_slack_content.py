"""Fixed windows/threads, authoritative scope, ack, listing and quarantine."""

from dataclasses import replace
from itertools import chain, count
from pathlib import Path

import pytest
from slack_kit import Index

from fyrr_connectors import testkit
from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.provider import provider_info
from fyrr_connectors.slack import Slack, connector
from fyrr_connectors.slack.client import ApiError
from fyrr_connectors.slack.connector import root
from fyrr_connectors.slack.feeds import TARGET, timestamp
from fyrr_connectors.slack.windows import Message, build


def bodies(changes):
    return "\n".join(
        section["text"] for change in changes.values() for section in change.get("sections", [])
    )


def test_slack_old_thread_growth_and_reply_deletion_without_new_parent_time(slack, slack_index):
    parent = slack.post(text="Parent.")
    slack.post(text="Newer conversation.", seconds=7200)
    initial = slack_index.sync()
    slack.clock += 2 * 86400 * 1_000_000
    reply = slack.post(text="Late reply.", thread=parent["ts"])
    changes = slack_index.sync()
    assert "Late reply." in bodies(changes)
    assert any("thread" in key for key in changes)
    assert min(initial) in slack_index.published
    slack.clock += 2 * 86400 * 1_000_000
    slack_index.sync()
    assert min(initial) not in slack_index.published
    # Deleting the parent leaves a tombstone root while replies remain live.
    parent["subtype"] = "tombstone"
    parent["text"] = "This message was deleted."
    slack_index.sync()
    assert "Late reply." in bodies(slack_index.published)
    assert "Parent." not in bodies(slack_index.published)
    assert any(":thread:" in key for key in slack_index.listing())
    slack.remove("C001", reply["ts"])
    slack_index.sync()
    assert "Late reply." not in bodies(slack_index.published)
    assert not any(":thread:" in key for key in slack_index.published)
    assert not any(":thread:" in key for key in slack_index.listing())


@pytest.mark.parametrize("subtype", [None, "me_message", "file_share"])
@pytest.mark.parametrize("kind", ["window", "thread"])
def test_slack_user_text_is_kept_without_dereferencing_files(slack, slack_index, subtype, kind):
    slack.user("U002", profile={"display_name": "Uploader"})
    parent = slack.post(
        text="User prose.",
        subtype=subtype,
        files=[{"url_private": "https://files.invalid/private"}],
    )
    thread = parent["ts"] if kind == "thread" else None
    slack.post(text="", subtype="file_share", user="U002", thread=thread)
    slack.post(text=None, thread=thread)
    slack.post(thread=thread).pop("text")
    (change,) = slack_index.sync().values()
    assert f":{kind}:" in change["root_id"]
    assert [section["text"] for section in change["sections"]] == ["User prose."]
    metadata = change["metadata"]
    assert metadata["author"] == "Fixture author"
    assert metadata["updated_at"] == metadata["created_at"]

    slack.edit("C001", parent["ts"], "")
    assert slack_index.sync()[change["root_id"]]["op"] == "delete"
    assert not slack_index.published


@pytest.mark.parametrize("invalid", ["\0", 123, {}, []])
def test_slack_quarantine_keeps_last_good_and_recovers(slack, slack_index, invalid):
    message = slack.post(text="Good.")
    slack_index.sync()
    old = dict(slack_index.published)
    slack.edit("C001", message["ts"], invalid)
    assert "\0" in bodies(slack_index.sync())
    assert slack_index.published == old
    slack.edit("C001", message["ts"], "Recovered.")
    assert bodies(slack_index.sync()) == "Recovered."


@pytest.mark.parametrize("kind", ["window", "thread"])
@pytest.mark.parametrize("reason", ["refused", "invalid", "oversized"])
def test_slack_quarantine_after_message_removal(slack, slack_index, kind, reason):
    slack.page_size = 100
    first = slack.post(text="Začátek.")["ts"]
    thread = first if kind == "thread" else None
    middle = slack.post(text="Middle.", thread=thread)["ts"]
    last = slack.post(text="End.", thread=thread)["ts"]
    (key,) = slack_index.sync()
    assert f":{kind}:" in key
    assert not slack_index.sync()
    if reason == "refused":
        slack_index.refused.add("Edited.")
        slack.edit("C001", last, "Edited.")
        slack_index.sync()
        assert "End." in bodies(slack_index.published)
        slack.post(text="New.", thread=thread)
    elif reason == "invalid":
        slack.edit("C001", first, "\0")
    else:
        slack.edit("C001", first, "ž" * 40_000)
    if kind == "thread":
        slack_index.sync()
        assert "End." in bodies(slack_index.published)
    slack.remove("C001", middle)
    slack_index.sync()
    assert key not in slack_index.published


@pytest.mark.parametrize(("seconds", "again"), [(4000, False), (400, True)])
def test_slack_ack_cursor_and_replay_use_pending_revisions(slack, slack_index, seconds, again):
    for _ in range(3):
        slack.post(text="Part.", seconds=seconds)
    slack_index.limits = replace(slack_index.limits, max_rows=1)
    stream = slack_index.run()
    first = next(stream)
    slack_index.apply(first)
    stream.close()
    slack.requests.clear()
    assert len(slack_index.sync()) == 2
    # The first window was kept: the next run reads from the second on, and the last hour.
    read = [params["oldest"] for method, params in slack.requests if "history" in method]
    parts = [message["ts"] >= read[0] for message in slack.messages["C001"]]
    assert parts == [again, True, True]
    assert len(slack_index.published) == 3
    assert all("@" not in batch for batch in [slack_index.cursor])


@pytest.mark.parametrize(
    "error", ["internal_error", "missing_scope", "invalid_auth", "ekm_access_denied"]
)
def test_slack_ambiguous_or_wide_failure_never_completes_listing(slack, slack_index, error):
    slack.post()
    slack_index.sync()
    slack.fail("conversations.history", error)
    stream = slack_index.run("reconcile")
    with pytest.raises(ApiError):
        next(stream)


def test_slack_late_history_page_failure_preserves_cursor(slack, slack_index):
    for _ in range(4):
        slack.post(seconds=400)
    slack.after(
        lambda method, params: method == "conversations.history",
        lambda: slack.fail("conversations.history", "internal_error"),
    )
    with pytest.raises(ApiError):
        slack_index.sync()
    assert slack_index.cursor is None


def test_slack_reply_parent_is_verified_before_ingestion(slack, slack_index):
    parent = slack.post()
    slack.post(thread=parent["ts"], thread_override=True)
    slack.messages["C001"][1]["channel"] = "COTHER"
    with pytest.raises(ValueError, match="thread_parent_invalid"):
        slack_index.sync()


def test_slack_channel_conversion_during_listing_fails_without_completion(slack, slack_index):
    slack.post()
    slack_index.sync()
    slack.after(
        lambda method, params: method == "conversations.history",
        lambda: slack.channels["C001"].update(is_private=True),
    )
    with pytest.raises(ValueError, match="changed_during_listing"):
        next(slack_index.run("reconcile"))


def test_slack_300_selected_channel_limit_is_a_clear_configuration_error(slack, slack_index):
    for number in range(2, 302):
        slack.channel(f"C{number:03}", f"channel-{number}")
    with pytest.raises(ValueError, match="300_channels_use_several_sources"):
        slack_index.sync()


def test_slack_window_units_split_before_16_kib(slack, slack_index):
    for _ in range(3):
        slack.post(text="x" * 8000)
    assert len(slack_index.sync()) == 2
    assert all(
        sum(len(s["text"].encode()) for s in item["sections"]) <= 16384
        for item in slack_index.published.values()
    )


@pytest.mark.parametrize(
    "minutes, spans, windows",
    [
        ([0, 1, 2, 3], [(0, 1), (2, 3)], [(0, [0, 1]), (2, [2, 3])]),
        ([0, 1, 4, 5], [(2, 3)], [(0, [0, 1]), (4, [4, 5])]),  # Its messages are deleted.
        ([0, 1, 8, 9], [(0, 9)], [(0, [0, 1]), (8, [8, 9])]),
        ([7, 8], [(0, 9), (3, 5)], [(0, [7, 8])]),
        ([7, 8], [(0, 5), (3, 9)], [(0, [7, 8])]),
        ([7, 8], [(0, 5), (5, 9)], [(0, [7, 8])]),
    ],
)
def test_a_window_keeps_its_published_bounds(minutes, spans, windows):
    messages = [Message(n * 60_000_000, "Text.", "U001", None, None, False, True) for n in minutes]
    built = build(messages, [[n * 60_000_000 for n in span] for span in spans])
    assert [
        (item.start // 60_000_000, [part.ts // 60_000_000 for part in item.messages])
        for item in built
    ] == windows


def test_slack_content_golden(slack):
    slack.post(text="Golden body.")
    info = provider_info(
        name="slack", connector=Slack, min_sdk_version="0.1.0", connection_types=("fixed",)
    )
    result = testkit.run_sync(
        info,
        "content",
        permissions="fixed",
        settings=Index(slack).settings,
        scope=Index(slack).scope,
    )
    testkit.assert_golden(result, Path(__file__).parent / "golden/content.json")


@pytest.mark.parametrize("max_rows", [1, 2])
def test_slack_thread_batch_counts_arrow_rows_not_documents(slack, slack_index, max_rows):
    parent = slack.post(text="Parent.")
    slack.post(text="Reply.", thread=parent["ts"])
    slack_index.limits = replace(slack_index.limits, max_rows=max_rows)
    batches = list(slack_index.run())
    assert all(batch.changes.num_rows <= max_rows for batch in batches)
    changes = [item for batch in batches for item in rows_to_json(batch.changes)]
    # The SDK's Arrow row is a document; its sections remain nested together.
    assert len(changes) == 1 and len(changes[0]["sections"]) == 2


def test_slack_converts_each_change_a_bounded_number_of_times(slack, slack_index, monkeypatch):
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
    slack_index.limits = replace(slack_index.limits, max_rows=32)
    slack.page_size = 1000
    for n in range(32):
        slack.post(text=f"Zpráva {n}: žluťoučký kůň", seconds=400)
    assert len(slack_index.sync()) == 32
    assert sum(rows) <= 4 * 32


def test_a_marker_beside_located_sections_keeps_each_batch_within_its_bytes(slack):
    """Alone, neither a window of located messages nor a quarantine marker holds
    a location bitmap; together each location column does, so their batch is
    larger than their sizes add up to. At one byte under it, they are two
    batches (#605)."""
    from dataclasses import replace

    from slack_kit import Index

    slack.page_size = 1000
    for _ in range(2_000):
        slack.post(text="m")
    slack.post(text="\0", seconds=400)

    def batches(max_bytes):
        index = Index(slack)
        index.limits = replace(index.limits, max_bytes=max_bytes, max_rows=256)
        return [batch.changes for batch in index.run() if batch.changes.num_rows]

    (whole,) = batches(1 << 24)
    assert whole.num_rows == 2
    limit = whole.get_total_buffer_size() - 1
    sizes = [changes.get_total_buffer_size() for changes in batches(limit)]
    assert len(sizes) == 2 and max(sizes) <= limit


def test_a_channel_named_by_id_lost_before_its_first_hand_over_is_published_and_recovers(
    slack, slack_index
):
    """C002, named by ID and never published, becomes unreadable right after
    the read that follows its last thread. The run publishes what it read, and
    every later run of each kind succeeds."""
    slack.page_size = 100
    slack.channel("C002", "design")
    for identity in ("C001", "C002"):
        for _ in range(3):
            slack.post(identity, seconds=400)
    slack_index.mode = "sync"
    slack_index.scope = {"include": ["C001", "C002"]}
    slack_index.limits = replace(slack_index.limits, max_rows=2)
    infos = []

    def after_last_read(method, params):
        if method == "conversations.info" and params.get("channel") == "C002":
            infos.append(1)
            return len(infos) == 2
        return False

    slack.after(after_last_read, lambda: slack.channels.pop("C002"))
    slack_index.sync()
    assert any(":C002:" in key for key in slack_index.revisions)
    slack_index.sync()
    for kind in ("permissions", "members", "reconcile"):
        list(slack_index.run(kind))


@pytest.mark.parametrize("before", ["interrupted", "reordered", "both", "packed"])
def test_a_named_channel_without_documents_is_remembered_until_it_is_deleted(
    slack, slack_index, before, monkeypatch
):
    """The last run stopped after its first batch, `include` was reordered, or both."""
    slack.channel("C002", "empty")
    for _ in range(3):
        slack.post(seconds=3600)
    slack_index.scope = {"include": ["C001", "C002"]}
    slack_index.limits = replace(slack_index.limits, max_rows=1)
    if before == "packed":
        import zlib
        from functools import partial

        monkeypatch.setattr(zlib, "compress", partial(zlib.compress, level=0))
        slack.page_size = 100
        slack.channels["C001"]["name"] = "room-main"
        for n in range(298):
            slack.channel(f"C{n:031}", f"room-{n}")
        slack_index.scope["include"] = ["room-*", "C002"]
    if before != "interrupted":
        slack_index.sync()
        slack_index.scope["include"].reverse()
    if before != "reordered":
        start = slack_index.cursor
        for _ in range(2):
            slack.post(seconds=3600)
        first, *rest = slack_index.run(cursor=start)
        assert rest
        slack_index.apply(first)
    del slack.channels["C002"]
    slack_index.sync()
    if before == "packed":
        assert '"packed"' in slack_index.cursor
        # The deleted channel now has neither a cursor entry nor live roots.
        slack.post(seconds=3600)
        slack_index.sync()
        slack_index.scope["include"].append("C000")
        with pytest.raises(ApiError, match="slack_channel_gone"):
            slack_index.sync()
    assert len(slack_index.revisions) == len(slack.messages["C001"])


def test_a_channel_over_the_history_bound_is_read_window_by_window(slack, slack_index, monkeypatch):
    """Thirty windows an hour apart, then more messages than one history read
    may return: each due window is read alone and every poll succeeds."""
    from fyrr_connectors.slack import feeds

    slack.page_size = 100
    for _ in range(30):
        slack.post(seconds=3600)
    slack_index.sync()
    monkeypatch.setattr(feeds, "MAX_ENTRIES", 8)
    for advance in (15 * 60, 12 * 3600, 12 * 3600, 15 * 60):
        slack.clock += advance * 1_000_000
        slack_index.sync()
    assert len(slack_index.revisions) == 30


def test_a_message_deleted_while_windows_are_read_deletes_no_other_window(slack, slack_index):
    """Six windows 40 minutes apart, due after 12 hours, read two messages a
    page; the run's recent history covers the newest two. The newest window's
    message is deleted right after the first window read is answered: every
    window that did not change stays published."""
    stamps = [slack.post(text=f"Window {n}.", seconds=2400)["ts"] for n in range(6)]
    slack_index.sync()
    roots = sorted(slack_index.revisions)
    assert len(roots) == 6
    slack.clock += 12 * 3600 * 1_000_000
    first = []

    def first_window_read(method, params):
        if method == "conversations.history" and params["oldest"] == stamps[0]:
            first.append(1)
            return len(first) == 1
        return False

    slack.after(first_window_read, lambda: slack.remove("C001", stamps[5]))
    slack_index.sync()
    for key in roots[:5]:
        assert key in slack_index.revisions, key


def test_a_valid_history_entry_after_an_invalid_one_of_the_same_ts_counts(slack, slack_index):
    """History holds an entry the parser refuses, then a valid one with the
    same timestamp: the last one counts, as for a raw body."""
    body = slack.post(text="Valid.")
    slack.messages["C001"].insert(0, {**body, "text": "Invalid.", "reply_count": -1})
    changes = slack_index.sync()
    assert [section["text"] for change in changes.values() for section in change["sections"]] == [
        "Valid."
    ]


def test_a_message_that_reads_invalid_once_counts_in_the_next_run(slack, slack_index):
    """A message reads invalid in the run's first history range: the run fails, and the
    next one, which reads it valid, publishes it."""
    message = slack.post(text="Initially valid.")
    slack_index.sync()
    slack.clock += 900 * 1_000_000
    message.update(text="Invalid.", reply_count=-1)
    slack.after(
        lambda method, params: method == "conversations.history" and params["channel"] == "C001",
        lambda: message.update(text="Valid again.", reply_count=0),
    )
    with pytest.raises(ValueError, match="reply_count_invalid"):
        slack_index.sync()
    changes = slack_index.sync()
    assert [section["text"] for change in changes.values() for section in change["sections"]] == [
        "Valid again."
    ]


def test_the_listing_goes_by_the_history(slack, slack_index):
    """What a message is left for stays, and no thread is read for it. The listing leaves out
    what lost its messages, before the content sync does."""
    parents = [slack.post(text="Question.", bot=n > 2, seconds=60)["ts"] for n in range(6)]
    replies = [slack.post(text="Answer.", thread=parent)["ts"] for parent in parents]
    windows = [
        [slack.post(text=f"Message {n}.", seconds=400 if not n else 1) for n in range(3)]
        for _ in range(3)
    ]
    slack_index.sync()
    keys = sorted(slack_index.published, key=lambda key: key.split(":")[4])
    assert len(keys) == 9
    for message in (*windows[0], *windows[2][:2]):
        slack.remove("C001", message["ts"])
    for reply in (0, 3):  # The answer to a person, whose question stays, and to a bot.
        slack.remove("C001", replies[reply])
    for question in (1, 4):
        slack.remove("C001", replies[question])
        slack.remove("C001", parents[question])
    parent = next(item for item in slack.messages["C001"] if item["ts"] == parents[2])
    parent.update(subtype="tombstone", text="This message was deleted.")
    slack.requests.clear()
    left = [keys[n] for n in (0, 2, 5, 7, 8)]
    assert sorted(slack_index.listing(), key=lambda key: key.split(":")[4]) == left
    assert not [method for method, _ in slack.requests if method.endswith("replies")]
    slack.clock -= 24 * HOUR  # Behind every message.
    assert sorted(slack_index.listing(), key=lambda key: key.split(":")[4]) == left
    # Without a known end, a window's messages are not known.
    slack_index.revisions[keys[6]] = "a" * 64
    assert keys[6] in slack_index.listing()


def test_a_published_window_id_with_a_leading_zero_does_not_stop_the_listing(slack, slack_index):
    """A published window root whose stamp has a leading zero names the same
    window: the listing reads it by the key it was published under."""

    slack.page_size = 100
    oldest = slack.post()
    for _ in range(9):
        slack.post(seconds=400)
    slack_index.sync()
    key = root("T001", "C001", "window", timestamp(oldest["ts"]))
    alias = key.replace(":window:", ":window:0")
    slack_index.revisions[alias] = slack_index.revisions.pop(key)
    slack.remove("C001", oldest["ts"])
    assert slack_index.listing()


@pytest.mark.parametrize("count", [20, 45])
def test_a_window_across_the_recent_history_edge_is_read_whole(slack, slack_index, count):
    """Window A begins one or two hours before the last run's frontier, window B is newer.
    Older windows and threads come first in the rotation: the next run reads A from its
    start on, and no thread within A that it knows."""
    for n in range(6):
        parent = slack.post(text=f"Old question {n}.", seconds=2400)["ts"]
        slack.post(text=f"Old answer {n}.", thread=parent)
        slack.post(text=f"Old {n}.")
    early = [slack.post(text="Early 0.", seconds=2400)["ts"]]
    within = slack.post(text="Question.")["ts"]
    slack.post(text="Answer.", thread=within)
    early += [slack.post(text=f"Early {n}.", seconds=180)["ts"] for n in range(1, count)]
    slack.post(text="Late.", seconds=1200)
    slack_index.sync()
    window = root("T001", "C001", "window", timestamp(early[0]))
    before = bodies({window: slack_index.published[window]})
    assert all(f"Early {n}." in before for n in range(count))
    slack.edit("C001", early[-1], "Edited.")
    slack.requests.clear()
    assert list(slack_index.sync()) == [window]
    after = bodies({window: slack_index.published[window]})
    assert after == before.replace(f"Early {count - 1}.", "Edited.")
    assert within not in {params.get("ts") for _, params in slack.requests}
    # Without its first message, the window keeps its key, and the listing keeps it.
    slack.remove("C001", early[0])
    assert list(slack_index.sync()) == [window]
    assert slack_index.listing() >= set(slack_index.revisions)


def test_a_window_published_in_pieces_is_whole_again(slack, slack_index):
    """Of 33 channels, one has three conversations, and the cursor holds only the newest one.
    A quiet run changes nothing, and pieces of the older ones, from a former run, go."""
    for n in range(2, 34):
        slack.channel(f"C{n:03}", f"channel-{n}")
        slack.post(f"C{n:03}", "Quiet.")
    old = [slack.post(text=f"Old {n}.", seconds=180)["ts"] for n in range(30)]
    slack.clock += 9000 * 1_000_000
    first = [slack.post(text=f"First {n}.", seconds=180)["ts"] for n in range(30)]
    slack.post(text="Second.", seconds=600)
    slack_index.sync()
    whole = dict(slack_index.revisions)
    slack.clock += 900 * 1_000_000
    assert slack_index.sync() == {}
    for wait, talk in ((0, first), (TARGET, old)):
        piece = root("T001", "C001", "window", timestamp(talk[20]))
        slack_index.revisions[piece] = "a" * 64 + f":{timestamp(talk[-1])}"
        slack.clock += wait
        slack_index.sync()
        assert slack_index.revisions == whole
    # A revision without a last message time gives no bounds, and the window is read again.
    slack_index.revisions[root("T001", "C001", "window", timestamp(old[0]))] = "b" * 64
    slack.clock += TARGET
    slack_index.sync()
    assert slack_index.revisions == whole


def test_a_late_first_reply_to_an_unpublished_message_is_found(slack, slack_index):
    """Only a bot posts in the channel, and it is not read; a person replies hours later. No
    published window stands before the message. The time before it is read twice a day."""
    seen = slack.post(text="Alert.", bot=True)["ts"]
    slack.post(text="Seen.", thread=seen)
    late = slack.post(text="Alert.", bot=True)["ts"]
    slack_index.sync()
    slack.clock += 6 * 3600 * 1_000_000
    slack_index.sync()
    slack.post(text="Late.", thread=late)
    assert slack_index.sync() == {}
    slack.clock += 6 * 3600 * 1_000_000
    assert "Late." in bodies(slack_index.sync())
    slack.requests.clear()
    slack_index.sync()
    assert not [params for _, params in slack.requests if params.get("oldest") == "0.000000"]


HOUR = 3600 * 1_000_000


def reads(slack, slack_index):
    """The threads that a run reads."""
    slack.requests.clear()
    slack_index.sync()
    return {params["ts"] for method, params in slack.requests if method.endswith("replies")}


@pytest.mark.parametrize("place", ["behind a message", "alone", "before a message"])
def test_a_thread_is_read_when_it_shows_something_new(slack, slack_index, monkeypatch, place):
    """Four threads that make no document, three of bots and one below a file of a person, get
    nothing new, or a reply of a bot or of a person, wherever they are. Without the time of the
    last reply, all of them are read."""
    if place == "behind a message":
        slack.post(text="First.")
    parents = [slack.post(text="Alert.", bot=True, seconds=600)["ts"] for _ in range(3)]
    parents.append(slack.post(text="", subtype="file_share", seconds=600)["ts"])
    for parent in parents:
        slack.post(text="Done.", thread=parent, bot=True)
    if place == "before a message":
        slack.post(text="Last.", seconds=600)
    slack.clock += 2 * HOUR
    assert reads(slack, slack_index) == set(parents)
    slack.clock += HOUR // 4
    assert reads(slack, slack_index) == set()
    slack.post(text="Next.")
    assert reads(slack, slack_index) == set()
    slack.clock += 13 * HOUR
    assert reads(slack, slack_index) == set()
    slack.post(text="Again.", thread=parents[1], bot=True)
    slack.post(text="Seen.", thread=parents[2])
    slack.clock += 13 * HOUR
    assert reads(slack, slack_index) == set(parents[1:3])
    assert "Seen." in bodies(slack_index.published)
    answer = slack.handle

    def handle(method, params, token):
        status, body, headers = answer(method, params, token)
        for item in body.get("messages", ()):
            item.pop("latest_reply", None)
        return status, body, headers

    monkeypatch.setattr(slack, "handle", handle)
    slack.clock += 13 * HOUR
    assert reads(slack, slack_index) == set(parents)


def test_a_run_reads_the_newest_published_threads_again(slack, slack_index, monkeypatch):
    """An edited reply shows only in its thread. A run reads two threads of all channels again,
    beside those whose turn it is, and after 12 hours every one was read."""
    monkeypatch.setattr(connector, "AGAIN", 2)
    slack.channel("C002", "design")
    answers = {}
    for channel in ("C001", "C002"):
        slack.post(channel, "First.", seconds=2 * 3600)
        for _ in range(4):
            parent = slack.post(channel, "Question.", seconds=60)["ts"]
            answers[parent] = channel, slack.post(channel, "Answer.", thread=parent)["ts"]
    slack_index.sync()
    slack.clock += 2 * HOUR
    slack_index.sync()
    for channel, answer in answers.values():
        slack.edit(channel, answer, "Edited.")
    slack.clock += HOUR // 4
    turns = {sorted(answers)[1], sorted(answers)[5]}
    assert reads(slack, slack_index) == turns | set(sorted(answers)[-2:])
    slack.clock += 12 * HOUR
    slack_index.sync()
    assert bodies(slack_index.published).count("Edited.") == len(answers)
    # An edited parent shows, however many threads are newer.
    slack.edit("C001", min(answers), "Edited, too.")
    assert "Edited, too." in bodies(slack_index.sync())


@pytest.mark.parametrize("remove_sibling", [False, True])
def test_a_quarantined_thread_keeps_its_parent_in_the_current_window(
    slack, slack_index, remove_sibling
):
    sibling = slack.post(text="First.")["ts"]
    parent = slack.post(text="Question.")["ts"]
    window = next(iter(slack_index.sync()))
    if remove_sibling:
        other = slack.post(text="Answer.", thread=sibling)
    reply = slack.post(text="\0", thread=parent)
    slack_index.sync()
    assert "Question." in bodies(slack_index.published)
    if remove_sibling:
        slack.remove("C001", sibling)
        slack.remove("C001", other["ts"])
    slack_index.sync()
    expected = ["Question."] if remove_sibling else ["First.", "Question."]
    assert bodies(slack_index.published).split() == expected
    slack.edit("C001", reply["ts"], "Valid.")
    slack_index.sync()
    assert "Valid." in bodies(slack_index.published)
    slack_index.sync()
    assert bodies(slack_index.published).count("Question.") == 1
    assert (window in slack_index.published) != remove_sibling


@pytest.mark.parametrize("reason", ["refused", "edited", "oversized"])
def test_a_waiting_parent_does_not_quarantine_its_neighbors(slack, slack_index, reason):
    slack.post(text="Stays.")
    deleted = slack.post(text="Removed.")
    parent = slack.post(text="Question.")
    slack_index.sync()
    slack.post(text="Reply.", thread=parent["ts"])
    slack.remove("C001", deleted["ts"])
    slack.post(text="New.")
    if reason == "oversized":
        slack_index.limits = replace(slack_index.limits, document_max_bytes=12)
    else:
        if reason == "edited":
            slack.edit("C001", parent["ts"], "Edited.")
        slack_index.refused.add(parent["text"])
    changes = slack_index.sync()
    assert any(
        ":window:" in key and bodies({key: change}) == parent["text"]
        for key, change in changes.items()
    )
    visible = bodies(slack_index.published).split()
    assert "Stays." in visible and "New." in visible
    assert "Removed." not in visible


@pytest.mark.parametrize(
    "messages",
    [
        ("Question.", "Removed.", "Old."),
        ("Removed.", "Question.", "Old."),
        ("Question.", "Removed."),
    ],
)
@pytest.mark.parametrize("reason", ["refused", "oversized"])
def test_a_refused_parent_reusing_a_window_retires_its_old_messages(
    slack, slack_index, messages, reason
):
    stamps = {text: slack.post(text=text)["ts"] for text in messages}
    slack_index.sync()
    slack.remove("C001", stamps["Removed."])
    if "Old." in stamps:
        slack.edit("C001", stamps["Old."], "Updated.")
    parent = stamps["Question."]
    if reason == "oversized":
        slack_index.limits = replace(slack_index.limits, document_max_bytes=16 * 1024)
        slack.edit("C001", parent, "x" * 20_000)
    else:
        slack.edit("C001", parent, "Edited.")
        slack_index.refused.add("Edited.")
    slack.post(text="Reply.", thread=parent)
    slack_index.sync()
    assert bodies(slack_index.published) == ("Updated." if "Old." in stamps else "")


@pytest.mark.parametrize(
    ("messages", "batches_before_stop", "full"),
    [
        (("Before.", "Parent.", "Deleted."), 1, False),
        (("Healthy.", "Before.", "Parent.", "Deleted."), 1, True),
        (("Healthy.", "Deleted.", "Parent.", "Before."), 3, True),
    ],
)
def test_an_interrupted_split_replaces_a_window_with_a_parent_in_the_middle(
    slack, slack_index, messages, batches_before_stop, full
):
    slack_index.limits = replace(slack_index.limits, max_rows=1)
    stamps = {text: slack.post(text=text)["ts"] for text in messages}
    slack_index.sync()
    slack.edit("C001", stamps["Before."], "Refused.")
    slack_index.refused.add("Refused.")
    slack.remove("C001", stamps["Deleted."])
    slack.post(text="Reply.", thread=stamps["Parent."])
    expected = ["Parent.", "Reply."]
    if "Healthy." in stamps:
        slack.edit("C001", stamps["Healthy."], "Changed.")
        slack.post(text="Later.", seconds=1 if messages[-1] == "Before." else 600)
        expected += ["Changed.", "Later."]

    batches = slack_index.run(cursor=slack_index.cursor)
    for _ in range(batches_before_stop):
        slack_index.apply(next(batches))
    batches.close()
    if full:
        slack_index.cursor = None
    for _ in range(3):
        slack_index.sync()
    assert sorted(bodies(slack_index.published).split()) == sorted(expected)


@pytest.mark.parametrize("restart", ["older split", "checkpoint", "full", "refused reply"])
@pytest.mark.parametrize("days", [None, 7])
def test_an_interrupted_split_retries_each_message_independently(
    slack, slack_index, monkeypatch, restart, days
):
    slack_index.limits = replace(slack_index.limits, retention_days=days)
    slack_index.mode = "sync"
    slack.channels["C001"].update(is_private=True)
    older = slack.post(text="Old.")
    other = slack.post(text="Other.")
    slack.post(text="Healthy.", seconds=400)
    edited = slack.post(text="Before.")
    parent = slack.post(text="Parent.")
    slack_index.sync()
    if restart == "refused reply":
        slack.remove("C001", edited["ts"])
        slack_index.refused.add("Reply.")
    else:
        slack.edit("C001", edited["ts"], "Refused.")
        slack_index.refused.add("Refused.")
    slack.post(text="Reply.", thread=parent["ts"])
    slack.post(text="Later.", seconds=600)

    def interrupt():
        batches = slack_index.run(cursor=slack_index.cursor)
        slack_index.apply(next(batches))
        batches.close()

    interrupt()
    if restart == "full":
        slack_index.cursor = None
    elif restart in ("older split", "checkpoint"):
        slack.edit("C001", older["ts"], "Updated.")
        if restart == "older split":
            slack.post(text="Answer.", thread=other["ts"])
        else:
            monkeypatch.setattr(connector, "HAND_OVER", 0)
        interrupt()
    for _ in range(3):
        slack_index.sync()
        visible = bodies(slack_index.published).split()
        assert visible.count("Healthy.") == 1
        assert visible.count("Parent.") == 1 and "Later." in visible
        assert "Before." not in visible and "Refused." not in visible
        assert ("Reply." in visible) == (restart != "refused reply")


@pytest.mark.parametrize("channels", [1, 65])
@pytest.mark.parametrize("full_first", [False, True])
def test_an_edit_before_the_first_read_stays_in_the_conversation(
    slack, slack_index, channels, full_first
):
    for n in range(2, channels + 1):
        slack.channel(f"C{n:03}", f"room-{n}")
    earlier = slack.post(text="Earlier.")
    if full_first:
        slack.post(text="Reply.", thread=earlier["ts"])
    slack_index.sync()
    slack.post(text="First.", seconds=7200)
    middle = slack.post(text="Middel.")
    slack.edit("C001", middle["ts"], "Middle.")
    slack.post(text="Last.")

    if full_first:
        slack.post(text="Follow-up.", thread=earlier["ts"])
    for full in (full_first, False, True):
        if full:
            slack_index.cursor = None
        slack_index.sync()
        assert [bodies({key: doc}).split() for key, doc in slack_index.published.items()] == [
            ["Earlier.", "Reply.", "Follow-up."] if full_first else ["Earlier."],
            ["First.", "Middle.", "Last."],
        ]


@pytest.mark.parametrize(
    ("channels", "change", "full"),
    [
        (65, "edit", False),
        (1, "edit", True),
        (10, "append", False),
        (10, "gap", True),
        (10, "restart", True),
    ],
)
def test_a_split_keeps_a_refused_edit_apart_from_later_changes(
    slack, slack_index, channels, change, full
):
    for n in range(2, channels + 1):
        slack.channel(f"C{n:03}", f"room-{n}")
    slack_index.mode = "sync"
    slack.channels["C001"].update(is_private=True)
    messages = ["Healthy.", "Before.", "Parent."]
    if change != "edit":
        messages = ["Parent.", "Healthy.", "Before."]
    gap = change in ("gap", "restart")
    if gap:
        messages.insert(2, "Deleted.")
    stamps = {
        text: slack.post(text=text, seconds=190 if gap and i >= 2 else 1)["ts"]
        for i, text in enumerate(messages)
    }
    slack_index.sync()
    slack.edit("C001", stamps["Before."], "Refused.")
    slack_index.refused.add("Refused.")
    if gap:
        slack.remove("C001", stamps["Deleted."])
    reply = slack.post(text="Reply.", thread=stamps["Parent."])
    if change == "restart":
        # Stop just after the thread. Its parent will be absent when
        # the remaining messages inherit the original window ID.
        slack.edit("C001", stamps["Healthy."], "Changed.")
        slack_index.limits = replace(slack_index.limits, max_rows=1)
        batches = slack_index.run(cursor=slack_index.cursor)
        slack_index.apply(next(batches))
        batches.close()
    slack_index.sync()
    slack_index.sync()

    expected = ["Parent.", "Reply."]
    if gap:
        slack.remove("C001", reply["ts"])
        expected.remove("Reply.")
    if change != "edit":
        slack.post(text="New.")
        slack.post(text="Next.", seconds=200)
        expected += ["Changed." if change == "restart" else "Healthy.", "New.", "Next."]
    else:
        slack.edit("C001", stamps["Healthy."], "Updated.")
        expected.append("Updated.")
    if full:
        slack_index.cursor = None
    for _ in range(3):
        slack_index.sync()
        assert sorted(bodies(slack_index.published).split()) == sorted(expected)
        if change != "edit":
            assert any(
                bodies({key: doc}).split() == ["New.", "Next."]
                for key, doc in slack_index.published.items()
            )
        slack_index.cursor = None


@pytest.mark.parametrize("refuse_parent", [False, True])
def test_a_split_keeps_each_neighbor_and_revisits_the_refused_one(
    slack, slack_index, refuse_parent
):
    parent = slack.post(text="Question.")
    edited = slack.post(text="Old.")
    slack.post(text="Stays.")
    # Also exercise a split older than all the anchors saved in the cursor.
    for _ in range(10 if refuse_parent else 1):
        slack.post(text="Later.", seconds=400)
    slack_index.sync()
    slack.edit("C001", edited["ts"], "Refused.")
    slack_index.refused.add("Refused.")
    if refuse_parent:
        slack.edit("C001", parent["ts"], "Refused.")
        slack.clock += 12 * HOUR
        slack_index.sync()
    slack.post(text="Reply.", thread=parent["ts"])
    slack.clock += 12 * HOUR
    slack_index.sync()
    visible = bodies(slack_index.published)
    assert visible.count("Stays.") == 1 and "Old." not in visible
    slack.clock += 12 * HOUR
    slack_index.sync()
    slack.edit("C001", edited["ts"], "Fixed.")
    if refuse_parent:
        slack.edit("C001", parent["ts"], "Recovered.")
    for _ in range(2):
        slack.clock += 12 * HOUR
        slack_index.sync()
    visible = bodies(slack_index.published)
    assert visible.count("Stays.") == visible.count("Fixed.") == 1
    assert "Reply." in visible and "Old." not in visible


def test_a_thread_with_an_invalid_reply_is_read_until_it_is_valid(slack, slack_index):
    slack.post(text="First.")
    parent = slack.post(text="Question.")["ts"]
    reply = slack.post(text="\0", thread=parent)
    slack.post(text="Last.", seconds=2 * 3600)
    slack_index.sync()
    assert bodies(slack_index.published).split() == ["First.", "Last."]
    reply["text"] = "Valid."
    slack.clock += 12 * HOUR
    slack_index.sync()
    assert "Valid." in bodies(slack_index.published)


@pytest.mark.parametrize("place", ["behind a message", "between two", "before a message"])
@pytest.mark.parametrize(
    ("bots", "repliers", "found"),
    [
        pytest.param(False, ["U00B", "U001"], True, id="a person after a bot"),
        pytest.param(False, ["U00B", "B001"], False, id="bots"),
        pytest.param(False, [*(f"B00{n}" for n in range(6))], True, id="more than are named"),
        pytest.param(False, ["U00H"], True, id="somebody Slack hides"),
        pytest.param(True, ["B001"], True, id="bots that count"),
    ],
)
def test_an_edit_gives_a_thread_its_first_text(slack, slack_index, place, bots, repliers, found):
    """All replies to a bot's file are files without a text, until one gets some. The parent
    does not show the edit, only who replied, which is asked once in a run for each user."""
    slack.user("U00B", is_bot=True)
    slack.users["U00H"] = None
    slack_index.scope["bots"] = bots
    for _ in range({"behind a message": 12, "between two": 1, "before a message": 0}[place]):
        slack.post(text="First.", seconds=600)
    parents = [slack.post(text="", bot=True, seconds=60)["ts"] for _ in range(3)]
    for parent in parents:
        for user in repliers:
            reply = slack.post(text="", thread=parent, user=user, bot=user not in ("U001", "U00H"))
            if user.startswith("B"):
                reply.update(user="U001", bot_id=user)
    if place != "behind a message":
        slack.post(text="Last.", seconds=600)
    slack.clock += 2 * HOUR
    slack_index.sync()
    reply["text"] = "Edited."
    slack.clock += (12 if place == "before a message" else 2) * HOUR
    assert reads(slack, slack_index) == (set(parents) if found else set())
    asked = [params["user"] for method, params in slack.requests if method == "users.info"]
    assert asked.count("U00B") == ("U00B" in repliers) and len(asked) == len(set(asked))
    assert ("Edited." in bodies(slack_index.published)) == (bots or user.startswith("U"))
    if place == "before a message":  # They take no turn of a published thread.
        assert '"threads":0' in slack_index.cursor


def test_a_thread_is_handed_over_once_in_a_run(slack, slack_index):
    """The news read a thread of before the first window, whose reply is in the channel, too."""
    alert = slack.post(text="Alert.", bot=True)["ts"]
    slack.post(text="First.", seconds=8000)
    slack_index.sync()
    slack.post(text="Seen.", thread=alert, subtype="thread_broadcast", seconds=50_000)
    slack.requests.clear()
    slack_index.sync()
    assert [p["ts"] for method, p in slack.requests if method.endswith("replies")] == [alert]
    assert {p["oldest"] for _, p in slack.requests if "oldest" in p} >= {"0.000000"}


def test_a_channel_without_a_document_is_looked_through_in_every_run(slack, slack_index):
    """The first reply to an old alert is found at once, also beside the first message of
    a person, and so are all messages when the channel comes back after a listing that removed
    its documents."""
    alerts = [slack.post(text="Alert.", bot=True)["ts"] for _ in range(3)]
    slack_index.sync()
    slack.clock += 5 * HOUR
    slack.post(text="Done.", thread=alerts[1], bot=True)
    assert reads(slack, slack_index) == {alerts[1]}
    slack.clock += 2 * HOUR
    assert reads(slack, slack_index) == {alerts[1]}
    slack.clock += 2 * HOUR
    assert reads(slack, slack_index) == set()
    slack.post(text="First.")
    slack.post(text="Seen.", thread=alerts[0])
    assert reads(slack, slack_index) == {alerts[0]}
    assert len(slack_index.published) == 2
    channel = slack.channels.pop("C001")
    assert not slack_index.listing()
    slack_index.revisions.clear()
    slack_index.published.clear()
    slack.channels["C001"] = channel
    slack_index.sync()
    assert "Seen." in bodies(slack_index.published)


def test_many_threads_in_a_channel_without_a_document_take_turns(slack, slack_index, monkeypatch):
    """Two in a run of five, each with a file of a person: an edit of any is found."""
    monkeypatch.setattr(connector, "AGAIN", 2)
    alerts = [slack.post(text="Alert.", bot=True, seconds=60)["ts"] for _ in range(5)]
    files = [slack.post(text="", thread=alert) for alert in alerts]
    slack.clock += 2 * HOUR
    slack_index.sync()
    first, second, third, fourth, fifth = alerts
    for turn in ({first, second}, {third, fourth}, {fifth, first}):
        slack.clock += HOUR
        assert reads(slack, slack_index) == turn
    files[2]["text"] = "Seen."
    slack_index.sync()
    assert "Seen." in bodies(slack_index.published)


def test_late_replies_before_the_first_window_are_read_in_their_order(
    slack, slack_index, monkeypatch
):
    """Two threads in a run, of the channel that waited longest."""
    monkeypatch.setattr(connector, "AGAIN", 2)
    slack.channel("C002", "design")
    alerts = {
        channel: [slack.post(channel, "Alert.", bot=True, seconds=60)["ts"] for _ in range(5)]
        for channel in ("C001", "C002")
    }
    for channel in alerts:
        slack.post(channel, "Window.", seconds=9000)
    slack_index.sync()
    for channel, stamps in alerts.items():
        for stamp in reversed(stamps):
            slack.post(channel, "Seen.", thread=stamp, seconds=1200)
    found = []
    for _ in range(6):
        slack.clock += 12 * HOUR
        found.append(sorted(reads(slack, slack_index) - {*chain(*found)}))
    first, second = alerts["C001"], alerts["C002"]
    assert found == [first[3:], second[3:], first[1:3], first[:1], second[1:3], second[:1]]


@pytest.mark.parametrize(
    "reason", ["too long", "hidden by the plan", "an outage", "rate limit", "offline"]
)
def test_a_time_before_the_first_window_that_slack_does_not_list_is_skipped(
    slack, slack_index, monkeypatch, reason
):
    slack.page_size = 1
    alerts = [slack.post(text="Alert.", bot=True)["ts"] for _ in range(4)]
    slack.post(text="Window.", seconds=9000)
    slack_index.sync()
    for alert in alerts:
        slack.post(text="Seen.", thread=alert)
    slack.clock += 12 * HOUR
    answer, asked = slack.handle, []

    def handle(method, params, token):
        status, body, headers = answer(method, params, token)
        if params.get("oldest") == "0.000000":
            asked.append(params)
            if reason == "offline":
                raise OSError
            if reason == "rate limit":
                return 429, {}, {"Retry-After": "300"}
            body = {**body, "is_limited": reason == "hidden by the plan"}
            if reason == "an outage":
                body = {"ok": False, "error": "fatal_error"}
                if len(asked) == 1:
                    slack.channels["C001"].update(name="renamed")
        return status, body, headers

    monkeypatch.setattr(slack, "handle", handle)
    monkeypatch.setattr(connector, "EARLY", 2)
    slack.post(text="News.")
    if reason in ("rate limit", "offline"):
        code = "rate_wait_budget" if reason == "rate limit" else "transport_failure"
        with pytest.raises(ApiError, match=code):
            slack_index.sync()
        assert slack.requests[-1][0] == "conversations.history"
        assert "News." not in bodies(slack_index.published)
        return
    if reason == "an outage":
        with pytest.raises(ApiError, match="slack_failure"):
            slack_index.sync()
        assert "News." not in bodies(slack_index.published)
        with pytest.raises(ApiError, match="slack_failure"):
            slack_index.sync()
        assert "News." in bodies(slack_index.published)
        return
    found = 2 if reason == "too long" else 0
    assert bodies(slack_index.sync()).split() == ["News.", *["Seen."] * found]
    assert len(asked) == (2 if found else 1)
    asked.clear()
    slack_index.sync()
    assert not asked


def test_a_thread_read_in_the_rotation_is_handed_over_after_a_check(slack, slack_index):
    """Three of five threads are due. The channel is renamed after the last one was read, and
    after its first check."""
    parents = [slack.post(text="Question.", seconds=60)["ts"] for _ in range(5)]
    answers = [slack.post(text="Answer.", thread=parent)["ts"] for parent in parents]
    slack.clock += 2 * 3600 * 1_000_000
    slack_index.sync()
    slack.clock += 5 * 3600 * 1_000_000
    for answer in answers:
        slack.edit("C001", answer, "Edited.")
    slack_index.limits = replace(slack_index.limits, max_rows=1)

    def renamed():
        slack.after(
            lambda method, params: method == "conversations.info",
            lambda: slack.channels["C001"].update(name="renamed"),
        )

    slack.after(lambda method, params: params.get("ts") == parents[2], renamed)
    with pytest.raises(ValueError, match="slack_channel_changed_during_read"):
        slack_index.sync()
    assert "Answer." in bodies(slack_index.published)


@pytest.mark.parametrize("threads", [0, 3])
def test_a_channel_gone_at_its_check_hands_over_nothing(slack, slack_index, monkeypatch, threads):
    """Gone after the history was read, or among the threads that a run reads again and, as it
    takes so long, hands over one by one: after the first of them was read."""
    edited = slack.post(text="Before.")["ts"]
    parents = [slack.post(text="Question.", seconds=60)["ts"] for _ in range(threads)]
    answers = [slack.post(text="Answer.", thread=parent)["ts"] for parent in parents]
    slack_index.sync()
    slack.clock += 2 * HOUR
    slack_index.sync()
    before = dict(slack_index.revisions)
    steps = count()
    monkeypatch.setattr(connector.time, "monotonic", lambda: 3 ** next(steps))
    # The one between them has its turn in the rotation.
    for message in answers[::2] or [edited]:
        slack.edit("C001", message, "Edited.")

    def gone(last):
        slack.after(
            lambda method, params: method == "conversations." + last,
            lambda: slack.channels.pop("C001"),
        )

    if threads:
        slack.after(lambda method, params: params.get("ts") == parents[0], lambda: gone("info"))
    else:
        gone("history")
    assert slack_index.sync() == {}
    assert slack_index.revisions == before
