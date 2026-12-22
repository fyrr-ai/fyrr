"""Fixed windows/threads, authoritative scope, ack, listing and quarantine."""

import json
from dataclasses import replace
from pathlib import Path

import pytest
from slack_kit import Index

from fyrr_connectors import testkit
from fyrr_connectors.arrow import rows_to_json
from fyrr_connectors.connector import Limits
from fyrr_connectors.provider import provider_info
from fyrr_connectors.slack import Slack
from fyrr_connectors.slack.client import ApiError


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


def test_slack_ack_cursor_and_replay_use_pending_revisions(slack, slack_index):
    for _ in range(3):
        slack.post(text="Part.", seconds=400)
    slack_index.limits = replace(slack_index.limits, max_rows=1)
    stream = slack_index.run()
    first = next(stream)
    slack_index.apply(first)
    assert json.loads(first.cursor)["channels"] == {}
    stream.close()
    slack_index.sync()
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


def test_slack_64_selected_channel_limit_is_a_clear_configuration_error(slack, slack_index):
    for number in range(2, 66):
        slack.channel(f"C{number:03}", f"channel-{number}")
    with pytest.raises(ValueError, match="64_channels_use_several_sources"):
        slack_index.sync()


def test_slack_window_units_split_before_16_kib(slack, slack_index):
    for _ in range(3):
        slack.post(text="x" * 8000)
    assert len(slack_index.sync()) == 2
    assert all(
        sum(len(s["text"].encode()) for s in item["sections"]) <= 16384
        for item in slack_index.published.values()
    )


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


def test_a_channel_that_changes_after_its_last_thread_read_fails_the_listing(slack, slack_index):
    """C001 turns private right after the listing read its last thread, and is
    public again while C002 is read: only the read of C001 after its last
    thread sees the change, and the listing fails before anything is handed
    over."""
    slack.channel("C002", "design")
    parent = slack.post("C001", seconds=400)
    slack.post("C001", "Reply.", thread=parent["ts"])
    slack.post("C002", seconds=400)
    slack_index.sync()
    reads = []

    def after_last_thread(method, params):
        # A thread's second history read of its parent: its last read.
        if (
            method == "conversations.history"
            and params.get("channel") == "C001"
            and params["oldest"] == params["latest"]
        ):
            reads.append(1)
            return len(reads) == 2
        return False

    slack.after(after_last_thread, lambda: slack.channels["C001"].update(is_private=True))
    slack.after(
        lambda method, params: (
            method == "conversations.history" and params.get("channel") == "C002"
        ),
        lambda: slack.channels["C001"].update(is_private=False),
    )
    with pytest.raises(ValueError, match="changed_during"):
        next(slack_index.run("reconcile"))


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


@pytest.mark.parametrize("before", ["interrupted", "reordered", "both"])
def test_a_named_channel_without_documents_is_remembered_until_it_is_deleted(
    slack, slack_index, before
):
    """The last run stopped after its first batch, `include` was reordered, or both."""
    slack.channel("C002", "empty")
    for _ in range(3):
        slack.post(seconds=3600)
    slack_index.scope = {"include": ["C001", "C002"]}
    slack_index.limits = replace(slack_index.limits, max_rows=1)
    if before != "interrupted":
        slack_index.sync()
        slack_index.scope["include"].reverse()
    if before != "reordered":
        start = slack_index.cursor
        for _ in range(2):
            slack.post(seconds=3600)
        first, *rest = slack_index.run(cursor=start)
        assert rest
        # The old order, restored now, goes on from its own frontiers.
        assert start is None or first.cursor == start
        slack_index.apply(first)
    del slack.channels["C002"]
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


def test_a_message_invalid_in_one_history_range_and_valid_in_the_next_counts(slack, slack_index):
    """A message reads invalid in the run's first history range and valid in
    the next one, which covers it too: the valid entry counts."""
    message = slack.post(text="Initially valid.")
    slack_index.sync()
    slack.clock += 900 * 1_000_000
    message.update(text="Invalid.", reply_count=-1)
    slack.after(
        lambda method, params: method == "conversations.history" and params["channel"] == "C001",
        lambda: message.update(text="Valid again.", reply_count=0),
    )
    changes = slack_index.sync()
    assert [section["text"] for change in changes.values() for section in change["sections"]] == [
        "Valid again."
    ]


def test_a_published_window_id_with_a_leading_zero_does_not_stop_the_listing(slack, slack_index):
    """A published window root whose stamp has a leading zero names the same
    window: the listing reads it by the key it was published under."""
    from fyrr_connectors.slack.connector import root
    from fyrr_connectors.slack.feeds import timestamp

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


def test_a_window_across_the_recent_history_edge_is_rebuilt_from_its_anchor(slack, slack_index):
    """Window A spans the hour before the last run's frontier, window B is
    newer. Older windows come first in the rotation, so the next run reads
    A only from the recent history: from A's anchor, A keeps every message."""
    for n in range(6):
        slack.post(text=f"Old {n}.", seconds=2400)
    early = [slack.post(text="Early 0.", seconds=2400)["ts"]]
    early += [slack.post(text=f"Early {n}.", seconds=180)["ts"] for n in range(1, 20)]
    slack.post(text="Late 0.", seconds=1200)
    for n in range(1, 5):
        slack.post(text=f"Late {n}.", seconds=60)
    slack_index.sync()
    windows = sorted(key for key in slack_index.revisions if ":window:" in key)
    assert len(windows) == 8
    before = bodies({windows[6]: slack_index.published[windows[6]]})
    assert all(f"Early {n}." in before for n in range(20))
    slack.edit("C001", early[-1], "Early 19, edited.")
    slack_index.sync()
    after = bodies({windows[6]: slack_index.published[windows[6]]})
    assert all(f"Early {n}." in after for n in range(19)), after
    assert "Early 19, edited." in after


def crossing_edge(slack, early_gap=180, count=20):
    """Six old windows, window A across the coming edge, a newer window B:
    the stamps of the old windows' messages, of A's and of B's."""
    old = [slack.post(text=f"Old {n}.", seconds=2400)["ts"] for n in range(6)]
    early = [slack.post(text="Early 0.", seconds=2400)["ts"]]
    early += [slack.post(text=f"Early {n}.", seconds=early_gap)["ts"] for n in range(1, count)]
    late = [slack.post(text="Late 0.", seconds=1200)["ts"]]
    late += [slack.post(text=f"Late {n}.", seconds=60)["ts"] for n in range(1, 5)]
    return old, early, late


def test_a_failed_read_before_the_edge_delays_nothing_else(slack, slack_index, monkeypatch):
    """The read of A before the edge is refused with a wait over the budget:
    the run still deletes the old window it read in full and publishes B's
    edit, and A keeps what the run read."""
    old, early, late = crossing_edge(slack)
    slack_index.sync()
    old_window = next(k for k in slack_index.revisions if k.endswith(old[0].replace(".", "")))
    slack.remove("C001", old[0])
    slack.edit("C001", late[-1], "Late 4, edited.")
    original = slack.handle

    def refused(method, params, token):
        if method == "conversations.history" and params.get("oldest") == early[0]:
            slack.fail(method, status=429, headers={"Retry-After": "301"})
        return original(method, params, token)

    monkeypatch.setattr(slack, "handle", refused)
    slack_index.sync()
    assert old_window not in slack_index.revisions
    assert "Late 4, edited." in bodies(slack_index.published)


def test_a_window_that_began_over_an_hour_before_the_edge_is_read_as_before(slack, slack_index):
    """A spans more than an hour before the edge: the run reads nothing before
    the edge."""
    early = crossing_edge(slack, early_gap=290, count=30)[1]
    slack_index.sync()
    slack.edit("C001", early[-1], "Early 19, edited.")
    slack.requests.clear()
    slack_index.sync()
    starts = {params.get("oldest") for method, params in slack.requests if "history" in method}
    assert early[0] not in starts


def test_a_channel_gone_at_its_check_completes_no_window(slack, slack_index, monkeypatch):
    """The channel is gone when the run checks it after its reads: the run
    emits nothing of it, A keeps its revision, and no completion follows."""
    old, early, _late = crossing_edge(slack)
    slack_index.sync()
    window = next(k for k in slack_index.revisions if k.endswith(early[0].replace(".", "")))
    before = slack_index.revisions[window]
    slack.edit("C001", early[-1], "Early 19, edited.")
    original = slack.handle
    state = {"rotated": False}

    def gone(method, params, token):
        if method == "conversations.history" and params.get("oldest") == old[0]:
            state["rotated"] = True
        elif method == "conversations.info" and state["rotated"]:
            slack.channels.pop("C001", None)
        return original(method, params, token)

    monkeypatch.setattr(slack, "handle", gone)
    slack_index.sync()
    assert slack_index.revisions[window] == before


def test_a_failed_completion_keeps_main_order_in_one_row_batches(slack, slack_index, monkeypatch):
    """One change a batch, and the read of A before the edge refused on its
    fourth page: A, B's edit and the old window's delete come in main's order."""
    old, early, late = crossing_edge(slack)
    slack_index.sync()
    cursor = slack_index.cursor
    slack_index.limits = Limits(max_rows=1, max_bytes=1 << 20, document_max_bytes=1 << 16)
    slack.remove("C001", old[0])
    slack.edit("C001", early[-1], "Early 19, edited.")
    slack.edit("C001", late[-1], "Late 4, edited.")
    original = slack.handle

    def refused(method, params, token):
        if (
            method == "conversations.history"
            and params.get("oldest") == early[0]
            and params.get("cursor") == "6"
        ):
            slack.fail(method, status=429, headers={"Retry-After": "301"})
        return original(method, params, token)

    monkeypatch.setattr(slack, "handle", refused)
    order = [
        [(change["op"], change["root_id"].rsplit(":", 1)[1]) for change in rows_to_json(b.changes)]
        for b in slack_index.run(cursor=cursor)
    ]
    assert [c for batch in order for c in batch] == [
        ("upsert", early[0].replace(".", "")),
        ("upsert", late[0].replace(".", "")),
        ("delete", old[0].replace(".", "")),
    ]


def test_a_name_unreadable_for_the_completion_adds_nothing(slack, slack_index, monkeypatch):
    """A's first message is by an author nobody wrote after the edge, and
    reading their name fails in the next run: the run still deletes the old
    window and publishes B's edit."""
    slack.user("U009", profile={"display_name": "Early author"})
    old = [slack.post(text=f"Old {n}.", seconds=2400)["ts"] for n in range(6)]
    slack.post(text="Early 0.", seconds=2400, user="U009")
    for n in range(1, 20):
        slack.post(text=f"Early {n}.", seconds=180)
    slack.post(text="Late 0.", seconds=1200)
    late = slack.post(text="Late 1.", seconds=60)["ts"]
    slack_index.sync()
    slack.remove("C001", old[0])
    slack.edit("C001", late, "Late 1, edited.")
    original = slack.handle

    def refused(method, params, token):
        if method == "users.info" and params.get("user") == "U009":
            slack.fail(method, code="fatal_error")
        return original(method, params, token)

    monkeypatch.setattr(slack, "handle", refused)
    slack_index.sync()
    assert not any(key.endswith(old[0].replace(".", "")) for key in slack_index.revisions)
    assert "Late 1, edited." in bodies(slack_index.published)


def test_a_rate_limited_completion_waits_for_nothing(slack, slack_index, monkeypatch):
    """The read of A before the edge answers 429 with a two-minute wait: the
    run waits for nothing and ends with B's edit and the old window's delete."""
    old, early, late = crossing_edge(slack)
    slack_index.sync()
    slack.remove("C001", old[0])
    slack.edit("C001", late[-1], "Late 4, edited.")
    original = slack.handle

    def limited(method, params, token):
        if method == "conversations.history" and params.get("oldest") == early[0]:
            slack.fail(method, status=429, headers={"Retry-After": "120"})
        return original(method, params, token)

    monkeypatch.setattr(slack, "handle", limited)
    slack_index.sync()
    assert slack.sleeps == []
    assert not any(key.endswith(old[0].replace(".", "")) for key in slack_index.revisions)
    assert "Late 4, edited." in bodies(slack_index.published)


def test_a_quiet_run_emits_nothing_for_a_completed_window(slack, slack_index):
    """A is completed once; a later run that finds it unchanged takes back the
    run's own change of it and emits nothing for it."""
    early = crossing_edge(slack)[1]
    slack_index.sync()
    slack.edit("C001", early[-1], "Early 19, edited.")
    assert any(key.endswith(early[0].replace(".", "")) for key in slack_index.sync())
    assert not any(key.endswith(early[0].replace(".", "")) for key in slack_index.sync())


def test_a_completion_that_cannot_connect_waits_for_nothing(slack, slack_index, monkeypatch):
    """The read of A before the edge cannot connect: no retry, no wait, and the
    run ends with B's edit and the old window's delete."""
    import requests

    old, early, late = crossing_edge(slack)
    slack_index.sync()
    slack.remove("C001", old[0])
    slack.edit("C001", late[-1], "Late 4, edited.")
    original = slack.handle
    refused = []

    def unreachable(method, params, token):
        if method == "conversations.history" and params.get("oldest") == early[0]:
            refused.append(params)
            raise requests.ConnectionError("synthetic connection failure")
        return original(method, params, token)

    monkeypatch.setattr(slack, "handle", unreachable)
    slack_index.sync()
    assert len(refused) == 1 and slack.sleeps == []
    assert not any(key.endswith(old[0].replace(".", "")) for key in slack_index.revisions)
    assert "Late 4, edited." in bodies(slack_index.published)


def test_after_a_failed_completion_no_other_is_tried(slack, slack_index, monkeypatch):
    """Two channels, each with a window across the edge: the first completion
    cannot connect, and the second is not tried in that run."""
    import requests

    slack.channel("C002", "second")

    def both(text, seconds):
        ts = slack.post("C001", text, seconds=seconds)["ts"]
        slack.post("C002", text, ts=ts)
        return ts

    for n in range(6):
        both(f"Old {n}.", 2400)
    first = both("Early 0.", 2400)
    for n in range(1, 20):
        both(f"Early {n}.", 180)
    both("Late 0.", 1200)
    for n in range(1, 5):
        both(f"Late {n}.", 60)
    slack_index.sync()
    original = slack.handle
    tried = []

    def unreachable(method, params, token):
        if method == "conversations.history" and params.get("oldest") == first:
            tried.append(params["channel"])
            raise requests.ConnectionError("synthetic connection failure")
        return original(method, params, token)

    monkeypatch.setattr(slack, "handle", unreachable)
    slack_index.sync()
    assert len(tried) == 1 and slack.sleeps == []
