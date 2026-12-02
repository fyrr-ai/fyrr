"""Fixed windows/threads, authoritative scope, ack, listing and quarantine."""

import json
from dataclasses import replace
from pathlib import Path

import pytest
from slack_kit import Index

from fyrr_connectors import testkit
from fyrr_connectors.arrow import rows_to_json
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
    slack.remove("C001", reply["ts"])
    slack_index.sync()
    assert "Late reply." not in bodies(slack_index.published)


@pytest.mark.parametrize("subtype", ["me_message", "file_share"])
def test_slack_user_text_is_kept_without_dereferencing_files(slack, slack_index, subtype):
    slack.post(
        text="User prose.",
        subtype=subtype,
        files=[{"url_private": "https://files.invalid/private"}],
    )
    assert bodies(slack_index.sync()) == "User prose."


def test_slack_quarantine_keeps_last_good_and_recovers(slack, slack_index):
    message = slack.post(text="Good.")
    slack_index.sync()
    old = dict(slack_index.published)
    slack.edit("C001", message["ts"], "\0")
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
