"""Opening a sync: the published roots are decoded once, whatever the channels."""

import random

from fyrr_connectors.slack import connector as slack_connector
from fyrr_connectors.slack.feeds import ChannelCursor

START = 1767225600_000000


def published(channels, per_channel):
    """`per_channel` roots in each channel, every sixteenth a thread; window
    revisions carry their newest message time, a stamp later than the window's.
    C003 arrives newest first and C004 shuffled."""
    revisions = {}
    for n in range(1, channels + 1):
        stamps = [START + n * 10_000_000 + k * 1_000_000 for k in range(per_channel)]
        kinds = {stamp: "thread" if k % 16 == 15 else "window" for k, stamp in enumerate(stamps)}
        if n == 3:
            stamps.reverse()
        if n == 4:
            random.Random(4).shuffle(stamps)
        for stamp in stamps:
            suffix = f":{stamp + 5}" if kinds[stamp] == "window" else ""
            revisions[f"slack:T001:C{n:03}:{kinds[stamp]}:{stamp}"] = "a" * 64 + suffix
    # C010 has threads only; C777 has a root but is gone from Slack.
    revisions[f"slack:T001:C010:thread:{START}"] = "a" * 64
    revisions[f"slack:T001:C777:window:{START}"] = "a" * 64 + f":{START}"
    # C009 is in Slack with a root of another workspace only.
    revisions["slack:T999:C009:window:1"] = "b" * 64 + ":1"
    revisions["not-a-root"] = "c"
    return revisions


def opened(slack_index, monkeypatch, cursor=None):
    calls = []
    real = slack_connector.decode
    monkeypatch.setattr(
        slack_connector,
        "decode",
        lambda value, workspace: calls.append(value) or real(value, workspace),
    )
    connector = slack_index.connector()
    connector._open(cursor)
    monkeypatch.setattr(slack_connector, "decode", real)
    return connector, len(calls)


def test_slack_open_decodes_each_root_once_and_knows_every_window(slack, slack_index, monkeypatch):
    for n in range(2, 11):
        slack.channel(f"C{n:03}", f"chan{n}")
    slack_index.revisions = published(8, 32)
    connector, decodes = opened(slack_index, monkeypatch)
    assert decodes == len(slack_index.revisions)
    # Every published window is known, with its first and its last message time.
    windows = [START + 30_000_000 + k * 1_000_000 for k in range(32) if k % 16 != 15]
    assert connector.ledger["C003"] == {stamp: [stamp, stamp + 5] for stamp in windows}
    # A channel with threads only is live; one with another workspace's root is not.
    assert "C009" not in connector.known_ids
    assert "C009" not in connector.state.channels
    assert connector.gone == {"C777"}

    # A resumed cursor keeps the channels with live roots, threads only too, and
    # drops one that is only in the cursor and one gone from Slack. A window that is not
    # published is known from it, and the longer of two bounds holds.
    state = connector.state
    state.channels = {f"C{n:03}": ChannelCursor(since=5) for n in (*range(1, 9), 10)}
    state.channels["C003"].anchors = [[windows[0], windows[0] + 1], [windows[1], windows[1] + 9]]
    state.channels["C010"].anchors = [[1, 2]]
    state.channels["C009"] = ChannelCursor(since=5)
    state.channels["C777"] = ChannelCursor(since=7)
    resumed, decodes = opened(slack_index, monkeypatch, state.encode())
    assert decodes == len(slack_index.revisions)
    assert sorted(resumed.state.channels) == [f"C{n:03}" for n in (*range(1, 9), 10)]
    assert resumed.gone == {"C777"}
    ends = [resumed.ledger["C003"][stamp][1] for stamp in windows[:2]]
    assert ends == [windows[0] + 5, windows[1] + 9]
    assert resumed.ledger["C010"] == {1: [1, 2]}
    # A channel known only from the cursor is still looked up in Slack.
    assert "C009" in resumed.known_ids
