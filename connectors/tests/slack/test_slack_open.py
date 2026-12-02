"""Opening a sync: the published roots are decoded once, whatever the channels."""

from fyrr_connectors.slack import connector as slack_connector
from fyrr_connectors.slack.feeds import ChannelCursor

START = 1767225600_000000


def published(channels, per_channel):
    """`per_channel` roots in each channel, every sixteenth a thread; window
    revisions carry their newest message time, a stamp later than the window's."""
    revisions = {}
    for n in range(1, channels + 1):
        for k in range(per_channel):
            stamp = START + n * 10_000_000 + k * 1_000_000
            kind = "thread" if k % 16 == 15 else "window"
            suffix = f":{stamp + 5}" if kind == "window" else ""
            revisions[f"slack:T001:C{n:03}:{kind}:{stamp}"] = "a" * 64 + suffix
    revisions["slack:T999:C001:window:1"] = "b" * 64 + ":1"  # another workspace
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


def test_slack_open_decodes_each_root_once_and_seeds_from_the_newest_windows(
    slack, slack_index, monkeypatch
):
    for n in range(2, 10):  # C009 is in Slack and has no published root
        slack.channel(f"C{n:03}", f"chan{n}")
    slack_index.revisions = published(8, 32)
    connector, decodes = opened(slack_index, monkeypatch)
    assert decodes == len(slack_index.revisions)
    # Nine channels share 64 anchors: 7 each, the newest windows a channel has.
    windows = sorted(
        int(key.rsplit(":", 1)[1])
        for key in slack_index.revisions
        if key.startswith("slack:T001:C003:window:")
    )
    assert connector.state.channels["C003"].anchors == [
        [stamp, stamp + 5] for stamp in windows[-7:]
    ]
    assert "C009" not in connector.state.channels  # no live root, no frontier

    # A resumed cursor keeps a channel with live roots, and drops one that is only
    # in the cursor and one whose roots are gone from Slack.
    state = connector.state
    state.channels["C009"] = ChannelCursor(since=5)
    state.channels["C777"] = ChannelCursor(since=7)
    resumed, decodes = opened(slack_index, monkeypatch, state.encode())
    assert decodes == len(slack_index.revisions)
    assert sorted(resumed.state.channels) == [f"C{n:03}" for n in range(1, 9)]
    assert "C777" in resumed.known_ids and "C001" in resumed.known_ids
