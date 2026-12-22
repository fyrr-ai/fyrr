"""Boundary configuration, numeric timestamps, cursor size and rotation arithmetic."""

import json

import pytest

from fyrr_connectors.slack.config import Scope
from fyrr_connectors.slack.feeds import (
    ChannelCursor,
    Cursor,
    decode_seen,
    encode_seen,
    timestamp,
    wire,
)


@pytest.mark.parametrize("bad", [None, True, "1.0", "1.0000000", "bad", "-1.000000"])
def test_slack_timestamps_are_exact_integer_microseconds(bad):
    with pytest.raises(ValueError):
        timestamp(bad)
    assert wire(timestamp("1767225600.123456")) == "1767225600.123456"


@pytest.mark.parametrize("stamp,noted", [(0, 64), (10**18 - 501, 0)])
def test_slack_cursor_ledger_is_bounded_for_64_channels_over_a_lifetime(stamp, noted):
    """The note of opened channels gives way where the cursor has no room for it."""
    cursor = Cursor.decode(None, Scope.parse({"include": ["*"]}))
    for number in range(64):
        cursor.channels[f"C{number:031}"] = ChannelCursor(
            since=10**18 - 1,
            step=10**18 - 1,
            start=10**18 - 1,
            windows=10**18 - 1,
            threads=10**18 - 1,
            anchors=[[stamp + n, stamp + n + 1] for n in range(500)],
        )
    cursor.seen = encode_seen("T" * 32, set(cursor.channels))
    for _ in range(5):
        encoded = cursor.encode()
        assert len(encoded.encode()) <= 16384
        assert (
            sum(len(value["anchors"]) for value in json.loads(encoded)["channels"].values()) <= 64
        )
        cursor = Cursor.decode(encoded, Scope.parse({"include": ["*"]}))
        assert len(cursor.channels) == 64
        assert len(decode_seen(cursor.seen, "T" * 32)) == noted
        assert not decode_seen(cursor.seen, "T002")


@pytest.mark.parametrize("field", ["since", "windows", "threads", "step", "start"])
def test_slack_cursor_refuses_principals_in_numeric_state(field):
    scope = Scope.parse({"include": ["*"]})
    state = Cursor.decode(None, scope)
    state.channels["C001"] = ChannelCursor()
    body = json.loads(state.encode())
    body["channels"]["C001"][field] = "private@example.test"
    with pytest.raises(ValueError, match="cursor_invalid"):
        Cursor.decode(json.dumps(body), scope)


def test_slack_changing_workspace_resets_discovery_without_reusing_its_frontier():
    scope = Scope.parse({"include": ["*"]})
    state = Cursor.decode(None, scope, "T001")
    state.channels["C001"] = ChannelCursor(since=10)
    assert Cursor.decode(state.encode(), scope, "T002").channels == {}
