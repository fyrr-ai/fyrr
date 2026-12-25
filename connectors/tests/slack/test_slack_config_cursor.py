"""Boundary configuration, numeric timestamps, cursor size and rotation arithmetic."""

import json
from dataclasses import replace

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

NOW = 1767225600_000_000
DAY = 24 * 3600 * 1_000_000


@pytest.mark.parametrize("bad", [None, True, "1.0", "1.0000000", "bad", "-1.000000"])
def test_slack_timestamps_are_exact_integer_microseconds(bad):
    with pytest.raises(ValueError):
        timestamp(bad)
    assert wire(timestamp("1767225600.123456")) == "1767225600.123456"


@pytest.mark.parametrize(
    ("digits", "keys", "anchors", "noted"),
    [
        pytest.param(11, {}, 64, 64, id="between two runs"),
        # A clock has 16 digits, a message time of Slack at most 18.
        pytest.param(
            11, {"threads": 10**18 - 1, "look": [NOW, NOW], "empty": True}, 0, 0, id="every key"
        ),
        pytest.param(22, {}, 0, 64, id="long identities"),
        pytest.param(32, {"look": [NOW]}, 0, 0, id="longer ones"),
    ],
)
def test_slack_cursor_ledger_is_bounded_for_64_channels_over_a_lifetime(
    digits, keys, anchors, noted
):
    """The anchors give way where the cursor has no room for them, then the note of opened
    channels. What is left always fits."""
    scope = Scope.parse({"include": ["*"]})
    cursor = Cursor.decode(None, scope)
    place = {name: NOW for name in ("since", "step", "start", "windows", "threads")}
    for number in range(64):
        cursor.channels[f"C{number:0{digits - 1}}"] = ChannelCursor(
            **{**place, "sweeps": [NOW, NOW], **keys},
            anchors=[[NOW + n, NOW + n + 1] for n in range(500)],
        )
    channels = {key: replace(value, anchors=[]) for key, value in cursor.channels.items()}
    cursor.seen = encode_seen("T0123456789", set(cursor.channels))
    for _ in range(5):
        encoded = cursor.encode()
        assert len(encoded.encode()) <= 16384
        cursor = Cursor.decode(encoded, scope)
        held = [value.anchors for value in cursor.channels.values()]
        assert sum(map(len, held)) == anchors
        assert all(pairs == [[NOW + 499, NOW + 500]] for pairs in held if pairs)
        assert {
            key: replace(value, anchors=[]) for key, value in cursor.channels.items()
        } == channels
        assert len(decode_seen(cursor.seen, "T0123456789")) == noted
        assert not decode_seen(cursor.seen, "T002")


@pytest.mark.parametrize(
    "field",
    ["since", "windows", "threads", "step", "start", "anchors", "look", "sweeps", "empty", "other"],
)
def test_slack_cursor_refuses_principals_in_numeric_state(field):
    scope = Scope.parse({"include": ["*"]})
    state = Cursor.decode(None, scope)
    state.channels["C001"] = ChannelCursor(sweeps=[0, 0])
    body = json.loads(state.encode())
    former = {"since", "windows", "threads", "step", "start"}
    assert body["channels"]["C001"].keys() == {*former, "sweeps"}
    assert Cursor.decode(json.dumps(body), scope).channels == state.channels
    for value in ("private@example.test", *([[0]] if field == "sweeps" else ())):
        body["channels"]["C001"][field] = value
        with pytest.raises(ValueError, match="cursor_invalid"):
            Cursor.decode(json.dumps(body), scope)


def test_slack_changing_workspace_resets_discovery_without_reusing_its_frontier():
    scope = Scope.parse({"include": ["*"]})
    state = Cursor.decode(None, scope, "T001")
    state.channels["C001"] = ChannelCursor(since=10)
    assert Cursor.decode(state.encode(), scope, "T002").channels == {}


@pytest.mark.parametrize("change", ["include", "exclude", "channel_types", "include_shared"])
def test_a_scope_change_keeps_the_cursor_of_every_channel(change):
    """Which channels are read changes no document. A cursor marked with the whole scope,
    as before, is read while that scope is unchanged."""
    before = {"include": ["C001"]}
    scope = Scope.parse(before)
    after = {
        "include": ["C001", "C002"],
        "exclude": ["old-*"],
        "channel_types": ["public_channel"],
        "include_shared": True,
    }[change]
    state = Cursor.decode(None, scope, "T001")
    state.channels["C001"] = ChannelCursor(since=10, sweeps=[0, 0])
    changed = Scope.parse({**before, change: after})
    assert Cursor.decode(state.encode(), changed, "T001").channels == state.channels
    bots = Scope.parse({**before, "bots": True})
    assert Cursor.decode(state.encode(), bots, "T001").channels == {}

    state.scope = "0dc65e6524ded0af63d8f21e93d7bc69e847cdaa4211e07cd5f6d2f40a4f9fc3"
    former = state.encode()
    assert Cursor.decode(former, scope, "T001").channels == state.channels
    assert Cursor.decode(former, changed, "T001").channels == {}


@pytest.mark.parametrize(("step", "since"), [(0, NOW), (1, 0), (NOW + 1, NOW + 1 - DAY)])
def test_a_cursor_of_an_older_version_says_when_all_was_looked_through(step, since):
    """By its first read, or, once windows were read in turn, a day before the last turn."""
    scope = Scope.parse({"include": ["*"]})
    state = Cursor.decode(None, scope)
    state.channels["C001"] = ChannelCursor(since=NOW, step=step, start=NOW, anchors=[[1, 2]])
    place = Cursor.decode(state.encode(), scope).channels["C001"]
    assert (place.sweeps, place.start) == ([since, since], since)


@pytest.mark.parametrize("width", [11, 32])
def test_300_independent_channel_frontiers_fit_even_without_compression(width):
    import random
    import string

    randomizer = random.Random(300)
    scope = Scope.parse({"include": ["*"]})
    cursor = Cursor.decode(None, scope, "T001")
    for n in range(300):
        key = "CG"[n % 2] + "".join(
            randomizer.choices(string.ascii_uppercase + string.digits, k=width - 1)
        )
        times = sorted(randomizer.randrange(10**18) for _ in range(11))
        if width == 11:
            for i in (0, 5, 6, 9):
                times[i] = NOW + i * DAY + randomizer.randrange(86400) * 1_000_000
        cursor.channels[key] = ChannelCursor(
            since=times[10],
            windows=times[3],
            threads=times[4],
            start=times[0],
            step=times[9] if n % 2 else 0,
            initial=n % 6 in (0, 2),
            anchors=[times[1:3]],
            sweeps=times[5:7],
            look=times[7:9],
            empty=bool(n % 2),
        )
    cursor.early = cursor.after = key
    encoded = cursor.encode()
    assert len(encoded.encode()) <= 16384
    resumed = Cursor.decode(encoded, scope, "T001")
    assert encoded.startswith("U100:")
    assert resumed.after == resumed.early == key
    assert resumed.channels.keys() == cursor.channels.keys()
    for key, old in cursor.channels.items():
        new = resumed.channels[key]
        assert new.initial == old.initial
        assert (new.since, new.windows, new.threads, new.empty) == (
            old.since,
            old.windows,
            old.threads,
            old.empty,
        )
        assert (0 < new.step <= old.step) if old.step else new.step == 0
        assert 0 < new.start <= old.start
        assert 0 < new.sweeps[0] <= old.sweeps[0]
        if width == 11:
            assert (new.step, new.start, new.sweeps) == (old.step, old.start, old.sweeps)
    with pytest.raises(ValueError, match="slack_cursor_invalid"):
        Cursor.decode(encoded[:-10], scope, "T001")
    # Even all 63 IDs beside a glob must fit when none has a live entry.
    ids = {f"C{n:031}" for n in range(63)}
    scope = Scope.parse({"include": ["room-*", *sorted(ids)]})
    cursor.seen = encode_seen("T001", ids)
    encoded = cursor.encode()
    assert len(encoded.encode()) <= 16384
    assert Cursor.decode(encoded, scope, "T001").seen == cursor.seen
    assert not Cursor.decode(encoded, scope, "T002").seen
