"""Channel identity and bounded numeric cursor state; no principals or payloads."""

import base64
import hashlib
import json
import re
import struct
import zlib
from dataclasses import asdict, dataclass, field, replace

from .._http import MAX_ENTRIES
from ..validate import MAX_CURSOR_BYTES
from .client import ApiError

PER_CHANNEL_ANCHORS = 8
SMALL_SCOPE = 64
MAX_CHANNELS = 300
WINDOW_GAP_SECONDS = 300
TARGET = 12 * 3600 * 1_000_000


def timestamp(value):
    if not isinstance(value, str) or not re.fullmatch(r"[0-9]{1,12}\.[0-9]{6}", value):
        raise ValueError("slack_timestamp_invalid")
    seconds, micros = value.split(".")
    return int(seconds) * 1_000_000 + int(micros)


def wire(value):
    return f"{value // 1_000_000}.{value % 1_000_000:06}"


def channel_id(value):
    if not isinstance(value, str) or not re.fullmatch(r"[CG][A-Z0-9]{2,31}", value):
        raise ValueError("slack_channel_identity_invalid")
    return value


@dataclass(frozen=True)
class Channel:
    id: str
    name: str
    private: bool
    shared: bool
    archived: bool

    @classmethod
    def parse(cls, body):
        identity = channel_id(body.get("id"))
        name = body.get("name")
        flags = [
            body.get(key)
            for key in ("is_private", "is_archived", "is_shared", "is_ext_shared", "is_org_shared")
        ]
        if (
            not isinstance(name, str)
            or not name
            or len(name.encode()) > 128
            or any(not isinstance(flag, bool) for flag in flags)
        ):
            raise ValueError("slack_channel_invalid")
        if body.get("is_im") or body.get("is_mpim"):
            raise ValueError("slack_dm_unsupported")
        return cls(identity, name, flags[0], any(flags[2:]), flags[1])

    @classmethod
    def read(cls, client, identity):
        body = client.get("conversations.info", channel=identity).get("channel")
        if not isinstance(body, dict) or body.get("id") != identity:
            raise ValueError("slack_channel_parent_invalid")
        return cls.parse(body)


def _named(scope):
    return {
        value
        for value in scope.include
        if re.fullmatch(r"[CG][A-Z0-9]{2,31}", value)
        and value not in scope.exclude
        and "*" not in scope.exclude
    }


def catalog(client, scope, known_ids, seen):
    """The channels in scope, those that left it, and the names of all public ones. `seen`
    holds the channels named by ID that earlier runs opened, and gets those this one opens.
    Slack answers alike for a deleted channel and for one the token never could open: only
    the first is skipped."""
    listed = {}
    for entries in client.pages(
        "conversations.list",
        "channels",
        types=",".join(scope.channel_types),
        exclude_archived="false",
    ):
        for body in entries:
            item = Channel.parse(body)
            listed[item.id] = item
    candidates = {key for key, value in listed.items() if scope.matches(value)} | set(known_ids)
    named = _named(scope)
    candidates |= named
    seen &= named
    found, gone = {}, set()
    for identity in sorted(candidates):
        try:
            # The list can be older than the channel itself.
            item = listed[identity] = Channel.read(client, identity)
        except ApiError as error:
            known = error.gone and identity in known_ids
            if not known and not (error.unknown and identity in seen):
                raise
            item = None
            listed.pop(identity, None)
            gone.add(identity)
        if identity in named:
            seen.add(identity)
        if item and scope.matches(item):
            found[identity] = item
    if len(found) > MAX_CHANNELS:
        raise ValueError("slack_scope_exceeds_300_channels_use_several_sources")
    return found, gone, {key: item.name for key, item in listed.items() if not item.private}


def encode_seen(workspace, seen):
    return ":".join([workspace, *sorted(seen)]) if seen else ""


def decode_seen(text, workspace):
    """The channels `encode_seen` wrote for this workspace."""
    owner, *seen = text.split(":")
    return set(seen) if owner == workspace else set()


def _seen_tag(note):
    """Eight bytes for the workspace and the sorted IDs it opened."""
    return hashlib.sha256(note.encode()).digest()[:8]


@dataclass
class ChannelCursor:
    since: int = 0
    #: The time in the channel up to which the present sweep has read, or 0 for its beginning.
    windows: int = 0
    threads: int = 0
    step: int = 0
    #: Changes until then in what is before the first published window are found. Never after
    #: the beginning of the present sweep.
    start: int = 0
    anchors: list[list[int]] = field(default_factory=list)
    #: From when on the next news look for changes in threads, if not from `since`. If they go
    #: on with those of a run that was stopped, also when the first such run began.
    look: list[int] = field(default_factory=list)
    #: When the sweep before the present one began, and when the present one did. All of the
    #: channel was looked through since the former: by that sweep, or by the news behind its end.
    sweeps: list[int] = field(default_factory=list)
    #: No document handed over can still be within retention, or none was handed over.
    empty: bool = False
    #: The first history read has started and has yet to finish.
    initial: bool = False
    #: Already finished this rotation, even if another channel times out.
    rotated: bool = False
    #: Next thread in the bounded check before the first window.
    early_offset: int = 0

    def until(self, clock):
        """The same with no time of a run after `clock`, as Slack's can be behind that of the last
        run. The anchors and the rotation markers are left unchanged."""
        return replace(
            self,
            since=min(self.since, clock),
            step=min(self.step, clock),
            start=min(self.start, clock),
            look=[min(item, clock) for item in self.look],
            sweeps=[min(item, clock) for item in self.sweeps],
        )


@dataclass
class Cursor:
    scope: str
    channels: dict[str, ChannelCursor] = field(default_factory=dict)
    #: `encode_seen`.
    seen: str = ""
    #: Resume after this channel even if its first read is still in progress.
    after: str = ""
    #: Last nonempty channel checked before its earliest published window.
    early: str = ""
    #: The last checkpoint used one lower bound for all early checks.
    shared_clocks: bool = False

    @classmethod
    def decode(cls, text, scope, workspace=""):
        # What a channel's documents depend on beside the channel. Cursors were once
        # marked with the whole scope.
        legacy = asdict(scope)
        del legacy["include_attachments"]
        fingerprint, former = (
            hashlib.sha256(
                json.dumps([part, WINDOW_GAP_SECONDS, workspace], sort_keys=True).encode()
            ).hexdigest()
            for part in (scope.bots, legacy)
        )
        result = cls(fingerprint)
        if text is None:
            return result
        try:
            if len(text.encode()) > MAX_CURSOR_BYTES:
                raise ValueError
            large = text.startswith("U")
            if large:
                count, text = text[1:].split(":", 1)
                if not re.fullmatch("[0-9]{1,3}", count) or int(count) > MAX_CHANNELS:
                    raise ValueError
                if text.startswith("S"):
                    tag, text = text[1:].split(":", 1)
                    digest = base64.b85decode(tag)
                    if len(digest) != 8:
                        raise ValueError
                    note = encode_seen(workspace, _named(scope))
                    if digest == _seen_tag(note):
                        result.seen = note
            if text.startswith("Z"):
                stream = zlib.decompressobj()
                raw = stream.decompress(base64.b85decode(text[1:]), 256 * 1024)
                if not stream.eof or stream.unused_data:
                    raise ValueError
                text = raw.decode("ascii")
            body = json.loads(text)
            after = body.pop("after", "")
            early = body.pop("early", "")
            for marker in (after, early):
                if marker != "":
                    channel_id(marker)
            if "packed" in body:
                if "channels" in body:
                    raise ValueError
                body["channels"], result.shared_clocks = _unpack(body.pop("packed"))
            if (
                set(body) | {"seen"} != {"v", "scope", "channels", "seen"}
                or not isinstance(body.get("seen", ""), str)
                or body["v"] != 1
                or not isinstance(body["channels"], dict)
                or len(body["channels"]) > MAX_CHANNELS
            ):
                raise ValueError
            result.seen = body.get("seen", result.seen)
            if body["scope"] not in (fingerprint, former):
                return result
            result.after, result.early = after, early
            count = 0
            for identity, value in body["channels"].items():
                channel_id(identity)
                for key in ("since", "windows", "threads", "step", "start"):
                    if (
                        not isinstance(value[key], int)
                        or isinstance(value[key], bool)
                        or not 0 <= value[key] < 10**18
                    ):
                        raise ValueError
                if any(
                    type(value.get(k, False)) is not bool for k in ("empty", "initial", "rotated")
                ):
                    raise ValueError
                offset = value.get("early_offset", 0)
                if type(offset) is not int or not 0 <= offset < 1_000_000:
                    raise ValueError
                anchors = value.get("anchors", [])
                if not isinstance(anchors, list) or len(anchors) > PER_CHANNEL_ANCHORS:
                    raise ValueError
                for times, sizes in (
                    *((pair, (2,)) for pair in anchors),
                    (value.get("look", []), (0, 1, 2)),
                    (value.get("sweeps", []), (0, 2)),
                ):
                    if (
                        not isinstance(times, list)
                        or len(times) not in sizes
                        or any(
                            not isinstance(n, int) or isinstance(n, bool) or not 0 <= n < 10**18
                            for n in times
                        )
                        or times != sorted(times)
                    ):
                        raise ValueError
                count += len(anchors)
                if count > max(SMALL_SCOPE, len(body["channels"])):
                    raise ValueError
                place = ChannelCursor(**value)
                # The v0.2.1 format records a first read with a zero lower
                # bound. Later reads start at the previous run's clock.
                if not large and len(place.look) == 2:
                    place.initial = not place.step and not place.look[0]
                if not place.sweeps:
                    # An older version: each window had a turn within `TARGET` before the last
                    # rotation, or, while the news began within it, within twice that.
                    since = max(0, place.step - 2 * TARGET) if place.step else place.start
                    place.sweeps, place.start = [since, since], min(place.start, since)
                result.channels[identity] = place
            return result
        except (ValueError, KeyError, TypeError, AttributeError, RecursionError, zlib.error):
            raise ValueError("slack_cursor_invalid") from None

    def encode(self, total=0):
        if len(self.channels) > MAX_CHANNELS:
            raise ValueError("slack_scope_exceeds_300_channels_use_several_sources")
        if max(total, len(self.channels)) <= SMALL_SCOPE and not self.after:
            most = min(PER_CHANNEL_ANCHORS, SMALL_SCOPE // max(1, len(self.channels)))
            for seen in (self.seen, ""):
                for allocation in range(most, -1, -1):
                    if (
                        len(result := self._encoded(allocation, seen, small=True))
                        <= MAX_CURSOR_BYTES
                    ):
                        return result
        # Only the count is visible to writer status. Include interrupted first reads.
        unread = max(total, len(self.channels)) - sum(
            not place.initial for place in self.channels.values()
        )
        prefix = f"U{unread}:"
        # Reserve the newest window for every channel. Clocks and keys repeat, but
        # the bound must hold even when none of the identifiers or times compress.
        for seen in dict.fromkeys((self.seen, "")):
            raw = self._encoded(1, seen).encode()
            result = prefix + "Z" + base64.b85encode(zlib.compress(raw)).decode()
            if len(result) <= MAX_CURSOR_BYTES:
                return result
            if seen:
                # The full list did not fit. Both fallbacks have room for a
                # 12-byte tag, restored only for the same workspace and IDs.
                prefix += "S" + base64.b85encode(_seen_tag(seen)).decode() + ":"
        body = {"v": 1, "scope": self.scope, "after": self.after, "packed": _pack(self.channels)}
        body["early"] = self.early
        result = prefix + json.dumps(body, separators=(",", ":"))
        if len(result) > MAX_CURSOR_BYTES:
            raise ValueError("slack_cursor_limit")
        return result

    def _encoded(self, allocation, seen, *, small=False):
        """The state with as many anchors for each channel, in ASCII."""
        channels = {}
        for key, value in self.channels.items():
            part = asdict(value)
            if small:
                del part["initial"]  # Keep the small-source format.
            part["anchors"] = part["anchors"][-allocation:] if allocation else []
            channels[key] = {
                name: held
                for name, held in part.items()
                if held
                or name
                not in ("anchors", "look", "sweeps", "empty", "initial", "rotated", "early_offset")
            }
        body = {"v": 1, "scope": self.scope, "channels": channels}
        if self.early:
            body["early"] = self.early
        if self.after:
            body["after"] = self.after
        if seen:
            body["seen"] = seen
        return json.dumps(body, sort_keys=True, separators=(",", ":"))


# Worst case: 300 * 43 bytes in base85 take 16,125 bytes. A base36 ID
# (C/G as 1/2 to preserve leading zeroes), three 18-digit markers and
# six combinations of empty and look length fit: 3 * 36**31 * 10**54 * 6 < 256**43.
# Grouping by progress preserves a separate step for the channels that have
# finished this rotation. Of those with no step, first reads come first.
_CLOCKS = struct.Struct(">5QHHH?")


def _pack(channels):
    places = channels.values()
    short = all(len(key) <= 11 for key in channels)
    steps = [
        min((p.step for p in places if p.step and p.rotated == done), default=0)
        for done in (False, True)
    ]
    starts = [
        min(p.start for p in places),
        *(min(p.sweeps[i] if p.sweeps else 0 for p in places) for i in range(2)),
    ]
    raw = bytearray(
        _CLOCKS.pack(
            *steps,
            *starts,
            sum(p.initial for p in places),
            sum(not p.step for p in places),
            sum(not p.rotated for p in places),
            short,
        )
    )
    for key, place in sorted(
        channels.items(),
        key=lambda item: (item[1].rotated, bool(item[1].step), not item[1].initial, item[0]),
    ):
        n = int(("1" if key[0] == "C" else "2") + key[1:], 36)
        # A completed read ends at Slack's Date header (whole seconds).
        # Use the six free digits for the early check. A partial read needs
        # the full message timestamp to resume inside a window.
        since = place.since
        if len(place.look) != 2:
            since = since // 1_000_000 * 1_000_000 + place.early_offset
        for stamp in (since, place.windows, place.threads):
            n = n * 10**18 + stamp
        raw.extend((n * 6 + len(place.look) * 2 + place.empty).to_bytes(30 if short else 43, "big"))
        if short:
            # 11-character IDs leave room for four 24-bit offsets, in seconds.
            # Rounding down or saturating can only make a check due earlier.
            clocks = [place.step, place.start, *(place.sweeps or [0, 0])]
            for stamp, base in zip(clocks, [steps[place.rotated], *starts], strict=True):
                seconds = max(0, (stamp - base) // 1_000_000)
                raw.extend(min(seconds, 0xFFFFFF).to_bytes(3, "big"))
    return base64.b85encode(raw).decode()


def _unpack(text):
    raw = base64.b85decode(text)
    if len(raw) < _CLOCKS.size:
        raise ValueError
    step, done, start, before, current, initial, unrotated, pending, short = _CLOCKS.unpack_from(
        raw
    )
    raw = raw[_CLOCKS.size :]
    size = 42 if short else 43
    if (
        not raw
        or len(raw) % size
        or not initial <= unrotated <= pending <= len(raw) // size <= MAX_CHANNELS
    ):
        raise ValueError
    channels: dict[str, dict] = {}
    for offset in range(0, len(raw), size):
        record = raw[offset : offset + size]
        rotated = len(channels) >= pending
        clocks = [done if rotated else step, start, before, current]
        if short:
            for i in range(4):
                clocks[i] += int.from_bytes(record[30 + 3 * i : 33 + 3 * i], "big") * 1_000_000
            record = record[:30]
        n, flags = divmod(int.from_bytes(record, "big"), 6)
        n, threads = divmod(n, 10**18)
        n, windows = divmod(n, 10**18)
        n, since = divmod(n, 10**18)
        early_offset = since % 1_000_000 if flags // 2 != 2 else 0
        suffix = ""
        while n >= 36:
            n, digit = divmod(n, 36)
            suffix = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ"[digit] + suffix
        if n not in (1, 2):
            raise ValueError
        key = ("C" if n == 1 else "G") + suffix
        if key in channels:
            raise ValueError
        channels[key] = asdict(
            ChannelCursor(
                since=since - early_offset,
                early_offset=early_offset,
                windows=windows,
                threads=threads,
                empty=bool(flags % 2),
                look=[0] * (flags // 2),
                initial=len(channels) < initial,
                rotated=rotated,
                step=0 if len(channels) < unrotated else clocks[0],
                start=clocks[1],
                sweeps=[min(clocks[2:]), clocks[3]],
            )
        )
    return channels, not short


def rotation(values, marker, elapsed):
    polls = max(1, TARGET // max(1, elapsed))
    budget = (len(values) + polls - 1) // polls
    tail = [value for value in values if value > marker]
    selected = (tail + values[: max(0, budget - len(tail))])[:budget]
    return selected, (selected[-1] if selected and budget != len(tail) else 0)


def history(client, channel, oldest, latest, most=None):
    """The messages from `oldest` to `latest`; with `most`, about as many of the newest."""
    result = {}
    for entries in client.pages(
        "conversations.history",
        "messages",
        channel=channel.id,
        oldest=wire(oldest),
        latest=wire(latest),
        inclusive="true",
    ):
        for body in entries:
            if body.get("channel", channel.id) != channel.id:
                raise ValueError("slack_message_parent_invalid")
            stamp = timestamp(body.get("ts"))
            if not oldest <= stamp <= latest:
                raise ValueError("slack_history_bounds_invalid")
            result[stamp] = body
            if len(result) > MAX_ENTRIES:
                raise ValueError("slack_history_limit")
        if most and len(result) >= most:
            break
    return result
