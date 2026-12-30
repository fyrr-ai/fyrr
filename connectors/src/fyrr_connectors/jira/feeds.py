"""Acknowledged timestamps, bounded bindings and rotating numeric issue IDs."""

import base64
import hashlib
import json
import zlib
from collections import Counter
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime

from .._http import MAX_ENTRIES
from ..validate import MAX_CURSOR_BYTES, MAX_REVISION_BYTES

REASONS = ("", "team_managed", "service", "public_browse")


def _cursor_map(entries, *, numeric):
    if isinstance(entries, str):
        stream = zlib.decompressobj()
        # Two numeric IDs and JSON punctuation per entry.
        raw = stream.decompress(base64.b64decode(entries, validate=True), 42 * MAX_ENTRIES)
        if not stream.eof or stream.unused_data:
            raise ValueError
        entries = json.loads(raw)
    if not isinstance(entries, dict) or len(entries) > MAX_ENTRIES:
        raise ValueError
    for key, value in entries.items():
        if not key.isascii() or not key.isdecimal() or len(key) > 18 or key.startswith("0"):
            raise ValueError
        if numeric:
            if type(value) is not int or not 0 < value < 10**18:
                raise ValueError
        elif value not in REASONS:
            raise ValueError
    return {int(k): v for k, v in entries.items()}


def stamp(value):
    if not isinstance(value, str):
        raise ValueError("jira_timestamp_invalid")
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if result.tzinfo is None:
            raise ValueError
        return int(result.timestamp())
    except (ValueError, OverflowError):
        raise ValueError("jira_timestamp_invalid") from None


def fingerprint(settings, scope):
    # Leave out new defaults so older cursors stay valid.
    described = {
        key: value
        for key, value in asdict(scope).items()
        if value or key not in ("fields", "include_attachments", "project_keys", "exclude")
    }
    return hashlib.sha256(
        json.dumps(["jira-1", settings.cloud_id, described], sort_keys=True).encode()
    ).hexdigest()


@dataclass
class Cursor:
    scope: str
    updated: int = 0
    marker: int = 0
    step: int = 0
    #: When the unfinished pass began. An earlier build also left a time here that means nothing.
    start: int = 0
    full: int = 0
    policies: str = ""
    holder_types: str = ""
    #: The last issue the unfinished pass handed over; 0, and not written, when there is none.
    position: int = 0
    #: One-based position in project_keys or exclude to stable project ID.
    pins: dict[int, int] = field(default_factory=dict)
    #: Projects seen in scope since the full read. An empty reason means supported.
    projects: dict[int, str] = field(default_factory=dict)
    counts: dict[str, int] = field(default_factory=dict)
    #: Only issues whose permission project differs from the published content.
    moves: dict[int, int] = field(default_factory=dict)
    refresh_moves: bool = False

    def encode(self, skipped=None):
        body = {
            key: value
            for key, value in self.__dict__.items()
            if value
            or key not in ("position", "pins", "projects", "counts", "moves", "refresh_moves")
        }
        if skipped:
            body["skipped_projects"] = skipped

        def dump(data):
            return json.dumps(data, sort_keys=True, separators=(",", ":"))

        # Compress the maps independently so counts remain readable to the writer.
        value = dump(body)
        for key in ("projects", "moves", "pins"):
            if key in body and len(value) > MAX_CURSOR_BYTES:
                body[key] = base64.b64encode(zlib.compress(dump(body[key]).encode())).decode()
                value = dump(body)
        if len(value) > MAX_CURSOR_BYTES and body.pop("projects", None):
            body["counts"] = Counter(self.projects.values()) | Counter(self.counts)
            value = dump(body)
        if len(value) > MAX_CURSOR_BYTES and body.pop("moves", None):
            body["refresh_moves"] = True
            value = dump(body)
        if len(value) > MAX_CURSOR_BYTES:
            raise ValueError("jira_cursor_limit")
        return value

    @classmethod
    def decode(cls, value, key):
        current = "2:" + key
        if value is None:
            return cls(current)
        if not isinstance(value, str) or len(value.encode()) > MAX_CURSOR_BYTES:
            raise ValueError("jira_cursor_invalid")
        try:
            body = json.loads(value)
            if isinstance(body, dict):
                body.setdefault("position", 0)
                body["projects"] = _cursor_map(body.get("projects", {}), numeric=False)
                for name in ("moves", "pins"):
                    body[name] = _cursor_map(body.get(name, {}), numeric=True)
                counts = body.setdefault("counts", {})
                if (
                    type(body.setdefault("refresh_moves", False)) is not bool
                    or not isinstance(counts, dict)
                    or any(
                        k not in REASONS or type(v) is not int or not 0 <= v <= MAX_ENTRIES
                        for k, v in counts.items()
                    )
                ):
                    raise ValueError
                body.pop("skipped_projects", None)
        except (ValueError, TypeError, zlib.error):
            raise ValueError("jira_cursor_invalid") from None
        if (
            not isinstance(body, dict)
            or set(body) != set(cls(key).__dict__)
            or any(
                type(body[k]) is not int or not 0 <= body[k] < 10**18
                for k in ("updated", "marker", "step", "start", "full", "position")
            )
            or not isinstance(body["scope"], str)
            or not isinstance(body["policies"], str)
            or len(body["policies"]) > 64
            or not isinstance(body["holder_types"], str)
            or len(body["holder_types"]) > 64
        ):
            raise ValueError("jira_cursor_invalid")
        if body["scope"] == key:
            # The searches of an earlier build could miss changes, so the next pass reads every
            # issue. The recheck and the rescan go on where they were.
            body.update(scope=current, updated=0)
        return cls(**body) if body["scope"] == current else cls(current)


def rotation(ids, marker, elapsed):
    """The share of `ids` that is due after `elapsed` seconds, all of them in 12
    hours, in the order that starts behind `marker`."""
    ids = sorted(ids)
    if not ids:
        return []
    budget = min(len(ids), max(1, (len(ids) * max(1, elapsed) + 43199) // 43200))
    after = [v for v in ids if v > marker]
    return (after + [v for v in ids if v <= marker])[:budget]


class BindingRevisionLimit(ValueError):
    """The serialized issue binding exceeded `MAX_REVISION_BYTES`."""


@dataclass(frozen=True)
class IssueBinding:
    project: int
    level: int | None = None
    dynamic: bool = False
    targets: tuple = field(default_factory=tuple)
    groups: tuple = field(default_factory=tuple)
    visibility: str | None = None
    project_key: str | None = None

    def suffix(self):
        descriptor: list[object] = [
            self.project,
            self.level,
            self.dynamic,
            self.targets,
            self.groups,
        ]
        if self.visibility is not None or self.project_key is not None:
            descriptor.append(self.visibility)
        if self.project_key is not None:
            descriptor.append(self.project_key)
        raw = json.dumps(
            descriptor,
            separators=(",", ":"),
        ).encode()
        return base64.urlsafe_b64encode(zlib.compress(raw)).decode().rstrip("=")

    def revision(self, digest):
        value = digest + ":" + self.suffix()
        if len(value.encode()) > MAX_REVISION_BYTES:
            # A key is extra evidence for another feed. Never displace a comment audience.
            if self.project_key is not None:
                return replace(self, project_key=None).revision(digest)
            raise BindingRevisionLimit("jira_binding_revision_limit")
        return value

    @classmethod
    def from_revision(cls, value):
        try:
            raw = value.split(":", 1)[1]
            data = zlib.decompressobj()
            body = data.decompress(base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4)), 2048)
            if not data.eof or data.unconsumed_tail:
                raise ValueError
            decoded = json.loads(body)
            p, level, d, t = decoded[:4]
            groups = decoded[4] if len(decoded) >= 5 else []
            visibility = decoded[5] if len(decoded) >= 6 else None
            key = decoded[6] if len(decoded) == 7 else None
            if key is not None and (not isinstance(key, str) or not key or len(key) > 256):
                raise ValueError
            if len(decoded) not in (4, 5, 6, 7):
                raise ValueError
            if (
                type(p) is not int
                or p < 1
                or (level is not None and (type(level) is not int or level < 1))
                or type(d) is not bool
                or not isinstance(t, list)
            ):
                raise ValueError
            if not isinstance(groups, list) or any(
                not isinstance(v, str) or not v or len(v) > 256 for v in groups
            ):
                raise ValueError
            if visibility is not None and (
                not isinstance(visibility, str)
                or len(visibility) != 64
                or any(c not in "0123456789abcdef" for c in visibility)
            ):
                raise ValueError
            return cls(p, level, d, tuple(tuple(v) for v in t), tuple(groups), visibility, key)
        except (ValueError, TypeError, IndexError, zlib.error):
            return None
