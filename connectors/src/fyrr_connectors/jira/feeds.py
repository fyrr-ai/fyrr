"""Acknowledged timestamps, bounded bindings and rotating numeric issue IDs."""

import base64
import hashlib
import json
import zlib
from dataclasses import asdict, dataclass, field
from datetime import datetime

from ..validate import MAX_CURSOR_BYTES, MAX_REVISION_BYTES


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
    # An unset `fields` is left out, so cursors written before the key existed stay valid.
    described = {key: value for key, value in asdict(scope).items() if value or key != "fields"}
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
    #: Projects seen in scope since the full read. An empty reason means supported.
    projects: dict[int, str] = field(default_factory=dict)

    def encode(self, skipped=None):
        body = {
            key: value
            for key, value in self.__dict__.items()
            if value or key not in ("position", "projects")
        }
        if skipped:
            body["skipped_projects"] = skipped
        value = json.dumps(body, sort_keys=True, separators=(",", ":"))
        if len(value.encode()) > MAX_CURSOR_BYTES and body.pop("projects", None):
            # A large JQL selection can exceed the cursor. Keep the counts and
            # rediscover the selection on the next read.
            body["full"] = 0
            value = json.dumps(body, sort_keys=True, separators=(",", ":"))
        if len(value.encode()) > MAX_CURSOR_BYTES:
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
        except (ValueError, TypeError):
            raise ValueError("jira_cursor_invalid") from None
        if isinstance(body, dict):
            body.setdefault("position", 0)
            projects = body.setdefault("projects", {})
            if not isinstance(projects, dict) or any(
                not k.isascii()
                or not k.isdecimal()
                or len(k) > 18
                or k.startswith("0")
                or v not in ("", "team_managed", "service", "public_browse")
                for k, v in projects.items()
            ):
                raise ValueError("jira_cursor_invalid")
            body["projects"] = {int(k): v for k, v in projects.items()}
            # Counts describe the last read. Never use them to decide what to read.
            body.pop("skipped_projects", None)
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

    def suffix(self):
        descriptor: list[object] = [
            self.project,
            self.level,
            self.dynamic,
            self.targets,
            self.groups,
        ]
        if self.visibility is not None:
            descriptor.append(self.visibility)
        raw = json.dumps(
            descriptor,
            separators=(",", ":"),
        ).encode()
        return base64.urlsafe_b64encode(zlib.compress(raw)).decode().rstrip("=")

    def revision(self, digest):
        value = digest + ":" + self.suffix()
        if len(value.encode()) > MAX_REVISION_BYTES:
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
            visibility = decoded[5] if len(decoded) == 6 else None
            if len(decoded) not in (4, 5, 6):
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
            return cls(p, level, d, tuple(tuple(v) for v in t), tuple(groups), visibility)
        except (ValueError, TypeError, IndexError, zlib.error):
            return None
