"""Zoom cloud recording audio transcripts."""

import hashlib
import re
from calendar import monthrange
from collections.abc import Iterator
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import cached_property, partial
from http.cookiejar import DefaultCookiePolicy
from urllib.parse import quote

from .. import _http
from .._delegated import FILE_SCAN_FAILURES, DelegatedSnapshot
from .._http import MAX_ENTRIES, MAX_RESPONSE, entries
from .._item_scan import ItemError, ItemScan
from .._profiles import Principal
from .._snapshot import MAX_KNOWN, Document
from .._snapshot_http import OAuthToken, client
from ..arrow import Upsert
from ..connector import ListingBatch, SourceContext
from . import config


def _windows(scope: config.Scope) -> Iterator[tuple[str, str]]:
    if scope.since_days is None:
        assert scope.from_date and scope.to_date
        yield scope.from_date, scope.to_date
        return
    today = datetime.now(UTC).date()
    first = today - timedelta(days=scope.since_days - 1)
    while first <= today:
        last = min(today, first.replace(day=monthrange(first.year, first.month)[1]))
        yield first.isoformat(), last.isoformat()
        first = last + timedelta(days=1)


def _part(host: str) -> str:
    # An email lookup can fail before Zoom returns its stable user ID.
    return "@" + hashlib.sha256(host.lower().encode()).hexdigest() if "@" in host else host


@dataclass(frozen=True)
class _Transcript(Document):
    part: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        change = super().upsert(readers, limit)
        if self.part.startswith("@"):
            return replace(change, source_revision=f"{self.part}-{change.source_revision}")
        return change


def _meetings(client, scan: "Zoom", host: str, first: str, last: str) -> Iterator[dict]:
    params = {"from": first, "to": last, "recording_source_type": "cloud_recording_only"}
    tokens: set[str] = set()
    seen: set[str] = set()
    counts = None
    received = 0
    while True:
        page = client.get(f"/v2/users/{quote(host, safe='')}/recordings", params=params)
        error = ValueError("zoom_page_invalid")
        if (
            not isinstance(page, dict)
            or "code" in page
            or page.keys() & {"error", "errors", "partial", "truncated"}
            or page.get("from") != first
            or page.get("to") != last
        ):
            raise error
        meetings = entries(page.get("meetings"), error)
        total, pages = page.get("total_records"), page.get("page_count")
        token = page.get("next_page_token")
        received += len(meetings)
        if (
            type(total) is not int
            or type(pages) is not int
            or not 0 <= pages <= total
            or counts not in (None, (total, pages))
            or not isinstance(token, str)
            or token != token.strip()
            or len(token) > 4096
            or token in tokens
            or bool(total) != bool(meetings)
            or bool(total) != bool(pages)
            or received > total
            or bool(token) != (received < total)
            or bool(token) != (len(tokens) + 1 < pages)
        ):
            raise error
        if total > MAX_ENTRIES:
            raise ValueError("document_limit")
        counts = total, pages
        for meeting in meetings:
            if meeting.keys() & {"error", "errors", "partial", "truncated"}:
                raise ValueError("zoom_meeting_invalid")
            uuid = meeting.get("uuid")
            if not isinstance(uuid, str) or not re.fullmatch(r"[a-zA-Z0-9_+/-]{1,128}={0,2}", uuid):
                scan._skipped = ValueError("zoom_meeting_invalid")
                continue
            if uuid in seen:
                raise ValueError("zoom_meeting_invalid")
            seen.add(uuid)
            yield meeting
        if not token:
            return
        tokens.add(token)
        params["next_page_token"] = token


_TIME = r"[0-9]{2}:[0-5][0-9]:[0-5][0-9]\.[0-9]{3}"


def _transcript(data: bytes) -> str:
    try:
        vtt = data.decode("utf-8-sig").replace("\r\n", "\n").rstrip("\n")
    except UnicodeDecodeError:
        raise ItemError("zoom_vtt_invalid") from None
    header, *cues = re.split(r"\n{2,}", vtt)
    if header != "WEBVTT" or not cues or "\0" in vtt:
        raise ItemError("zoom_vtt_invalid")
    lines = []
    for cue in cues:
        match = re.fullmatch(rf"(?:[0-9]+\n)?({_TIME}) --> ({_TIME})\n(.+)", cue, re.S)
        if not match or match[1] >= match[2] or not match[3].strip() or "-->" in match[3]:
            raise ItemError("zoom_vtt_invalid")
        lines.append(match[3])
    return "\n".join(lines)


def _read(response, retry):
    if response.status_code == 200:
        return _http.read_body(response, MAX_RESPONSE, ItemError("response_limit"))
    if response.status_code in (404, 410):
        raise ItemError("zoom_file_invalid")
    return _http.json_response(response, retry, ValueError, MAX_RESPONSE)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _fetch(client, url, *, _retry):
    with client.trusted_response("GET", url, _retry) as response:
        if response.status_code != 302:
            return _read(response, _retry)
        location = response.headers.get("Location", "")
    if not re.fullmatch(r"https://(?:[a-zA-Z0-9-]+\.)+zoom\.us/[^#\\\s]+", location):
        raise ItemError("invalid_download_redirect")
    # The signed URL gets neither the bearer nor cookies or .netrc credentials.
    client.count_request()
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        with _http.response(anonymous, "GET", location) as response:
            if response.status_code == 401:
                raise ValueError("http_failure")
            return _read(response, _retry)


def _download(client, file: dict) -> str:
    size, url = file.get("file_size"), file.get("download_url")
    if type(size) is not int or not 0 < size <= MAX_RESPONSE or not isinstance(url, str):
        raise ItemError("zoom_file_invalid")
    # Only the configured origin or a Zoom recording host may receive the bearer.
    target = re.fullmatch(
        r"(https?://[^/\\?#@\s]+)(/rec/download/[A-Za-z0-9_-][A-Za-z0-9._~-]*)", url
    )
    if not target:
        raise ItemError("zoom_download_invalid")
    if target[1] != client.origin and not (
        client.origin == "https://api.zoom.us"
        and re.fullmatch(r"https://(?:[a-z]{2}[0-9]{2}web\.)?zoom\.us", target[1])
    ):
        raise ItemError("invalid_download_origin")
    data = _fetch(client, url)
    if len(data) != size:
        raise ItemError("zoom_size_mismatch")
    return _transcript(data)


def _documents(
    client, scan: "Zoom", meeting: dict, part: str, first: str, last: str
) -> Iterator[Document]:
    error = ValueError("zoom_meeting_invalid")
    try:
        start = datetime.fromisoformat(meeting["start_time"])
        if start.tzinfo is None:
            raise error
        start = start.astimezone(UTC)
    except (ValueError, KeyError, TypeError, OverflowError):
        raise error from None
    topic, uuid = meeting.get("topic"), meeting["uuid"]
    valid_topic = isinstance(topic, str) and bool(topic.strip()) and "\0" not in topic
    files = entries(meeting.get("recording_files"), error)
    audio = entries(meeting.get("participant_audio_files", []), error)
    if (
        not re.fullmatch("[1-9]", str(meeting.get("type")))
        or not first <= start.date().isoformat() <= last
        or "deleted_time" in meeting
        or type(meeting.get("recording_count")) is not int
        or meeting["recording_count"] != len(files) + len(audio)
        or any(str(f.get("file_type")).upper() == "TRANSCRIPT" for f in audio)
        or (not valid_topic and not any(f.get("file_type") == "TRANSCRIPT" for f in files))
    ):
        raise error
    # Even ignored files must belong to a complete, consistent meeting.
    for index, file in enumerate(files + audio):
        if file.keys() & {"error", "errors", "partial", "truncated"}:
            raise error
        if "meeting_id" in file and file["meeting_id"] != uuid:
            raise ValueError("zoom_file_invalid")
        caption = index < len(files) and file.get("file_type") == "CC"
        if file.get("file_type") != "TRANSCRIPT" and (
            str(file.get("recording_type")).lower() == "audio_transcript"
            or (not caption and str(file.get("file_extension")).upper() == "VTT")
        ):
            raise ValueError("zoom_file_invalid")
    for file in files:
        kind = file.get("file_type")
        if kind in ("MP4", "M4A", "CHAT", "CSV", "TB", "CC", "CHAT_MESSAGE", "SUMMARY", "TIMELINE"):
            continue
        identity = file.get("id")
        if not isinstance(identity, str) or not re.fullmatch("[a-zA-Z0-9_-]{1,128}", identity):
            scan._skipped = ValueError("zoom_file_invalid")
            continue
        try:
            if (
                kind != "TRANSCRIPT"
                or "meeting_id" not in file
                or file.get("file_extension") != "VTT"
                or file.get("recording_type") != "audio_transcript"
                or file.get("status") != "completed"
                or file.get("can_download", True) is not True
                or "deleted_time" in file
                or not valid_topic
            ):
                raise ItemError("zoom_file_invalid")
            body = _download(client, file)
        except ItemError as invalid:
            scan._failure = invalid.with_traceback(None)
            body = "\0"
        yield _Transcript(
            part=part,
            root_id=f"zoom:{meeting['host_id']}:{uuid}:{identity}",
            source_type="zoom-transcript",
            source_uri="https://zoom.us/recording",
            title=topic if isinstance(topic, str) else "",
            text=body,
            project=meeting["host_id"],
            updated_at=start,
        )


class Zoom(
    DelegatedSnapshot[config.Settings, config.Scope], ItemScan[config.Settings, config.Scope]
):
    Settings = config.Settings
    Scope = config.Scope
    _primary_unread: dict[str, str] | None = None

    def __init__(self, context: SourceContext[config.Settings, config.Scope]) -> None:
        super().__init__(context)
        self._legacy = context.scope.host_id is not None and context.scope.since_days is None
        if not self._legacy:
            self._scan_failures = FILE_SCAN_FAILURES | {
                "http_failure",
                "response_invalid",
                "zoom_page_invalid",
                "zoom_meeting_invalid",
                "zoom_file_invalid",
            }

    @cached_property
    def _hosts(self) -> dict[str, str]:
        scope = self.context.scope
        if scope.host_id:
            return {scope.host_id: scope.host_id}
        assert scope.hosts
        return {_part(host): host for host in scope.hosts}

    @cached_property
    def _ranges(self) -> tuple[tuple[str, str], ...]:
        # Keep both deletion walks and all reader proofs on the same UTC day.
        return tuple(_windows(self.context.scope))

    @cached_property
    def _client(self):
        settings = self.context.settings
        if app := settings.app:
            token = OAuthToken(
                "zoom",
                "https://zoom.us/oauth/token",
                basic=(app.client_id, app.client_secret),
                grant_type="account_credentials",
                account_id=app.account_id,
            )
            return partial(client, settings.api_endpoint, {}, token=token)
        assert settings.access_token
        headers = {"Authorization": f"Bearer {settings.access_token.reveal()}"}
        return partial(client, settings.api_endpoint, headers)

    def _host(self, api, host: str, part: str) -> Iterator[Document]:
        # An email identifies one stable user across every page and month.
        identity = None if "@" in host else host
        # The root already holds the ID. Repeating it can overflow a permission proof.
        tag = "@id" if self.context.scope.hosts and identity is not None else part
        for first, last in self._ranges:
            for meeting in _meetings(api, self, host, first, last):
                if str(meeting.get("type")) == "99":  # A web portal upload.
                    continue
                if identity is None:
                    identity = meeting.get("host_id")
                    if not isinstance(identity, str) or not re.fullmatch(config.HOST_ID, identity):
                        raise ValueError("zoom_meeting_invalid")
                if meeting.get("host_id") != identity:
                    raise ValueError("zoom_meeting_invalid")
                yield from _documents(api, self, meeting, tag, first, last)

    def _items(self) -> Iterator[Document]:
        with self._client() as api:
            if self.context.settings.app:
                api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            for part, host in self._hosts.items():
                if self._primary_unread and part in self._primary_unread:
                    continue
                try:
                    yield from self._host(api, host, part)
                except ValueError as error:
                    status = getattr(error, "status", None)
                    if self._legacy or getattr(error, "transient", False):
                        raise
                    if status in (403, 404):
                        self._unread_parts[part] = "forbidden" if status == 403 else "not_found"
                    elif status == 500 and self._primary_unread is None:
                        self._unread_parts.setdefault(part, "transient_failure")
                    else:
                        raise

    def _unread_reason(self, root: str) -> str | None:
        if not self._unread_parts or not root.startswith("zoom:"):
            return None
        host = root.split(":", 2)[1]
        if host in self._hosts:
            return self._unread_parts.get(host)
        part = self._known.get(root, "").partition("-")[0]
        if part.startswith("@"):
            return self._unread_parts.get(part)
        # Only untagged revisions can have an unknown email owner. A tagged
        # host removed from the scope must disappear even during an outage.
        reasons = {v for k, v in self._unread_parts.items() if k.startswith("@")}
        return next(
            (v for v in ("forbidden", "not_found", "transient_failure") if v in reasons), None
        )

    def _confirm_roots(self, known: dict[str, str], missing: set[str]) -> set[str]:
        self._known = known
        return super()._confirm_roots(known, missing)

    def listing(self, cursor: str | None) -> Iterator[ListingBatch]:
        roots = self._roots({}) | self._roots({})
        if self._unread_parts:
            self._known = self.context.all_revisions(MAX_KNOWN, ValueError("revision_limit"))
            roots.update(root for root in self._known if self._unread_reason(root))
        complete = not self._unread_parts or self.context.next_revisions is not None
        yield from self.listing_batches(cursor, sorted(roots), lambda: complete)

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if self._legacy:
            return super()._visible(profile, current)
        reader = self._delegate(profile)
        reader._primary_unread = self._unread_parts
        reader._ranges = self._ranges
        reader._known = current
        try:
            visible = {
                doc.root_id
                for doc in reader._scan(set())
                if doc.root_id in current
                and reader._document_change(doc).source_revision == current[doc.root_id]
            }
        except ValueError as error:
            # A missing personal scope or expired token rules out this reader alone.
            if getattr(error, "status", None) in (400, 401):
                return set()
            raise
        # A refusal on a later page invalidates the whole personal host walk.
        return {root for root in visible if not reader._unread_reason(root)}
