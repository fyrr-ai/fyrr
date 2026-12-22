"""Zoom cloud recording audio transcripts."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime

from .. import _http
from .._delegated import DelegatedSnapshot
from .._http import MAX_ENTRIES, MAX_RESPONSE, entries
from .._snapshot import Document
from .._snapshot_http import client
from .config import Scope, Settings


def _meetings(client, scope: Scope) -> Iterator[dict]:
    params = {
        "from": scope.from_date,
        "to": scope.to_date,
        "recording_source_type": "cloud_recording_only",
    }
    tokens: set[str] = set()
    seen: set[str] = set()
    counts = None
    while True:
        page = client.get(f"/v2/users/{scope.host_id}/recordings", params=params)
        error = ValueError("zoom_page_invalid")
        if (
            not isinstance(page, dict)
            or "code" in page
            or "error" in page
            or page.get("from") != scope.from_date
            or page.get("to") != scope.to_date
        ):
            raise error
        meetings = entries(page.get("meetings"), error)
        total, pages = page.get("total_records"), page.get("page_count")
        token = page.get("next_page_token")
        received = len(seen) + len(meetings)
        if (
            type(total) is not int
            or type(pages) is not int
            or not 0 <= pages <= total <= MAX_ENTRIES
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
        counts = total, pages
        for meeting in meetings:
            uuid = meeting.get("uuid")
            if (
                not isinstance(uuid, str)
                or not re.fullmatch(r"[a-zA-Z0-9_+/-]{1,128}={0,2}", uuid)
                or uuid in seen
            ):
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
        raise ValueError("zoom_vtt_invalid") from None
    header, *cues = re.split(r"\n{2,}", vtt)
    if header != "WEBVTT" or not cues or "\0" in vtt:
        raise ValueError("zoom_vtt_invalid")
    lines = []
    for cue in cues:
        match = re.fullmatch(rf"(?:[0-9]+\n)?({_TIME}) --> ({_TIME})\n(.+)", cue, re.S)
        if not match or match[1] >= match[2] or not match[3].strip() or "-->" in match[3]:
            raise ValueError("zoom_vtt_invalid")
        lines.append(match[3])
    return "\n".join(lines)


def _read(client, session, url, retry, *, redirect=False):
    client.pages += 1
    if client.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with _http.response(session, "GET", url) as response:
        if response.status_code == 200:
            return _http.read_body(response, MAX_RESPONSE, ValueError("response_limit"))
        if not redirect or response.status_code != 302:
            return _http.json_response(response, retry, ValueError, MAX_RESPONSE)
        location = response.headers.get("Location", "")
    if not re.fullmatch(r"https://(?:[a-zA-Z0-9-]+\.)+zoom\.us/[^#\\\s]+", location):
        raise ValueError("invalid_download_redirect")
    # The signed URL gets neither the bearer nor cookies or .netrc credentials.
    with _http.session() as anonymous:
        anonymous.auth = lambda request: request
        return _read(client, anonymous, location, retry)


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _fetch(client, url, *, _retry):
    return _read(client, client.session, url, _retry, redirect=True)


def _download(client, file: dict) -> str:
    size, url = file.get("file_size"), file.get("download_url")
    if type(size) is not int or not 0 < size <= MAX_RESPONSE or not isinstance(url, str):
        raise ValueError("zoom_file_invalid")
    # Only the configured origin or a Zoom recording host may receive the bearer.
    target = re.fullmatch(
        r"(https?://[^/\\?#@\s]+)(/rec/download/[A-Za-z0-9_-][A-Za-z0-9._~-]*)", url
    )
    if not target:
        raise ValueError("zoom_download_invalid")
    if target[1] != client.origin and not (
        client.origin == "https://api.zoom.us"
        and re.fullmatch(r"https://(?:[a-z]{2}[0-9]{2}web\.)?zoom\.us", target[1])
    ):
        raise ValueError("invalid_download_origin")
    data = _fetch(client, url)
    if len(data) != size:
        raise ValueError("zoom_size_mismatch")
    return _transcript(data)


def _documents(client, scope: Scope, meeting: dict) -> Iterator[Document]:
    if str(meeting.get("type")) == "99":  # A file uploaded in the web portal, not a meeting.
        return
    error = ValueError("zoom_meeting_invalid")
    try:
        start = datetime.fromisoformat(meeting["start_time"])
        if start.tzinfo is None:
            raise error
        start = start.astimezone(UTC)
    except (ValueError, KeyError, TypeError, OverflowError):
        raise error from None
    topic, uuid = meeting.get("topic"), meeting["uuid"]
    files = entries(meeting.get("recording_files"), error)
    audio = entries(meeting.get("participant_audio_files", []), error)
    if (
        meeting.get("host_id") != scope.host_id
        or not re.fullmatch("[1-9]", str(meeting.get("type")))
        or not scope.from_date <= start.date().isoformat() <= scope.to_date
        or "deleted_time" in meeting
        or not isinstance(topic, str)
        or not topic.strip()
        or "\0" in topic
        or type(meeting.get("recording_count")) is not int
        or meeting["recording_count"] != len(files) + len(audio)
    ):
        raise error
    for file in files:
        kind = file.get("file_type")
        if kind in ("MP4", "M4A", "CHAT", "CSV", "TB", "CC", "CHAT_MESSAGE", "SUMMARY", "TIMELINE"):
            continue
        identity = file.get("id")
        if (
            kind != "TRANSCRIPT"
            or file.get("file_extension") != "VTT"
            or file.get("recording_type") != "audio_transcript"
            or file.get("status") != "completed"
            or file.get("can_download", True) is not True
            or "deleted_time" in file
            or file.get("meeting_id") != uuid
            or not isinstance(identity, str)
            or not re.fullmatch("[a-zA-Z0-9_-]{1,128}", identity)
        ):
            raise ValueError("zoom_file_invalid")
        yield Document(
            root_id=f"zoom:{scope.host_id}:{uuid}:{identity}",
            source_type="zoom-transcript",
            source_uri="https://zoom.us/recording",
            title=topic,
            text=_download(client, file),
            project=scope.host_id,
            updated_at=start,
        )


class Zoom(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        headers = {"Authorization": f"Bearer {settings.access_token.reveal()}"}
        with client(settings.api_endpoint, headers) as api:
            for meeting in _meetings(api, scope):
                yield from _documents(api, scope, meeting)
