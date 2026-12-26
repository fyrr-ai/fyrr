"""Drive/Directory REST, complete paging and bounded exports.

A failed request keeps its status and reason for the caller.
"""

from __future__ import annotations

import hashlib
import json
import threading
from collections.abc import Callable, Iterator, Mapping
from typing import Any, TypeVar

import requests
from google.auth.transport.requests import AuthorizedSession
from google.oauth2 import service_account

from .. import _http
from .._http import time as time

T = TypeVar("T")

DRIVE_SCOPE = "https://www.googleapis.com/auth/drive.readonly"
DIRECTORY_SCOPES = (
    "https://www.googleapis.com/auth/admin.directory.user.readonly",
    "https://www.googleapis.com/auth/admin.directory.group.readonly",
)
DRIVE, DIRECTORY = "drive/v3/", "admin/directory/v1/"
MAX_WAIT_SECONDS = 60.0
TIMEOUT_SECONDS = 120
#: Drive caps an export at 10 MB; a larger body is refused instead of buffered.
EXPORT_MAX_BYTES = 16 << 20


class ApiError(_http.ApiError):
    """A Drive error response. `transient` means the retries ran out; the
    message holds Google's status and reason code, never the response body."""

    def __init__(self, status: int, reason: str, location: str = "", transient: bool = False):
        super().__init__(f"drive_api_{status}_{reason}", status=status, transient=transient)
        self.reason = reason
        self.location = location
        self.exhausted = False

    @property
    def refused(self) -> bool:
        """A missing or inaccessible resource, never a quota or credential."""
        if self.transient or self.status not in (403, 404):
            return False
        return self.reason not in {
            "insufficientPermissions",
            "accessNotConfigured",
            "authError",
            "domainPolicy",
        }


class Credentials:
    """The service account's credentials: parsed and built once per API, then
    derived for each subject."""

    def __init__(self, key: Mapping[str, Any]) -> None:
        self.key = key
        self._built: dict[str, service_account.Credentials] = {}
        self._lock = threading.Lock()

    def acting_as(self, subject: str, api: str) -> service_account.Credentials:
        with self._lock:
            if api not in self._built:
                scopes = [DRIVE_SCOPE] if api == DRIVE else list(DIRECTORY_SCOPES)
                self._built[api] = service_account.Credentials.from_service_account_info(
                    self.key, scopes=scopes
                )
            credentials = self._built[api]
            return credentials.with_subject(subject) if subject else credentials


def authorized_session(credentials: Credentials, subject: str, api: str) -> requests.Session:
    """A session that acts as `subject` on one API. The tests replace this function."""
    return AuthorizedSession(credentials.acting_as(subject, api))


def _json(response: requests.Response) -> dict[str, Any]:
    if response.status_code != 200:
        raise ApiError(0, "response_invalid")
    body = _http.decode_json(
        _http.read_body(response, _http.MAX_RESPONSE, ApiError(0, "response_limit")),
        ApiError(0, "response_invalid"),
    )
    if not isinstance(body, dict):
        raise ApiError(0, "response_invalid")
    return body


class Client:
    def __init__(self, service_account_key: str, endpoint: str) -> None:
        try:
            self._key = json.loads(service_account_key)
        except ValueError:
            raise ValueError("google_drive_service_account_invalid") from None
        self._credentials = Credentials(self._key)
        self._endpoint = endpoint
        self._lock = threading.Lock()
        #: One session per thread, subject and API, until the subject is released.
        self._sessions: dict[tuple[int, str, str], requests.Session] = {}

    @property
    def service_account_email(self) -> str:
        email = self._key.get("client_email") if isinstance(self._key, dict) else None
        if not isinstance(email, str) or not email:
            raise ValueError("google_drive_service_account_invalid")
        return email

    def _session(self, subject: str, api: str) -> requests.Session:
        key = (threading.get_ident(), subject, api)
        with self._lock:
            session = self._sessions.get(key)
        if session is None:
            session = authorized_session(self._credentials, subject, api)
            with self._lock:
                self._sessions[key] = session
        return session

    def release(self, subject: str) -> None:
        """Close the subject's sessions in every thread: no read as that
        subject is running. A later read opens new ones."""
        with self._lock:
            released = [key for key in self._sessions if key[1] == subject]
            sessions = [self._sessions.pop(key) for key in released]
        for session in sessions:
            session.close()

    def close(self) -> None:
        # Called after all run workers have stopped.
        with self._lock:
            sessions, self._sessions = list(self._sessions.values()), {}
        for session in sessions:
            session.close()

    @_http.retry(
        _http.RetryPolicy(wait_cap=MAX_WAIT_SECONDS, jitter=True),
        lambda: ApiError(0, "transport", transient=True),
    )
    def _request(
        self,
        subject: str,
        path: str,
        params: Mapping[str, Any],
        read: Callable[[requests.Response], T],
        api: str = DRIVE,
        *,
        _retry: _http.Retries,
    ) -> T | _http.Retry:
        with self._session(subject, api).get(
            f"{self._endpoint}/{api}{path}",
            params=params,
            timeout=TIMEOUT_SECONDS,
            stream=True,
            allow_redirects=False,
        ) as response:
            status = response.status_code
            if status < 300:
                return read(response)
            reason, location = _http.google_error(response, ApiError(0, "response_limit"))
            after = _http.retry_after(response.headers.get("Retry-After", ""))
        if status == 403 and reason in {
            "dailyLimitExceeded",
            "quotaExceeded",
            "userQuotaExceeded",
            "storageQuotaExceeded",
        }:
            raise ApiError(status, reason, transient=True)
        if _retry.policy.retryable(status) or reason in _http.RATE_LIMIT_REASONS:
            wait = None if after is None else max(after, _retry.wait)
            error = ApiError(status, reason, transient=True)
            # A Retry-After beyond the wait budget stops the run before that.
            error.exhausted = _retry.attempt + 1 == _retry.policy.attempts
            return _http.Retry(error, wait)
        raise ApiError(status, reason, location)

    def get(self, subject: str, path: str, **params: Any) -> dict[str, Any]:
        return self._request(subject, path, params, _json)

    def pages(
        self, subject: str, path: str, api: str = DRIVE, **params: Any
    ) -> Iterator[dict[str, Any]]:
        """Every page of a list call, or an error: never a short list. `fields`
        must include `nextPageToken`."""
        seen: set[bytes] = set()
        for _ in range(_http.MAX_PAGES):
            token = params.get("pageToken")
            if token is not None:
                if not isinstance(token, str) or not token:
                    raise ApiError(0, "pagination_invalid")
                fingerprint = hashlib.sha256(token.encode()).digest()
                if fingerprint in seen:
                    raise ApiError(0, "pagination_cycle")
                seen.add(fingerprint)
            body = self._request(subject, path, params, _json, api=api)
            if body.get("incompleteSearch", False) is not False or (
                path in ("drives", "files", "changes") and not isinstance(body.get(path), list)
            ):
                raise ValueError("google_drive_listing_invalid")
            following = body.get("nextPageToken")
            if following is not None and (not isinstance(following, str) or not following):
                raise ApiError(0, "pagination_invalid")
            yield body
            if following is None:
                return
            params["pageToken"] = following
        raise ApiError(0, "pagination_limit")

    def download(self, subject: str, file_id: str, mime_type: str | None) -> bytes:
        path = f"files/{file_id}"
        params = {"alt": "media", "supportsAllDrives": "true"}
        if mime_type is not None:
            path += "/export"
            params = {"mimeType": mime_type}

        def complete(response: requests.Response) -> bytes:
            if response.status_code != 200 or "Content-Range" in response.headers:
                raise ApiError(response.status_code, "incomplete_download")
            return _http.read_body(
                response, EXPORT_MAX_BYTES, ApiError(403, "exportSizeLimitExceeded")
            )

        return self._request(subject, path, params, complete)
