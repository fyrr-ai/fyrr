"""Serial bounded REST, cursor validation and categorical Slack errors."""

from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

from .. import _http
from .._http import session as session
from .._http import time as time

SCOPES = (
    "channels:read",
    "groups:read",
    "channels:history",
    "groups:history",
    "users:read",
    "users:read.email",
)
GONE = frozenset({"channel_not_found", "not_in_channel"})


class ApiError(_http.ApiError):
    def __init__(self, code="failure", *, gone=False, unknown=False):
        #: `gone`: the token cannot open the channel. `unknown`: Slack does not know its ID.
        self.code, self.gone, self.unknown = code, gone, unknown
        super().__init__("slack_" + code)


class Client:
    def __init__(self, origin, token, *, attachments=False):
        self.attachments = attachments
        self.origin = origin.rstrip("/")
        self.token = token
        self.session = session()
        self.now = int(datetime.now(UTC).timestamp()) * 1_000_000

    def get(self, method, **params):
        if method not in {
            "auth.test",
            "conversations.list",
            "conversations.info",
            "conversations.history",
            "conversations.replies",
            "conversations.members",
            "users.list",
            "users.info",
            "files.list",
        }:
            raise ValueError("slack_method_invalid")

        return self._get(method, params)

    @_http.retry(
        _http.RetryPolicy(jitter=True, server_error="http_failure"),
        lambda: ApiError("transport_failure"),
        lambda: ApiError("rate_wait_budget"),
    )
    def _get(self, method, params, *, _retry):
        verb = "POST" if method == "auth.test" else "GET"
        with _http.response(
            self.session,
            verb,
            self.origin + "/api/" + method,
            self.token,
            params=params,
        ) as response:
            body = _http.json_response(response, _retry, ApiError, _http.MAX_RESPONSE)
            if isinstance(body, _http.Retry):
                return body
            try:
                if response.headers.get("Date"):
                    self.now = (
                        int(parsedate_to_datetime(response.headers["Date"]).timestamp()) * 1_000_000
                    )
            except (ValueError, TypeError, UnicodeError):
                raise ApiError("response_invalid") from None
            if not isinstance(body, dict) or not isinstance(body.get("ok"), bool):
                raise ApiError("response_invalid")
            if not body["ok"]:
                code = body.get("error")
                if code == "missing_scope" and _http.check_budget.get() is not None:
                    needed = body.get("needed")
                    raise _http.MissingPermission(needed if needed in SCOPES else None)
                if (
                    code in GONE
                    and method.startswith("conversations.")
                    and method != "conversations.list"
                ):
                    raise ApiError("channel_gone", gone=True, unknown=code == "channel_not_found")
                if code in ("user_not_found", "user_not_visible"):
                    raise ApiError("user_not_found")
                if code == "thread_not_found":
                    raise ApiError("thread_not_found")
                if code in {
                    "invalid_auth",
                    "token_revoked",
                    "token_expired",
                    "account_inactive",
                    "not_authed",
                }:
                    raise ApiError("auth_failure")
                raise ApiError()
            if method == "auth.test" and _http.check_budget.get() is not None:
                granted = response.headers.get("X-OAuth-Scopes")
                if granted is not None:
                    scopes = {item.strip() for item in granted.split(",")}
                    for scope in SCOPES:
                        if scope not in scopes:
                            raise _http.MissingPermission(scope)
                    if self.attachments and "files:read" not in scopes:
                        raise _http.MissingPermission(None)
            return body

    def files(self, channel):
        # Do not publish rows from a walk that a concurrent upload invalidates.
        for _ in range(2):
            rows = self._file_listing(channel)
            if rows is not None:
                return rows
        raise ApiError("paging_invalid")

    def _file_listing(self, channel):
        expected = None
        files: dict[str, dict] = {}
        for page in range(1, _http.MAX_PAGES + 1):
            body = self.get("files.list", channel=channel, page=page, count=100)
            paging = body.get("paging")
            if not isinstance(paging, dict) or any(
                type(paging.get(k)) is not int for k in ("total", "page", "pages")
            ):
                raise ApiError("paging_invalid")
            total, pages = paging["total"], paging["pages"]
            if expected is None:
                expected = total, pages
            if (
                paging["page"] != page
                or not 0 <= total <= _http.MAX_ENTRIES
                or pages < int(total > 0)
                or body.get("is_limited")
            ):
                raise ApiError("paging_invalid")
            if total != expected[0]:
                return None
            if pages != expected[1]:
                raise ApiError("paging_invalid")
            for row in _http.entries(body.get("files"), ApiError("response_invalid")):
                key = row.get("id")
                if not isinstance(key, str) or key in files or len(files) >= total:
                    raise ApiError("response_invalid")
                files[key] = row
            if page == (pages or 1):
                if len(files) != total or body.get("has_more"):
                    raise ApiError("paging_incomplete")
                return files.values()
        raise ApiError("paging_limit")

    def pages(self, method, key, **params):
        cursor, seen, count = "", set(), 0
        for _ in range(_http.MAX_PAGES):
            body = self.get(method, **params, limit=100, cursor=cursor)
            if body.get("is_limited") is True:
                raise ApiError("history_limited")
            entries = _http.entries(
                body.get(key),
                ApiError("response_invalid"),
                str if method == "conversations.members" else dict,
            )
            count += len(entries)
            if count > _http.MAX_ENTRIES:
                raise ApiError("entry_limit")
            yield entries
            metadata = body.get("response_metadata", {})
            if not isinstance(metadata, dict):
                raise ApiError("paging_invalid")
            following = metadata.get("next_cursor", "")
            if not isinstance(following, str) or len(following) > 2048 or following in seen:
                raise ApiError("paging_invalid")
            if not following:
                if body.get("has_more") is True:
                    raise ApiError("paging_incomplete")
                return
            seen.add(following)
            cursor = following
        raise ApiError("paging_limit")
