"""Bounded REST with native token discovery and checked full snapshots. The threads
of a run share one client: each has its session, a rate limit holds all of them, and
for a while after it they send one request at a time."""

import math
import threading
from contextlib import contextmanager
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

from .. import _http
from .._attachments import download, location
from .._http import session as session
from .._http import time as time


class ApiError(_http.ApiError):
    def __init__(self, code="failure", status=0):
        super().__init__("jira_" + code, status=status)

    @property
    def gone(self):
        return self.status == 404


#: Seconds after a rate limit in which one request at a time is sent. A limit that is
#: back within as many seconds after them keeps it so until the run ends.
ALONE_SECONDS = 60
RETRY = _http.RetryPolicy(jitter=True, status_errors=((401, "auth_failure"),))


class Limited(Exception):
    """A request that has to go alone."""


class Client:
    def __init__(self, settings):
        self.settings = settings
        self.origin = (
            settings.api_endpoint.rstrip("/")
            if settings.api_endpoint
            else "https://api.atlassian.com/ex/jira/" + settings.cloud_id
        )
        self.sessions = threading.local()
        self.token = settings.api_token.reveal()
        self.now = int(datetime.now(UTC).timestamp())
        #: How many requests are on their way, and whether that is one that goes alone.
        self.gate = threading.Condition()
        self.flying, self.single = 0, False
        #: Instants of the monotonic clock: no request starts before the first, and up to
        #: the second each goes alone.
        self.resume = self.alone = -math.inf

    def _pause(self, seconds):
        with self.gate:
            now = time.monotonic()
            self.resume = max(self.resume, now + seconds)
            back = self.alone <= now < self.alone + ALONE_SECONDS
            self.alone = math.inf if back else max(self.alone, self.resume + ALONE_SECONDS)

    @contextmanager
    def _turn(self):
        """Lets a request through and says whether it goes alone. Then no other one is on
        its way until it is through: they would use up the limit that it waits for, and
        could still be told to wait longer."""
        with self.gate:
            self.gate.wait_for(
                lambda: not self.flying or (not self.single and time.monotonic() >= self.alone)
            )
            alone = self.single = time.monotonic() < self.alone
            self.flying += 1
        try:
            if alone and (wait := self.resume - time.monotonic()) > 0:
                if wait > RETRY.budget:
                    raise ApiError("rate_wait_budget")
                time.sleep(wait)
            yield alone
        finally:
            with self.gate:
                self.flying -= 1
                self.gate.notify_all()

    def call(self, path, *, method="GET", params=None, body=None, public=False, size=None):
        if not path.startswith("/") or ".." in path or "?" in path or "#" in path:
            raise ValueError("jira_path_invalid")
        url = (
            (self.settings.api_endpoint or self.settings.site_url).rstrip("/") + path
            if public
            else self.origin + "/rest/api/3" + path
        )
        while True:
            with self._turn() as alone:
                try:
                    return self._call(method, url, params, body, public, alone, size)
                except Limited:
                    pass

    @_http.retry(RETRY, lambda: ApiError("transport_failure"), lambda: ApiError("rate_wait_budget"))
    def _call(self, method, url, params, body, public, alone, size, *, _retry):
        if not alone and time.monotonic() < self.alone:
            raise Limited
        if not hasattr(self.sessions, "opened"):
            self.sessions.opened = session()
        token = None if public else self.token
        with _http.response(
            self.sessions.opened, method, url, token, params=params, json=body
        ) as response:
            if method == "HEAD":
                if response.status_code in (302, 303):
                    return location(response)
                if response.status_code in (200, 403, 404, 405, 410):
                    return None
            if size is not None:
                return download(
                    response,
                    _retry,
                    size,
                    ValueError("jira_response_invalid"),
                    redirects=(302, 303),
                )
            body = _http.json_response(
                response,
                _retry,
                ApiError,
                _http.MAX_RESPONSE,
                lambda status, code: ApiError(code, status),
            )
            if isinstance(body, _http.Retry):
                if body.wait is not None:
                    self._pause(body.wait)
                    if not alone:
                        raise Limited
                return body
            now = self.now
            if response.headers.get("Date"):
                try:
                    clock = parsedate_to_datetime(response.headers["Date"])
                except (ValueError, TypeError, OverflowError):
                    raise ApiError("clock_header_invalid") from None
                if clock.tzinfo is None:
                    raise ApiError("clock_header_invalid")
                now = self.now = int(clock.timestamp())
            if response.headers.get("X-RateLimit-Remaining") == "0":
                try:
                    reset = datetime.fromisoformat(
                        response.headers["X-RateLimit-Reset"].replace("Z", "+00:00")
                    )
                    if reset.tzinfo is None:
                        raise ValueError
                    self._pause(max(0, reset.timestamp() - now))
                except (KeyError, ValueError):
                    raise ApiError("rate_header_invalid") from None
            return body

    def check_browse(self, account, projects, issues):
        """One decision, with no retry or fallback to a different account."""
        query = {"permissions": ["BROWSE_PROJECTS"], "projects": projects, "issues": issues}
        body = {"accountId": account, "projectPermissions": [query]}
        url = self.origin + "/rest/api/3/permissions/check"
        try:
            with self._turn():
                if not hasattr(self.sessions, "opened"):
                    self.sessions.opened = session()
                with _http.response(self.sessions.opened, "POST", url, self.token, json=body) as r:
                    if r.status_code != 200:
                        raise ApiError("http_failure", r.status_code)
                    raw = _http.read_body(r, _http.MAX_RESPONSE, ApiError("response_limit"))
        except OSError:
            raise ApiError("transport_failure") from None
        answer = _http.strict_json(raw, ValueError("jira_response_invalid"))
        rows = answer.get("projectPermissions") if isinstance(answer, dict) else None
        if (
            not isinstance(rows, list)
            or len(rows) != 1
            or not isinstance(rows[0], dict)
            or rows[0].get("permission") != "BROWSE_PROJECTS"
        ):
            raise ValueError("jira_policy_catalog_invalid")

        def granted(key):
            values = rows[0].get(key)
            if (
                not isinstance(values, list)
                or any(type(v) is not int for v in values)
                or len(set(values)) != len(values)
                or not set(values).issubset(query[key])
            ):
                raise ValueError("jira_policy_catalog_invalid")
            return set(values)

        return granted("projects"), granted("issues")

    def search(self, jql, *, reconcile=()):
        token = None
        seen_tokens = set()
        seen_ids = set()
        count = 0
        previous = 0
        for _ in range(_http.MAX_PAGES):
            body = {
                "jql": jql + " ORDER BY id ASC",
                "maxResults": 100,
                "fields": ["id", "project", "updated", "security", "issuetype", "labels"],
            }
            if token:
                body["nextPageToken"] = token
            if reconcile:
                body["reconcileIssues"] = list(reconcile)
            page = self.call("/search/jql", method="POST", body=body)
            if (
                not isinstance(page, dict)
                or not isinstance(page.get("issues"), list)
                or not isinstance(page.get("isLast"), bool)
            ):
                raise ApiError("search_invalid")
            for issue in page["issues"]:
                identity = number(issue.get("id"))
                if identity <= previous or identity in seen_ids:
                    raise ApiError("search_order_changed")
                previous = identity
                seen_ids.add(identity)
                count += 1
                if count > _http.MAX_ENTRIES:
                    raise ApiError("search_limit")
                yield issue
            if page["isLast"]:
                return
            token = page.get("nextPageToken")
            if not isinstance(token, str) or not token or len(token) > 8192 or token in seen_tokens:
                raise ApiError("search_paging_invalid")
            seen_tokens.add(token)
        raise ApiError("page_limit")

    def snapshot(self, path, key, *, params=None, order=None):
        # Jira supplies offset-only catalogs. Read a complete ephemeral snapshot,
        # recheck its first boundary/total, and retry exactly once on movement.
        arguments = {**(params or {}), "maxResults": 100}
        if order:
            arguments["orderBy"] = order
        for _ in range(2):
            values = []
            offset = 0
            first = None
            first_boundary = None
            count = 0
            totals_moved = False
            for _ in range(_http.MAX_PAGES):
                page = self.call(path, params={**arguments, "startAt": offset})
                entries: object
                if isinstance(page, list) and path != "/project/search":
                    entries = page
                    total = None
                    last = not entries
                elif isinstance(page, dict):
                    entries = page.get(key)
                    total = page.get("total")
                    last = page.get(
                        "isLast",
                        offset + len(entries or []) >= total if type(total) is int else False,
                    )
                    if page.get("startAt", offset) != offset or type(total) is not int or total < 0:
                        raise ApiError("snapshot_invalid")
                else:
                    raise ApiError("snapshot_invalid")
                if not isinstance(entries, list) or not isinstance(last, bool):
                    raise ApiError("snapshot_invalid")
                if offset == 0:
                    first = (total, last)
                    first_boundary = entries[:1]
                if first is not None and total != first[0]:
                    totals_moved = True
                count += len(entries)
                if count > _http.MAX_ENTRIES:
                    raise ApiError("snapshot_limit")
                values.extend(entries)
                if last:
                    break
                if not entries:
                    raise ApiError("snapshot_partial")
                offset += len(entries)
            else:
                raise ApiError("page_limit")
            again = self.call(path, params={**arguments, "startAt": 0})
            start = (
                again
                if isinstance(again, list)
                else again.get(key)
                if isinstance(again, dict)
                else None
            )
            last_total = None if isinstance(again, list) else again.get("total")
            if (
                not totals_moved
                and first is not None
                and isinstance(start, list)
                and start[:1] == first_boundary
                and last_total == first[0]
            ):
                if first[0] is not None and len(values) != first[0]:
                    continue
                return values
        raise ApiError("snapshot_changed")


def number(value):
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, str))
        or not str(value).isdigit()
        or not 0 < int(value) < 10**18
    ):
        raise ValueError("jira_id_invalid")
    return int(value)
