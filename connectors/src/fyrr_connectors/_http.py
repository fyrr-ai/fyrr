"""Shared HTTP resources and retries; providers own response classification."""

from __future__ import annotations

import json
import math
import random
import re
import time
from collections.abc import Iterator, Mapping
from contextvars import ContextVar
from dataclasses import dataclass
from datetime import UTC
from email.utils import parsedate_to_datetime
from functools import wraps
from urllib.parse import urlsplit

import requests
import urllib3

#: Bounds of one provider read, shared by every client.
MAX_RESPONSE = 16 << 20
MAX_PAGES = 10_000
MAX_ENTRIES = 100_000
#: The zone-less HTTP date: `Sun Nov  6 08:49:37 1994`.
ASCTIME = re.compile(r"[A-Z][a-z]{2} [A-Z][a-z]{2} [ 0-9]\d \d\d:\d\d:\d\d \d{4}")

#: Google answers 403, not 429, with one of these reasons when a quota per minute is used up.
RATE_LIMIT_REASONS = frozenset({"userRateLimitExceeded", "rateLimitExceeded"})


# Leave time to send a diagnosis before the worker's ten-second deadline.
CHECK_SECONDS = 9.5


@dataclass
class CheckBudget:
    deadline: float
    remaining: int = 8
    # Source checks make one attempt. A sync may reserve time for retries.
    retry_seconds: float | None = None

    def consume(self) -> None:
        if not self.remaining:
            raise CheckLimit
        self.remaining -= 1


check_budget: ContextVar[CheckBudget | None] = ContextVar("check_budget", default=None)


def source_check_budget() -> CheckBudget | None:
    budget = check_budget.get()
    return budget if budget is not None and budget.retry_seconds is None else None


def request_timeout(default):
    budget = check_budget.get()
    if budget is None:
        return default
    seconds = budget.deadline - time.monotonic()
    if seconds <= 0:
        raise TimeoutError
    if budget.retry_seconds is not None:
        # Count each HTTP request, including redirects and retries.
        budget.consume()
        connect, read = default
        return urllib3.util.Timeout(connect=connect, read=read, total=seconds)
    return urllib3.util.Timeout(total=seconds)


class CheckLimit(Exception):
    pass


class MissingPermission(Exception):
    """Only a known permission name may be passed to the host."""


class ApiError(Exception):
    """A value-free provider diagnostic with its HTTP status and retry result."""

    def __init__(self, message: str, *, status: int = 0, transient: bool = False):
        super().__init__(message)
        self.status = status
        self.transient = transient


def session(headers: Mapping[str, str] | None = None) -> requests.Session:
    opened = requests.Session()
    opened.headers.update(headers or {})
    return opened


def seconds(value: str) -> float | None:
    try:
        result = float(value)
    except ValueError:
        return None
    return result if math.isfinite(result) and result >= 0 else None


def retry_after(value: str) -> float | None:
    numeric = seconds(value)
    if numeric is not None:
        return numeric
    try:
        date = parsedate_to_datetime(value)
        if date.tzinfo is None:
            # All three HTTP date formats are GMT (RFC 9110, 5.6.7); only asctime names no
            # zone. Any other date without a zone, or with one that is unknown, is invalid.
            if ASCTIME.fullmatch(value) is None:
                return None
            date = date.replace(tzinfo=UTC)
        return max(0.0, date.timestamp() - time.time())
    except (ValueError, TypeError, OverflowError):
        return None


@dataclass(frozen=True, kw_only=True)
class RetryPolicy:
    attempts: int = 6
    #: The longest wait a response may ask for; longer ones fail at once.
    wait_cap: float = math.inf
    #: Up to a second of random wait before each repeat.
    jitter: bool = False
    #: Seconds of waiting, in all, before the operation fails.
    budget: float = 300
    retry_statuses: tuple[int, ...] = (429,)
    server_error: str = "transient_failure"
    status_errors: tuple[tuple[int, str], ...] = ()

    def retryable(self, status: int) -> bool:
        return status in self.retry_statuses or status >= 500


class Retries:
    """Serial attempts; a response can override the next wait with Retry-After."""

    def __init__(self, policy: RetryPolicy, error: Exception, wait: float = 0):
        self.policy, self.error, self.wait = policy, error, wait
        self.attempt, self.refreshed = 0, False

    def __iter__(self) -> Iterator[int]:
        began = time.monotonic()
        budget = check_budget.get()
        for attempt in range(self.policy.attempts):
            wait, elapsed = self.wait, time.monotonic() - began
            if wait > self.policy.wait_cap:
                raise self.error
            if attempt and self.policy.jitter:
                # The jitter never carries a wait past the cap or the budget.
                room = min(self.policy.wait_cap, self.policy.budget - elapsed)
                wait += max(0.0, min(random.uniform(0, 1), room - wait))
            if budget is not None and budget.retry_seconds is not None:
                now = time.monotonic()
                if not budget.remaining or now >= budget.deadline:
                    raise CheckLimit
                if attempt:
                    if wait > budget.retry_seconds or now + wait >= budget.deadline:
                        raise self.error
                    budget.retry_seconds -= wait
            if wait:
                if wait + elapsed > self.policy.budget:
                    raise self.error
                time.sleep(wait)
            self.wait = 2**attempt
            self.attempt = attempt
            if budget is not None and budget.retry_seconds is not None:
                started = time.monotonic()
                yield attempt
                # A successful request returns without resuming the iterator.
                budget.retry_seconds -= time.monotonic() - started
            else:
                yield attempt


@dataclass
class Retry:
    error: Exception
    wait: float | None = None
    #: The server refused the request for its rate limit: it did nothing with it.
    refusal: bool = False


def unsent(error: Exception) -> bool:
    """Whether a transport failure came before the request left: the connection was never made."""
    if isinstance(error, requests.ConnectTimeout):
        return True
    if isinstance(error, requests.ConnectionError) and error.args:
        reason = getattr(error.args[0], "reason", None)
        return isinstance(
            reason, (urllib3.exceptions.NewConnectionError, urllib3.exceptions.ConnectTimeoutError)
        )
    return False


def retry(policy: RetryPolicy, transport_error, budget_error=None):
    """Retry a provider operation while keeping its exceptions and wait policy.

    A call made with `_unsent_only=True` repeats only after a failed connection or a rate-limit
    refusal, never after another answer or a failure that may have come after the request was
    sent."""

    def decorate(operation):
        @wraps(operation)
        def run(self, *args, _initial_wait=0, _unsent_only=False, **kwargs):
            if budget := source_check_budget():
                # A nested installation-token request consumes its own attempt.
                budget.consume()
                try:
                    result = operation(
                        self, *args, _retry=Retries(policy, transport_error()), **kwargs
                    )
                except (requests.RequestException, OSError) as error:
                    # requests wraps a read timeout in ConnectionError when streaming.
                    if isinstance(error, (requests.Timeout, TimeoutError)) or (
                        error.args
                        and isinstance(error.args[0], urllib3.exceptions.ReadTimeoutError)
                    ):
                        raise TimeoutError("source_check_timeout") from None
                    raise ValueError("transport_failure") from None
                if isinstance(result, Retry):
                    raise result.error
                return result
            retries = Retries(policy, (budget_error or transport_error)(), _initial_wait)
            failure = transport_error()
            for _ in retries:
                try:
                    result = operation(self, *args, _retry=retries, **kwargs)
                    if not isinstance(result, Retry):
                        return result
                    if _unsent_only and not result.refusal:
                        raise result.error
                    failure = result.error
                    if budget_error is None:
                        retries.error = failure
                    if result.wait is not None:
                        retries.wait = result.wait
                except (requests.RequestException, OSError) as error:
                    if _unsent_only and not unsent(error):
                        raise transport_error() from None
                    failure = transport_error()
            raise failure from None

        return run

    return decorate


def response(opened, method, url, token=None, *, headers=None, timeout=(10, 30), **kwargs):
    if token is not None:
        headers = {**(headers or {}), "Authorization": f"Bearer {token}"}
    return opened.request(
        method,
        url,
        headers=headers,
        timeout=request_timeout(timeout),
        stream=True,
        allow_redirects=False,
        **kwargs,
    )


def google_error(response, limit_error: Exception) -> tuple[str, str]:
    """Google's first error reason and location, if the body has them."""
    data = read_body(response, MAX_RESPONSE, limit_error)
    try:
        first = json.loads(data)["error"]["errors"][0]
        return str(first.get("reason", "")), str(first.get("location", ""))
    except (ValueError, KeyError, IndexError, TypeError, AttributeError):
        return "", ""


def _quota_used_up(response) -> bool:
    """Whether the answer refuses a request for a quota per minute without naming a time."""
    status = response.status_code
    if status not in (403, 429) or "Retry-After" in response.headers:
        return False
    return status == 429 or _has_quota_reason(response)


def _has_quota_reason(response) -> bool:
    try:
        return google_error(response, ValueError())[0] in RATE_LIMIT_REASONS
    except (requests.RequestException, OSError, ValueError):
        return False


def json_response(response, retries, error, limit, http_error=None, *, quota=False):
    """Strict JSON/200 status handling, with provider-selected diagnostics. `quota`: whether to
    wait for a used-up quota per minute."""
    policy, status = retries.policy, response.status_code

    def failure(code):
        if http_error is not None:
            return http_error(status, code)
        exc = error(code)
        exc.status = status
        # Google's 403 for a used-up quota, where the caller cannot wait for it.
        exc.transient = status == 403 and _has_quota_reason(response)
        return exc

    if quota and _quota_used_up(response):
        # 4 to 64 seconds, 124 in all, to outlast the minute.
        return Retry(failure("rate_limited"), 4 * 2**retries.attempt)
    if policy.retryable(status):
        wait = None
        if status == 429:
            wait = retry_after(response.headers.get("Retry-After", ""))
            if wait is None or wait > policy.budget:
                raise failure("rate_header_invalid")
        code = "rate_limited" if status == 429 else policy.server_error
        return Retry(failure(code), wait)
    if status != 200:
        raise failure(dict(policy.status_errors).get(status, "http_failure"))
    return decode_json(
        read_body(response, limit, error("response_limit")), error("response_invalid")
    )


def decode_json(data: bytes, error: Exception):
    try:
        return json.loads(data)
    except (ValueError, UnicodeError):
        raise error from None


def _reject_constant(value: str) -> None:
    raise ValueError


def _unique_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    data = dict(pairs)
    if len(data) != len(pairs):
        raise ValueError
    return data


def strict_json(raw: bytes, invalid: ValueError):
    try:
        return json.loads(
            raw.decode(), object_pairs_hook=_unique_keys, parse_constant=_reject_constant
        )
    except (ValueError, RecursionError):
        raise invalid from None


def bearer_token(raw: bytes, invalid: ValueError, *, salesforce: bool = False) -> tuple[str, float]:
    data = strict_json(raw, invalid)
    if (
        not isinstance(data, dict)
        or "error" in data
        or not isinstance(kind := data.get("token_type", "Bearer"), str)
        or kind.lower() != "bearer"
        or not isinstance(token := data.get("access_token"), str)
        or not re.fullmatch(r"[A-Za-z0-9._~+!/-]+=*", token)
        or ("!" in token and not salesforce)
    ):
        raise invalid
    # Salesforce session tokens can contain ! and omit a lifetime. Renew those on 401.
    if salesforce and "expires_in" not in data:
        return token, math.inf
    seconds = data.get("expires_in")
    if type(seconds) is not int or not 0 < seconds <= 2**31 - 1:
        raise invalid
    return token, seconds


def entries(value, error: Exception, item_type=dict):
    if not isinstance(value, list) or any(not isinstance(item, item_type) for item in value):
        raise error
    return value


def read_body(response: requests.Response, limit: int, error: Exception) -> bytes:
    # By default urllib3 1.26 takes a body shorter than its Content-Length for a whole one.
    response.raw.enforce_content_length = True
    data = bytearray()
    for part in response.iter_content(64 << 10):
        if len(data) + len(part) > limit:
            raise error
        data.extend(part)
    return bytes(data)


def next_link(headers, origin, path, error, alias=None):
    """The one `next` link of a page: on `origin`, at `path` or at `alias`, the
    other name the API gives the same resource."""
    links = requests.utils.parse_header_links(headers.get("Link", ""))
    following = [link.get("url", "") for link in links if link.get("rel") == "next"]
    if not following:
        return None
    target, source = urlsplit(following[0]), urlsplit(origin)
    if (
        len(following) != 1
        or (target.scheme, target.netloc) != (source.scheme, source.netloc)
        or target.path not in (path, alias)
    ):
        raise error
    return target
