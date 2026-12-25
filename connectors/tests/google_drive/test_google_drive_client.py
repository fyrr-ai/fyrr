"""The client: which responses are retried, which are final, and paging."""

import json
import sys
import threading

import pytest
import requests
from conftest import ALICE, BOB
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fake_drive import FakeDrive

from fyrr_connectors import _http, bundled, runtime
from fyrr_connectors._http import RetryPolicy
from fyrr_connectors.google_drive import client
from fyrr_connectors.google_drive.client import ApiError, Client


def _client() -> Client:
    return Client("{}", "https://www.googleapis.com")


def _files(path: str, _params: dict) -> bool:
    return path.endswith("/files")


@pytest.mark.parametrize(
    ("status", "reason"),
    [
        (429, "rateLimitExceeded"),
        (403, "userRateLimitExceeded"),
        (403, "rateLimitExceeded"),
        (503, ""),
    ],
)
def test_rate_limits_and_server_errors_are_retried(
    drive: FakeDrive, status: int, reason: str
) -> None:
    drive.fail(_files, status, reason, times=2)
    assert _client().get(ALICE, "files", corpora="user") == {"files": []}
    assert len(drive.requests) == 3
    assert len(drive.sleeps) == 2 and drive.sleeps[0] < drive.sleeps[1]


def test_retry_after_is_honored_and_bounded(drive: FakeDrive) -> None:
    drive.fail(_files, 429, retry_after="7")
    drive.fail(_files, 429, retry_after="900")
    with pytest.raises(ApiError) as caught:
        _client().get(ALICE, "files", corpora="user")
    assert caught.value.status == 429 and caught.value.transient
    assert 7 <= drive.sleeps[0] < 8.01
    assert len(drive.sleeps) == 1


def test_exhausted_retries_are_transient_failures(drive: FakeDrive) -> None:
    drive.fail(_files, 500, times=99)
    with pytest.raises(ApiError) as caught:
        _client().get(ALICE, "files", corpora="user")
    assert caught.value.transient and caught.value.status == 500
    assert len(drive.requests) == RetryPolicy.attempts


def test_transport_errors_are_retried(drive: FakeDrive, monkeypatch: pytest.MonkeyPatch) -> None:
    session = drive.session(ALICE)
    real, calls = session.get, []

    def flaky(*args, **kwargs):
        calls.append(1)
        if len(calls) < 3:
            raise requests.ConnectionError
        return real(*args, **kwargs)

    session.get = flaky
    monkeypatch.setattr(client, "authorized_session", lambda _key, _subject, _api: session)
    assert _client().get(ALICE, "files", corpora="user") == {"files": []}
    assert len(calls) == 3


@pytest.mark.parametrize(
    ("status", "reason"),
    [(403, "insufficientFilePermissions"), (404, "notFound"), (400, "invalid")],
)
def test_other_errors_are_final_and_carry_no_body(
    drive: FakeDrive, status: int, reason: str
) -> None:
    drive.fail(_files, status, reason, location="pageToken")
    with pytest.raises(ApiError) as caught:
        _client().get(ALICE, "files", corpora="user")
    error = caught.value
    assert (error.status, error.reason, error.location, error.transient) == (
        status,
        reason,
        "pageToken",
        False,
    )
    assert str(error) == f"drive_api_{status}_{reason}"
    assert len(drive.requests) == 1 and not drive.sleeps


def test_an_export_over_the_cap_is_refused_not_buffered(
    drive: FakeDrive, monkeypatch: pytest.MonkeyPatch
) -> None:
    drive.put("doc", b"x" * 64, owner=ALICE)
    assert _client().download(ALICE, "doc", "text/markdown") == b"x" * 64
    drive.fail(lambda _, params: params.get("alt") == "media", 206)
    with pytest.raises(ApiError, match="incomplete_download"):
        _client().download(ALICE, "doc", None)
    monkeypatch.setattr(client, "EXPORT_MAX_BYTES", 63)
    with pytest.raises(ApiError) as caught:
        _client().download(ALICE, "doc", "text/markdown")
    assert caught.value.reason == "exportSizeLimitExceeded" and not caught.value.transient


def test_a_malformed_key_is_reported_without_its_content() -> None:
    with pytest.raises(ValueError, match="google_drive_service_account_invalid"):
        Client("SENTINEL not json", "https://www.googleapis.com")


def test_sessions_are_delegated_to_the_user_with_the_read_only_scope() -> None:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048).private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    key = {
        "type": "service_account",
        "client_email": "sync@project.iam.gserviceaccount.example",
        "token_uri": "https://oauth2.googleapis.com/token",
        "private_key": private_key.decode(),
    }
    built = client.Credentials(key)
    credentials = client.authorized_session(built, ALICE, client.DRIVE).credentials
    assert credentials.scopes == [client.DRIVE_SCOPE]
    assert credentials._subject == ALICE
    directory = client.authorized_session(built, "admin@example.com", client.DIRECTORY).credentials
    assert directory.scopes == list(client.DIRECTORY_SCOPES)
    # Parsed once per API: another subject derives from the same credentials.
    other = client.authorized_session(built, BOB, client.DRIVE).credentials
    assert other._subject == BOB and len(built._built) == 2
    assert Client(json.dumps(key), "https://www.googleapis.com")._key == key


def test_a_missing_extra_fails_only_this_provider_with_a_clear_reason(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(sys.modules, "fyrr_connectors.google_drive", None)
    with pytest.raises(ImportError, match="google-drive\\] extra"):
        bundled.google_drive()
    providers = {p["entry_point"]: p for p in json.loads(runtime.discover())["providers"]}
    assert providers["google-drive"]["error"] == {"type": "provider_failure"}
    assert all("info" in p for name, p in providers.items() if name != "google-drive")


@pytest.mark.parametrize("status", [200, 403])
def test_json_response_body_is_bounded_and_closed(drive, monkeypatch, status):
    session = drive.session(ALICE)
    opened = []
    real = session.get

    def get(*args, **kwargs):
        response = real(*args, **kwargs)
        opened.append(response)
        return response

    session.get = get
    monkeypatch.setattr(client, "authorized_session", lambda *_: session)
    monkeypatch.setattr(_http, "MAX_RESPONSE", 8)
    if status != 200:
        drive.fail(_files, status, "insufficientFilePermissions")
    with pytest.raises(ApiError, match="response_limit"):
        _client().get(ALICE, "files", corpora="user")
    assert len(opened) == 1
    assert opened[0].raw.closed


@pytest.mark.parametrize("status", [201, 206])
def test_json_pages_require_http_200(drive, monkeypatch, status):
    monkeypatch.setattr(drive, "_answer", lambda *_: (status, {"files": []}))
    with pytest.raises(ApiError, match="drive_api_0_response_invalid"):
        list(_client().pages(ALICE, "files"))


def test_page_limit_refuses_an_incomplete_listing(drive, monkeypatch):
    for number in range(5):
        drive.put(f"doc-{number}", owner=ALICE)
    monkeypatch.setattr(_http, "MAX_PAGES", 1)
    with pytest.raises(ApiError, match="pagination_limit"):
        list(_client().pages(ALICE, "files", corpora="user", fields="nextPageToken,files(id)"))


def test_page_token_cycle_is_rejected(drive, monkeypatch):
    real = drive._answer

    def answer(subject, path, params):
        if path.endswith("/files"):
            return 200, {"files": [], "nextPageToken": "repeated"}
        return real(subject, path, params)

    monkeypatch.setattr(drive, "_answer", answer)
    pages = _client().pages(ALICE, "files", corpora="user", fields="nextPageToken,files(id)")
    with pytest.raises(ApiError, match="pagination_cycle"):
        # Limit the pre-fix run rather than letting an unbounded generator hang.
        for _ in range(3):
            next(pages)


def test_large_listing_completes_reconciliation(drive, index, monkeypatch):
    real = drive._answer
    total = 100_001

    def answer(subject, path, params):
        if path.endswith("/files"):
            start = int(params.get("pageToken", "0"))
            end = min(start + 100, total)
            body = {
                "files": [
                    {"id": f"doc-{number}", "ownedByMe": True} for number in range(start, end)
                ]
            }
            if end < total:
                body["nextPageToken"] = str(end)
            return 200, body
        return real(subject, path, params)

    monkeypatch.setattr(drive, "_answer", answer)
    assert set(index.listing(owners=[ALICE])) == {f"doc-{number}" for number in range(total)}


@pytest.mark.parametrize("kind", ["content", "permissions", "reconcile"])
def test_sync_paths_propagate_pagination_failure(drive, index, monkeypatch, kind):
    for number in range(5):
        drive.put(f"doc-{number}", owner=ALICE)
    monkeypatch.setattr(_http, "MAX_PAGES", 1)
    batches = []
    with pytest.raises(ApiError, match="pagination_limit"):
        for batch in index.run(kind, "sync", owners=[ALICE]):
            batches.append(batch)
    # Partial work must not be reported as a successful full read.
    assert all(not getattr(batch, "complete", False) for batch in batches)


def test_non_json_server_errors_keep_the_retry_policy(drive, monkeypatch):
    real = drive._answer
    calls = []

    def answer(subject, path, params):
        if path.endswith("/files"):
            calls.append(path)
            if len(calls) < 3:
                return 503, b"<html>upstream unavailable</html>"
        return real(subject, path, params)

    monkeypatch.setattr(drive, "_answer", answer)
    assert _client().get(ALICE, "files", corpora="user") == {"files": []}
    assert len(calls) == 3
    assert len(drive.sleeps) == 2


def test_worker_sessions_are_owned_by_each_thread(monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier

    barrier = Barrier(2)
    opened = []

    class Session:
        closed = False

        def close(self):
            self.closed = True

    def factory(*_):
        session = Session()
        opened.append(session)
        return session

    monkeypatch.setattr(client, "authorized_session", factory)
    shared = _client()

    def worker(subject):
        first = shared._session(subject, client.DRIVE)
        barrier.wait(timeout=5)
        assert not first.closed
        assert shared._session(subject, client.DRIVE) is first
        barrier.wait(timeout=5)
        return first

    with ThreadPoolExecutor(2) as pool:
        sessions = list(pool.map(worker, ["alice", "bob"]))
    assert sessions[0] is not sessions[1]
    assert len(opened) == 2


@pytest.mark.parametrize("limit", ["MAX_ENTRIES", "MAX_EDGES", "MAX_BYTES"])
def test_aggregate_limits_abort(limit, monkeypatch):
    from fyrr_connectors.google_drive import bounds

    monkeypatch.setattr(bounds, limit, 1)
    budget = bounds.Budget()
    with pytest.raises(ValueError, match="google_drive_aggregate_limit"):
        budget.add("large", edges=2)
        budget.add("large", edges=2)


def test_listing_over_aggregate_limit_never_completes(drive, index, monkeypatch):
    from fyrr_connectors.google_drive import bounds

    drive.put("doc", owner=ALICE)
    monkeypatch.setattr(bounds, "MAX_ENTRIES", 0)
    batches = []
    with pytest.raises(ValueError, match="google_drive_aggregate_limit"):
        for batch in index.run("reconcile", "sync", owners=[ALICE]):
            batches.append(batch)
    assert all(not getattr(batch, "complete", False) for batch in batches)


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("7", 7),
        ("Wed, 21 Oct 2015 07:28:00 GMT", 10),
        ("Wed, 21 Oct 2015 07:27:00 GMT", 0),
        # The other two HTTP date formats (RFC 9110, 5.6.7) are GMT too, asctime without a zone.
        ("Wednesday, 21-Oct-15 07:28:00 GMT", 10),
        ("Wed Oct 21 07:28:00 2015", 10),
        ("Wed Oct 21 07:27:00 2015", 0),
        ("Wed, 21 Oct 2015 07:28:00 garbage", None),
        ("Wed, 21 Oct 2015 07:28:00", None),
        ("soon", None),
        ("nan", None),
        ("-1", None),
    ],
)
def test_shared_retry_after_parser(value, expected, monkeypatch):
    from fyrr_connectors import _http

    monkeypatch.setattr(_http.time, "time", lambda: 1445412470)
    assert _http.retry_after(value) == expected


def test_jitter_never_carries_a_wait_past_the_cap(monkeypatch):
    from fyrr_connectors import _http

    sleeps = []
    monkeypatch.setattr(_http.time, "sleep", sleeps.append)
    monkeypatch.setattr(_http.random, "uniform", lambda low, high: high)
    retries = _http.Retries(
        _http.RetryPolicy(wait_cap=60, jitter=True, budget=300), ValueError("budget")
    )
    attempts = iter(retries)
    next(attempts)
    retries.wait = 60
    next(attempts)
    assert sleeps == [60]


def test_the_budget_is_read_against_one_clock_reading_per_attempt(monkeypatch):
    from fyrr_connectors import _http

    sleeps = []
    ticks = iter(0.25 * step for step in range(100))
    monkeypatch.setattr(_http.time, "sleep", sleeps.append)
    monkeypatch.setattr(_http.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(_http.random, "uniform", lambda low, high: high)
    retries = _http.Retries(_http.RetryPolicy(jitter=True, budget=300), ValueError("budget"))
    attempts = iter(retries)
    next(attempts)
    retries.wait = 299
    next(attempts)  # the jitter is clipped to what the budget leaves: 299.5 s after 0.5 s
    assert sleeps == [299.5]


def test_retry_after_over_remaining_budget_fails_without_sleep(monkeypatch):
    from fyrr_connectors import _http

    sleeps = []
    monkeypatch.setattr(_http.time, "sleep", sleeps.append)
    retries = _http.Retries(_http.RetryPolicy(budget=1), ValueError("budget"))
    attempts = iter(retries)
    next(attempts)
    retries.wait = 2
    with pytest.raises(ValueError, match="budget"):
        next(attempts)
    assert sleeps == []


@pytest.mark.parametrize("limit", ["MAX_BYTES", "MAX_MEMBERS_BYTES"])
def test_members_over_aggregate_limit_emit_no_snapshot(drive, index, monkeypatch, limit):
    from fyrr_connectors.google_drive import bounds

    monkeypatch.setattr(bounds, limit, 0)
    batches = []
    with pytest.raises(ValueError, match="google_drive_aggregate_limit"):
        for batch in index.run("members", "sync", owners=[ALICE]):
            batches.append(batch)
    assert batches == []


def test_run_reuses_executor_and_closes_sessions(drive, index, monkeypatch):
    from fyrr_connectors.google_drive import connector

    pools, sessions, closed = [], [], []
    original_pool = connector.ThreadPoolExecutor
    original_session = client.authorized_session

    def pool(*args):
        created = original_pool(*args)
        pools.append(created)
        return created

    def session(*args):
        created = original_session(*args)
        sessions.append(created)
        close = created.close

        def finish():
            closed.append(created)
            close()

        created.close = finish
        return created

    monkeypatch.setattr(connector, "ThreadPoolExecutor", pool)
    monkeypatch.setattr(client, "authorized_session", session)
    for number in range(105):
        drive.put(f"doc-{number}", owner=ALICE)
    list(index.run("content", "fixed", owners=[ALICE]))
    assert len(pools) == 1
    assert sessions and len(sessions) <= 9
    assert len(closed) == len(sessions)


def test_thread_sessions_keep_subject_api_pairs_until_shutdown(monkeypatch):
    opened = []

    class Session:
        closed = False

        def close(self):
            self.closed = True

    def factory(*args):
        result = Session()
        opened.append(result)
        return result

    monkeypatch.setattr(client, "authorized_session", factory)
    shared = _client()
    first = shared._session(ALICE, client.DRIVE)
    shared._session("admin", client.DRIVE)
    shared._session("admin", client.DIRECTORY)
    assert shared._session(ALICE, client.DRIVE) is first
    assert len(opened) == 3 and not any(session.closed for session in opened)
    shared.close()
    assert all(session.closed for session in opened)


@pytest.mark.parametrize("group_count", [20, 101])
def test_large_domain_counts_members_as_edges(drive, index, monkeypatch, group_count):
    from fyrr_connectors.google_drive.connector import GoogleDrive

    def directory(self, path, key, **params):
        if key == "groups":
            yield from ({"email": f"group-{number}@example.com"} for number in range(group_count))
        else:
            yield from (
                {"email": f"user-{number}@example.com", "type": "USER"} for number in range(10_000)
            )

    def users(self):
        yield from ({"primaryEmail": f"user-{number}@example.com"} for number in range(10_000))

    monkeypatch.setattr(GoogleDrive, "_directory", directory)
    monkeypatch.setattr(GoogleDrive, "_directory_users", users)
    batches = []
    if group_count == 101:
        with pytest.raises(ValueError, match="google_drive_aggregate_limit"):
            for batch in index.run("members", "sync", owners=[ALICE]):
                batches.append(batch)
        assert batches == []
    else:
        batches = list(index.run("members", "sync", owners=[ALICE]))
        assert sum(len(batch.users) for batch in batches) == 10_000
        assert sum(len(batch.groups) for batch in batches) == 21
        assert batches[-1].last


def test_folders_budget_tracks_retained_evidence(monkeypatch):
    from fyrr_connectors.google_drive import bounds
    from fyrr_connectors.google_drive.feeds import Feed, Folders

    monkeypatch.setattr(bounds, "MAX_ENTRIES", 1)
    monkeypatch.setattr(bounds, "MAX_BYTES", 150)
    feed = Feed("user", ALICE)
    folders = Folders(_client(), [])
    for _ in range(1000):
        folders.learn(feed, {"id": "folder", "parents": ["parent"], "unused": "x" * 1000})
    assert folders._budget.entries == 1
    initial = folders._budget.bytes
    folders.learn(feed, {"id": "folder", "parents": ["longer-parent"]})
    assert folders._budget.bytes == initial + len("longer-")
    with pytest.raises(ValueError, match="google_drive_aggregate_limit"):
        folders.learn(feed, {"id": "second"})
    assert (ALICE, "second") not in folders._parents


@pytest.mark.parametrize("header", ["0", "Wed, 21 Oct 2015 07:28:00 GMT"])
def test_retry_after_does_not_shorten_backoff(drive, header):
    drive.fail(_files, 429, retry_after=header, times=2)
    _client().get(ALICE, "files", corpora="user")
    assert 1 <= drive.sleeps[0] <= 2
    assert 2 <= drive.sleeps[1] <= 3


def test_cumulative_retry_wait_budget_exhaustion(monkeypatch):
    from fyrr_connectors import _http

    now, sleeps = [0.0], []

    def sleep(delay):
        sleeps.append(delay)
        now[0] += delay

    monkeypatch.setattr(_http.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(_http.time, "sleep", sleep)
    retries = _http.Retries(_http.RetryPolicy(budget=5), ValueError("budget"))
    attempts = iter(retries)
    next(attempts)
    retries.wait = 3
    next(attempts)
    retries.wait = 3
    with pytest.raises(ValueError, match="budget"):
        next(attempts)
    assert sleeps == [3] and now[0] == 3


@pytest.mark.parametrize("kind", ["content", "permissions"])
def test_a_feeds_sessions_close_when_its_loop_ends(drive, index, monkeypatch, kind):
    """While Bob's feed is read (a content or permission sync), no session
    acting as Alice is still open, and every session is closed at the end."""
    sessions = []

    class Tracked:
        def __init__(self, subject):
            self.subject, self.closed = subject, False
            self.inner = drive.session(subject)

        def get(self, *args, **kwargs):
            return self.inner.get(*args, **kwargs)

        def close(self):
            self.closed = True
            self.inner.close()

    def factory(_credentials, subject, _api):
        sessions.append(Tracked(subject))
        return sessions[-1]

    monkeypatch.setattr(client, "authorized_session", factory)
    drive.put("mine", b"Alice writes.", owner=ALICE)
    drive.put("bobs", b"Bob writes.", owner=BOB)
    open_as_alice = []
    drive.after(
        lambda path, params: (
            path.endswith("/changes/startPageToken") and drive.requests[-1][0] == BOB
        ),
        lambda: open_as_alice.append([s for s in sessions if s.subject == ALICE and not s.closed]),
    )
    list(index.run(kind, "sync" if kind == "permissions" else "fixed"))
    assert open_as_alice == [[]]
    assert sessions and all(session.closed for session in sessions)


@pytest.mark.parametrize("kind", ["content", "reconcile"])
def test_no_more_sessions_are_open_than_when_none_closed_and_all_close(
    drive, index, monkeypatch, kind
):
    """Kept to the end, every (thread, user) pair would hold a session: no
    more are open at once, fewer when a feed's exports ran on other
    threads. The listing's sessions are closed before its last part is
    handed over, every other one at the end."""
    owners = [f"user{number}@example.com" for number in range(6)]
    opened, closed = [], set()

    class Tracked:
        def __init__(self, subject):
            self.subject, self.inner = subject, drive.session(subject)

        def get(self, *args, **kwargs):
            return self.inner.get(*args, **kwargs)

        def close(self):
            closed.add(id(self))
            self.inner.close()

    most = 0

    pairs = set()

    def factory(_credentials, subject, _api):
        nonlocal most
        pairs.add((threading.get_ident(), subject))
        opened.append(Tracked(subject))
        most = max(most, sum(id(s) not in closed for s in opened))
        return opened[-1]

    monkeypatch.setattr(client, "authorized_session", factory)
    for number, owner in enumerate(owners):
        drive.user(owner)
        drive.put(f"doc{number}", b"Text.", owner=owner)
    for batch in index.run(kind, owners=owners):
        if kind == "reconcile" and batch.last:
            assert {id(s) for s in opened} == closed
    assert 0 < most <= len(pairs)
    if kind == "content":
        assert most < len(pairs)
    assert {id(s) for s in opened} == closed


#: Sessions a run of six users opens, each asking for one token: what the
#: connector opened before it closed sessions early (#765).
TOKENS_BEFORE = {"content": 12, "permissions": 9, "members": 1, "reconcile": 6}


@pytest.mark.parametrize("kind", sorted(TOKENS_BEFORE))
def test_a_run_asks_for_no_more_tokens_than_before(drive, index, monkeypatch, kind):
    owners = [f"user{number}@example.com" for number in range(6)]
    used = []

    class Tracked:
        def __init__(self, subject):
            self.inner = drive.session(subject)

        def get(self, *args, **kwargs):
            # A session asks for its token with its first request.
            if self not in used:
                used.append(self)
            return self.inner.get(*args, **kwargs)

        def close(self):
            self.inner.close()

    monkeypatch.setattr(client, "authorized_session", lambda _c, subject, _a: Tracked(subject))
    for number, owner in enumerate(owners):
        drive.user(owner)
        drive.put(f"doc{number}", b"Text.", owner=owner)
    # Read as its first member, after that user's own feed.
    drive.drive("drive-team", "Team", owners[:1])
    drive.put("team", b"Team notes.", drive="drive-team")
    mode = "sync" if kind in ("permissions", "members") else "fixed"
    list(index.run(kind, mode, owners=owners))
    assert len(used) <= TOKENS_BEFORE[kind]
