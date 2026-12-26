"""Cursor recovery across channel migration, listing and runs that are stopped."""

import json
from dataclasses import replace
from itertools import pairwise

import pytest
from slack_kit import Index

from fyrr_connectors.slack import client, connector

HOUR = 3600 * 1_000_000


@pytest.mark.parametrize("max_rows", [1])
def test_slack_migration_restart_after_delete_ack_has_replacement(slack, slack_index, max_rows):
    parent = slack.post(text="Old parent.")
    old = next(iter(slack_index.sync()))
    slack_index.limits = replace(slack_index.limits, max_rows=max_rows)
    slack.post(seconds=7200, text="New tail.")
    slack.post(thread=parent["ts"], text="Late reply.")
    replacement = old.replace(":window:", ":thread:")
    deleted = False
    for _ in range(2):
        iterator = iter(slack_index.run(cursor=slack_index.cursor))
        for batch in iterator:
            existed = replacement in slack_index.published
            changes = slack_index.apply(batch)
            if any(item["op"] == "delete" and item["root_id"] == old for item in changes):
                assert replacement in slack_index.published
                if not existed:
                    roots = [item["root_id"] for item in changes]
                    assert roots.index(replacement) < roots.index(old)
                deleted = True
                break  # Crash immediately after acknowledgment of the delete.
        iterator.close()
        if deleted:
            break
    assert deleted
    slack_index.sync()
    assert replacement in slack_index.published
    assert any(
        "Late reply." in section["text"]
        for section in slack_index.published[replacement]["sections"]
    )


class Stopped(BaseException):
    """The worker is killed at its `--timeout`."""


@pytest.fixture
def sync(slack, monkeypatch):
    """Runs a sync with three seconds a request, stopped after `limit` of them: the batches it
    handed over, or None where it was stopped."""
    monkeypatch.setattr(client.time, "monotonic", lambda: 3 * len(slack.requests))
    slack.page_size = 100

    def run(index, limit):
        answer = slack.handle
        end = len(slack.requests) + limit

        def handle(*request):
            if len(slack.requests) == end:
                raise Stopped
            return answer(*request)

        monkeypatch.setattr(slack, "handle", handle)
        batches = 0
        try:
            for batch in index.run(cursor=index.cursor):
                index.apply(batch)
                batches += 1
        except Stopped:
            return None
        finally:
            monkeypatch.setattr(slack, "handle", answer)
        return batches

    return run


@pytest.mark.parametrize("stop", ["reply error", "checkpoint"])
def test_corrected_conversations_stay_whole_after_a_partial_import(slack, slack_index, sync, stop):
    slack.post(text="Seed.")
    count = 5 if stop == "reply error" else 24
    for n in range(count):
        if stop == "checkpoint" or n == 0:
            parent = slack.post(text="Question.", seconds=400)
            slack.post(text="Answer.", thread=parent["ts"])
        slack.post(text="First.", seconds=86400 if stop == "reply error" else 400)
        middle = slack.post(text="Middel.")
        slack.edit("C001", middle["ts"], "Middle.")
        slack.post(text="Last.")
    if stop == "reply error":
        parent = slack.post(text="Question.", seconds=400)
        slack.post(text="Answer.", thread=parent["ts"])
        slack.fail("conversations.replies", "internal_error")
        with pytest.raises(client.ApiError):
            slack_index.sync()
        assert len(slack_index.published) == 1
    else:
        assert sync(slack_index, 29) is None
        assert slack_index.cursor
    for _ in range(2):
        slack_index.sync()
        conversations = [
            [section["text"] for section in doc["sections"]]
            for key, doc in slack_index.published.items()
            if ":window:" in key
        ]
        assert conversations.count(["First.", "Middle.", "Last."]) == count
        assert len(slack_index.published) == (8 if stop == "reply error" else 49)
        slack_index.cursor = None


def talk(slack, channel, threads, windows=True):
    """Threads, each with a window before it and one around it, or none after the first."""
    for number in range(threads):
        if windows or not number:
            slack.post(channel, f"Note {number}.", seconds=2000)
        parent = slack.post(channel, f"Question {number}.", seconds=60 if windows else 2000)
        if windows:
            slack.post(channel, f"More {number}.", seconds=60)
        slack.post(channel, f"Answer {number}.", thread=parent["ts"])


def test_quiet_channel_after_retention(slack, slack_index):
    slack_index.limits = replace(slack_index.limits, retention_days=1)
    talk(slack, "C001", 40, windows=False)
    slack_index.sync()
    slack.clock += 48 * HOUR
    slack_index.sync()
    # A complete listing expires the whole channel, including its last window.
    slack_index.revisions.clear()
    slack_index.published.clear()
    for _ in range(2):
        slack.requests.clear()
        slack.clock += HOUR // 4
        changes = slack_index.sync()
        assert len(slack.requests) == 4
        assert not changes
    slack.post(text="Back again.")
    assert len(slack_index.sync()) == 1


def old_threads(slack, channel):
    slack.page_size = 100
    for _ in range(105):
        parent = slack.post(channel)
        slack.post(channel, thread=parent["ts"])
    slack.clock += 4 * 24 * HOUR


@pytest.mark.parametrize("recent", [False, True])
def test_returning_channel_recovers_unexpired_history(slack, slack_index, recent):
    slack_index.limits = replace(slack_index.limits, retention_days=1)
    old = slack.post(text="Old.")
    parent = slack.post(seconds=400)
    old_threads(slack, "C001")
    slack.edit("C001", old["ts"], "Edited.")
    slack.post(thread=parent["ts"], text="New reply.")
    slack.clock += 23 * HOUR
    if recent:
        slack.post(text="Recent.")
    slack_index.sync()

    # Only the listing ran while the channel was out of scope.
    slack_index.scope["exclude"] = ["C001"]
    assert not slack_index.listing()
    slack_index.revisions.clear()
    slack_index.published.clear()
    del slack_index.scope["exclude"]
    restored = {c["sections"][-1]["text"] for c in slack_index.sync().values()}
    assert {"Edited.", "New reply."} <= restored
    assert ("Recent." in restored) == recent


@pytest.mark.parametrize("width", [None, 11, 32])
def test_expired_threads_take_turns_after_reply_edits(slack, slack_index, monkeypatch, width):
    channel = "C001"
    if width:
        import zlib

        channel = rooms(slack, width)[0]
        compress = zlib.compress
        monkeypatch.setattr(zlib, "compress", lambda raw: compress(raw, level=0))
    slack_index.limits = replace(slack_index.limits, retention_days=1)
    first = slack.post(channel, "Old.")
    slack.post(channel, "Same window.")
    parent = slack.post(channel, seconds=400)
    reply = slack.post(channel, thread=parent["ts"])
    old_threads(slack, channel)
    slack_index.sync()
    seen = set()
    for turn in range(2):
        # The writer drops the entire expired history after each delivery.
        slack_index.revisions.clear()
        slack_index.published.clear()
        if turn:
            slack.edit(channel, first["ts"], "Edited.")
            slack.edit(channel, reply["ts"], "Edited reply.")
        slack.requests.clear()
        slack.clock += 13 * HOUR
        changes = slack_index.sync()
        assert len(slack_index.cursor.encode()) <= 16384
        if width and not turn:
            assert '"packed"' in slack_index.cursor
            # Give this channel the next sweep without waiting for 299 others.
            slack_index.scope["include"] = [channel]
        calls = [p["ts"] for method, p in slack.requests if method == "conversations.replies"]
        assert len(calls) <= 100
        seen.update(calls)
    assert len(seen) == 106
    texts = [[s["text"] for s in c["sections"]] for c in changes.values()]
    assert ["Edited.", "Same window."] in texts
    assert ["Body.", "Edited reply."] in texts


def test_a_first_sync_that_is_stopped_goes_on(slack, slack_index, sync):
    """Two channels that take 100 requests, in runs of 40: each goes on where the last one
    stopped, also in the rotation of a window with 11 threads behind it, and what they publish
    is what one run publishes."""
    slack.channel("C002", "design")
    talk(slack, "C001", 12)
    talk(slack, "C002", 12, windows=False)
    slack.post("C002", "Last.", seconds=2000)
    whole = Index(slack)
    assert sync(whole, 200) == 4  # Handed over after one, two and four minutes.
    published = []
    while sync(slack_index, 40) is None:
        published.append(len(slack_index.published))
        assert len(published) < 7, published
    assert published == sorted(published)
    assert slack_index.revisions == whole.revisions
    assert slack_index.sync() == {}
    # The windows due in the next runs find an edit in a thread behind them, whose turn is later.
    slack.edit("C002", slack.messages["C002"][-4]["ts"], "Edited.")
    assert len(slack_index.sync() | slack_index.sync()) == 1


def test_a_rotation_that_is_stopped_goes_on_after_the_news(slack, slack_index, sync):
    """After 30 hours every published window and thread is due, more than a run can read, and
    a large channel is new. A new message arrives with the first run, and the runs read each
    due one, none twice in a run."""
    slack.channel("C002", "design")
    for channel in ("C001", "C002"):
        talk(slack, channel, 12)
    slack_index.sync()
    slack.channel("C000", "new")
    talk(slack, "C000", 12)
    slack.clock += 30 * 3600 * 1_000_000
    edited = [(key, item["ts"]) for key in ("C001", "C002") for item in slack.messages[key]]
    for index, message in enumerate(edited):
        slack.edit(*message, f"Edited {index}.")
    slack.post("C002", "News.")

    def texts():
        documents = slack_index.published.values()
        return {section["text"] for item in documents for section in item["sections"]}

    threads, runs, ended = [], 0, None
    while ended is None:
        slack.requests.clear()
        ended = sync(slack_index, 95)
        assert "News." in texts()
        runs += 1
        assert runs < 5
        replies = [params["ts"] for method, params in slack.requests if method.endswith("replies")]
        ranges = [
            (params["channel"], params["oldest"])
            for method, params in slack.requests
            if method.endswith("history") and params["oldest"] != params["latest"]
        ]
        assert len(replies) == len(set(replies)) and len(ranges) == len(set(ranges))
        threads += replies
    assert {f"Edited {index}." for index in range(96)} <= texts()
    assert len(set(threads)) == 36


@pytest.mark.parametrize("gone", ["before", "behind"])
@pytest.mark.parametrize("listed", [False, True])
def test_a_first_reply_beside_a_deleted_window_is_found(slack, slack_index, gone, listed):
    """An alert of a bot stands between two windows. It gets a reply, one of the two is deleted,
    and so many follow that the cursor does not name that one any more. The reply is of a user
    whom Slack calls a bot, but not in the message: only its time tells that it is new."""
    slack.user("U00B", is_bot=True)
    slack.post(text="First.")
    windows = {"before": slack.post(text="Before.", seconds=400)}
    alert = slack.post(text="Alert.", seconds=400, bot=True)["ts"]
    windows["behind"] = slack.post(text="Behind.", seconds=400)
    slack.clock += 2 * HOUR
    slack_index.sync()
    slack.post(text="Seen.", thread=alert, user="U00B")
    slack.remove("C001", windows[gone]["ts"])
    for number in range(8):
        slack.post(text=f"Later {number}.", seconds=400 if number else 7200)
    slack_index.sync()
    if listed:
        for key in slack_index.revisions.keys() - slack_index.listing():
            del slack_index.revisions[key]
    slack.clock += 12 * HOUR
    slack_index.sync()
    assert "slack:T001:C001:thread:" + alert.replace(".", "") in slack_index.revisions


@pytest.mark.parametrize("edited", [False, True])
def test_what_the_news_left_out_is_read_at_the_end_of_a_sweep(
    slack, slack_index, sync, monkeypatch, edited
):
    """Nine alerts behind the newest window get a reply of a user whom Slack calls a bot, but
    not in the message, or have one of a person, of which the last gets a text. The cursor of
    the next run names no window, so its news begin after the alerts, and those of the others
    look for later changes. The alerts are not among the threads that a run reads for their
    edits, and take more than one run of 30 requests."""
    monkeypatch.setattr("fyrr_connectors.slack.connector.AGAIN", 0)
    slack.user("U00B", is_bot=True)
    for number in range(60):
        slack.post(text=f"Window {number}.", seconds=400)
    alerts = [slack.post(text="Alert.", bot=True, seconds=61)["ts"] for _ in range(9)]
    files = [slack.post(text="", thread=alert) for alert in alerts if edited]
    slack.clock += 2 * HOUR
    slack_index.sync()
    for file in files[-1:]:
        file["text"] = "Seen."
    for alert in alerts if not edited else ():
        slack.post(text="Seen.", thread=alert, user="U00B")
    state = json.loads(slack_index.cursor)
    del state["channels"]["C001"]["anchors"]
    slack_index.cursor = json.dumps(state)
    for _ in range(2):
        slack.clock += 2 * HOUR
        slack_index.sync()
    assert len(slack_index.published) == 60
    slack.clock += 12 * HOUR
    runs = 1
    while sync(slack_index, 30) is None:
        runs += 1
        assert runs < 12
    assert len(slack_index.published) == (61 if edited else 69)


@pytest.mark.parametrize("more", [False, True])
def test_a_first_reply_is_found_when_the_first_window_goes(slack, slack_index, monkeypatch, more):
    """An alert is read by the sweep, then gets a reply, then the time before the first window
    is looked through, in part if there is `more` than a run reads, and only then the alert
    belongs to it."""
    monkeypatch.setattr("fyrr_connectors.slack.connector.AGAIN", 1)
    slack.user("U00B", is_bot=True)
    early = [slack.post(text="Alert.", bot=True)["ts"] for _ in range(2 if more else 0)]
    first = slack.post(text="First.")["ts"]
    alert = slack.post(text="Alert.", bot=True, seconds=60)["ts"]
    for number in range(60):
        slack.post(text=f"Window {number}.", seconds=400)
    slack.clock += 2 * HOUR
    slack_index.sync()
    slack.clock += 12 * HOUR
    slack_index.sync()
    state = json.loads(slack_index.cursor)
    place = state["channels"]["C001"]
    place.update(windows=place["anchors"][0][0], start=place["start"] - 12 * HOUR)
    slack_index.cursor = json.dumps(state)
    slack.clock += HOUR
    for parent in (*early, alert):
        slack.post(text="Seen.", thread=parent, user="U00B")
    slack_index.sync()
    place = json.loads(slack_index.cursor)["channels"]["C001"]
    assert place["start"] == place["sweeps"][1] < place["since"]
    slack.remove("C001", first)
    for key in slack_index.revisions.keys() - slack_index.listing():
        del slack_index.revisions[key]
    for _ in range(3):
        slack.clock += 12 * HOUR
        slack_index.sync()
    assert "slack:T001:C001:thread:" + alert.replace(".", "") in slack_index.revisions


def test_a_sweep_begins_where_the_first_window_was(slack, slack_index):
    """An alert behind the first window gets a reply between two sweeps. Then the time before
    that window is looked through, and the window goes before the new sweep reads it."""
    slack.user("U00B", is_bot=True)
    first = slack.post(text="First.")["ts"]
    alert = slack.post(text="Alert.", bot=True, seconds=60)["ts"]
    slack.post(text="Second.", seconds=400)
    slack.post(text="Last.", seconds=400)
    slack.clock += 2 * HOUR
    slack_index.sync()
    slack.post(text="Seen.", thread=alert, user="U00B")
    slack.clock += 3 * HOUR
    state = json.loads(slack_index.cursor)
    place, now = state["channels"]["C001"], slack.clock
    place.update(windows=int(first.replace(".", "")) - 1, sweeps=[place["since"], now])
    place.update(since=now, step=now, start=now)
    slack_index.cursor = json.dumps(state)
    slack.remove("C001", first)
    for key in slack_index.revisions.keys() - slack_index.listing():
        del slack_index.revisions[key]
    for _ in range(3):
        slack.clock += HOUR // 4
        slack_index.sync()
    assert "slack:T001:C001:thread:" + alert.replace(".", "") in slack_index.revisions


def test_replies_to_many_old_messages_take_several_runs(slack, slack_index, sync):
    """Twelve alerts of a bot, all behind one window, get a reply after they were read: that
    takes 48 requests and more, in runs of 40."""
    slack.post(text="First.")
    alerts = [slack.post(text="Alert.", seconds=2000, bot=True) for _ in range(12)]
    slack.post(text="Last.", seconds=2000)
    slack_index.sync()
    for alert in alerts:
        slack.post(text="Seen.", thread=alert["ts"])
    slack.clock += 12 * 3600 * 1_000_000
    runs = 1
    while sync(slack_index, 40) is None:
        runs += 1
        assert runs < 7
    assert len(slack_index.published) == 14


@pytest.mark.parametrize("last", ["first", "between", "afterwards", None])
def test_a_reply_while_a_read_takes_several_runs_is_found(slack, slack_index, sync, last):
    """The first read takes more than one run, and the first alert, which an earlier one of
    them read, gets a reply before the last. The news of the next run find it, or, behind a
    newer window, the rotation."""
    for number in range(40):
        slack.post(text=f"Window {number}.", seconds=2000)
    alerts = [slack.post(text="Alert.", seconds=2000, bot=True)["ts"] for _ in range(24)]
    for alert in alerts:
        slack.post(text="Done.", thread=alert, bot=True)
    if last == "first":
        slack.post(text="Last.", seconds=2000)
    slack.clock += 3 * HOUR
    assert sync(slack_index, 60) is None
    slack.clock += 3 * HOUR
    slack.post(text="Seen.", thread=alerts[0])
    slack.clock += 3 * HOUR
    if last == "between":
        slack.post(text="Last.")
    runs = 1
    while sync(slack_index, 60) is None:
        slack.clock += HOUR // 4
        runs += 1
        assert runs < 7
    if last == "afterwards":
        slack.post(text="Last.")
    slack_index.sync()
    if last in ("between", "first"):
        slack.clock += 12 * HOUR
        slack_index.sync()
    assert slack_index.published.keys() == whole(slack).published.keys()


def test_a_run_reads_no_part_of_a_range_twice(slack, slack_index, sync):
    """A run is stopped among the alerts between two windows. Twelve hours later all windows
    are due: the run goes on behind that place, and at last reads the part before it."""
    slack.post(text="First.")
    alerts = [slack.post(text="Alert.", seconds=60, bot=True)["ts"] for _ in range(24)]
    slack.post(text="Last.", seconds=600)
    slack.clock += 2 * HOUR
    slack_index.sync()
    for alert in alerts:
        slack.post(text="Again.", thread=alert, bot=True)
    slack.clock += 12 * HOUR
    assert sync(slack_index, 60) is None
    slack.clock += 24 * HOUR
    slack.requests.clear()
    slack_index.sync()
    spans = [
        (params["oldest"], params["latest"])
        for method, params in slack.requests
        if method.endswith("history") and params["oldest"] != params["latest"]
    ]
    assert len(spans) == 4  # The news, the two parts, and what is before the first window.
    assert all(end < start for (_, end), (start, _) in pairwise(sorted(spans)))


def test_the_rotation_goes_on_after_a_window_that_became_part_of_another(slack, slack_index):
    """The sweep stopped before a piece of a window, which is gone. The next run does not read
    that window from the middle on."""
    talk = [slack.post(text=f"Message {n}.", seconds=180)["ts"] for n in range(30)]
    for number in range(40):
        slack.post(text=f"Later {number}.", seconds=2000)
    later = slack.messages["C001"][30]["ts"].replace(".", "")
    slack_index.sync()
    before = dict(slack_index.revisions)
    piece, end = (talk[n].replace(".", "") for n in (20, -1))
    slack_index.revisions[f"slack:T001:C001:window:{piece}"] = "a" * 64 + ":" + end
    state = json.loads(slack_index.cursor)
    state["channels"]["C001"]["windows"] = int(piece)
    slack_index.cursor = json.dumps(state, sort_keys=True, separators=(",", ":"))
    slack.clock += HOUR // 4
    slack_index.sync()
    assert slack_index.revisions == before
    assert json.loads(slack_index.cursor)["channels"]["C001"]["windows"] == int(later)
    slack.clock += HOUR // 4
    assert slack_index.sync() == {}


def test_news_that_were_stopped_go_on_with_what_changed(slack, slack_index, sync):
    """Of forty threads of bots that were read, twelve get a reply, and a run is stopped among
    them: the news of the next one read the others of the twelve, and no more. Then the sweep
    comes to its end there, and reads all that changed since it began."""
    slack.post(text="First.")
    alerts = [slack.post(text="Alert.", seconds=60, bot=True)["ts"] for _ in range(40)]
    for alert in alerts:
        slack.post(text="Done.", thread=alert, bot=True)
    slack.clock += 3 * HOUR
    slack_index.sync()
    changed = alerts[::3][:12]
    for alert in changed:
        slack.post(text="Again.", thread=alert, bot=True)
    slack.clock += 3 * HOUR
    found = []
    for budget in (40, 200):
        slack.requests.clear()
        ended = sync(slack_index, budget)
        found.append([p["ts"] for method, p in slack.requests if method.endswith("replies")])
    assert ended
    first, second = found
    news = changed.index(second[0])
    assert news > 3 and set(first) >= set(changed[:news])
    assert second == changed[news:] + changed[:news]


def test_a_reply_during_an_outage_is_found_after_a_rotation_that_was_stopped(
    slack, slack_index, sync
):
    """Twenty windows, an alert after each. Four days after the last one got a reply, the runs
    read a few windows each, and `step` is nearer than that."""
    for number in range(20):
        slack.post(text=f"Window {number}.", seconds=2000)
        slack.post(text="More.")
        alert = slack.post(text="Alert.", seconds=2000, bot=True)["ts"]
    slack.post(text="Last.", seconds=2000)
    slack.clock += 2 * HOUR
    slack_index.sync()
    slack.clock += 24 * HOUR
    slack.post(text="Seen.", thread=alert)
    slack.clock += 96 * HOUR
    runs = 1
    while sync(slack_index, 25) is None:
        runs += 1
        assert runs < 7
    assert runs > 1
    assert slack_index.published.keys() == whole(slack).published.keys()


def test_a_reply_before_a_deleted_window_is_found(slack, slack_index):
    """Until the window came, the news looked behind it; after that the reply came."""
    for number in range(40):
        slack.post(text=f"Window {number}.", seconds=2000)
    alert = slack.post(text="Alert.", seconds=2000, bot=True)["ts"]
    middle = slack.post(text="Middle.", seconds=2000)["ts"]
    slack.clock += 2 * HOUR
    slack_index.sync()
    slack.post(text="Seen.", thread=alert, seconds=3600)
    slack.remove("C001", middle)
    slack.post(text="Last.", seconds=3 * 3600)
    slack_index.sync()
    slack.clock += 12 * HOUR
    slack_index.sync()
    assert slack_index.published.keys() == whole(slack).published.keys()


def test_a_first_reply_where_the_sweep_has_been_is_found_by_the_next(slack, slack_index):
    """The reply is of a user whom Slack calls a bot, but not in the message. It is older than
    the sweep that finds it, but not than the one before."""
    slack.user("U00B", is_bot=True)
    for number in range(24):
        slack.post(text=f"Window {number}.", seconds=2000)
        if number == 3:
            alert = slack.post(text="Alert.", seconds=400, bot=True)["ts"]
    slack_index.sync()
    for run in range(7):
        slack.clock += 3 * HOUR
        slack_index.sync()
        if run == 1:
            slack.post(text="Seen.", thread=alert, user="U00B")
    assert slack_index.published.keys() == whole(slack).published.keys()


@pytest.mark.parametrize("grows", [False, True])
def test_a_sweep_begins_again_in_its_turn(slack, slack_index, grows):
    """Two windows, and a run each quarter of an hour. The first one is read in every second
    run, as each has a turn. If a window more comes before each run, it takes 12 hours."""
    first = slack.post(text="First.")["ts"]
    slack.post(text="Last.", seconds=2000)
    slack.clock += 2 * HOUR
    slack_index.sync()
    read = []
    for _ in range(60):
        if grows:
            slack.post(text="More.")
        slack.clock += HOUR // 4
        slack.requests.clear()
        slack_index.sync()
        read.append(any(params.get("oldest") == first for _, params in slack.requests))
        assert all(p["oldest"] < p["latest"] for _, p in slack.requests if "oldest" in p)
    assert True in read[10:] if grows else read == [True, False] * 30


def test_a_run_goes_on_from_every_place_that_it_hands_over(slack, slack_index, monkeypatch):
    """The channel is read again from its beginning, and the news begin there as well."""
    post = slack.post(text="First.")["ts"]
    slack_index.sync()
    slack.edit("C001", post, "Edited.")
    slack_index.scope["bots"] = True
    monkeypatch.setattr(connector, "HAND_OVER", 0)
    monkeypatch.setattr(client.time, "monotonic", lambda: 0)
    for batch in slack_index.run(cursor=slack_index.cursor):
        slack_index.apply(batch)
        stopped = replace(slack_index, revisions=dict(slack_index.revisions))
        stopped.sync()
        assert stopped.revisions == whole(slack).revisions


def test_a_clock_that_goes_back_takes_nothing_away(slack, slack_index, monkeypatch):
    """Slack answers from many servers: the clock of a run can be behind that of the run before,
    and behind the last messages. No time in the cursor is after it."""
    first = slack.post()["ts"]
    slack.post()
    slack.post()
    slack.post(thread=first)
    slack_index.sync()
    published = dict(slack_index.revisions)
    monkeypatch.setattr(connector, "HAND_OVER", 0)
    monkeypatch.setattr(client.time, "monotonic", lambda: 0)

    def walk(index, runs):
        slack.clock -= 1_000_000
        for batch in index.run(cursor=index.cursor):
            index.apply(batch)
            assert index.revisions == published
            place = json.loads(index.cursor)["channels"]["C001"]
            times = [place[key] for key in ("since", "step", "start")]
            assert max(times + place["sweeps"] + place.get("look", [])) <= slack.clock + 1_000_000
            if runs:
                walk(replace(index), runs - 1)
        slack.clock += 1_000_000

    walk(slack_index, 2)


def test_a_run_reads_no_further_than_its_clock(slack, slack_index, sync):
    """While the clock is hours behind, each run would else look through all that was published
    after it again, and one that is stopped at that keeps nothing of it."""
    slack.post()
    slack.clock += 3 * HOUR
    for _ in range(12):
        slack.post(thread=slack.post(bot=True)["ts"], bot=True)
    slack.post()
    slack_index.sync()
    slack.clock -= 2 * HOUR
    assert sync(slack_index, 15)


def whole(slack):
    index = Index(slack)
    index.sync()
    return index


def test_a_message_that_becomes_a_thread_is_there_before_it_leaves_its_window(slack, slack_index):
    """The last message of a window and the only one of the next get a reply: each thread comes
    first, and the empty window goes when its thread is acknowledged, a run later."""
    slack.post(text="Stays.")
    parents = [slack.post(text="Moves."), slack.post(text="Alone.", seconds=600)]
    slack_index.sync()
    for parent in parents:
        slack.post(text="Reply.", thread=parent["ts"], subtype="thread_broadcast")
    slack_index.limits = replace(slack_index.limits, max_rows=1)

    def changes():
        batches = [slack_index.apply(batch) for batch in slack_index.run(cursor=slack_index.cursor)]
        return [(item["op"], item["root_id"].split(":")[3]) for batch in batches for item in batch]

    assert changes() == [
        ("upsert", "thread"),
        ("upsert", "window"),  # The waiting parent on its own.
        ("upsert", "window"),  # The rest of the original window.
        ("upsert", "thread"),
    ]
    assert changes() == [("delete", "window"), ("delete", "window")]


def test_a_message_that_gets_a_window_of_its_own_is_there_before_it_leaves_the_old_one(
    slack, slack_index
):
    """Without the messages between them, three are too far apart for one window."""
    posts = [slack.post(text=f"Message {n}.", seconds=200)["ts"] for n in range(5)]
    slack_index.sync()
    for between in (1, 3):
        slack.remove("C001", posts[between])
    slack_index.limits = replace(slack_index.limits, max_rows=1)
    batches = [slack_index.apply(batch) for batch in slack_index.run(cursor=slack_index.cursor)]
    stamps = [change["root_id"].split(":")[4] for batch in batches for change in batch]
    assert stamps == [posts[n].replace(".", "") for n in (2, 4, 0)]


def test_a_first_rotation_that_was_stopped_is_due_from_the_first_read_on(slack, slack_index):
    posts = [slack.post(text=f"Window {n}.", seconds=2000) for n in range(20)]
    slack_index.sync()
    state = json.loads(slack_index.cursor)
    state["channels"]["C001"].update(windows=0, step=0)  # Stopped just before the rotation.
    slack_index.cursor = json.dumps(state, sort_keys=True, separators=(",", ":"))
    slack.edit("C001", posts[10]["ts"], "Edited.")
    slack.clock += 12 * 3600 * 1_000_000
    assert len(slack_index.sync()) == 1


def test_a_window_that_another_one_replaced_goes_with_the_rotation(slack, slack_index):
    """A former version gave a window a new key when its first message was deleted, and left
    the old one, with that message, to the listing. That one keeps both."""
    first = slack.post(text="Deleted.")
    slack.post(text="Stays.")
    slack_index.sync()
    slack.remove("C001", first["ts"])
    replacement = Index(slack)
    replacement.sync()
    slack_index.revisions |= replacement.revisions
    assert slack_index.listing() == slack_index.revisions.keys()
    slack.clock += 12 * HOUR
    slack_index.sync()
    assert len(slack_index.revisions) == 1
    assert "Deleted." not in str(slack_index.published)


def test_the_rotation_does_not_read_what_is_new_again(slack, slack_index):
    """No published window is as new as what the run reads first: the last run was stopped."""
    slack.post(text="Old.")
    slack.clock += 5 * 3600 * 1_000_000
    slack_index.sync()
    state = json.loads(slack_index.cursor)
    state["channels"]["C001"]["anchors"] = []
    slack_index.cursor = json.dumps(state, sort_keys=True, separators=(",", ":"))
    news = slack.post(text="News.")["ts"]
    slack.requests.clear()
    assert len(slack_index.sync()) == 1
    assert len([params for _, params in slack.requests if params.get("latest", "") >= news]) == 1


def test_a_large_workspace_resumes_after_the_busy_channel(slack, slack_index):
    """Start from the v0.2.1 golden, stop in a thread-heavy channel and add work to it
    before every restart. Quiet channels still get their turns."""
    from pathlib import Path

    golden = json.loads((Path(__file__).parent / "golden/content.json").read_text())[0]
    slack.post(text="Golden body.")
    slack_index.cursor = golden["cursor"]["end"]
    change = golden["body"]["changes"][0]
    slack_index.revisions[change["root_id"]] = change["source_revision"]
    slack_index.scope = {
        "include": ["*"],
        "exclude": ["skip-*"],
        "channel_types": ["public_channel"],
    }
    slack.workspace_channels()
    slack.channel("C777", "skip-me")
    slack.post("C777")
    busy = f"C{1:031}"
    talk(slack, busy, 8)
    for turn in range(4):
        slack_index.limits = replace(slack_index.limits, max_rows=100 if turn else 5)
        talk(slack, busy, 1)
        slack.requests.clear()
        stream = slack_index.run(cursor=slack_index.cursor)
        slack_index.apply(next(stream))
        stream.close()
        assert len(slack_index.cursor.encode()) <= 16384
        if not turn:
            assert slack_index.cursor.startswith("U299:")
        if turn == 1:
            first = next(p for method, p in slack.requests if method.endswith("history"))
            assert first["channel"] == f"C{2:031}"
    assert {key.split(":")[2] for key in slack_index.revisions} == {
        "C001",
        *(f"C{n:031}" for n in range(1, 300)),
    }
    resumed = next(
        p for method, p in slack.requests if method.endswith("history") and p["channel"] == busy
    )
    assert resumed["oldest"] > slack.messages[busy][0]["ts"]
    slack_index.sync()
    assert slack_index.cursor.startswith("U0:")
    opened = slack_index.connector()
    opened._open(slack_index.cursor)
    assert len(opened.state.channels) == 300
    assert all(place.anchors for place in opened.state.channels.values())
    whole = Index(slack, scope=slack_index.scope)
    whole.sync()
    assert slack_index.revisions == whole.revisions
    # Leave the scope by name, add a channel, rename and archive two others.
    slack.channels[f"C{2:031}"]["name"] = "skip-now"
    slack.channel("C888", "new")
    slack.post("C888", "Příliš žluťoučký kůň")
    slack.channels[f"C{3:031}"]["name"] = "renamed"
    slack.channels[f"C{4:031}"]["is_archived"] = True
    changes = slack_index.sync()
    assert {v["metadata"]["project"] for v in changes.values()} >= {"new", "renamed"}
    assert any(v["metadata"]["status"] == "archived" for v in changes.values())
    assert {key.split(":")[2] for key in slack_index.listing()} == {
        "C001",
        "C888",
        busy,
        *(f"C{n:031}" for n in range(3, 300)),
    }


@pytest.mark.parametrize("kind", ["first", "bots", "incremental", "quarantine", "published"])
def test_a_timeout_inside_one_window_still_gives_the_next_channel_a_turn(
    slack, slack_index, sync, kind
):
    slack.workspace_channels()
    slack_index.scope["channel_types"] = ["public_channel"]
    busy = f"C{1:031}"
    if kind == "incremental":
        slack.post()
        slack_index.sync()
    else:
        slack.messages[busy].clear()
    slack.post(busy, seconds=400)
    bot = kind == "bots"
    oversized = kind in ("quarantine", "published")
    for _ in range(30 if oversized else 60):
        parent = slack.post(busy, bot=bot)
        text = "x" * 17_000 if oversized else "Good reply"
        slack.post(busy, text, thread=parent["ts"], bot=bot)
    if oversized:
        ordinary = [slack.post(busy, f"Question {i}") for i in range(3)]
        if kind == "published":
            slack_index.sync()
        for parent in ordinary:
            slack.post(busy, "Good reply", thread=parent["ts"])
    slack.post(busy, "End of window", seconds=400 if kind == "published" else 1)
    # Catalog first, then 3 seconds per request. All threads overlap a single window.
    assert sync(slack_index, 330) is None
    if kind != "quarantine" and not bot:
        assert slack_index.published
    if kind == "first":
        slack_index.limits = replace(slack_index.limits, retention_days=1)
    slack.requests.clear()
    assert sync(slack_index, 360) is None
    assert next(p["channel"] for m, p in slack.requests if m.endswith("history")) == f"C{2:031}"
    if kind == "first":
        scope = slack_index.connector().context.scope
        assert not connector.Cursor.decode(slack_index.cursor, scope, "T001").channels[busy].empty
    for _ in range(26):
        assert sync(slack_index, 500) is None
        if kind == "published":
            assert all(f"Question {i}" in str(slack_index.published) for i in range(3))
        if "End of window" in str(slack_index.published):
            break
    else:
        pytest.fail("the overlapping threads blocked publication of their window")
    expected = 3 if oversized else 0 if bot else 60
    assert sum(":thread:" in key for key in slack_index.published) == expected
    assert slack_index.cursor.startswith("U0:")
    if kind == "incremental":
        assert len(slack_index.published) == 361


def test_a_first_read_stays_unread_when_the_workspace_grows_past_64(slack, slack_index):
    for n in range(2, 65):
        slack.channel(f"C{n:03}", f"room-{n}")
    talk(slack, "C064", 12)
    slack_index.limits = replace(slack_index.limits, max_rows=5)
    stream = slack_index.run()
    slack_index.apply(next(stream))
    stream.close()
    # The v0.2.1 cursor records an interrupted first read with a zero lower bound.
    place = json.loads(slack_index.cursor)["channels"]["C064"]
    assert place["look"][0] == 0 and "initial" not in place
    slack.channel("C000", "new")
    for count in (10, 15, 20, 24):
        stream = slack_index.run(cursor=slack_index.cursor)
        slack_index.apply(next(stream))
        stream.close()
        assert len(slack_index.published) == count
        assert slack_index.cursor.startswith("U1:" if count < 24 else "U0:")


def test_an_interrupted_update_before_the_first_rotation_stays_read(slack, slack_index):
    keys = rooms(slack, 32)
    new = slack.channels.pop(keys[0])
    for key in keys[1:]:
        slack.post(key)
    slack_index.sync()
    slack.channels[keys[0]] = new
    slack.post(keys[0])
    slack.post(keys[1], seconds=400)
    # The second channel's change hands over the new channel's first read.
    slack_index.limits = replace(slack_index.limits, max_rows=1)
    stream = slack_index.run(cursor=slack_index.cursor)
    slack_index.apply(next(stream))
    stream.close()
    assert slack_index.cursor.startswith("U0:")
    for _ in range(2):
        slack.post(keys[0], seconds=400)
    for batch in slack_index.run(cursor=slack_index.cursor):
        slack_index.apply(batch)
        assert slack_index.cursor.startswith("U0:")


@pytest.mark.parametrize("age", [0, 10])
def test_resuming_the_newest_window_keeps_messages_and_reads_all_replies(
    slack, slack_index, sync, age
):
    for n in range(2, 66):
        slack.channel(f"C{n:03}", f"room-{n}")
    slack.post(text="Earlier conversation")
    slack.post(text="Beginning of window", seconds=400)
    first = slack.post(text="Keep me visible")["ts"]
    parents = []
    for _ in range(60):
        parent = slack.post()["ts"]
        parents.append(parent)
        slack.post(thread=parent)
    slack.post(text="End of window")
    slack.clock += age * HOUR
    slack_index.sync()
    for parent in parents:
        slack.post(thread=parent, text="New reply")
    assert sync(slack_index, 97) is None
    if not age:
        # The new thread sorts before the last one saved in the interrupted batch.
        slack.post(thread=first)
    slack_index.limits = replace(slack_index.limits, max_rows=1)
    for batch in slack_index.run(cursor=slack_index.cursor):
        slack_index.apply(batch)
        assert "Keep me visible" in str(slack_index.published)
    assert sum("New reply" in str(doc) for doc in slack_index.published.values()) == 60


@pytest.mark.parametrize("width", [11, 32])
def test_an_interrupted_packed_rotation_finishes_after_an_outage(
    slack, slack_index, sync, monkeypatch, width
):
    import zlib
    from functools import partial

    # Exercise the fixed-size encoding regardless of zlib version.
    monkeypatch.setattr(zlib, "compress", partial(zlib.compress, level=0))
    keys = rooms(slack, width)
    for key in keys:
        for _ in range(7):
            slack.post(key, seconds=4000)
    slack.clock += 24 * HOUR
    answer = slack.handle

    def moving(*args):
        slack.clock += 1_200_000
        return answer(*args)

    monkeypatch.setattr(slack, "handle", moving)
    slack_index.sync()
    slack.clock += 14 * HOUR
    assert sync(slack_index, 1700) is None
    assert '"packed"' in slack_index.cursor
    for _ in range(4):
        if sync(slack_index, 1700):
            break
    else:
        pytest.fail("the rotation restarted on each timeout")


def rooms(slack, width):
    import random
    import string

    randomizer = random.Random(300)
    slack.channels.clear()
    slack.page_size = 100
    for n in range(300):
        key = "C" + "".join(randomizer.choices(string.ascii_uppercase + string.digits, k=width - 1))
        slack.channel(key, f"room-{n}")
    return sorted(slack.channels)


def test_packed_channels_rotate_early_replies_and_only_reread_due_threads(
    slack, slack_index, monkeypatch
):
    parents = {}
    *channels, alerts = rooms(slack, 32)
    bots = [slack.post(alerts, bot=True)["ts"] for _ in range(101)]
    for n, key in enumerate(channels):
        parents[key] = slack.post(key, bot=True)["ts"]
        talk(slack, key, 8 if n < 30 else 1)
    slack.clock += 24 * HOUR
    answer = slack.handle

    def moving(*args):
        slack.clock += 600_000
        return answer(*args)

    monkeypatch.setattr(slack, "handle", moving)
    slack_index.sync()
    slack.clock += 4 * HOUR
    slack_index.sync()
    slack.clock += 2 * HOUR
    for parent in bots[:-1]:
        slack.post(alerts, thread=parent, bot=True)
    slack.post(alerts, thread=bots[-1], text="Human after 100 bots")
    for key in sorted(parents)[:4]:
        slack.post(key, thread=parents[key])
    for turn, key in enumerate(sorted(parents)[:4]):
        slack.clock += HOUR // 4
        slack.requests.clear()
        slack_index.sync()
        assert len(slack_index.cursor.encode()) <= 16384
        assert '"packed"' in slack_index.cursor
        if turn:
            assert (
                f"slack:T001:{alerts}:thread:{bots[-1].replace('.', '')}" in slack_index.published
            )
            assert len(slack.requests) < 2600
        assert f"slack:T001:{key}:thread:{parents[key].replace('.', '')}" in slack_index.published
