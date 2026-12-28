"""Scoped Slack acquisition, acknowledgment and deletion-safe reconciliation."""

import hashlib
import json
import re
import time
from bisect import bisect_left, bisect_right
from collections import defaultdict
from dataclasses import replace
from functools import partial
from heapq import merge, nlargest

from .._files import require_documents
from .._filters import accounts
from .._http import MAX_ENTRIES
from ..arrow import (
    Delete,
    Metadata,
    Section,
    Upsert,
    batch_bytes,
    batch_weight,
    document_changes,
)
from ..connector import (
    Connector,
    ContainerGrant,
    ContentBatch,
    DocumentPermission,
    PermissionBatch,
    PrincipalBatch,
    SourceGroup,
    SourceUser,
    SyncKind,
    _scan_batches,
)
from . import attachments, render, threads
from .auth import Identity
from .client import ApiError, Client
from .config import Scope, Settings
from .feeds import (
    MAX_CHANNELS,
    PER_CHANNEL_ANCHORS,
    SMALL_SCOPE,
    TARGET,
    WINDOW_GAP_SECONDS,
    Channel,
    ChannelCursor,
    Cursor,
    _named,
    catalog,
    decode_seen,
    encode_seen,
    history,
    rotation,
)
from .listing import check_channels, listing_ids
from .permissions import AccessSnapshot, container, user_id
from .windows import Message, build, merged, signs

#: What a run reads again before the time its cursor names.
OVERLAP = 3600_000_000
#: Seconds after which a run hands over what it has read; then after twice the time.
HAND_OVER = 60
#: The most threads that a run reads again without a sign of a change, beside those whose turn
#: it is, and the most before the first published window.
AGAIN = 100
#: The most messages that a run lists before the first published window.
EARLY = 10_000


def root(workspace, channel, kind, stamp):
    return f"slack:{workspace}:{channel}:{kind}:{stamp}"


def decode(value, workspace):
    match = re.fullmatch(
        r"slack:(T[A-Z0-9]{2,31}):([CG][A-Z0-9]{2,31}):(window|thread):([0-9]{1,18})", value
    )
    if match and match[1] == workspace:
        return match[2], match[3], int(match[4])
    return None


# The writer consumes this prefix before storing the revision.
RETIRE = "retire:"

# The document digest, the last message of a window and, for pieces of
# a split with edits, the original conversation's bounds.
REVISION = re.compile(r"[0-9a-f]{64}(?::([0-9]{1,18}))?(?::split:([0-9]{1,18}):([0-9]{1,18}))?")


def published_end(revision):
    """The newest message time in a window's revision, or None."""
    match = REVISION.fullmatch(revision)
    return int(match[1]) if match and match[1] else None


def message_digest(messages, prior):
    """The timestamp digest and whether the published messages are still a prefix.
    Edits keep their timestamps and new replies can follow the old ones."""
    digest = hashlib.sha256()
    kept = prior is None
    for item in messages:
        if item.shown:
            digest.update(item.ts.to_bytes(8, "big"))
            if not kept and digest.hexdigest()[:32] == prior[:32]:
                kept = True
    return digest.hexdigest()[:32], kept


def quarantined(change):
    return isinstance(change, Upsert) and any(section.text == "\0" for section in change.sections)


class Slack(Connector[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _check(self):
        settings, scope = self.context.settings, self.context.scope
        if scope.include_shared and self.context.permissions != "fixed":
            raise ValueError("slack_shared_requires_fixed")
        if scope.include_attachments:
            require_documents()
        client = Client(
            settings.api_endpoint, settings.token.reveal(), attachments=scope.include_attachments
        )
        Identity.read(client, settings)
        yield 0
        named = _named(scope)
        found = set()

        def include(channel):
            if scope.matches(channel):
                found.add(channel.id)
                if len(found) > MAX_CHANNELS:
                    raise ValueError("slack_scope_exceeds_300_channels_use_several_sources")

        for entries in client.pages(
            "conversations.list",
            "channels",
            types=",".join(scope.channel_types),
            exclude_archived="false",
        ):
            for body in entries:
                channel = Channel.parse(body)
                named.discard(channel.id)
                include(channel)
            yield len(found)
        for identity in sorted(named):
            include(Channel.read(client, identity))
            yield len(found)

    def _open(self, cursor=None, token=None):
        """`cursor` is the content cursor, `token` the last cursor of another kind (`_suffix`)."""
        self.settings, self.scope = self.context.settings, self.context.scope
        assert isinstance(self.settings, Settings) and isinstance(self.scope, Scope)
        if self.scope.include_shared and self.context.permissions != "fixed":
            raise ValueError("slack_shared_requires_fixed")
        if self.scope.include_attachments:
            require_documents()
        self.attached: set[str] = set()
        self.blanks = 0
        self.state = Cursor.decode(cursor, self.scope, self.settings.workspace_id)
        self.known: dict[str, str] = {}
        if self.context.next_revisions:
            while page := self.context.next_revisions():
                self.known.update(page)
                if len(self.known) > MAX_ENTRIES:
                    raise ValueError("slack_revision_view_limit")
        # One pass over the published roots. The identity read below is of this workspace.
        live: set[str] = set()
        self.roots: dict[tuple[str, str], set[int]] = {}
        #: The first and the last message time of each window, by channel and start.
        self.ledger: dict[str, dict[int, list[int]]] = defaultdict(dict)
        self.origins: dict[tuple[str, int], tuple[int, int]] = {}
        runs: dict[str, set[tuple[int, int]]] = defaultdict(set)
        for key, revision in self.known.items():
            if parts := decode(key, self.settings.workspace_id):
                live.add(parts[0])
                self.roots.setdefault(parts[:2], set()).add(parts[2])
                if match := REVISION.fullmatch(revision):
                    channel, kind, stamp = parts
                    if kind == "window" and match[1] and stamp <= (end := int(match[1])):
                        self.ledger[channel][stamp] = [stamp, end]
                    if match[2] and int(match[2]) <= stamp <= int(match[3]):
                        span = int(match[2]), int(match[3])
                        self.origins[channel, stamp] = span
                        runs[channel].add(span)
            elif re.fullmatch(
                rf"slack:{self.settings.workspace_id}:[CG][A-Z0-9]{{2,31}}:file:F[A-Z0-9]{{2,31}}",
                key,
            ):
                self.attached.add(key)
        self.split_runs = {key: merged(spans) for key, spans in runs.items()}
        self.file_channels = {k.split(":")[2] for k in self.attached}
        self.known_ids = live | set(self.state.channels) | self.file_channels
        self.client = Client(self.settings.api_endpoint, self.settings.token.reveal())
        self.identity = Identity.read(self.client, self.settings)
        remembered = (token or "").split(":", 2)[2:] or [self.state.seen]
        #: The channels named by ID that this kind opened, now or in an earlier run.
        self.seen = decode_seen(remembered[0], self.identity.workspace)
        self.channels, self.gone, names = catalog(
            self.client, self.scope, self.known_ids, self.seen
        )
        if self.context.permissions == "fixed":  # Every reader reads all channels of the source.
            names |= {key: item.name for key, item in self.channels.items()}
        #: The channel names that a mention shows, whoever reads the document.
        self.labels = names
        self.note = encode_seen(self.identity.workspace, self.seen)
        # If a channel loses documents that could still be retained, read it
        # from the start. Edits and replies can be much newer than their parents.
        days = self.context.limits.retention_days
        self.cutoff = None if days is None else max(0, self.client.now - days * 86_400_000_000)
        self.filled = live.copy()
        for key, value in list(self.state.channels.items()):
            if self.cutoff is not None and len(value.look) != 2 and value.since < self.cutoff:
                value.empty = True
            if key not in self.channels or (key not in live and not value.empty):
                del self.state.channels[key]
            elif self.cutoff is not None and value.empty:
                self.filled.discard(key)
                if key not in live:
                    value.windows = 0
                    value.anchors.clear()
        # With retention an empty channel may have a long expired history.
        # Check it on the normal sweep schedule instead of on every run.
        self.blank = {
            key for key, value in self.state.channels.items() if value.empty and days is None
        }
        # The cursor also has windows that are not published, such as a quarantined one.
        for identity, state in self.state.channels.items():
            for start, end in state.anchors:
                published = self.ledger[identity].get(start, (start, end))
                self.ledger[identity][start] = [start, max(end, published[1])]
        self.migrations = {}
        #: The threads that a content run read.
        self.read = set()
        #: Threads that a content run met without a sign of a change, for its end.
        self.later: dict[str, set[int]] = defaultdict(set)
        #: The threads without a document that the news of a channel did not read, but a sweep
        #: has to: each after the time of its first message.
        self.tail: dict[str, list[tuple[int, int]]] = {}
        #: Channels with messages read since the channel itself was last read.
        self.unchecked = set()
        #: Where a content run began to read each channel's messages.
        self.edges = {}
        self.users = {}
        self.names = {}

    def _user(self, user):
        """The user's profile and real name, and whether it is a bot, asked once in a run."""
        if user not in self.users:
            if len(self.users) >= MAX_ENTRIES:
                raise ValueError("slack_name_cache_limit")
            try:
                body = self.client.get("users.info", user=user).get("user")
            except ApiError as error:
                if error.code != "user_not_found":
                    raise
                body = {}
            if not isinstance(body, dict) or body.get("id", user) != user:
                raise ValueError("slack_user_identity_invalid")
            self.users[user] = body.get("profile", {}), body.get("real_name"), body.get("is_bot")
        return self.users[user]

    def _name(self, user):
        if user is None:
            return None
        if not isinstance(user, str) or not re.fullmatch(r"[UW][A-Z0-9]{2,31}", user):
            raise render.InvalidDocument
        if user not in self.names:
            profile, real_name, _ = self._user(user)
            if not isinstance(profile, dict):
                raise render.InvalidDocument
            self.names[user] = render.display(profile.get("display_name") or real_name)
        return self.names[user]

    def _answered(self, parent):
        """Whether an edit can give the thread its first document: somebody whose messages
        count may have replied, such as with a file and no text. The parent does not show it."""

        def bot(user):
            return user.startswith("B") or self._user(user)[2] is True

        who = parent.repliers
        return who is None or self.scope.bots or not all(map(bot, who))

    def _refs(self, channel, kind):
        """The published windows or threads of the channel, as the run found them."""
        return sorted(self.roots.get((channel.id, kind), ()))

    def _messages(self, payloads, known_threads):
        result = []
        for body in payloads.values():
            item = Message.parse(body, self.scope.bots)
            if item is not None:
                if item.ts in known_threads:
                    item = replace(item, thread=item.ts)
                result.append(item)
        return result

    def _rendered(self, item):
        try:
            return replace(item, body=render.mentions(item.body, self._name, self.labels))
        except render.InvalidDocument:
            return replace(item, body="\0")

    def _change(self, channel, kind, stamp, messages):
        """The change of a window or a thread. A window's messages are
        rendered already (`_rendered`) and are taken as they are."""
        identity = root(self.identity.workspace, channel.id, kind, stamp)
        prior = self.known.get(identity)
        stamps, kept = message_digest(messages, prior)
        if kind == "window" and prior and published_end(prior) == stamp:
            kept = any(item.ts == stamp and item.shown for item in messages)
        marker = "" if kept else RETIRE
        try:
            rendered = render.document(
                self.identity,
                channel,
                kind,
                stamp,
                messages,
                self._name,
                self.labels,
                self.context.limits.document_max_bytes,
                as_is=kind == "window",
            )
        except render.InvalidDocument:
            return Upsert(
                root_id=identity,
                source_revision=marker
                + hashlib.sha256(f"bad:{render.FORMAT}:{identity}".encode()).hexdigest(),
                metadata=Metadata(
                    source_uri=f"{self.identity.url}/archives/{channel.id}",
                    source_type="slack-" + kind,
                ),
                sections=(Section(text="\0"),),
                readers=self.context.readers if self.context.permissions == "fixed" else (),
            )
        if rendered is None:
            return Delete(root_id=identity, source_revision="empty")
        revision = (
            rendered.revision + ":" + str(max(item.ts for item in messages))
            if kind == "window"
            else rendered.revision
        )
        if origin := self.origins.get((channel.id, stamp)):
            revision += f":split:{origin[0]}:{origin[1]}"
        # Use half the digest for message IDs and half for content.
        # The bounds alone identify a single anchored message. Reuse an
        # unchanged legacy revision until the document actually changes.
        if revision != prior:
            if kind == "thread" or messages[-1].ts != stamp:
                revision = stamps + revision[32:]
            revision = marker + revision
        return Upsert(
            root_id=identity,
            source_revision=revision,
            metadata=accounts(
                rendered.metadata, user_id(self.identity.workspace, rendered.author_id)
            )
            if self.context.permissions == "sync" and rendered.author_id
            else rendered.metadata,
            sections=rendered.sections,
            readers=self.context.readers if self.context.permissions == "fixed" else (),
        )

    def _thread(self, channel, stamp):
        thread = threads.read(
            self.client, channel, stamp, self.scope.bots, self.context.limits.document_max_bytes
        )
        identity = root(self.identity.workspace, channel.id, "thread", stamp)
        self.read.add(identity)
        self.unchecked.add(channel.id)
        if thread is None:
            return Delete(root_id=identity, source_revision="empty")
        return self._change(channel, "thread", stamp, thread.messages)

    def _parts(self, channel, low, high, look, news=None):
        """The changes that the messages from `low` to `high` make, in parts in the order of
        time, each with the time of the next: all before it is in this part or an earlier one.
        A part holds the windows and their threads, as they are and as they were published.
        A message never leaves its window before the document that it moves to is there.
        A published window is within the range as a whole or not at all.

        Of the threads, those are read that show a change since `look` and those that must become
        a document. An edited or deleted reply does not show: `later` gets the other published
        ones, of which a run reads some. The other ones without a document that an edit can give
        one are read, too.
        `news` is from when on threads are for `later`, all that is left of those as well, and
        since when a change is for the sweep, too: those go to `tail`."""
        ledger = self.ledger[channel.id]
        own = sorted(span for span in ledger.values() if low <= span[0] <= high)
        known_threads = set(self._refs(channel, "thread"))
        messages = self._messages(history(self.client, channel, low, high), known_threads)
        self.unchecked.add(channel.id)
        found: dict[int, int] = {}
        for item in messages:
            if item.thread is not None:
                found[item.thread] = min(item.ts, found.get(item.thread, item.ts))
        # The messages shown in thread documents, including broadcast replies.
        shown = sorted((m.ts, m.thread) for m in messages if m.thread is not None and m.shown)
        built: dict[int, int] = {}
        published = self.roots.get((channel.id, "window"), set())

        # Keep published parents in windows until their threads have revisions.
        waiting: set[int] = set()
        splitting: list[tuple[int, int]] = []

        def windows():
            isolated: dict[int, Message] = {}
            if splitting:
                ordered = sorted(
                    (m for m in messages if m.eligible and (m.thread is None or m.ts in waiting)),
                    key=lambda m: m.ts,
                )
                for start, end in merged(splitting):
                    left = bisect_left(ordered, start, key=lambda m: m.ts)
                    right = bisect_right(ordered, end, key=lambda m: m.ts)
                    parts = [self._rendered(m) for m in ordered[left:right]]
                    isolated.update((m.ts, m) for m in parts)
                    if parts and start in published and start != end:
                        # If the conversation is unchanged, it can safely stay
                        # until the writer accepts the individual messages.
                        old = self._change(channel, "window", start, parts)
                        if self.known.get(old.root_id) != old.source_revision:
                            self.split.add(old.root_id)
                        # A deletion can leave a gap longer than the conversation
                        # limit. Remember the original bounds on surviving pieces.
                        # A partial batch can already have shortened the window.
                        if any(m.edited is not None for m in parts):
                            span = self.origins.setdefault((channel.id, start), (start, end))
                            for m in parts:
                                self.origins.setdefault((channel.id, m.ts), span)
            if runs := self.split_runs.get(channel.id):
                for m in messages:
                    if m.thread is not None or not m.eligible or m.ts in isolated:
                        continue
                    i = bisect_right(runs, m.ts, key=lambda span: span[0])
                    if i and m.ts <= runs[i - 1][1]:
                        first, last = runs[i - 1]
                        self.origins[channel.id, m.ts] = (first, last)
                        isolated[m.ts] = self._rendered(m)
            for item in build(messages, own, self._rendered, isolated):
                built[item.start] = item.end
                ledger[item.start] = [item.start, item.end]
                make = partial(self._change, channel, "window", item.start, item.messages)
                yield item.start, 2 if item.start in published else 1, item.end, make

        def emptied(start, end, stamps):
            """The delete of a window that has no message left, or whose messages are in others."""
            if start in built:
                return None
            identity = root(self.identity.workspace, channel.id, "window", start)
            self.migrations[identity] = {
                *(root(self.identity.workspace, channel.id, "thread", stamp) for stamp in stamps),
                *(
                    root(self.identity.workspace, channel.id, "window", first)
                    for first, last in built.items()
                    if first <= end and start <= last
                ),
            }
            return Delete(root_id=identity, source_revision="empty")

        spans = []
        interior = set()
        for start, end in own:
            if end > high:
                continue
            within = shown[bisect_left(shown, (start, 0)) : bisect_right(shown, (end, end))]
            # A short batch may already have published a thread at a
            # window boundary. Older threads between two ordinary messages
            # need not have belonged to that conversation.
            parents = {
                ts
                for ts, thread in within
                if ts == thread
                and (ts not in known_threads or ts in (start, end) or ts in published)
            }
            if parents:
                waiting.update(parents - known_threads)
                interior.update(parents - known_threads - {start, end})
                splitting.append((start, end))
            stamps = {thread for _, thread in within}
            # Anchor nearby new messages before replacing a split window.
            # Otherwise a restart can group them with a refused last message.
            reach = end + WINDOW_GAP_SECONDS * 1_000_000 if parents else end
            spans.append((start, 4, reach, partial(emptied, start, end, stamps)))
        changed = signs(messages)
        due = {thread for thread, sign in changed.items() if sign >= look}
        due |= {thread for _, thread in shown} - known_threads
        if news and self.large:
            # A quarantined thread has no revision, even inside a published
            # window. Resume only if the same threads precede the checkpoint.
            # A first reply behind it changes the prefix. Replies to
            # existing threads leave the order intact.
            saved = self.state.channels.get(channel.id)
            marker = saved.threads if saved and len(saved.look) == 2 else 0
            self.thread_markers: dict[int, int] = {}
            prefix = hashlib.sha256()
            for thread in sorted(found, key=found.__getitem__):
                prefix.update(thread.to_bytes(8, "big"))
                position = int.from_bytes(prefix.digest()[:8], "big") % (10**18 - 1) + 1
                self.thread_markers[thread] = position
                if position == marker:
                    due.difference_update(self.thread_markers)
        rest = changed.keys() - due
        open_ones = {m.ts for m in messages if m.ts in rest - known_threads and self._answered(m)}
        again = rest & known_threads
        if news is None:
            due |= open_ones
        else:
            recent, since = news
            again = {thread for thread in again | open_ones if found[thread] >= recent}
            self.tail[channel.id] = sorted(
                (found[thread], thread)
                for thread in rest - known_threads
                if thread in open_ones or changed[thread] >= since
            )
        self.later[channel.id] |= again
        reads = sorted(
            (found[thread], 0, found[thread], partial(self._thread, channel, thread))
            for thread in due
            if root(self.identity.workspace, channel.id, "thread", thread) not in self.read
        )
        part: list = []
        windows_first = False
        reach = 0
        for start, rank, end, make in merge(reads, windows(), spans, key=lambda item: item[:2]):
            if part and start > reach:
                yield start, self._made(part, windows_first)
                part = []
                windows_first = False
            if rank == 0 and start in interior:
                windows_first = True
            part.append((rank, make))
            reach = max(reach, end)
        yield high, self._made(part, windows_first)

    def _made(self, part, windows_first):
        # After a stop, a published thread inside a window looks like one
        # that always stood apart. Hand over the separate messages first,
        # keeping the threads in checkpoint order.
        def order(item):
            rank = item[0]
            return 3 if windows_first and rank == 0 else rank

        for _, make in sorted(part, key=order):
            if (change := make()) is not None:
                yield change

    def _news(self, channel, hand):
        """Hands over what is new since the channel's cursor, oldest first."""
        frontier = self.client.now
        large = self.large
        new = ChannelCursor(start=frontier, sweeps=[frontier, frontier], initial=True)
        saved = self.state.channels.get(channel.id, new)
        previous = saved.until(frontier)
        ledger = self.ledger[channel.id]
        if large and len(previous.look) == 2:
            # Even within the overlap, resume at the next unread part. The
            # following complete pass checks the overlap again.
            recent = min(frontier, max(0, saved.since - OVERLAP))
        else:
            tail = max((pair[0] for pair in previous.anchors), default=previous.since)
            if large and not previous.anchors:
                tail = max(ledger, default=tail)
            recent = min(tail, max(0, previous.since - OVERLAP))
        # A window is read whole: from its start on where the recent messages begin within it,
        # and to its end where the clock, which can be behind that of the last run, is within it.
        spans = merged(ledger.values())
        oldest = next((start for start, end in spans if start <= recent <= end), recent)
        latest = next((end for start, end in spans if start <= frontier <= end), frontier)
        self.edges[channel.id] = oldest
        # A run that goes on where another one was stopped looks for the same changes. What
        # changed since the first one, before the place where this one goes on, is for the next.
        look, *going_on = previous.look or [previous.since]
        first = going_on[0] if going_on else frontier
        begun = replace(previous, look=[look, first])
        # While news is incomplete, the thread marker tracks progress inside
        # the current part. A completed part has no thread to resume after.
        if large:
            begun.threads = 0
        news = recent, max(0, previous.sweeps[0] - OVERLAP)
        for rest, changes in self._parts(channel, oldest, latest, max(0, look - OVERLAP), news):
            # Stopped here, the next run reads from `rest` on. Without anchors, which would
            # make it begin at the last window again.
            limit = 10**18 - 1 if large else frontier
            place = replace(begun, since=min(rest + OVERLAP, limit), anchors=[])
            yield from hand(channel, changes, place)
        anchors = [ledger[key] for key in sorted(ledger)[-PER_CHANNEL_ANCHORS:]]
        place = replace(begun, since=frontier, anchors=anchors, look=[], initial=False)
        if going_on:
            place = replace(place, look=[first])
        elif large:
            place.threads = previous.threads
        yield from hand(channel, (), place)

    def _rotation(self, channel, hand):
        """Hands over what changed in the published threads that are due, and goes on with the
        sweep: from the first published window to where the news began, by as many windows as
        are due. It goes by time, so that it leaves nothing out if a window is deleted."""
        place = self.state.channels[channel.id]
        # The first rotation is due from the first read on, which can be some runs ago.
        step = place.step or place.start - 900_000_000
        elapsed = min(TARGET, max(1, place.since - step))
        edge = self.edges[channel.id]
        spans = merged(self.ledger[channel.id].values())
        refs = self._refs(channel, "window")
        scan, tmarker = rotation(self._refs(channel, "thread"), place.threads, elapsed)
        # The windows that the news read have no turn, as the sweep ends before them. The time
        # just before the first window has one, where a sweep begins: so a few windows are read
        # as often as if the newest had its turn. The first sweep of all begins at the window,
        # and so does one whose first window is gone.
        first = min([edge, *refs])
        turns = [first - 1, *(start for start in refs if start < edge)] if refs else []
        at = max(place.windows, first - (place.windows == first - 1))
        windows, _ = rotation(turns, at - 1, elapsed)
        ahead = sum(start >= at for start in turns)
        #: Where this run began: what a second sweep does not read again.
        begun = None

        def sweep(high):
            """Reads on up to `high`."""
            nonlocal place, begun
            low = first if place.windows in (0, first - 1) else place.windows
            # A window that became longer since is read whole.
            low = next((start for start, end in spans if start < low <= end), low)
            begun = low if begun is None else begun
            if low < high:
                look = max(0, place.sweeps[0] - OVERLAP)
                for rest, part in self._parts(channel, low, high - 1, look):
                    place = replace(place, windows=rest)
                    yield from hand(channel, part, place)
            place = replace(place, windows=max(place.windows, high))

        def turn():
            """Ends the sweep, with what the news of this run left to it, and begins the next."""
            nonlocal place
            yield from sweep(edge)
            for begin, thread in self.tail[channel.id]:
                if begin >= place.windows:
                    place = replace(place, windows=begin)
                    yield from self._read(channel, hand, [thread], place)
            sweeps = [place.sweeps[1], place.since]
            place = replace(place, sweeps=sweeps, windows=max(0, first - 1))
            yield from hand(channel, (), place)

        # Both kinds in step: at any point, the share of each that is done is the share of
        # the elapsed time that the next run need not cover again.
        due = [
            ((index + 1) * elapsed // len(stamps), kind, index, stamp)
            for kind, stamps in (("threads", scan), ("windows", windows))
            for index, stamp in enumerate(stamps)
        ]
        for covered, kind, index, stamp in sorted(due):
            if kind == "threads":
                yield from self._read(channel, hand, [stamp], place)
                place = replace(place, threads=stamp)
            else:
                if index == ahead:
                    yield from turn()
                after = (start for start, _ in spans if stamp < start < edge)
                yield from sweep(min(next(after, edge), begun if index >= ahead else edge))
            place = replace(place, step=place.since - elapsed + covered)
            yield from hand(channel, (), place)
        # Without a window, a sweep is due every `TARGET`.
        if channel.id in self.blank:
            tmarker = place.threads
            place = replace(place, sweeps=[place.since] * 2)
        elif len(windows) == ahead if refs else place.since - place.sweeps[1] >= TARGET:
            yield from turn()
        yield from hand(channel, (), replace(place, threads=tmarker, step=self.client.now))

    def _read(self, channel, hand, stamps, place):
        """Hands over the threads that this run has not read."""
        for stamp in stamps:
            if root(self.identity.workspace, channel.id, "thread", stamp) not in self.read:
                yield from hand(channel, map(partial(self._thread, channel), [stamp]), place)

    def _again(self, channel, hand):
        """Hands over what changed without a sign in the newest threads of all channels. Each
        has its own turn in the rotation, so a run that is stopped here has nothing to repeat."""
        newest = nlargest(AGAIN, (stamp for stamps in self.later.values() for stamp in stamps))
        stamps = sorted(self.later[channel.id].intersection(newest))
        yield from self._read(channel, hand, stamps, self.state.channels[channel.id])

    def _early(self, channel, hand):
        """Hands over the threads that got their first document before the first published
        window, where no sweep comes: a first reply to a message that is in none.
        If that window is deleted, what follows it was looked through by the last sweep as a
        whole, or will be by the present one: so `start` stays behind the beginning of that.
        In a channel without a document, those that an edit can give one take turns here."""
        place = self.state.channels[channel.id]
        high = min([self.edges[channel.id], *self._refs(channel, "window")]) - 1
        if high < 0:
            return
        known_threads = set(self._refs(channel, "thread"))
        try:
            payloads = history(self.client, channel, 0, high, EARLY)
        except ApiError as error:
            if error.code != "history_limited":
                raise
            payloads = {}
        messages = self._messages(payloads, known_threads)
        # History is ordered by posting time. A recent edit can bring back a
        # whole expired window before the oldest published one.
        if self.cutoff is not None:
            edited = {
                m.ts
                for m in messages
                if m.thread is None and m.shown and m.edited is not None and m.edited >= self.cutoff
            }
            if edited:
                for window in build(messages, [], self._rendered):
                    if any(m.ts in edited for m in window.messages):
                        self.unchecked.add(channel.id)
                        change = self._change(channel, "window", window.start, window.messages)
                        yield from hand(channel, [change], place)
        else:
            # A refused message from a split can precede every published window.
            # Its edit is visible in this history even after its anchor ages out.
            for item in messages:
                if item.thread is None and item.shown and item.edited is not None:
                    self.unchecked.add(channel.id)
                    change = self._change(channel, "window", item.ts, [self._rendered(item)])
                    yield from hand(channel, [change], place)
        unread = {
            thread: sign for thread, sign in signs(messages).items() if thread not in known_threads
        }
        due = sorted(
            (sign, thread) for thread, sign in unread.items() if sign >= place.start - OVERLAP
        )
        # Packed clocks can rewind start. Take turns through a long list
        # without advancing start past a thread that has yet to be read.
        if self.state.shared_clocks and len(due) > AGAIN:
            offset = place.early_offset if place.early_offset < len(due) else 0
            for index, (_, thread) in enumerate(due[offset : offset + AGAIN], offset + 1):
                place = replace(place, early_offset=index)
                yield from self._read(channel, hand, [thread], place)
            return
        begun = place.sweeps[1]
        # In the order of the changes: a run that is stopped, or has enough, is at the last one.
        for sign, thread in due[:AGAIN]:
            place = replace(place, start=min(sign + OVERLAP, begun))
            yield from self._read(channel, hand, [thread], place)
        if len(due) <= AGAIN:
            offset = place.early_offset
            place = replace(place, start=begun, early_offset=0)
            rest = unread.keys() - {thread for _, thread in due}
            quiet = sorted(m.ts for m in messages if m.ts in rest and self._answered(m))
            if channel.id in self.blank:
                turn = bisect_right(quiet, place.threads)
                for thread in (quiet[turn:] + quiet[:turn])[:AGAIN]:
                    place = replace(place, threads=thread)
                    yield from self._read(channel, hand, [thread], place)
            elif self.cutoff is not None:
                # A reply edit is invisible on the parent. Give every expired
                # thread a turn even when the newest hundred never come back.
                quiet.reverse()
                offset = offset if offset < len(quiet) else 0
                for index, thread in enumerate(quiet[offset : offset + AGAIN], offset + 1):
                    place = replace(place, early_offset=index)
                    yield from self._read(channel, hand, [thread], place)
            else:
                self.later[channel.id].update(quiet)
            yield from hand(channel, (), place)

    def _waiting(self, channels):
        """The channels whose time before the first published window is due: those that had no
        document, of which it was all there is, and the one of the others that waited longest,
        if a sweep began since. Each sweep that takes some time, so that it is every `TARGET`."""
        places = {item.id: self.state.channels[item.id] for item in channels}
        # With shared clocks, differently sized sweeps may never finish
        # together. Use the news frontier and give each due channel a turn.
        large = self.large
        behind = [
            ((key <= self.state.early if large else place.start), key)
            for key, place in places.items()
            if key not in self.blank
            and (place.since if large else place.sweeps[1]) - place.start >= TARGET // 2
        ]
        longest = min(behind, default=(0, None))[1]
        return [item for item in channels if item.id == longest or item.id in self.blank]

    def _without_text(self):
        return self.blanks

    def content(self, cursor):
        self._open(cursor)
        self.split: set[str] = set()
        self.state.seen = self.note
        # A channel can disappear during the scan. Use one cursor format
        # throughout the run, even if the remaining count falls to 64.
        large = self.large = len(self.channels) > SMALL_SCOPE
        if large != bool(self.state.after):
            # In a partial history read, large sources use the rotation
            # marker for a thread prefix. Never use one as the other.
            for state in self.state.channels.values():
                if len(state.look) == 2:
                    state.threads = 0
        if not large:
            self.state.after = self.state.early = ""

        pending: dict[str, Upsert | Delete] = {}
        # The `batch_weight` of each pending change; their sum bounds the batch's bytes.
        weights: dict[str, int] = {}
        acknowledged = set(self.known)
        bad = set()
        kept = self.state.encode(len(self.channels))
        began = time.monotonic()
        due: float = HAND_OVER

        def lose(identity, error):
            """The channel is gone: nothing more of it is handed over."""
            if not error.gone or identity not in self.known_ids:
                raise error
            self.gone.add(identity)
            self.channels.pop(identity, None)
            for key in [key for key in pending if key.split(":")[2] == identity]:
                del pending[key], weights[key]

        def check():
            for identity in sorted(self.unchecked & {key.split(":")[2] for key in pending}):
                self.unchecked.discard(identity)
                try:
                    if Channel.read(self.client, identity) != self.channels[identity]:
                        raise ValueError("slack_channel_changed_during_read")
                except ApiError as error:
                    lose(identity, error)

        def partial():
            # A failed history read cannot bypass the channel check. If the check
            # also fails, preserve the original error and hand over nothing.
            try:
                check()
            except (ApiError, ValueError):
                return ()
            return pending.values()

        def flush():
            nonlocal kept
            try:
                check()
            except Exception:
                # Never retry a failed check as part of the partial batch.
                pending.clear()
                raise
            self.state.channels = {
                key: value for key, value in self.state.channels.items() if key in self.channels
            }
            kept = self.state.encode(len(self.channels))
            batch = ContentBatch(changes=document_changes(pending.values()), cursor=kept)
            pending.clear()
            weights.clear()
            return batch

        def take(change):
            if quarantined(change):
                bad.add(change.root_id)
            if isinstance(change, Upsert) and self.known.get(
                change.root_id
            ) == change.source_revision.removeprefix(RETIRE):
                return
            # A changed conversation may include removed messages. Mark
            # its replacement so the writer retires it only on quarantine.
            split = isinstance(change, Upsert) and change.root_id in self.split
            if split:
                self.split.remove(change.root_id)
                if not change.source_revision.startswith(RETIRE):
                    change = replace(change, source_revision=RETIRE + change.source_revision)
            encoded = document_changes([change])
            if isinstance(change, Upsert) and (
                encoded.get_total_buffer_size() > self.context.limits.max_bytes
                or encoded.num_rows > self.context.limits.max_rows
            ):
                change = replace(
                    change,
                    source_revision=(RETIRE if change.source_revision.startswith(RETIRE) else "")
                    + hashlib.sha256(
                        ("envelope_bad:" + change.source_revision).encode()
                    ).hexdigest()
                    + ":quarantine",
                    metadata=Metadata(source_uri=self.identity.url, source_type="slack-document"),
                    sections=(Section(text="\0"),),
                )
                bad.add(change.root_id)
                encoded = document_changes([change])
            if encoded.get_total_buffer_size() > self.context.limits.max_bytes:
                raise ValueError("slack_batch_limit")
            weight = batch_weight(encoded)
            candidate = {**pending, change.root_id: change}
            bound = sum(weights.values()) - weights.get(change.root_id, 0) + weight

            def over(candidate=candidate, bound=bound) -> bool:
                limit = self.context.limits.max_bytes
                return (
                    len(candidate) > self.context.limits.max_rows
                    or batch_bytes(candidate.values(), bound, limit) > limit
                )

            targets = (
                self.migrations.get(change.root_id, set()) if isinstance(change, Delete) else set()
            )
            # A pending replacement can still go into quarantine in the writer.
            # Keep the window until a later read sees the replacement's revision.
            if targets & bad or targets - acknowledged:
                return
            if pending and over():
                yield flush()
            identity = change.root_id.split(":")[2]
            if identity not in self.channels and not (
                isinstance(change, Delete) and change.root_id in self.attached
            ):
                return
            pending[change.root_id] = change
            weights[change.root_id] = weight
            if isinstance(change, Upsert):
                # A batch of only quarantines leaves no live roots on reopen.
                updated = change.metadata.updated_at
                if (not large or change.root_id not in bad) and (
                    self.cutoff is None or updated is None or updated >= render.date(self.cutoff)
                ):
                    self.filled.add(identity)
                self.known[change.root_id] = change.source_revision.removeprefix(RETIRE)
                if split:
                    yield flush()
            else:
                self.known.pop(change.root_id, None)

        def checkpoint():
            nonlocal due
            elapsed = time.monotonic() - began
            if elapsed >= due and (pending or self.state.encode(len(self.channels)) != kept):
                due = 2 * elapsed
                yield flush()

        def hand(channel, changes, place):
            """Takes the changes, notes that the channel is read up to `place`, and from time to
            time hands over what there is: a run can be stopped at any moment."""
            for change in changes:
                yield from take(change)
                # A window can cover many slow thread reads. Save the batch and
                # turn, but advance the frontier only after the whole part.
                if large:
                    self.state.after = channel.id
                    if len(place.look) == 2 and ":thread:" in change.root_id:
                        saved = self.state.channels.get(channel.id)
                        # The newest window can begin before the usual overlap.
                        # Keep its edge until we finish the first part.
                        since = saved.since if saved else 0
                        if saved and len(saved.look) != 2:
                            since = min(since, self.edges[channel.id] + OVERLAP)
                        self.state.channels[channel.id] = replace(
                            place,
                            since=since,
                            empty=channel.id not in self.filled,
                            threads=self.thread_markers[int(change.root_id.rsplit(":", 1)[1])],
                        )
                    yield from checkpoint()
            if large:
                self.state.after = channel.id
            empty = channel.id not in self.filled
            self.state.channels[channel.id] = replace(place, empty=empty)
            yield from checkpoint()

        def place(channel):
            state = self.state.channels.get(channel.id, ChannelCursor())
            return not state.step, state.since

        def scan():
            # What is new in every channel comes before the rotation of any.
            if large:
                # The catalog is in ID order. Start beyond the last acknowledged
                # part, even if a busy channel took the entire previous run.
                order = list(self.channels.values())
                pivot = bisect_right(list(self.channels), self.state.after)
                order = order[pivot:] + order[:pivot]
            else:
                # Keep the order of smaller sources: updates before first reads.
                order = sorted(self.channels.values(), key=place)
            for read in (self._news, self._rotation, self._early, self._again):
                channels = [channel for channel in order if channel.id in self.channels]
                if large and read == self._rotation:
                    channels = [
                        item for item in channels if not self.state.channels[item.id].rotated
                    ]
                if read == self._early:
                    for state in self.state.channels.values():
                        state.rotated = False
                    channels = self._waiting(channels)
                for channel in channels:
                    if channel.id not in self.channels:
                        continue
                    try:
                        yield from read(channel, hand)
                        if large and read == self._rotation:
                            self.state.channels[channel.id].rotated = True
                        if large and read == self._early and channel.id not in self.blank:
                            self.state.early = channel.id
                    except ApiError as error:
                        # Do not start a second retry cycle to check channels
                        # when the connection or rate budget is exhausted.
                        if error.code in {
                            "transport_failure",
                            "rate_limited",
                            "rate_wait_budget",
                            "rate_header_invalid",
                        }:
                            for key in list(pending):
                                if key.split(":")[2] in self.unchecked:
                                    del pending[key]
                        lose(channel.id, error)
            if self.scope.include_attachments or self.attached:
                for change in attachments.changes(self):
                    yield from take(change)
                    yield from checkpoint()
            yield flush()

        yield from _scan_batches(scan(), partial, kept)

    def listing(self, cursor):
        self._open(token=cursor)
        yield from self.listing_batches(
            cursor,
            sorted(listing_ids(self)),
            lambda: self.context.next_revisions is not None,
            self._suffix(),
        )

    def _suffix(self):
        """What a listing, permission or member cursor ends in: the channels the
        next run may find deleted."""
        return ":" + self.note if self.note else ""

    def _access(self, cursor, *, permissions=False):
        self._open(token=cursor)
        self.proven = set()
        if permissions:
            for key in sorted(self.file_channels & self.channels.keys()):
                for file in attachments.files(self, self.channels[key]):
                    if file.matches(self.known.get(file.root_id, ""), (), self.context.limits):
                        self.proven.add(file.root_id)
        snapshot = AccessSnapshot.read(
            self.client, self.channels, self.scope, self.settings, self.known_ids
        )
        self.gone.update(self.known_ids - self.channels.keys())
        return snapshot

    def permissions(self, cursor):
        if self.context.permissions == "fixed":
            return
        access = self._access(cursor, permissions=True)
        check_channels(self)
        grants = {
            container(self.identity.workspace, key): values if key in self.channels else ()
            for key, values in access.readers.items()
        }
        # An earlier pass may have granted a channel whose content never arrived.
        for identity in self.gone:
            grants.setdefault(container(self.identity.workspace, identity), ())
        documents = []
        # A document's rights are those of its channel, which its ID names.
        for key in sorted(self.known):
            pieces = key.split(":")
            binding = (
                container(pieces[1], pieces[2])
                if len(pieces) == 5 and pieces[0] == "slack"
                else None
            )
            if ":file:" in key and (key not in self.proven or pieces[2] not in self.channels):
                binding = None
            if binding:
                grants.setdefault(binding, ())
            revision = hashlib.sha256(("bind:" + str(binding)).encode()).hexdigest()
            if key in self.proven and binding:
                revision = f"fyrr:proof:v1:{self.known[key]}:{revision}"
            documents.append(
                DocumentPermission(
                    root_id=key,
                    permission_revision=revision,
                    readers=(),
                    containers=(binding,) if binding else (),
                )
            )
        containers = [
            ContainerGrant(
                container_id=key,
                container_kind="slack_channel",
                permission_revision=hashlib.sha256(json.dumps(values).encode()).hexdigest(),
                readers=values,
            )
            for key, values in sorted(grants.items())
        ]
        token = hashlib.sha256(f"{cursor}:{time.time_ns()}".encode()).hexdigest()
        # Sealed before the first yield: a size error leaves nothing of the read yielded.
        yield from list(
            self.split_batches(
                SyncKind.PERMISSIONS,
                cursor,
                [*documents, *containers],
                lambda entries, part, last: PermissionBatch(
                    documents=[e for e in entries if isinstance(e, DocumentPermission)],
                    container_grants=[e for e in entries if isinstance(e, ContainerGrant)],
                    cursor=f"{token}:{part}{self._suffix()}",
                ),
            )
        )

    def members(self, cursor):
        if self.context.permissions == "fixed":
            return
        access = self._access(cursor)
        token = hashlib.sha256(f"{cursor}:{time.time_ns()}".encode()).hexdigest()
        yield from list(
            self.split_batches(
                SyncKind.MEMBERS,
                cursor,
                [*access.users, access.group],
                lambda entries, part, last: PrincipalBatch(
                    snapshot_id=token,
                    part=part,
                    last=last,
                    users=[e for e in entries if isinstance(e, SourceUser)],
                    groups=[e for e in entries if isinstance(e, SourceGroup)],
                    cursor=f"{token}:{part}{self._suffix()}",
                ),
            )
        )
