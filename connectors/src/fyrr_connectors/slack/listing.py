"""The full-ID listing of a Slack source: the published roots that are still
backed by a live window, thread or channel, read until two passes agree."""

from __future__ import annotations

import re
from bisect import bisect_left, bisect_right
from typing import TYPE_CHECKING

from .._http import MAX_ENTRIES
from ..arrow import Upsert
from . import threads
from .client import ApiError
from .feeds import Channel, ChannelCursor, catalog, history
from .windows import WindowAnchor, build

if TYPE_CHECKING:
    from .connector import Slack


def listing_channel(connector: Slack, channel, state, latest):
    from .connector import decode, root

    payloads = history(connector.client, channel, 0, latest)
    known_threads = set(connector._refs(channel, "thread"))
    messages = connector._messages(payloads, known_threads)
    windows = build(messages, [WindowAnchor(*a) for a in state.anchors])
    roots = {
        root(connector.identity.workspace, channel.id, "window", item.start) for item in windows
    }
    for stamp in sorted(
        {item.thread for item in messages if item.thread is not None} | known_threads
    ):
        thread = threads.read(
            connector.client,
            channel,
            stamp,
            connector.scope.bots,
            connector.context.limits.document_max_bytes,
        )
        if thread and any(item.eligible for item in thread.messages):
            roots.add(root(connector.identity.workspace, channel.id, "thread", stamp))
    # A re-keyed span or a new thread does not justify deleting its old
    # published window until the canonical replacement is acknowledged.
    candidates = {
        root(connector.identity.workspace, channel.id, "window", item.start): connector._change(
            channel, "window", item.start, item.messages
        )
        for item in windows
    }
    ordered = sorted((item for item in messages if item.eligible), key=lambda item: item.ts)
    stamps = [item.ts for item in ordered]
    owners = {
        item.ts: root(connector.identity.workspace, channel.id, "window", window.start)
        for window in windows
        for item in window.messages
    }
    examined = 0
    for key in connector.known:
        parts = decode(key, connector.identity.workspace)
        if not parts or parts[:2] != (channel.id, "window") or key in roots:
            continue
        match = re.fullmatch(r"[0-9a-f]{64}:([0-9]{1,18})", connector.known[key])
        if not match:
            roots.add(key)  # Unknown old span: no destructive inference.
            continue
        end = int(match[1])
        live = ordered[bisect_left(stamps, parts[2]) : bisect_right(stamps, end)]
        examined += len(live)
        if examined > MAX_ENTRIES:
            raise ValueError("slack_replacement_scan_limit")
        replacements = {owners[item.ts] for item in live if item.ts in owners}
        for stamp in {item.thread for item in live if item.thread is not None}:
            thread = threads.read(
                connector.client,
                channel,
                stamp,
                connector.scope.bots,
                connector.context.limits.document_max_bytes,
            )
            target = root(connector.identity.workspace, channel.id, "thread", stamp)
            if thread:
                candidates[target] = connector._change(channel, "thread", stamp, thread.messages)
                replacements.add(target)
        if live and (
            not replacements
            or any(
                target not in candidates
                or not isinstance(candidates[target], Upsert)
                or any(section.text == "\0" for section in candidates[target].sections)
                or connector.known.get(target) != candidates[target].source_revision
                for target in replacements
            )
        ):
            roots.add(key)
    # A pending root born after the listing's as-of fence cannot be deleted.
    for key in connector.known:
        parts = decode(key, connector.identity.workspace)
        if (
            parts
            and parts[0] == channel.id
            and parts[2] > latest
            and history(connector.client, channel, parts[2], parts[2])
        ):
            roots.add(key)
    if Channel.read(connector.client, channel.id) != channel:
        raise ValueError("slack_channel_changed_during_listing")
    return roots


def listing_ids(connector: Slack):
    previous = None
    latest = connector.client.now
    for _ in range(3):
        roots = set()
        for identity, channel in list(connector.channels.items()):
            try:
                roots.update(
                    listing_channel(
                        connector,
                        channel,
                        connector.state.channels.get(identity, ChannelCursor()),
                        latest,
                    )
                )
            except ApiError as error:
                if not error.gone or identity not in connector.known_ids:
                    raise
                connector.channels.pop(identity)
                connector.gone.add(identity)
        for identity, channel in list(connector.channels.items()):
            try:
                if Channel.read(connector.client, identity) != channel:
                    raise ValueError("slack_channel_changed_during_listing")
            except ApiError as error:
                if not error.gone or identity not in connector.known_ids:
                    raise
                connector.channels.pop(identity)
                connector.gone.add(identity)
        current, gone = catalog(
            connector.client, connector.scope, connector.known_ids, connector.seen
        )
        connector.gone.update(gone)
        # An authoritative loss during this pass remains out of scope even
        # if conversations.list still returns its stale public metadata.
        current = {key: value for key, value in current.items() if key not in connector.gone}
        connector.channels = {
            key: value for key, value in connector.channels.items() if key not in gone
        }
        roots = {key for key in roots if key.split(":")[2] not in connector.gone}
        if current != connector.channels:
            raise ValueError("slack_catalog_changed_during_listing")
        if roots == previous:
            return roots
        previous = roots
    raise ValueError("slack_listing_did_not_converge")
