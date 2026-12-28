"""The full-ID listing of a Slack source: the published roots that are still
backed by a live message or channel, read until two passes agree."""

from __future__ import annotations

from bisect import bisect_left
from collections import defaultdict
from typing import TYPE_CHECKING

from . import attachments
from .client import ApiError
from .feeds import catalog, history

if TYPE_CHECKING:
    from .connector import Slack


def listing_channel(connector: Slack, channel, published):
    """Those of the channel's `published` roots, by kind, time and end, that its history backs.
    A window stays while a message whose author counts is within its bounds, a thread while its
    parent is there and is such a message or has replies. Whether any of them has a text is for
    the content sync, which removes the document if none has."""
    # As far as the newest published message, if the clock is behind it.
    latest = max([connector.client.now, *(end or stamp for _, _, stamp, end in published)])
    payloads = history(connector.client, channel, 0, latest)
    eligible = sorted(item.ts for item in connector._messages(payloads, ()) if item.eligible)
    answered = {stamp for stamp, body in payloads.items() if body.get("reply_count")}

    def between(start, end):
        position = bisect_left(eligible, start)
        return position < len(eligible) and eligible[position] <= end

    def live(kind, stamp, end):
        if kind == "thread":
            return between(stamp, stamp) or stamp in answered
        return end is None or between(stamp, end)

    roots = {key for key, *root in published if live(*root)}
    for file in attachments.files(connector, channel, payloads):
        if file.root_id in connector.known:
            roots.add(file.root_id)
    return roots


def check_channels(connector: Slack):
    """Reads the channels again, after what was read of them: one that is lost by now is
    out of scope, and one that changed fails the pass."""
    current, gone, _ = catalog(
        connector.client, connector.scope, connector.known_ids, connector.seen
    )
    connector.gone.update(gone)
    # An authoritative loss during this pass remains out of scope even
    # if conversations.list still returns its stale public metadata.
    current = {key: value for key, value in current.items() if key not in connector.gone}
    connector.channels = {
        key: value for key, value in connector.channels.items() if key not in gone
    }
    if current != connector.channels:
        raise ValueError("slack_catalog_changed_during_listing")


def listing_ids(connector: Slack):
    from .connector import decode, published_end

    published = defaultdict(list)
    for key, revision in connector.known.items():
        if parts := decode(key, connector.identity.workspace):
            published[parts[0]].append((key, *parts[1:], published_end(revision)))
    previous = None
    for _ in range(3):
        roots = set()
        for identity, channel in list(connector.channels.items()):
            try:
                roots.update(listing_channel(connector, channel, published[identity]))
            except ApiError as error:
                if not error.gone or identity not in connector.known_ids:
                    raise
                connector.channels.pop(identity)
                connector.gone.add(identity)
        check_channels(connector)
        roots = {key for key in roots if key.split(":")[2] not in connector.gone}
        if roots == previous:
            return roots
        previous = roots
    raise ValueError("slack_listing_did_not_converge")
