"""The full-ID listing: every feed's files, then the changes made while it ran."""

from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from .bounds import Budget
from .feeds import Cursor, Feed, listed, pages, start_token

if TYPE_CHECKING:
    from .connector import GoogleDrive

#: What the full-ID listing needs to tell which feed reports a file.
LISTING_FIELDS = "id,parents,driveId,ownedByMe,owners(emailAddress)"
#: Passes over the changes made while a listing ran. A pass that adds no file
#: older than the listing ends it; without one the listing is not complete.
CATCH_UP_PASSES = 3
#: Drive's clock against ours: a file created this long into a listing may
#: still be older than the listing.
CLOCK_SKEW = timedelta(minutes=5)


def _elsewhere(file: dict[str, Any], drives: set[str], owners: set[str]) -> bool:
    """Whether another feed of this listing reports the file."""
    if file.get("driveId"):
        return file["driveId"] in drives
    return any(
        str(owner.get("emailAddress", "")).lower() in owners for owner in file.get("owners", [])
    )


class Listing:
    """One listing of `feeds`: the IDs found and not yet handed on, and
    whether a catch-up pass settled it."""

    def __init__(self, connector: GoogleDrive, feeds: list[Feed]) -> None:
        self.connector = connector
        self.feeds = feeds
        self.found: list[str] = []
        self.settled = False
        # Every listed ID: another owner's file can be listed by each user it
        # is shared with, and the catch-up must know what is still missing.
        self.seen: set[str] = set()
        self.budget = Budget()

    def take(self, feed: Feed, file: dict[str, Any]) -> bool:
        if (
            file["id"] in self.seen
            or not feed.owns(file)
            or not self.connector._folders.contain(feed, file)
        ):
            return False
        self.budget.add(file["id"])
        self.seen.add(file["id"])
        self.found.append(file["id"])
        return True

    def drain(self) -> Iterator[str]:
        ids, self.found[:] = list(self.found), []
        yield from ids

    def roots(self) -> Iterator[str]:
        from .connector import _instant

        connector, feeds, fields = self.connector, self.feeds, LISTING_FIELDS
        try:
            types = connector._mime_types
            # The feeds are listed one after another, so a file that moves from a
            # feed not yet listed into one already listed is in neither listing.
            # The changes of every feed since before the listing name such a file.
            began = datetime.now(UTC) + CLOCK_SKEW
            since = Cursor(feeds={feed.key: start_token(connector._client, feed) for feed in feeds})
            # Any failed page raises: no final part, so nothing is deleted.
            for feed in feeds:
                requested = f"{fields},mimeType" if not feed.subject else fields
                for files in listed(connector._client, feed, types, requested):
                    for candidates in connector._candidates(feed, files, requested):
                        for file in candidates:
                            if feed.subject or file["mimeType"] in types:
                                self.take(feed, file)
                        yield from self.drain()
            changed = f"{fields},mimeType,trashed,createdTime"
            drives = {feed.drive_id for feed in feeds if feed.drive_id}
            owners = {feed.subject for feed in feeds if feed.drive_id is None and feed.owned}
            for _ in range(CATCH_UP_PASSES):
                # Files the listing missed: taken here, or seen in a feed they
                # have left for another one, whose changes the next pass reads (a
                # file that changed feed again while this pass ran). A file
                # created since the listing began is listed too but asks for no
                # further pass: it cannot have been missed by moving, and new
                # files never stop arriving in a large domain.
                missed = 0
                for feed in feeds:
                    for files, step in pages(
                        connector._client, feed, since, types, changed, recover_invalid=False
                    ):
                        for candidates in connector._candidates(
                            feed, files, changed, every_folder=True
                        ):
                            for file in candidates:
                                if file.get("mimeType") not in types or file.get("trashed"):
                                    continue
                                unlisted = file["id"] not in self.seen
                                if self.take(feed, file) or (
                                    unlisted
                                    and not feed.owns(file)
                                    and _elsewhere(file, drives, owners)
                                ):
                                    created = _instant(file.get("createdTime"))
                                    missed += created is None or created <= began
                        step()
                        yield from self.drain()
                if not missed:
                    self.settled = True
                    break
        finally:
            # Once every read has ended, or one failed: the sessions of the
            # feeds' users close.
            for subject in sorted({feed.subject for feed in feeds}):
                connector._client.release(subject)
