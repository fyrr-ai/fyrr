"""One direct group membership snapshot and one request budget per sync."""

import re
from collections.abc import Iterator
from dataclasses import replace
from time import time
from urllib.parse import quote

from .. import _http
from .._files import require_documents
from .._google import ServiceToken
from .._snapshot import Grant
from .._snapshot_http import client
from ..arrow import Delete, document_changes
from ..connector import ContentBatch, ContentBatcher
from .config import address
from .connector import Gmail, _ids, _read, _verify


def _members(api, group: str) -> dict[str, str]:
    invalid = ValueError("gmail_group_invalid")
    path = f"/admin/directory/v1/groups/{quote(group)}/members"
    params = {"maxResults": "200", "includeDerivedMembership": "false"}
    seen: set[str] = set()
    accounts: dict[str, str] = {}
    count = 0
    while True:
        page = api.get(path, params=params)
        if not isinstance(page, dict) or page.keys() - {"kind", "etag", "members", "nextPageToken"}:
            raise invalid
        if "kind" in page and page["kind"] != "admin#directory#members":
            raise invalid
        items = _http.entries(page.get("members"), invalid)
        count += len(items)
        if count > 1000 or (not items and ("nextPageToken" in page or seen)):
            raise invalid
        for item in items:
            if item.get("type") in ("GROUP", "CUSTOMER", "EXTERNAL"):
                continue
            if item.get("type") != "USER":
                raise invalid
            if item.get("status") in ("SUSPENDED", "ARCHIVED"):
                continue
            if item.get("status") != "ACTIVE":
                raise invalid
            uid, email = item.get("id"), item.get("email")
            if (
                not isinstance(uid, str)
                or not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", uid)
                or not address(email)
            ):
                raise invalid
            if uid in accounts or email.lower() in accounts.values():
                raise invalid
            accounts[uid] = email.lower()
        if "nextPageToken" not in page:
            return accounts
        token = page["nextPageToken"]
        if not isinstance(token, str) or not token.strip() or len(token) > 4096 or token in seen:
            raise invalid
        seen.add(token)
        params["pageToken"] = token


class Team:
    def __init__(self, gmail: Gmail):
        self.gmail = gmail
        self.context = gmail.context
        scope = self.context.scope
        key = self.context.settings.service_account
        assert key and scope.group and scope.admin
        token = ServiceToken(key, ("admin.directory.group.member.readonly",), scope.admin)
        with client("https://admin.googleapis.com", {}, token=token) as api:
            self.accounts = _members(api, scope.group)
            if self.accounts != _members(api, scope.group):
                raise ValueError("gmail_group_changed")
            self.pages = api.pages
        self.query = f"-in:drafts after:{int(time()) - (scope.since_days or 30) * 86400}"
        self.sessions: dict = {}

    def _walk(self, start: str = "", after: str = ""):
        label = self.context.scope.label_id
        total = 0
        for uid, account in sorted(self.accounts.items()):
            if uid < start or (uid == start and not after):
                continue
            if uid not in self.sessions:
                self.sessions[uid] = self.context.settings.sessions(
                    "gmail.readonly", subject=account
                )
            with self.sessions[uid]() as api:
                api.pages = self.pages
                try:
                    _verify(api, account, label)
                    ids = list(_ids(api, label, uid, self.query))
                except (ValueError, _http.ApiError) as error:
                    if str(error) == "invalid_page":
                        raise
                    # An unreadable mailbox proves neither a deletion nor a grant.
                    ids = None
                if ids is not None:
                    total += len(ids)
                    if total > _http.MAX_ENTRIES:
                        raise ValueError("gmail_team_limit")
                yield uid, api, ids
                self.pages = api.pages

    def roots(self, known: dict[str, str], *, permissions: bool = False) -> set[str]:
        roots: set[str] = set()
        failed: set[str] = set()
        for uid, _, ids in self._walk():
            prefix = f"gmail:{uid}:"
            if ids is not None:
                roots.update(prefix + identity for identity in ids)
            elif not permissions:
                failed.add(uid)
        if failed:
            roots.update(r for r in known if r.split(":")[1] in failed)
        return roots

    def access(self, known: dict[str, str]) -> tuple[set[str], dict[str, Grant]]:
        owners = {uid: f"usr:gmail:{self.context.source_id}:{uid}" for uid in self.accounts}
        # Only the impersonated owner can read a copy. Outside drafts the message
        # ID names immutable content. Both filtered lists must still contain it.
        present = self.roots(known, permissions=True) & self.roots(known, permissions=True)
        return set(owners.values()), {
            root: Grant(known[root], (owners[root.split(":")[1]],))
            for root in known.keys() & present
        }

    def content(self, known: dict[str, str], cursor: str | None) -> Iterator[ContentBatch]:
        scope = self.context.scope
        if scope.include_attachments:
            require_documents()
        stamp = (
            f"gmail-team1:{int(scope.include_attachments)}:{self.context.limits.document_max_bytes}"
        )
        resume = not self.context.full and re.fullmatch(
            stamp + r":([a-zA-Z0-9_-]{1,128}):([a-zA-Z0-9_-]{0,512})", cursor or ""
        )
        start, after = resume.groups() if resume else ("", "")
        refresh = scope.include_attachments or self.context.full or (cursor != stamp and not resume)
        position = ""
        missing = set(known)
        failed: set[str] = set()
        batcher = ContentBatcher(self.context.limits)

        def advance(uid, identity):
            nonlocal position
            position = f"{stamp}:{uid}:{identity}"

        def changes():
            nonlocal position
            for uid, api, ids in self._walk(start, after):
                prefix = f"gmail:{uid}:"
                if ids is None:
                    failed.add(uid)
                    advance(uid, "")
                    continue
                missing.difference_update(prefix + i for i in ids)
                offset = ids.index(after) + 1 if uid == start and after in ids else 0
                for identity in ids[offset:]:
                    root = prefix + identity
                    if not refresh and root in known:
                        continue
                    try:
                        doc = _read(
                            api,
                            identity,
                            self.accounts[uid],
                            scope.label_id,
                            scope.include_attachments,
                        )
                        row = (
                            self.gmail._listed_change(replace(doc, root_id=root), known, set())
                            if doc
                            else None
                        )
                    except (ValueError, _http.ApiError) as error:
                        if str(error) == "invalid_page":
                            raise
                        failed.add(uid)
                        break
                    if row:
                        yield row, lambda u=uid, i=identity: advance(u, i)
                    else:
                        advance(uid, identity)
                        yield None
                # Even an unchanged mailbox can exhaust the listing budget.
                advance(uid, "")
            # A resumed pass skipped a prefix. Only an unbroken walk can
            # nominate missing messages from active mailboxes for deletion.
            retained = self.accounts.keys() if start else failed
            missing.difference_update(r for r in known if r.split(":")[1] in retained)

            if not missing:
                position = stamp

        sent = cursor
        try:
            for batch in self.gmail._batches(changes(), batcher):
                sent = position
                yield replace(batch, cursor=sent)
            if missing:
                missing -= self.roots(known)
        except ValueError as error:
            if str(error) != "invalid_page" or not position or position == cursor:
                raise
            if batcher:
                yield ContentBatch(changes=batcher.take()[1], cursor=position)
            elif position != sent:
                yield ContentBatch(changes=document_changes([]), cursor=position)
            return
        deletes = (Delete(root_id=r) for r in self.gmail._deletable(missing))
        for batch in self.gmail._batches(deletes, batcher):
            sent = stamp
            yield replace(batch, cursor=stamp)
        if sent != stamp:
            yield ContentBatch(changes=document_changes([]), cursor=stamp)
