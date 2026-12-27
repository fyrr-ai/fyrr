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
from ..arrow import Delete, Upsert, document_changes
from ..connector import ContentBatch, ContentBatcher
from .config import address
from .connector import Gmail, _document, _ids, _read, _verify

_BODY_ONLY = "body:"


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
        items = _http.entries(page.get("members", [] if "kind" in page else None), invalid)
        count += len(items)
        if count > 1000 or (not items and ("nextPageToken" in page or seen)):
            raise invalid
        for item in items:
            if item.get("type") in ("GROUP", "CUSTOMER", "EXTERNAL"):
                continue
            if item.get("type") != "USER":
                raise invalid
            if "status" not in item or item["status"] in ("SUSPENDED", "ARCHIVED"):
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

    def _walk(self, start: str = "", after: str = "", failed: set[str] | None = None):
        label = self.context.scope.label_id
        total = 0
        # A failed refresh pins the checkpoint. Wrap back to earlier mailboxes
        # for new arrivals only if the resumed walk hits a failure.
        for uid in sorted(self.accounts, key=lambda uid: (uid < start, uid)):
            if (uid < start and not failed) or (uid == start and not after):
                continue
            account = self.accounts[uid]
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

    def _row(self, api, uid: str, identity: str) -> Upsert | None:
        account = self.accounts[uid]
        scope = self.context.scope
        try:
            doc = _read(api, identity, account, scope.label_id, scope.include_attachments)
        except ValueError as error:
            if not str(error).startswith("gmail_"):
                raise
            # One malformed message must not hide the rest of the mailbox.
            doc = _document(account, identity, "", "\0", None)
        if doc is None:
            return None
        row = self.gmail._document_change(replace(doc, root_id=f"gmail:{uid}:{identity}"))
        # A digest alone cannot prove that the published text has no attachments.
        if len(row.sections) == 1:
            return replace(row, source_revision=_BODY_ONLY + row.source_revision)
        return row

    def roots(self, known: dict[str, str], *, permissions: bool = False) -> set[str]:
        roots: set[str] = set()
        failed: set[str] = set()
        prove_files = permissions and self.context.scope.include_attachments
        if prove_files:
            require_documents()
        for uid, api, ids in self._walk():
            if ids is None:
                if not permissions:
                    failed.add(uid)
                continue
            for identity in ids:
                root = f"gmail:{uid}:{identity}"
                if prove_files:
                    if root not in known:
                        continue
                    try:
                        row = self._row(api, uid, identity)
                    except (ValueError, _http.ApiError) as error:
                        if str(error) == "invalid_page":
                            raise
                        continue
                    if (
                        not row
                        or row.sections[0].text == "\0"
                        or row.source_revision != known[root]
                    ):
                        continue
                roots.add(root)
        if failed:
            roots.update(r for r in known if r.split(":")[1] in failed)
        return roots

    def access(self, known: dict[str, str]) -> tuple[set[str], dict[str, Grant]]:
        owners = {uid: f"usr:gmail:{self.context.source_id}:{uid}" for uid in self.accounts}
        # Both filtered lists must contain the immutable message ID. A separate
        # attachment download must also prove the indexed revision on each pass.
        present = self.roots(known, permissions=True) & self.roots(known, permissions=True)
        return set(owners.values()), {
            root: Grant(known[root], (owners[root.split(":")[1]],))
            for root in known.keys() & present
            if self.context.scope.include_attachments or known[root].startswith(_BODY_ONLY)
        }

    def content(self, known: dict[str, str], cursor: str | None) -> Iterator[ContentBatch]:
        scope = self.context.scope
        if scope.include_attachments:
            require_documents()
        stamp = (
            f"gmail-team1:{int(scope.include_attachments)}:{self.context.limits.document_max_bytes}"
        )
        resume = not self.context.full and re.fullmatch(
            stamp + r":(refresh|scan):([a-zA-Z0-9_-]{1,128}):(~|[a-zA-Z0-9_-]{0,512})", cursor or ""
        )
        refresh = scope.include_attachments or self.context.full or cursor != stamp
        mode, start, after = (
            resume.groups() if resume else ("refresh" if refresh else "scan", "", "")
        )
        position = ""
        missing = set(known)
        failed: set[str] = set()
        batcher = ContentBatcher(self.context.limits)

        def advance(uid, identity):
            nonlocal position
            # Keep processing healthy mailboxes, but never checkpoint past the
            # first failed refresh, even if a later mailbox runs out of budget.
            if mode != "refresh" or not failed:
                position = f"{stamp}:{mode}:{uid}:{identity}"

        def finish():
            return position if mode == "refresh" and failed else stamp

        def changes():
            nonlocal position
            for uid, api, ids in self._walk(start, after, failed if mode == "refresh" else None):
                prefix = f"gmail:{uid}:"
                if mode == "refresh":
                    # "~" precedes the first message. An empty ID skips this mailbox.
                    advance(uid, after if uid == start else "~")
                if ids is None:
                    failed.add(uid)
                    advance(uid, "")
                    continue
                missing.difference_update(prefix + i for i in ids)
                offset = ids.index(after) + 1 if uid == start and after in ids else 0
                for index, identity in enumerate(ids):
                    root = prefix + identity
                    if index < offset and root in known:
                        continue
                    # Replaying a prefix would spend the same quota every run.
                    # With files off, still replace any copy that may contain them.
                    if (
                        (mode == "scan" or failed)
                        and root in known
                        and (scope.include_attachments or known[root].startswith(_BODY_ONLY))
                    ):
                        continue
                    try:
                        row = self._row(api, uid, identity)
                    except (ValueError, _http.ApiError) as error:
                        if str(error) == "invalid_page":
                            raise
                        failed.add(uid)
                        break
                    # A new arrival before the saved message must not rewind the cursor.
                    checkpoint = after if index < offset else identity
                    if row and row.source_revision != known.get(root):
                        yield row, lambda u=uid, i=checkpoint: advance(u, i)
                    else:
                        advance(uid, checkpoint)
                        yield None
                # Even an unchanged mailbox can exhaust the listing budget.
                advance(uid, "")
            # A resumed pass skipped a prefix. Only an unbroken walk can
            # nominate missing messages from active mailboxes for deletion.
            retained = self.accounts.keys() if start else failed
            missing.difference_update(r for r in known if r.split(":")[1] in retained)

            if not missing:
                position = finish()

        sent = cursor
        try:
            for batch in self.gmail._batches(changes(), batcher):
                sent = position
                yield replace(batch, cursor=sent)
            if missing:
                missing -= self.roots(known)
        except ValueError as error:
            stalled = position == cursor and not failed and not batcher
            if str(error) != "invalid_page" or not position or stalled:
                raise
            if batcher:
                yield ContentBatch(changes=batcher.take()[1], cursor=position)
            elif position != sent:
                yield ContentBatch(changes=document_changes([]), cursor=position)
            return
        deletes = (Delete(root_id=r) for r in self.gmail._deletable(missing))
        end = finish()
        for batch in self.gmail._batches(deletes, batcher):
            sent = end
            yield replace(batch, cursor=end)
        if sent != end:
            yield ContentBatch(changes=document_changes([]), cursor=end)
