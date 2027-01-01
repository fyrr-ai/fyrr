"""One direct group membership snapshot and one request budget per sync."""

import re
from collections.abc import Iterator
from dataclasses import replace
from time import time
from urllib.parse import quote

from .. import _http
from .._files import require_documents
from .._google import ServiceToken
from .._mail import full_cursor, unfinished
from .._snapshot import Grant
from .._snapshot_http import client
from ..arrow import Delete, Upsert, document_changes
from ..config import Secret
from ..connector import ContentBatch, ContentBatcher
from ..consistency import consistent_read
from ..validate import MAX_CURSOR_BYTES, MAX_ID_BYTES
from .config import address
from .connector import Gmail, _document, _ids, _read, _verify

_BODY_ONLY = "body:"


def _members(api, group: str, prefix: str) -> dict[str, str]:
    invalid = ValueError(f"{prefix}_group_invalid")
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


def group_members(
    key: Secret, group: str, admin: str, *, prefix: str = "gmail"
) -> tuple[dict[str, str], int]:
    """Return the agreed Directory IDs and addresses, and requests spent on both lists."""
    token = ServiceToken(key, ("admin.directory.group.member.readonly",), admin)
    with client("https://admin.googleapis.com", {}, token=token) as api:
        accounts = consistent_read(
            lambda: _members(api, group, prefix), attempts=2, error=f"{prefix}_group_changed"
        )
        return accounts, api.pages


class Team:
    def __init__(self, gmail: Gmail):
        self.gmail = gmail
        self.context = gmail.context
        scope = self.context.scope
        self.files = (
            f"files:{self.context.limits.document_max_bytes}:" if scope.include_attachments else ""
        )
        self.prefixes = (self.files, _BODY_ONLY + self.files) if self.files else _BODY_ONLY
        key = self.context.settings.service_account
        assert key and scope.group and scope.admin
        self.accounts, self.pages = group_members(key, scope.group, scope.admin)
        self.query = f"-in:drafts after:{int(time()) - (scope.since_days or 30) * 86400}"
        self.sessions: dict = {}

    def _walk(self, start: str = "", after: str = "", failed: set[str] | None = None, pending=None):
        label = self.context.scope.label_id
        total = 0
        # A failed refresh pins the checkpoint. Wrap back to earlier mailboxes
        # for new arrivals only if the resumed walk hits a failure.
        order = sorted(
            self.accounts, key=lambda uid: (uid not in pending if pending else uid < start, uid)
        )
        for uid in order:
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
                    if str(error) == "request_limit":
                        raise
                    self.gmail._unread_mailbox(uid, error)
                    # An unreadable mailbox proves neither a deletion nor a grant.
                    ids = None
                if ids is not None:
                    total += len(ids)
                    if total > _http.MAX_ENTRIES:
                        raise ValueError("document_limit")
                yield uid, api, ids
                self.pages = api.pages

    def _quarantine(self, uid: str, identity: str) -> Upsert:
        doc = _document(self.accounts[uid], identity, "", "\0", None)
        return self.gmail._document_change(replace(doc, root_id=f"gmail:{uid}:{identity}"))

    def _row(self, api, uid: str, identity: str) -> Upsert | None:
        account = self.accounts[uid]
        scope = self.context.scope
        files = self.files

        def incomplete():
            nonlocal files
            files = ""

        try:
            doc = _read(
                api,
                identity,
                account,
                scope.label_id,
                scope.include_attachments,
                incomplete=incomplete,
            )
        except ValueError as error:
            if not str(error).startswith("gmail_"):
                raise
            return self._quarantine(uid, identity)
        if doc is None:
            return None
        row = self.gmail._document_change(replace(doc, root_id=f"gmail:{uid}:{identity}"))
        # A plain message can have been checked for files without yielding any.
        mark = _BODY_ONLY if len(row.sections) == 1 else ""
        if row.sections[0].text == "\0":
            return row
        return replace(row, source_revision=mark + files + row.source_revision)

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
                if permissions and not known.get(root, "").startswith(self.prefixes):
                    continue
                if prove_files:
                    try:
                        row = self._row(api, uid, identity)
                    except (ValueError, _http.ApiError) as error:
                        if str(error) == "request_limit":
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
        }

    def content(self, known: dict[str, str], cursor: str | None) -> Iterator[ContentBatch]:
        scope = self.context.scope
        if scope.include_attachments:
            require_documents()
        stamp = (
            f"gmail-team1:{int(scope.include_attachments)}:{self.context.limits.document_max_bytes}"
        )
        # A full refresh can fail on a published ID that a normal scan would skip.
        # Keep those IDs separate from the last message reached in each mailbox.
        extra, _, progress = (cursor or "").rpartition(";")
        retries: dict[str, set[str]] = {}
        if not self.context.full and (progress == stamp or progress.startswith(stamp + ":")):
            for entry in extra.split(","):
                uid, _, identity = entry.partition(":")
                if uid in self.accounts and f"gmail:{uid}:{identity}" in known:
                    retries.setdefault(uid, set()).add(identity)
        pending = (
            dict.fromkeys(self.accounts, "")
            if self.context.full
            else unfinished(progress, stamp, self.accounts)
        )
        resume = not self.context.full and re.fullmatch(
            stamp + r":(refresh|scan):([a-zA-Z0-9_-]{1,128}):(~|[a-zA-Z0-9_-]{0,512})",
            progress,
        )
        if resume:
            mode, start, after = resume.groups()
        else:
            mode = "scan" if not pending and progress == stamp else "refresh"
            start = after = ""
        refresh = mode != "scan"
        position = ""
        missing = set(known)
        failed: set[str] = set()
        unconfirmed: set[str] = set()
        batcher = ContentBatcher(self.context.limits)

        def advance(uid, identity, recovered=""):
            nonlocal position
            if recovered:
                retries[uid].discard(recovered)
            if uid in pending and identity not in ("", "~"):
                pending[uid] = identity
            # Keep processing healthy mailboxes, but never checkpoint past the
            # first failed refresh, even if a later mailbox runs out of budget.
            if not refresh or not failed:
                position = f"{stamp}:{mode}:{uid}:{identity}"

        def checkpoint():
            extra = ",".join(f"{u}:{i}" for u in sorted(retries) for i in sorted(retries[u]))
            if extra:
                extra += ";"
                # Reserve room for a scan position or the pending range marker.
                # Replay affected mailboxes rather than dropping an oversized retry list.
                if len(extra) + len(stamp) + len(":refresh:") + MAX_ID_BYTES > MAX_CURSOR_BYTES:
                    return full_cursor(stamp, pending | {u: "" for u in retries if retries[u]})
            if pending:
                return full_cursor(extra + stamp, pending)
            return extra + position if position else ""

        def finish():
            nonlocal position
            if not (refresh and failed):
                position = stamp

        def changes():
            for uid, api, ids in self._walk(start, after, failed if refresh else None, pending):
                prefix = f"gmail:{uid}:"
                if refresh:
                    # "~" precedes the first message. An empty ID skips this mailbox.
                    advance(uid, after if uid == start else "~")
                if ids is None:
                    failed.add(uid)
                    advance(uid, "")
                    continue
                missing.difference_update(prefix + i for i in ids)
                saved = pending.get(uid, after if uid == start else "")
                offset = ids.index(saved) + 1 if saved in ids else 0
                retry = retries.setdefault(uid, set())
                for index, identity in enumerate(ids):
                    root = prefix + identity
                    if identity not in retry:
                        if index < offset and root in known:
                            continue
                        if uid not in pending and known.get(root, "").startswith(self.prefixes):
                            continue
                    recovered = ""
                    try:
                        row = self._row(api, uid, identity)
                        recovered = identity
                    except (ValueError, _http.ApiError) as error:
                        if str(error) == "request_limit":
                            raise
                        if str(error) == "response_limit":
                            row = self._quarantine(uid, identity)
                        elif getattr(error, "status", 0) == 404:
                            row = None
                        else:
                            failed.add(uid)
                            break
                        if uid in pending and root in known:
                            retry.add(identity)
                        if row is None:
                            # A saved 404 retry protects against deletion without pinning the scan.
                            if identity in retry:
                                unconfirmed.add(uid)
                            else:
                                failed.add(uid)
                    # A new arrival before the saved message must not rewind the cursor.
                    last = saved if index < offset else identity
                    if row and row.source_revision != known.get(root):
                        yield row, lambda u=uid, i=last, r=recovered: advance(u, i, r)
                    else:
                        advance(uid, last, recovered)
                        yield None
                else:
                    pending.pop(uid, None)
                # Even an unchanged mailbox can exhaust the listing budget.
                advance(uid, "")
            # A resumed pass skipped a prefix. Only an unbroken walk can
            # nominate missing messages from active mailboxes for deletion.
            retained = self.accounts.keys() if start else failed | unconfirmed
            missing.difference_update(r for r in known if r.split(":")[1] in retained)

            if not missing:
                finish()

        sent = cursor
        try:
            for batch in self.gmail._batches(changes(), batcher):
                sent = checkpoint()
                yield replace(batch, cursor=sent)
            if missing:
                missing -= self.roots(known)
                # Only two complete walks can retire a missing message's retry.
                for uid, retry in retries.items():
                    if retry:
                        retries[uid] = {i for i in retry if f"gmail:{uid}:{i}" not in missing}
        except ValueError as error:
            position = checkpoint()
            stalled = position == cursor and not failed and not batcher
            if str(error) != "request_limit" or not position or stalled:
                raise
            if batcher:
                yield ContentBatch(changes=batcher.take()[1], cursor=position)
            elif position != sent:
                yield ContentBatch(changes=document_changes([]), cursor=position)
            return
        deletes = (Delete(root_id=r) for r in self.gmail._deletable(missing))
        finish()
        end = checkpoint()
        for batch in self.gmail._batches(deletes, batcher):
            sent = end
            yield replace(batch, cursor=end)
        if sent != end:
            yield ContentBatch(changes=document_changes([]), cursor=end)
