"""Owner-only copies from direct Entra group members, under one Graph request budget."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from functools import partial
from urllib.parse import quote

from .. import _http, _mail
from .._files import require_documents
from .._graph import GUID, pages
from .._snapshot import Grant
from ..arrow import Delete, Upsert, document_changes
from ..connector import ContentBatch, ContentBatcher
from ..validate import MAX_ID_BYTES, MAX_URI_BYTES, ContractViolation
from .attachments import attach
from .config import MAIL_ID
from .connector import _PARAMS, Outlook, _message, _optional, _visible


def _counted_pages(api, path: str, params: dict, invalid: ValueError) -> Iterator[dict]:
    expected = None

    def get_page(target, *, params):
        nonlocal expected
        data = api.get(target, params=params)
        if isinstance(data, dict) and "@odata.count" in data:
            count = data["@odata.count"]
            if type(count) is not int or expected not in (None, count):
                raise invalid
            expected = count
        return data

    # Count the whole collection before filtering out drafts or non-users.
    total = 0
    limit = ValueError("document_limit") if path.endswith(("/messages", "/calendarView")) else None
    for item in pages(api, path, params=params, get_page=get_page, entry_limit_error=limit):
        total += 1
        yield item
    if expected is not None and total != expected:
        raise invalid


def _members(api, group: str) -> dict[str, str]:
    invalid = ValueError("outlook_group_invalid")
    path = f"/v1.0/groups/{group}/members"
    params = {"$select": "id,accountEnabled,userType,mail,userPrincipalName", "$top": "999"}
    accounts: dict[str, str] = {}
    for total, member in enumerate(_counted_pages(api, path, params, invalid), 1):
        kind = member.get("@odata.type")
        if total > 1000 or member.keys() & {"error", "@removed"} or not kind:
            raise invalid
        if kind in (
            "#microsoft.graph.group",
            "#microsoft.graph.device",
            "#microsoft.graph.servicePrincipal",
            "#microsoft.graph.orgContact",
        ):
            continue
        if kind != "#microsoft.graph.user" or not isinstance(
            member.get("accountEnabled"), bool | None
        ):
            raise invalid
        upn = member.get("userPrincipalName")
        if (
            member.get("accountEnabled") is False
            or member.get("userType", "Member") == "Guest"
            or (isinstance(upn, str) and "#ext#" in upn.lower())
        ):
            continue
        uid = member.get("id")
        if not isinstance(uid, str) or not re.fullmatch(GUID, uid) or uid.lower() in accounts:
            raise invalid
        # A limited directory response can contain just an ID. Withhold
        # access, but keep the copies until a complete read proves departure.
        if member.get("accountEnabled") is None or member.get("userType", "Member") != "Member":
            accounts[uid.lower()] = ""
            continue
        email = member.get("mail") or upn
        if not isinstance(email, str) or not _mail.mailbox(email, ""):
            raise invalid
        accounts[uid.lower()] = email.lower()
    return accounts


class Team:
    def __init__(self, source: Outlook, api, known: dict[str, str]):
        self.source, self.api, self.known = source, api, known
        self.scope = scope = source.context.scope
        assert scope.group_id
        members = _members(api, scope.group_id)
        if members != _members(api, scope.group_id):
            raise ValueError("outlook_group_changed")
        self.accounts = {uid: email for uid, email in members.items() if email}
        self.unknown = members.keys() - self.accounts.keys()
        since = datetime.now(UTC) - timedelta(days=scope.since_days or 30)
        self.params = {
            "$select": "id,parentFolderId,isDraft,changeKey",
            "$expand": _PARAMS["$expand"],
            "$filter": f"receivedDateTime ge {since:%Y-%m-%dT%H:%M:%SZ}",
            "$top": "100",
        }
        self.limit = source.context.limits.document_max_bytes
        self.files = f"files:{self.limit}:" if scope.include_attachments else ""

    def _list(self, path: str) -> tuple[str, dict[str, str]]:
        folder = self.api.get(path, params={"$select": "id,isHidden"})
        if (
            not isinstance(folder, dict)
            or folder.keys() & {"error", "@removed"}
            or not isinstance(fid := folder.get("id"), str)
            or not re.fullmatch(MAIL_ID, fid)
            or (self.scope.folder_id.lower() != "inbox" and fid != self.scope.folder_id)
            or not isinstance(folder.get("isHidden"), bool)
        ):
            raise ValueError("outlook_folder_invalid")
        ids: dict[str, str] = {}
        if folder["isHidden"]:
            return fid, ids
        invalid = ValueError("outlook_message_invalid")
        for item in _counted_pages(self.api, path + "/messages", self.params, invalid):
            identity = item.get("id")
            if (
                item.keys() & {"error", "@removed"}
                or not isinstance(identity, str)
                or len(identity) + len("outlook::") + 36 > MAX_ID_BYTES
                or not re.fullmatch(MAIL_ID, identity)
                or identity in ids
            ):
                raise invalid
            try:
                visible, _ = _visible(item)
            except ValueError:
                visible = None
            if item.get("parentFolderId") != fid:
                visible = None
            if visible is False:
                continue
            key = item.get("changeKey")
            ids[identity] = (
                key if visible and isinstance(key, str) and key.isascii() and key.strip() else ""
            )
        return fid, ids

    def _walk(self, start=""):
        total = 0
        for uid in sorted(self.accounts, key=lambda u: (u < start, u)):
            path = f"/v1.0/users/{uid}/mailFolders/{quote(self.scope.folder_id, safe='')}"
            try:
                fid, ids = self._list(path)
            except (ValueError, _http.ApiError) as error:
                if str(error) == "request_limit":
                    raise
                self.source._unread_mailbox(uid, error)
                fid, ids = "", None
            if ids is not None:
                total += len(ids)
                if total > _http.MAX_ENTRIES:
                    raise ValueError("document_limit")
            yield uid, path, fid, ids

    def _prefix(self, key: str) -> str:
        # The list can prove a changeKey without fetching the message body.
        version = hashlib.sha256(key.encode()).hexdigest()
        mode = self.files or f"body:{self.limit}:"
        return f"{mode}{version}:"

    def _current(self, root: str, key: str) -> bool:
        revision = self.known.get(root, "")
        if self.files:
            revision = revision.removeprefix("body:")
        return bool(key) and revision.startswith(self._prefix(key))

    def _row(self, path: str, fid: str, uid: str, identity: str, key: str) -> Upsert | None:
        params = {"$select": _PARAMS["$select"] + ",hasAttachments", "$expand": _PARAMS["$expand"]}
        complete = True

        def incomplete():
            nonlocal complete
            complete = False

        try:
            if not key:
                return self.source._document_change(_message({"id": identity}, uid))
            item = self.api.get(path + "/messages/" + quote(identity, safe=""), params=params)
        except ValueError as error:
            if str(error) not in ("response_invalid", "response_limit"):
                raise
            item = None
        try:
            if (
                not isinstance(item, dict)
                or item.keys() & {"error", "@removed"}
                or item.get("id") != identity
            ):
                raise ValueError("outlook_message_invalid")
            if (
                item.get("parentFolderId") != fid
                or item.get("changeKey") != key
                or not _visible(item)[0]
            ):
                return None
            doc = _message(item, uid)
            if len(doc.source_uri.encode()) > MAX_URI_BYTES:
                raise ValueError("outlook_message_invalid")
            if self.files and _optional(item.get("hasAttachments"), bool) is not False:
                doc = replace(
                    doc, attach=partial(attach, self.api, path, item, incomplete=incomplete)
                )
        except (ValueError, OverflowError):
            doc = _message({"id": identity}, uid)
        try:
            row = self.source._document_change(doc)
        except (ContractViolation, UnicodeError, OverflowError):
            return self.source._document_change(_message({"id": identity}, uid))
        except ValueError as error:
            if str(error) not in (
                "response_invalid",
                "graph_response_invalid",
                "graph_next_link_invalid",
            ):
                raise
            return self.source._document_change(replace(doc, attach=None))
        if row.sections[0].text == "\0" or not complete:
            return row
        mark = "body:" if self.files and len(row.sections) == 1 else ""
        return replace(row, source_revision=mark + self._prefix(key) + row.source_revision)

    def roots(self, *, proof=False) -> set[str]:
        present: set[str] = set()
        failed = set() if proof else self.unknown.copy()
        for uid, path, fid, ids in self._walk():
            if ids is None:
                if not proof:
                    failed.add(uid)
                continue
            for identity, key in ids.items():
                root = f"outlook:{uid}:{identity}"
                if proof:
                    if not self._current(root, key):
                        continue
                    if self.files:
                        try:
                            row = self._row(path, fid, uid, identity, key)
                        except (ValueError, _http.ApiError) as error:
                            if str(error) == "request_limit":
                                raise
                            continue
                        if not row or row.source_revision != self.known[root]:
                            continue
                present.add(root)
        present.update(root for root in self.known if root.split(":")[1] in failed)
        return present

    def access(self) -> tuple[set[str], dict[str, Grant]]:
        if self.files:
            require_documents()
        owners = {uid: self.source._graph_reader(uid) for uid in self.accounts}
        present = self.roots(proof=True) & self.roots(proof=True)
        return set(owners.values()), {
            root: Grant(self.known[root], (owners[root.split(":")[1]],)) for root in present
        }

    def content(self, cursor: str | None) -> Iterator[ContentBatch]:
        if self.files:
            require_documents()
        context = self.source.context
        stamp = f"outlook-team1:{int(bool(self.files))}:{self.limit}:"
        start = ""
        pending = {}
        if context.full:
            pending = dict.fromkeys(self.accounts, "")
        elif cursor and cursor.startswith(stamp):
            start = cursor[len(stamp) :].partition(":")[0]
            pending = _mail.unfinished(
                cursor, stamp + start, self.accounts, r"[A-Za-z0-9_+/=-]{0,512}"
            )
            if start.removesuffix("~") not in self.accounts:
                start = ""
        position = start
        missing = set(self.known)
        failed = self.unknown.copy()
        batcher = ContentBatcher(context.limits)

        def checkpoint():
            prefix = stamp + position
            return _mail.full_cursor(prefix, pending) if pending else prefix

        def changes():
            nonlocal position
            # Rotate past completed or refused mailboxes even if the next
            # folder listing exhausts the shared request budget.
            for uid, path, fid, ids in self._walk(start):
                position = uid + "~"
                if ids is None:
                    failed.add(uid)
                    continue
                saved = pending.get(uid, "")
                # Always check new or changed mail, even before a saved ID.
                # If that ID is gone, replay the whole unfinished mailbox.
                force = uid in pending and saved not in ids
                for identity, key in ids.items():
                    root = f"outlook:{uid}:{identity}"
                    missing.discard(root)
                    refresh = force
                    force |= identity == saved
                    if not refresh and self._current(root, key):
                        continue
                    try:
                        row = self._row(path, fid, uid, identity, key)
                    except (ValueError, _http.ApiError) as error:
                        if str(error) == "request_limit":
                            # Give the interrupted mailbox a fresh budget. If
                            # that still fails, let its neighbors go first.
                            if start != uid:
                                position = uid
                            raise
                        failed.add(uid)
                        # A listed message can disappear before its detail read.
                        # Its missing revision will still need a read next time.
                        if getattr(error, "status", 0) == 404:
                            continue
                        break

                    def advance(u=uid, i=identity, full=refresh):
                        if full:
                            pending[u] = i

                    if row and row.source_revision != self.known.get(root):
                        yield row, advance
                    else:
                        advance()
                        yield None
                else:
                    pending.pop(uid, None)
            position = ""
            missing.difference_update(r for r in self.known if r.split(":")[1] in failed)

        sent = cursor
        try:
            for batch in self.source._batches(changes(), batcher):
                sent = checkpoint()
                yield replace(batch, cursor=sent)
            if missing:
                missing -= self.roots()
        except ValueError as error:
            if str(error) != "request_limit" or (not position and not batcher):
                raise
            if batcher:
                yield ContentBatch(changes=batcher.take()[1], cursor=checkpoint())
            elif sent != checkpoint():
                yield ContentBatch(changes=document_changes([]), cursor=checkpoint())
            return
        end = checkpoint()
        deletes = (Delete(root_id=r) for r in self.source._deletable(missing))
        for batch in self.source._batches(deletes, batcher):
            sent = end
            yield replace(batch, cursor=end)
        if sent != end:
            yield ContentBatch(changes=document_changes([]), cursor=end)
