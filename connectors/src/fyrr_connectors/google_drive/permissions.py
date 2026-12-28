"""Drive permissions as `readers` tokens, and the Directory as principals.

Pure mapping: what is not an explicit grant to a user, a group or a
discoverable domain gives no token, so a doubtful permission restricts and
never widens. A shared drive's own members never go on a file's rows: the
file carries the drive as a container while it inherits every member, so a
membership change rewrites no rows.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import asdict
from typing import Any

from ..connector import EmailVerification, SourceGroup, SourceUser, plain_address
from ..validate import MAX_READERS
from . import bounds
from .bounds import Budget
from .export import clean

PERMISSION_FIELDS = (
    "id,type,emailAddress,domain,allowFileDiscovery,deleted,expirationTime,view,"
    "permissionDetails(inherited,inheritedFrom,permissionType)"
)
#: The principal ID part of a token stays well inside the contract's limit.
MAX_PRINCIPAL_BYTES = 320


def _principal(value: object) -> str | None:
    text = clean(str(value or "").lower(), MAX_PRINCIPAL_BYTES)
    return text if text and len(text.split()) == 1 else None


def reader(permission: Mapping[str, Any]) -> str | None:
    """The token one Drive permission grants, whatever its role; None for
    link sharing, expiring, deleted and view-limited permissions."""
    if permission.get("deleted") or permission.get("view") or permission.get("expirationTime"):
        return None
    kind = permission.get("type")
    if kind in ("user", "group"):
        address = _principal(permission.get("emailAddress"))
        return address and f"{'usr' if kind == 'user' else 'grp'}:{address}"
    if kind == "domain" and permission.get("allowFileDiscovery") is True:
        domain = _principal(permission.get("domain"))
        return domain and f"grp:domain:{domain}"
    return None


def readers(
    permissions: Sequence[Mapping[str, Any]],
    drive: frozenset[str] | None = None,
    drive_id: str | None = None,
    eligible: Mapping[str, str] | None = None,
) -> tuple[list[str], bool]:
    """A file's row readers and whether its permission list states that it
    inherits the whole shared drive.

    `drive` holds the permission IDs of the shared drive `drive_id` itself. A
    permission is the drive's membership only where the API says so: a detail
    inherited from the drive, even for members who joined after the snapshot.
    The same ID granted directly on the file or through a folder remains a
    reader of the file. The list states the inheritance
    when every member is on the file as membership; that an ID is present is
    no evidence. Without it (a limited-access folder) the memberships the
    file still shows are dropped rather than frozen onto the rows, and so is
    a member's permission whose origin the API does not give. An empty `drive`
    has unknown members: only what the API calls the file's own counts.
    On a members-only drive, a share must also match the same eligible
    member by both permission ID and token.
    """

    def details(permission: Mapping[str, Any]) -> Sequence[Mapping[str, Any]]:
        return permission.get("permissionDetails") or ()

    def from_drive(detail: Mapping[str, Any]) -> bool:
        return (
            detail.get("inherited") is True
            and detail.get("inheritedFrom") == drive_id
            and (eligible is None or detail.get("permissionType") == "member")
        )

    def granted(detail: Mapping[str, Any]) -> bool:
        """On the file itself, or inherited from a named folder."""
        if eligible is not None and detail.get("permissionType") != "file":
            return False
        if detail.get("inherited") is False:
            return True
        return detail.get("inherited") is True and detail.get("inheritedFrom") not in (
            None,
            drive_id,
        )

    own = [
        permission
        for permission in permissions
        if drive is None
        or (
            drive
            and permission.get("id") not in drive
            and not any(map(from_drive, details(permission)))
        )
        or any(map(granted, details(permission)))
    ]
    members = {
        permission.get("id")
        for permission in permissions
        if any(map(from_drive, details(permission)))
    }
    inherits = bool(drive and drive_id and drive <= members)
    tokens = {
        token
        for permission in own
        if (token := reader(permission))
        and (eligible is None or eligible.get(permission.get("id", "")) == token)
    }
    return sorted(tokens), inherits


def member_drives(permissions: Iterable[Mapping[str, Any]]) -> set[str]:
    return {
        detail["inheritedFrom"]
        for permission in permissions
        for detail in permission.get("permissionDetails") or ()
        if detail.get("permissionType") == "member" and detail.get("inheritedFrom") is not None
    }


def elsewhere(permissions: Iterable[Mapping[str, Any]], drive_id: str | None) -> bool:
    """Whether a list is not that of a file in the shared drive `drive_id`. Such a file is
    open to members of this drive, at least to its managers, whom no folder shuts out,
    and to none of another drive: the file may have moved between two pages."""
    return member_drives(permissions) != {drive_id}


def revision(tokens: Iterable[str], containers: Iterable[str] = ()) -> str:
    """Drive has no permission version: the mapped state identifies itself."""
    state = json.dumps([sorted(tokens), sorted(containers)]).encode()
    return hashlib.sha256(state).hexdigest()[:32]


def _stored_bytes(entry: SourceUser | SourceGroup) -> int:
    """What `entry` and a comma take of the snapshot that the writer stores."""
    plain = {
        key: value for key, value in asdict(entry).items() if value not in (None, "unverified")
    }
    return len(json.dumps(plain, ensure_ascii=False, separators=(",", ":")).encode()) + 1


def _groups(name: str, members: list[str]) -> Iterator[SourceGroup]:
    """The group `name`. One with more members than the contract lets a group name holds
    groups of them instead, which fyrr expands. A `/` follows the domain in their names, so
    no address and no domain is one."""
    if len(members) > MAX_READERS:
        parts = [members[at : at + MAX_READERS] for at in range(0, len(members), MAX_READERS)]
        members = [f"grp:{name}/{number}" for number in range(len(parts))]
        for number, part in enumerate(parts):
            yield SourceGroup(id=f"{name}/{number}", members=part)
    yield SourceGroup(id=name, members=members)


def principals(
    users: Iterable[Mapping[str, Any]], groups: Mapping[str, Iterable[Mapping[str, Any]]]
) -> tuple[list[SourceUser], list[SourceGroup]]:
    """Directory users and groups (direct members; fyrr expands nesting), plus
    one `domain:<domain>` group per domain holding its active users."""
    budget = Budget()
    people: list[SourceUser] = []
    domains: dict[str, list[str]] = {}
    for user in users:
        address = _principal(user.get("primaryEmail"))
        if address is None:
            continue
        active = not (user.get("suspended") or user.get("archived"))
        # The directory's address is the account's, but evidence only as it
        # was given: one plain address, nothing the principal form dropped.
        corporate = plain_address(user.get("primaryEmail"))
        people.append(
            SourceUser(
                id=address,
                active=active,
                email=address if corporate else None,
                email_verification=EmailVerification.VERIFIED_CORPORATE
                if corporate
                else EmailVerification.UNVERIFIED,
            )
        )
        budget.add(asdict(people[-1]))
        if active and "@" in address:
            domains.setdefault(address.rsplit("@", 1)[1], []).append(f"usr:{address}")
    everyone = [f"grp:domain:{domain}" for domain in sorted(domains)]
    found: list[SourceGroup] = []
    for group, members in groups.items():
        address = _principal(group)
        if address is None:
            continue
        refs: set[str] = set()
        for member in members:
            kind, member_address = member.get("type"), _principal(member.get("email"))
            if kind == "CUSTOMER":
                refs.update(everyone)
            elif kind in ("USER", "GROUP") and member_address:
                refs.add(f"{'usr' if kind == 'USER' else 'grp'}:{member_address}")
        budget.add([address, sorted(refs)], edges=len(refs))
        found.extend(_groups(address, sorted(refs)))
    for domain in sorted(domains):
        budget.add([domain, domains[domain]], edges=len(domains[domain]))
        found.extend(_groups(f"domain:{domain}", sorted(domains[domain])))
    stored = sum(map(_stored_bytes, people)) + sum(map(_stored_bytes, found))
    if stored > bounds.MAX_MEMBERS_BYTES:
        raise ValueError("google_drive_aggregate_limit")
    return people, found
