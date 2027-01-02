"""Located field/comment units, source metadata and whole-document quarantine."""

import hashlib
import json
import unicodedata
from datetime import datetime

from .._filters import accounts, attributes, name
from ..arrow import Location, Metadata, Section
from ..validate import MAX_LABELS, MAX_METADATA_VALUE_BYTES
from .adf import ADFError, text
from .comments import visibility_signature
from .feeds import IssueBinding
from .members import actor_id

FORMAT = "jira-1"


def _clean(value: object, max_chars: int | None = None) -> str | None:
    if not isinstance(value, str):
        return None
    spaced = "".join(" " if unicodedata.category(c) == "Cc" else c for c in value)
    line = " ".join(spaced.split())[:max_chars]
    data = line.encode(errors="replace")[:MAX_METADATA_VALUE_BYTES]
    return data.decode(errors="ignore").rstrip() or None


def date(value):
    if value is None:
        return None
    try:
        result = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if result.tzinfo is None:
            raise ValueError
        return result
    except (ValueError, TypeError, AttributeError):
        raise ADFError() from None


def byline(comment):
    """`displayName:` for a comment, `displayName (customer):` for a service-desk customer."""
    author = comment.body.get("author")
    # A display name is free text; it stays on the one line.
    name = " ".join(text(author.get("displayName")).split()) if isinstance(author, dict) else ""
    if not name:
        return "unknown:"
    return f"{name} (customer):" if author.get("accountType") == "customer" else f"{name}:"


def issue_attributes(issue) -> tuple[str, ...]:
    fields = issue["fields"]
    return (
        "jira.key=" + issue["key"],
        *attributes(
            type=name(fields.get("issuetype"), "name"),
            priority=name(fields.get("priority"), "name"),
            assignee=name(fields.get("assignee"), "displayName"),
        ),
    )


def document(
    identity,
    project,
    issue,
    comments,
    context,
    targets=(),
    dynamic=False,
    groups=(),
    accounts_for_team=(),
):
    fields = issue["fields"]
    uri = identity.site + "/browse/" + issue["key"]
    sections = []
    # The key opens the summary so excerpts and key queries carry it.
    title = text(fields.get("summary"))
    summary = f"{issue['key']} {title}"
    field_values = {"summary": summary, "description": fields.get("description")}
    for key in ("status", "issuetype", "priority", "reporter", "assignee"):
        value = fields.get(key)
        if isinstance(value, dict):
            label = (
                value.get("displayName") if key in ("reporter", "assignee") else value.get("name")
            )
            if label:
                field_values[key] = label
    raw_labels = fields.get("labels")
    labels = [v for v in raw_labels if isinstance(v, str)] if isinstance(raw_labels, list) else []
    if labels:
        field_values["labels"] = ", ".join(labels)
    # Only under fixed readers: Jira hides a link from a reader who may not see
    # the linked issue, and a synced audience covers this issue alone.
    if context.permissions == "fixed":
        lines = [f"parent: {fields['parent']['key']}"] if fields.get("parent") else []
        lines += sorted(
            f"{entry['type'][side]}: {entry[side + 'Issue']['key']}"
            for entry in fields.get("issuelinks") or ()
            for side in ("inward", "outward")
            if entry.get(side + "Issue")
        )
        if lines:
            field_values["links"] = "\n".join(lines)
    for key in context.scope.fields:
        value = fields.get(key)
        if isinstance(value, (int, float)) and not isinstance(value, bool):
            value = str(value)
        if isinstance(value, str) or (isinstance(value, dict) and value.get("type") == "doc"):
            field_values[key] = value
    # The bytes of every section's text, each body encoded once.
    total = 0
    for key, value in field_values.items():
        data = text(value).encode()
        if len(data) > context.limits.document_max_bytes:
            raise ADFError()
        total += len(data)
        for partno, unit in enumerate(units(data)):
            sections.append(
                Section(text=unit, location=Location(kind="field", label=key, index=partno))
            )
    for comment in comments:
        if comment.restricted and context.permissions == "fixed":
            continue
        if project.kind == "service_desk" and context.permissions == "fixed":
            continue
        body = text(comment.body.get("body"))
        if not body:
            continue
        body = f"{byline(comment)}\n{body}"
        readers: tuple[str, ...] | None = None
        if comment.restricted:
            target = next((item for item in targets if item[0] == comment.id), None)
            if target is None:
                readers = ()
            elif project.simplified:
                from .permissions import team_comment

                # Only tokens also granted by both access feeds can read this section.
                readers = tuple(
                    "grp:"
                    + team_comment(identity.cloud, project.id, int(issue["id"]), target[1:], u)
                    for u in accounts_for_team
                )
            else:
                from .permissions import policy_token

                readers = (
                    policy_token(identity.cloud, project.id, number_level(fields), target[1:]),
                )
        data = body.encode()
        if len(data) > context.limits.document_max_bytes:
            raise ADFError()
        total += len(data)
        comment_uri = f"{uri}?focusedCommentId={comment.id}"
        for partno, unit in enumerate(units(data)):
            sections.append(
                Section(
                    text=unit,
                    readers=readers,
                    location=Location(kind="comment", label=comment_uri, index=partno),
                )
            )
    if total > context.limits.document_max_bytes:
        raise ADFError()
    author = (
        fields.get("reporter", {}).get("displayName")
        if isinstance(fields.get("reporter"), dict)
        else None
    )
    meta = Metadata(
        source_uri=uri,
        source_type="jira-issue",
        title=_clean(title, 256),
        author=_clean(text(author)),
        project=_clean(project.name),
        status=_clean(fields["status"].get("name"))
        if isinstance(fields.get("status"), dict)
        else None,
        labels=sorted({label for value in labels if (label := _clean(value))})[:MAX_LABELS],
        created_at=date(fields.get("created")),
        updated_at=date(fields.get("updated")),
    )
    binding = IssueBinding(
        project.id,
        number_level(fields),
        dynamic,
        tuple(sorted({tuple(item[1:]) for item in targets})),
        groups,
        visibility_signature(comments) if context.permissions == "sync" else None,
        project.key
        if context.scope.project_keys and context.scope.project_keys != ("*",)
        else None,
    )
    canonical = [
        FORMAT,
        issue["key"],
        project.__dict__,
        meta.__dict__,
        [(s.text, s.location.__dict__ if s.location else None, s.readers) for s in sections],
        context.readers if context.permissions == "fixed" else (),
    ]
    digest = hashlib.sha256(json.dumps(canonical, sort_keys=True, default=str).encode()).hexdigest()
    if context.permissions == "sync":

        def actor(field):
            person = fields.get(field)
            uid = person.get("accountId") if isinstance(person, dict) else None
            return actor_id(identity.cloud, uid)

        meta = accounts(meta, actor("reporter"), actor("assignee"))
    return binding.revision(digest), meta, sections


def number_level(fields):
    from .client import number

    value = fields.get("security")
    return number(value["id"]) if value else None


def units(data):
    """`data`, UTF-8, as text in parts of at most 16 KiB, each cut on a
    character boundary."""
    start = 0
    while start < len(data):
        end = min(start + 16384, len(data))
        while end < len(data) and data[end] & 0xC0 == 0x80:
            end -= 1
        yield data[start:end].decode()
        start = end
