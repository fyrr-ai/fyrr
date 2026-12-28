"""Issue files and references in Atlassian Document Format."""

import re
import unicodedata
from collections import Counter
from functools import partial
from urllib.parse import unquote

from .. import _http
from .._atlassian_attachments import MEDIA_TYPE, supported
from .._snapshot import File
from ..local_files import _fit
from ..validate import MAX_METADATA_VALUE_BYTES
from .client import number
from .feeds import stamp

_LINK = re.compile(
    r"/(?:secure/attachment|attachment(?:/(?:content|thumbnail))?)/(\d+)(?!\d)|[?&]attachmentid=(\d+)"
)
_MEDIA = re.compile(r"https://api\.media\.atlassian\.com/file/([\w-]+)")


def _strings(data):
    """Card data can nest link targets in arbitrary JSON objects and arrays."""
    stack = [data]
    while stack:
        value = stack.pop()
        if isinstance(value, str):
            yield value
        elif isinstance(value, dict):
            stack.extend(value.values())
        elif isinstance(value, list):
            stack.extend(value)


def _references(values, origins=()):
    """Keep media IDs separate from Jira's numeric attachment IDs."""
    ids: set[str] = set()
    media: set[str] = set()
    text = []
    targets: list[str] = []
    stack = list(values)
    while stack:
        node = stack.pop()
        if isinstance(node, str):
            text.append(node)
        elif isinstance(node, dict):
            attrs = node.get("attrs", {})
            if node.get("type") in ("media", "mediaInline"):
                if attrs.get("attachmentId"):
                    ids.add(str(attrs["attachmentId"]))
                elif attrs.get("id"):
                    key = str(attrs["id"])
                    (ids if key.isdecimal() else media).add(key)
                stack.extend([attrs.get("alt"), attrs.get("fileName"), attrs.get("filename")])
            for key in ("href", "url"):
                if isinstance(url := attrs.get(key), str):
                    targets.append(url)
            if not origins:
                stack.append(attrs.get("title"))
                if "data" in attrs:
                    text.extend(_strings(attrs["data"]))
            children = node.get("content", [])
            # Formatting can split a filename across adjacent text nodes.
            if children:
                text.append("".join(c.get("text", "\n") for c in children))
            stack.extend(children)
            stack.extend(node.get("marks", []))
    if origins:

        def public_target(url):
            if match := _MEDIA.match(url):
                media.add(match[1])
                return "\n"
            if url.startswith(("https://", "http://", "//")) and not url.startswith(origins):
                return "\n"
            # A Jira URL identifies one file, even if its path also contains a filename.
            if match := _LINK.search(url):
                ids.add(match[1] or match[2])
                return "\n"
            return url

        # Preserve literal percent signs in display text. Decode only ADF link targets.
        body = re.sub(
            r"https?://\S+|/\S+", lambda m: public_target(m[0]), "\n".join(text).casefold()
        )
        body += "\n" + "\n".join(public_target(unquote(url).casefold()) for url in targets)
    else:
        # A restricted mention may be a literal filename or a URL-encoded one.
        raw = "\n".join([*text, *targets])
        body = unquote(raw)
        if raw != body:
            body = raw + "\n" + body
        body = unicodedata.normalize("NFKC", body).casefold()
        media.update(_MEDIA.findall(body))
    ids.update(a or b for a, b in _LINK.findall(body))
    return ids, media, body


def _hidden(connector, fields, comments, rows):
    public = [fields.get("summary"), fields.get("description")]
    for key in connector.scope.fields:
        value = fields.get(key)
        if isinstance(value, str) or (isinstance(value, dict) and value.get("type") == "doc"):
            public.append(value)
    private: list[object] = []
    for comment in comments:
        (private if comment.restricted else public).append(comment.body["body"])
    if not private:
        return set()
    hidden, secret_media, secret = _references(private)
    origins = (connector.identity.site.casefold() + "/", connector.client.origin.casefold() + "/")
    shown, open_media, visible = _references(public, origins)
    names = Counter(row["filename"].casefold() for row in rows)
    for row in rows:
        identity, name = str(row["id"]), row["filename"].casefold()
        pattern = rf"(?<![\w.-]){re.escape(name)}(?![\w-]|\.\w)"
        content = unquote(row.get("content", "")).casefold()
        url_pattern = re.escape(content) + r"(?![\w-])"
        # Keep adjacent CJK text and underscores as delimiters, but distinguish
        # separate files such as plan.txt and final-plan.txt.
        private_name = unicodedata.normalize("NFKC", row["filename"]).casefold()
        private_pattern = re.escape(private_name)
        if re.match("[a-z0-9]", private_name):
            private_pattern = r"(?<![a-z0-9.-])" + private_pattern
        if re.search("[a-z0-9]$", private_name):
            private_pattern += r"(?![a-z0-9-]|\.[a-z0-9])"
        if re.search(private_pattern, secret) or (content and re.search(url_pattern, secret)):
            hidden.add(identity)
        # An ambiguous public filename cannot release either copy.
        if (names[name] == 1 and re.search(pattern, visible)) or (
            content and re.search(url_pattern, visible)
        ):
            shown.add(identity)
        if identity not in shown and (secret_media or open_media):
            media = row.get("mediaId") or row.get("fileId")
            if not media and (secret_media or identity in hidden):
                # The issue API usually omits the ADF ID. Inspect only the
                # signed redirect path, without fetching the file.
                url = connector.client.call(f"/attachment/content/{identity}", method="HEAD")
                match = re.match(r"https://api.media.atlassian.com/file/([^/?]+)", url or "")
                media = match[1] if match else None
            if media in secret_media or (not media and secret_media):
                hidden.add(identity)
            if media in open_media:
                shown.add(identity)
    return hidden - shown


def files(connector, issue, comments):
    fields = issue["fields"]
    error = ValueError("jira_response_invalid")
    rows = _http.entries(fields.get("attachment"), error)
    seen = set()
    for row in rows:
        identity = number(row.get("id"))
        name, size, kind = row.get("filename"), row.get("size"), row.get("mimeType")
        stamp(row.get("created"))
        if (
            identity in seen
            or str(identity) != str(row["id"])
            or not isinstance(name, str)
            or not name.strip()
            or "\0" in name
            or type(size) is not int
            or size < 0
            or not isinstance(row.get("content", ""), str)
            or not isinstance(kind, str)
            or not MEDIA_TYPE.fullmatch(kind)
        ):
            raise error
        seen.add(identity)
    hidden = (
        _hidden(connector, fields, comments, rows)
        if rows and connector.context.permissions == "sync"
        else set()
    )
    project = connector.projects[number(fields["project"]["id"])]
    parent = _fit(f"{issue['key']} {fields.get('summary') or ''}", MAX_METADATA_VALUE_BYTES // 2)
    result = {}
    for row in rows:
        identity, name, size = str(row["id"]), row["filename"], row["size"]
        if identity in hidden:
            continue
        kind = row["mimeType"].partition(";")[0].lower()
        root = f"jira:{connector.identity.cloud}:attachment:{issue['id']}:{identity}"
        result[root] = File(
            root,
            "jira-attachment",
            connector.identity.site + "/browse/" + issue["key"],
            f"{parent} · {name}",
            project=project.key,
            version=f"{row['created']}:{kind}",
            size=size if supported(name, kind) else None,
            read=partial(connector.client.call, f"/attachment/content/{identity}", size=size),
        )
    return result
