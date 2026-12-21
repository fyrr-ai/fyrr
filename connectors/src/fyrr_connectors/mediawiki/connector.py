"""Read the current main slot of selected pages through the MediaWiki Action API."""

from collections.abc import Iterator
from datetime import datetime
from http.cookiejar import DefaultCookiePolicy

from .._delegated import PublicSnapshot
from .._http import entries
from .._snapshot import Document
from .._snapshot_http import client
from ..versions import SDK_VERSION
from .config import Scope, Settings

# Leave room for three full 2 MiB articles below the usual 8 MiB API result limit.
BATCH_SIZE = 3
INCOMPLETE = {"error", "errors", "warnings", "continue", "query-continue", "partial", "truncated"}
HIDDEN = {"texthidden", "contenthidden", "suppressed"}


class MediaWiki(PublicSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        ids = self.context.scope.page_ids
        agent = f"FyrrBot/{SDK_VERSION} ({settings.contact_email})"
        with client(settings.api_endpoint, {"User-Agent": agent}) as api:
            # Even a session cookie set by a previous batch would change the reader.
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            for start in range(0, len(ids), BATCH_SIZE):
                batch = ids[start : start + BATCH_SIZE]
                params = {
                    "action": "query",
                    "assert": "anon",
                    "maxlag": "5",
                    "format": "json",
                    "formatversion": "2",
                    "prop": "revisions",
                    "rvslots": "main",
                    "rvprop": "timestamp|contentmodel|content",
                    "pageids": "|".join(map(str, batch)),
                }
                data = api.get(settings.script_path + "/api.php", params=params)
                yield from _documents(data, set(batch), api.origin + settings.script_path)


def _documents(data, pending: set[int], base: str) -> list[Document]:
    # The latest revision query has no history to paginate. Require a whole batch.
    error = ValueError("mediawiki_batch_invalid")
    match data:
        case {"batchcomplete": True, "query": {"pages": pages} as query}:
            items = entries(pages, error)
        case _:
            raise error
    if any(row.keys() & INCOMPLETE for row in (data, query, *items)):
        raise error
    documents = []
    for page in items:
        identity = page.get("pageid")
        if type(identity) is not int or identity not in pending:
            raise error
        pending.remove(identity)
        if page.get("missing") is True and len(page) == 2:
            continue
        if "missing" in page or "invalid" in page:
            raise error
        documents.append(_document(page, identity, base))
    if pending:
        raise error
    return documents


def _document(page, identity: int, base: str) -> Document:
    error = ValueError("mediawiki_revision_invalid")
    match page:
        case {
            "title": str(title),
            "revisions": [
                {"timestamp": str(stamp), "slots": {"main": dict(slot)} as slots} as revision
            ],
        }:
            text = slot.get("content")
        case _:
            raise error
    if (
        not title.strip()
        or any(row.keys() & HIDDEN for row in (page, revision, slots, slot))
        or any(row.keys() & INCOMPLETE for row in (revision, slots, slot))
        or slot.get("contentmodel") not in ("wikitext", "text")
        or not isinstance(text, str)
    ):
        raise error
    try:
        updated = datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%S%z")
    except ValueError:
        raise error from None
    return Document(
        root_id=f"mediawiki:page:{identity}",
        source_type="mediawiki-page",
        source_uri=f"{base}/index.php?curid={identity}",
        title=title,
        text=text,
        updated_at=updated,
    )
