"""Published Intercom articles visible to everyone."""

import re
from collections.abc import Iterator
from datetime import UTC, datetime
from urllib.parse import parse_qs, urlsplit

from .._html import text
from .._http import MAX_ENTRIES, entries
from .._snapshot import Document, Grant, SyncedSnapshot
from .._snapshot_http import client
from ..config import ConfigError
from .config import Scope, Settings


def _site(value) -> str:
    if isinstance(value, str) and re.fullmatch(r"https://[a-zA-Z0-9.-]+/[^\s?#\\]+", value):
        return urlsplit(value).netloc
    raise ValueError("intercom_url_invalid")


def _incomplete(data: dict) -> bool:
    return bool(data.keys() & {"error", "errors", "partial", "truncated"})


def _published(data: dict) -> bool:
    return (
        data.get("state") == "published"
        and data.get("audience_ids") == []
        and data.get("has_unpublished_changes") is False
    )


def _article(row, scope: Scope, site: str, collection_url: str) -> Document | None:
    parents = row.get("parent_ids", [])
    if not isinstance(parents, list) or not all(type(p) is int and p > 0 for p in parents):
        raise ValueError("intercom_parents_invalid")
    if scope.collection_id not in parents:
        return None
    if "state" in row and row["state"] not in ("published", "draft"):
        raise ValueError("intercom_state_invalid")
    if not _published(row) or row.get("help_center_audience") != "everyone":
        return None
    # Never substitute a translation. When translations are present, the
    # default must confirm publication and agree with the top-level text.
    translations = row.get("translated_content")
    if translations is not None:
        locale = row.get("default_locale")
        if not isinstance(translations, dict) or not isinstance(locale, str) or not locale:
            return None
        default = translations.get(locale)
        if (
            not isinstance(default, dict)
            or _incomplete(default)
            or not _published(default)
            or ("help_center_audience" in default and default["help_center_audience"] != "everyone")
            or any(
                key in default and row.get(key) is not None and default[key] != row[key]
                for key in ("title", "body", "description", "url")
            )
        ):
            return None
    title, description, body = row.get("title", "Article"), row.get("description"), row.get("body")
    url, stamp = row.get("url"), row.get("updated_at")
    if (
        not isinstance(title, str)
        or not title.strip()
        or not isinstance(description, str | None)
        or not isinstance(body, str | None)
        or ("updated_at" in row and (type(stamp) is not int or not 0 < stamp <= 253402300799))
        or (url is not None and _site(url) != site)
    ):
        raise ValueError("intercom_article_invalid")
    return Document(
        f"intercom:{scope.workspace_id}:article:{row['id']}",
        "intercom-article",
        url if url is not None else collection_url,
        title,
        "\0"
        if url is None
        else "\n\n".join(part for part in (description, text(body or "")) if part),
        project=str(scope.collection_id),
        updated_at=datetime.fromtimestamp(stamp, UTC) if stamp is not None else None,
    )


class Intercom(SyncedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        token = settings.api_token.reveal()
        if not token.isascii() or not token.isprintable() or " " in token:
            raise ConfigError("settings.api_token", "invalid Intercom token")
        headers = {
            "Authorization": f"Bearer {token}",
            "Intercom-Version": "2.19",
        }
        with client(settings.api_endpoint, headers) as api:
            collection = api.get(f"/help_center/collections/{scope.collection_id}", params={})
            if (
                not isinstance(collection, dict)
                or _incomplete(collection)
                or collection.get("type", "collection") != "collection"
                or collection.get("id") != str(scope.collection_id)
                or collection.get("workspace_id") != scope.workspace_id
            ):
                raise ValueError("intercom_collection_mismatch")
            site = _site(collection.get("url"))
            # A collection can veto access, never establish it for an article.
            if (
                (
                    "help_center_audience" in collection
                    and collection["help_center_audience"] != "everyone"
                )
                or ("audience_ids" in collection and collection["audience_ids"] != [])
                or ("state" in collection and collection["state"] != "published")
            ):
                return
            error = ValueError("intercom_pagination_invalid")
            seen: set[str] = set()
            total = last = None
            page = 1
            while True:
                data, headers = api.get_with_headers(
                    "/articles", params={"page": page, "per_page": 50}
                )
                if (
                    not isinstance(data, dict)
                    or data.get("type", "list") != "list"
                    or _incomplete(data)
                    or "Link" in headers
                ):
                    raise error
                pages = data.get("pages", {})
                rows = entries(data.get("data"), error)
                if (
                    not isinstance(pages, dict)
                    or _incomplete(pages)
                    or pages.get("type", "pages") != "pages"
                    or any(
                        k in pages and type(pages[k]) is not int
                        for k in ("page", "per_page", "total_pages")
                    )
                    or pages.get("page", page) != page
                    or pages.get("per_page", 50) != 50
                ):
                    raise error
                if "total_count" in data:
                    count = data["total_count"]
                    if (
                        type(count) is not int
                        or not 0 <= count <= MAX_ENTRIES
                        or total not in (None, count)
                    ):
                        raise error
                    total = count
                if "total_pages" in pages:
                    if last not in (None, pages["total_pages"]):
                        raise error
                    last = pages["total_pages"]
                # A page count can lead us to a later total, but only an exact
                # count can rule out a truncated final page before deletion.
                if total is None:
                    if (
                        last is None
                        or not page < last <= (MAX_ENTRIES + 49) // 50
                        or len(rows) != 50
                    ):
                        raise error
                else:
                    valid_pages = (0, 1) if total == 0 else ((total + 49) // 50,)
                    if last is not None and last not in valid_pages:
                        raise error
                    if len(rows) != min(50, total - len(seen)):
                        raise error
                # Links are optional. Never follow one to a different origin.
                link = pages.get("next")
                if link is not None:
                    if not isinstance(link, str) or len(seen) + len(rows) == total:
                        raise error
                    target = urlsplit(link)
                    query = parse_qs(target.query, keep_blank_values=True)
                    if (
                        target.path != "/articles"
                        or query.get("page") != [str(page + 1)]
                        or query.get("per_page", ["50"]) != ["50"]
                    ):
                        raise error
                for row in rows:
                    identity = row.get("id")
                    if (
                        not isinstance(identity, str)
                        or not re.fullmatch(r"[1-9][0-9]{0,18}", identity)
                        or row.get("workspace_id") != scope.workspace_id
                        or row.get("type", "article") != "article"
                        or _incomplete(row)
                        or identity in seen
                    ):
                        raise ValueError("intercom_identity_invalid")
                    seen.add(identity)
                    if doc := _article(row, scope, site, collection["url"]):
                        yield doc
                if len(seen) == total:
                    return
                page += 1

    def access(self) -> dict[str, Grant]:
        # Only public articles qualify. The application cannot attest to a visitor's identity.
        readers = tuple(
            sorted(
                f"usr:profile:{self.context.source_id}:{p.user_id}"
                for p in self.context.settings.profiles
            )
        )
        if not readers:
            return {}
        return {
            root: Grant(revision, readers) for root, revision in self._access_revisions().items()
        }
