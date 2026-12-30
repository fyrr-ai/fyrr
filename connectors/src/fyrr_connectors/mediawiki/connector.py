"""Read the current main slot of selected pages through the MediaWiki Action API."""

from collections.abc import Iterator
from datetime import UTC, datetime
from http.cookiejar import DefaultCookiePolicy

from .. import _http
from .._delegated import PublicSnapshot
from .._http import entries
from .._snapshot import MAX_ENTRIES, Document, Grant, Snapshot
from .._snapshot_http import client
from ..config import ConfigError
from ..versions import SDK_VERSION
from .config import BotSettings, Scope, Settings

# Leave room for three full 2 MiB articles below the usual 8 MiB API result limit.
BATCH_SIZE = 3
LIST_SIZE = 500
QUERY = {
    "action": "query",
    "assert": "anon",
    "maxlag": "5",
    "format": "json",
    "formatversion": "2",
}
INCOMPLETE = {"error", "errors", "warnings", "continue", "query-continue", "partial", "truncated"}
HIDDEN = {"texthidden", "contenthidden", "suppressed"}


class _Wiki(Snapshot[Settings, Scope]):
    Scope = Scope
    _scan_error: ValueError | None = None

    def documents(self) -> Iterator[Document]:
        settings = self.context.settings
        scope = self.context.scope
        path = settings.script_path + "/api.php"
        agent = f"FyrrBot/{SDK_VERSION} ({settings.contact_email})"
        with client(settings.api_endpoint, {"User-Agent": agent}) as api:
            query = QUERY
            if isinstance(settings, BotSettings):
                _login(api, path, settings)
                query = {**QUERY, "assert": "user"}
            else:
                # Even a session cookie set by a previous batch would change the reader.
                api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            ids = scope.page_ids
            if ids is None:
                assert scope.namespaces is not None
                try:
                    ids = _allpages(api, path, scope.namespaces, query)
                except ValueError as exc:
                    if (
                        getattr(exc, "status", None) not in (401, 403, 404)
                        and str(exc) != "mediawiki_batch_invalid"
                    ):
                        self._scan_error = exc
                    raise
            readable: bool | None = None
            for start in range(0, len(ids), BATCH_SIZE):
                batch = ids[start : start + BATCH_SIZE]
                params = {
                    **query,
                    "prop": "revisions",
                    "rvslots": "main",
                    "rvprop": "timestamp|contentmodel|content",
                    "pageids": "|".join(map(str, batch)),
                }
                base = api.origin + settings.script_path
                try:
                    data = api.get(path, params=params)
                except ValueError as exc:
                    if scope.namespaces is not None and str(exc) == "request_limit":
                        self._scan_error = exc
                        raise
                    if len(batch) != 1 or (
                        getattr(exc, "status", None) not in (301, 302, 303, 307, 308, 403, 404, 410)
                        and str(exc) not in ("response_invalid", "response_limit")
                    ):
                        raise
                    docs = [_unreadable(batch[0], base)]
                else:
                    docs = _documents(data, set(batch), base, scope.namespaces)
                for doc in docs:
                    readable = readable or self._readable(doc)
                    yield doc
            if readable is False:
                raise ValueError("mediawiki_revision_invalid")


class MediaWiki(_Wiki, PublicSnapshot[Settings, Scope]):
    Settings = Settings

    def access(self) -> dict[str, Grant]:
        # Neither an incomplete listing nor a request limit proves loss of public access.
        self._scan_error = None
        grants = super().access()
        if self._scan_error:
            raise self._scan_error
        return grants


class MediaWikiBot(_Wiki):
    Settings = BotSettings

    def __init__(self, context):
        if context.permissions != "fixed":
            raise ConfigError("permissions", 'a bot password requires permissions = "fixed"')
        super().__init__(context)


def _login(api, path: str, settings: BotSettings) -> None:
    # Keep both requests on the same origin and never retry a submitted password.
    def request(method, **kwargs):
        api.count_request()
        invalid = ValueError("mediawiki_login_failed")
        try:
            with _http.response(api.session, method, api.origin + path, **kwargs) as response:
                if response.status_code != 200:
                    raise invalid
                data = _http.strict_json(_http.read_body(response, 64 << 10, invalid), invalid)
        except (OSError, ValueError):
            raise ValueError("mediawiki_login_failed") from None
        if not isinstance(data, dict) or data.keys() & INCOMPLETE:
            raise invalid
        return data

    params = {"action": "query", "meta": "tokens", "type": "login", "format": "json"}
    match request("GET", params=params):
        case {"query": {"tokens": {"logintoken": str(token)}}} if token.strip():
            pass
        case _:
            raise ValueError("mediawiki_login_failed")
    form = {"lgname": settings.username, "lgpassword": settings.password.reveal(), "lgtoken": token}
    match request("POST", params={"action": "login", "format": "json"}, data=form):
        case {"login": {"result": "Success"}}:
            return
    raise ValueError("mediawiki_login_failed")


def _allpages(api, path: str, namespaces: list[int], common: dict[str, str]) -> list[int]:
    # Finish every namespace before the first revision request or upsert.
    pages: dict[int, str] = {}
    error = ValueError("invalid_page")
    for namespace in namespaces:
        params = {
            **common,
            "list": "allpages",
            "apnamespace": str(namespace),
            "apfilterredir": "nonredirects",
            "aplimit": str(LIST_SIZE),
        }
        seen: set[str] = set()
        while True:
            data = api.get(path, params=params)
            match data:
                case {"error": {"code": "readapidenied"}}:
                    # The wiki explicitly refused access, as with HTTP 403.
                    raise ValueError("mediawiki_batch_invalid")
                case {"batchcomplete": True, "query": {"allpages": rows} as query}:
                    items = entries(rows, error)
                case _:
                    raise error
            if (
                len(items) > LIST_SIZE
                or data.keys() & (INCOMPLETE - {"continue"})
                or query.keys() & INCOMPLETE
            ):
                raise error
            for page in items:
                identity, ns, title = page.get("pageid"), page.get("ns"), page.get("title")
                if (
                    type(identity) is not int
                    or not 0 < identity < 2**63
                    or type(ns) is not int
                    or ns != namespace
                    or not isinstance(title, str)
                    or not title.strip()
                    or page.keys() & (INCOMPLETE | {"missing", "invalid", "redirect"})
                ):
                    raise error
                if identity in pages:
                    raise ValueError("invalid_snapshot")
                if len(pages) >= MAX_ENTRIES:
                    raise ValueError("document_limit")
                pages[identity] = title
            if "continue" not in data:
                break
            # Filtering redirects can leave an empty page. The token must still advance.
            more = data["continue"]
            if (
                not isinstance(more, dict)
                or more.keys() != {"continue", "apcontinue"}
                or not all(isinstance(v, str) and v.strip() for v in more.values())
                or more["apcontinue"] in seen
            ):
                raise error
            seen.add(more["apcontinue"])
            params.update(more)
    return list(pages)


def _unreadable(identity: int, base: str) -> Document:
    return Document(
        f"mediawiki:page:{identity}",
        "mediawiki-page",
        f"{base}/index.php?curid={identity}",
        "",
        "\0",
    )


def _documents(data, pending: set[int], base: str, namespaces: list[int] | None) -> list[Document]:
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
        if namespaces is not None and (
            type(page.get("ns")) is not int or page["ns"] not in namespaces
        ):
            raise error
        try:
            documents.append(_document(page, identity, base))
        except ValueError:
            documents.append(_unreadable(identity, base))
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
        updated = datetime.strptime(stamp, "%Y-%m-%dT%H:%M:%S%z").astimezone(UTC)
    except (ValueError, OverflowError):
        raise error from None
    return Document(
        root_id=f"mediawiki:page:{identity}",
        source_type="mediawiki-page",
        source_uri=f"{base}/index.php?curid={identity}",
        title=title,
        text=text,
        updated_at=updated,
    )
