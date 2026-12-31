"""Microsoft Graph credentials and collection paging for delegated and fixed readers."""

import re
from collections.abc import Iterator
from time import monotonic
from urllib.parse import unquote, urlsplit

from .config import ORIGIN, ConfigModel, Secret, secret, setting

_ODATA_KEY = re.compile(r"^([A-Za-z][A-Za-z0-9]*)\('((?:[^']|'')+)'\)$")


def _segments(raw: str) -> tuple[str, ...]:
    parts: list[str] = []
    for segment in raw.split("/"):
        decoded = unquote(segment, errors="strict")
        if match := _ODATA_KEY.fullmatch(decoded):
            parts.append(match.group(1))
            parts.append(match.group(2).replace("''", "'"))
        else:
            parts.append(decoded)
    return tuple(parts)


class Settings(ConfigModel):
    access_token: Secret | None = secret(description="Microsoft Graph OAuth access token")
    api_endpoint: str = setting(
        description="Trusted Microsoft Graph origin without the version path",
        default="https://graph.microsoft.com",
        pattern=ORIGIN,
    )

    def headers(self) -> dict[str, str]:
        if self.access_token is None:
            return {}
        return {"Authorization": f"Bearer {self.access_token.reveal()}"}


GUID = r"^[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$"


class App(ConfigModel):
    tenant_id: str = setting(description="Microsoft Entra tenant ID", pattern=GUID)
    client_id: str = setting(description="Application (client) ID", pattern=GUID)
    client_secret: Secret = secret(description="Microsoft Entra client secret")


class AppToken:
    def __init__(self, app: App):
        self.app = app
        self._token = ""
        self._renew_at = 0.0

    def __call__(self, refresh: bool) -> str:
        from . import _http

        now = monotonic()
        if not refresh and self._token and now < self._renew_at:
            return self._token
        if budget := _http.source_check_budget():
            # The Graph request has its own reservation. Count the login too
            # and report a rejected bearer without retrying either request.
            if refresh:
                raise _http.ApiError("http_failure", status=401)
            budget.consume()
        self._token = ""
        url = f"https://login.microsoftonline.com/{self.app.tenant_id}/oauth2/v2.0/token"
        form = {
            "grant_type": "client_credentials",
            "scope": "https://graph.microsoft.com/.default",
            "client_id": self.app.client_id,
            "client_secret": self.app.client_secret.reveal(),
        }
        # Keep Graph headers, cookies and .netrc credentials out of the token exchange.
        with _http.session() as login:
            login.auth = lambda request: request
            with _http.response(login, "POST", url, data=form) as response:
                if response.status_code != 200:
                    status = 401 if response.status_code == 400 else response.status_code
                    raise _http.ApiError("graph_token_refused", status=status)
                invalid = ValueError("graph_token_invalid")
                raw = _http.read_body(response, 64 << 10, invalid)
        token, seconds = _http.bearer_token(raw, invalid)
        self._token = token
        self._renew_at = now + seconds - min(60, seconds / 10)
        return token


def pages(
    client,
    path: str,
    *,
    params=None,
    first: dict | None = None,
    get_page=None,
    entry_limit_error: ValueError | None = None,
) -> Iterator[dict]:
    from ._http import MAX_ENTRIES, entries, source_check_budget

    origin = urlsplit(client.origin)
    seen: set[str] = set()
    previous: list[dict] = []
    count = retained = expected = 0
    delta = path.startswith("/v1.0/drives/") and path.endswith("/root/delta")
    target = path
    while True:
        data = first if first is not None else (get_page or client.get)(target, params=params)
        first = None
        if not isinstance(data, dict) or data.keys() & {"error", "partial", "truncated"}:
            raise ValueError("graph_response_invalid")
        # A full delta walk ends only when Graph issues a new checkpoint.
        # Never follow it or carry it into the next walk.
        if delta and "@odata.nextLink" not in data:
            if not isinstance(data.get("@odata.deltaLink"), str) or not data["@odata.deltaLink"]:
                raise ValueError("graph_response_invalid")
        elif "@odata.deltaLink" in data:
            raise ValueError("graph_response_invalid")
        items = entries(data.get("value"), ValueError("graph_response_invalid"))
        count += len(items)
        # Teams can report the size of one page or the whole collection.
        reported = data.get("@odata.count")
        if reported is not None and (path.startswith("/v1.0/teams/") or source_check_budget()):
            if type(reported) is not int or reported < len(items):
                raise ValueError("graph_response_invalid")
            expected = max(expected, reported)
        if count > MAX_ENTRIES:
            raise entry_limit_error or ValueError("graph_response_invalid")
        # Graph pages some collections, such as mail, by the number of items to skip. New ones
        # at the front move the end of a page to the start of the next. A whole page that
        # comes again is no such shift.
        moved = next((n for n in range(1, len(previous)) if previous[-n:] == items[:n]), 0)
        previous, items = items or previous, items[moved:]
        retained += len(items)
        if "@odata.nextLink" not in data:
            if retained < expected:
                raise ValueError("graph_response_invalid")
            yield from items
            return
        link = data["@odata.nextLink"]
        if (
            not isinstance(link, str)
            or not 1 <= len(link) <= 16384
            or "#" in link
            or any(c.isspace() or ord(c) < 32 for c in link)
        ):
            raise ValueError("graph_next_link_invalid")
        following = urlsplit(link)
        if following.scheme != origin.scheme or following.netloc != origin.netloc:
            raise ValueError("graph_next_link_invalid")
        # Rebuild the target from the requested collection, allowing only
        # Graph's documented alternate paths for sites and drive delta.
        collection = path
        if (
            path == "/v1.0/sites/getAllSites"
            and following.path == "/v1.0/sites/oneDrive.getAllSites"
        ):
            collection = following.path
        parent, _, function = following.path.rpartition("/")
        if delta and function.startswith("delta("):
            drive = path.removesuffix("/root/delta")
            base = drive + "/root" if parent.endswith("/root") else drive
            token = re.fullmatch(r"delta\(token=('?)([A-Za-z0-9_~.=%+-]+)\1\)", function)
            if (
                not token
                or ".." in unquote(token[2]).replace("\\", "/").split("/")
                or _segments(parent) != _segments(base)
            ):
                raise ValueError("graph_next_link_invalid")
            collection = base + "/" + function
        elif not following.query or _segments(following.path) != _segments(collection):
            raise ValueError("graph_next_link_invalid")
        target = collection + ("?" + following.query if following.query else "")
        if target in seen:
            raise ValueError("graph_next_link_invalid")
        seen.add(target)
        params = None
        yield from items
