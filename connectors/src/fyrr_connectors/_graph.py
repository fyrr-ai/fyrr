"""Microsoft Graph credentials and collection paging for delegated and fixed readers."""

import re
from collections.abc import Iterator
from urllib.parse import unquote, urlsplit

from .config import ConfigModel, Secret, secret, setting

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
    access_token: Secret = secret(description="Microsoft Graph OAuth access token")
    api_endpoint: str = setting(
        description="Trusted Microsoft Graph origin without the version path",
        default="https://graph.microsoft.com",
        pattern=r"^https?://[^/?#@\s]+$",
    )

    def headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self.access_token.reveal()}"}


def pages(client, path: str, *, params=None) -> Iterator[dict]:
    from ._http import MAX_ENTRIES, entries

    origin = urlsplit(client.origin)
    seen: set[str] = set()
    count = 0
    target = path
    while True:
        data = client.get(target, params=params)
        if not isinstance(data, dict) or data.keys() & {
            "error",
            "partial",
            "truncated",
            "@odata.deltaLink",
        }:
            raise ValueError("graph_response_invalid")
        items = entries(data.get("value"), ValueError("graph_response_invalid"))
        count += len(items)
        if count > MAX_ENTRIES:
            raise ValueError("graph_response_invalid")
        if "@odata.nextLink" not in data:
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
        if (
            following.scheme != origin.scheme
            or following.netloc != origin.netloc
            or _segments(following.path) != _segments(path)
            or not following.query
            or following.query in seen
        ):
            raise ValueError("graph_next_link_invalid")
        # Keep Graph's opaque query intact, pinned to the original collection.
        seen.add(following.query)
        target, params = path + "?" + following.query, None
        yield from items
