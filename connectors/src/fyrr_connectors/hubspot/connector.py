"""Project HubSpot CRM records onto the selected properties."""

import re
from collections.abc import Iterator

from .. import _http
from .._delegated import DelegatedSnapshot
from .._http import entries
from .._snapshot import Document, Grant
from .._snapshot_http import client
from .config import POSITIVE_ID, Object, Scope, Settings

_TYPE_IDS = {"deals": "0-3", "companies": "0-2", "tickets": "0-5", "contacts": "0-1"}


def _has_errors(data) -> bool:
    count = data.get("numErrors", 0)
    return (
        "error" in data
        or "partial" in data
        or data.get("errors", []) != []
        or type(count) is not int
        or count != 0
        or data.get("warnings", []) != []
    )


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _batch(api, scope: Scope, *, _retry):
    assert scope.record_ids is not None
    path = f"/crm/objects/2026-03/{scope.object_type}/batch/read"
    payload = {
        "inputs": [{"id": key} for key in scope.record_ids],
        "properties": scope.properties,
        "propertiesWithHistory": [],
    }
    with api.response("POST", path, _retry, json=payload) as response:
        if response.status_code != 207:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        # Only batch/read can name missing records in a multi-status response.
        body = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
        data = _http.decode_json(body, ValueError("response_invalid"))
        if not isinstance(data, dict) or not data.get("errors"):
            raise ValueError("hubspot_batch_invalid")
        return data


def _record(record, scope: Scope | Object) -> Document:
    assert scope.object_type and scope.properties
    identity, properties = record.get("id"), record.get("properties")
    if (
        record.get("archived") is not False
        or record.get("archivedAt") is not None
        or "status" in record
        or not isinstance(properties, dict)
    ):
        raise ValueError("hubspot_record_invalid")

    # HubSpot can return system properties even when not requested. An undefined
    # property is absent, whereas an unset property is present with value null.
    for name in scope.properties:
        if name not in properties or not isinstance(properties[name], str | None):
            raise ValueError("hubspot_property_invalid")
    first, *rest = scope.properties
    title = properties[first] or ""
    lines = [f"{name}: {properties[name]}" for name in rest if properties[name]]

    kind = scope.object_type
    type_id = _TYPE_IDS[kind]
    url = record.get("url")
    if not isinstance(url, str) or not re.fullmatch(
        rf"https://app(?:-[a-z]+[0-9]+)?\.hubspot\.com/contacts/[0-9]+/record/{type_id}/{identity}",
        url,
    ):
        url = f"https://api.hubapi.com/crm/objects/2026-03/{kind}/{identity}"
    return Document(
        root_id=f"hubspot:{kind}:{identity}",
        source_type="hubspot-record",
        source_uri=url,
        title=f"{first}: {title}" if title.strip() else identity,
        text="\n".join(lines),
        project=kind,
    )


def _document(key: str, record: dict, scope: Scope | Object) -> Document:
    try:
        return _record(record, scope)
    except ValueError:
        kind = scope.object_type
        return Document(
            f"hubspot:{kind}:{key}",
            "hubspot-record",
            f"https://api.hubapi.com/crm/objects/2026-03/{kind}/{key}",
            "",
            "\0",
        )


def _after(paging, cursors: set[str], error: ValueError) -> str:
    nxt = paging.get("next") if isinstance(paging, dict) else None
    after = nxt.get("after") if isinstance(nxt, dict) else None
    if not isinstance(after, str) or not after.strip() or len(after) > 4096 or after in cursors:
        raise error
    cursors.add(after)
    return after


def _rolling_window(_headers) -> int:
    # HubSpot can omit Retry-After when the app exceeds its ten-second limit.
    return 10


def _viewers(api, kind: str, ids: list[str], rate_limit_wait) -> Iterator[tuple[str, list[str]]]:
    params = {
        "objectTypeId": _TYPE_IDS[kind],
        "action": "VIEW",
        "inputs": [{"id": key} for key in ids],
        "limit": 1000,
    }
    error = ValueError("hubspot_permissions_invalid")
    cursors: set[str] = set()
    last = 0
    while True:
        page = api.post_read(
            "/resource-permissions/2027-03-beta/permitted-users/search",
            json=params,
            rate_limit_wait=rate_limit_wait,
        )
        if not isinstance(page, dict) or _has_errors(page):
            raise error
        users = entries(page.get("results"), error)
        if len(users) > 1000 or (not users and ("paging" in page or cursors)):
            raise error
        for row in users:
            user = row.get("userId")
            objects = entries(row.get("objectIds"), error, str)
            if (
                not isinstance(user, str)
                or not POSITIVE_ID.fullmatch(user)
                or int(user) <= last
                or not objects
                or len(objects) != len(set(objects))
                or not set(objects).issubset(ids)
                or _has_errors(row)
            ):
                raise error
            last = int(user)
            yield user, objects
        if "paging" not in page:
            return
        params["after"] = _after(page["paging"], cursors, error)


class HubSpot(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _unread_reason(self, root: str) -> str | None:
        return (
            self._unread_parts.get(root.split(":", 2)[1]) if root.startswith("hubspot:") else None
        )

    def _list(self, api, obj: Object) -> Iterator[Document]:
        kind = obj.object_type
        params = {"limit": 100, "properties": ",".join(obj.properties)}
        cursors: set[str] = set()
        while True:
            try:
                page = api.get(
                    f"/crm/v3/objects/{kind}", params=params, rate_limit_wait=_rolling_window
                )
            except ValueError as error:
                # A refusal after any successful page invalidates the entire walk.
                if cursors or getattr(error, "status", None) != 403:
                    raise
                self._unread_parts[kind] = "forbidden"
                return
            if not isinstance(page, dict) or _has_errors(page) or "status" in page:
                raise ValueError("invalid_page")
            rows = entries(page.get("results"), ValueError("invalid_page"))
            if len(rows) > 100 or (not rows and ("paging" in page or cursors)):
                raise ValueError("invalid_page")
            for row in rows:
                key, props = row.get("id"), row.get("properties")
                if (
                    not isinstance(key, str)
                    or not POSITIVE_ID.fullmatch(key)
                    or _has_errors(row)
                    or (isinstance(props, dict) and props.get("hs_object_id", key) != key)
                ):
                    raise ValueError("hubspot_record_invalid")
                yield _document(key, row, obj)
            if "paging" not in page:
                return
            params["after"] = _after(page["paging"], cursors, ValueError("invalid_page"))

    def documents(self) -> Iterator[Document]:
        listed = readable = False
        for doc in self._records():
            listed = True
            readable = readable or self._readable(doc)
            yield doc
        # A permissions pass has the published revisions and must revoke even the last grant.
        if listed and not readable and not hasattr(self, "_known"):
            raise ValueError("hubspot_record_invalid")

    def _records(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        with client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.access_token.reveal()}"}
        ) as api:
            if scope.objects:
                for obj in scope.objects:
                    yield from self._list(api, obj)
                return
            assert scope.record_ids
            data = _batch(api, scope)
        error = ValueError("hubspot_batch_invalid")
        if not isinstance(data, dict) or data.get("status") != "COMPLETE" or "paging" in data:
            raise error
        errors = entries(data.pop("errors", []), error)
        count = data.pop("numErrors", len(errors))
        if _has_errors(data) or type(count) is not int or count != len(errors):
            raise error
        # Every selected ID must occur exactly once, in results or in a named failure.
        records: dict[str, dict | None] = {}
        for failure in errors:
            context = failure.get("context")
            if failure.get("category") != "OBJECT_NOT_FOUND" or not isinstance(context, dict):
                raise error
            ids = entries(context.get("ids"), error, str)
            if not ids or len(ids) != len(set(ids)) or records.keys() & set(ids):
                raise error
            records.update(dict.fromkeys(ids))
        for record in entries(data.get("results"), error):
            key, props = record.get("id"), record.get("properties")
            if (
                key not in scope.record_ids
                or _has_errors(record)
                or (isinstance(props, dict) and props.get("hs_object_id", key) != key)
            ):
                raise ValueError("hubspot_record_invalid")
            if key in records:
                raise error
            records[key] = record
        if records.keys() != set(scope.record_ids):
            raise error
        for key in scope.record_ids:
            yield _document(key, records[key] or {}, scope)

    def access(self) -> dict[str, Grant]:
        # A matching payload alone can reflect an app's access to the entire account.
        matched = super().access()
        if not matched:
            return {}
        settings, scope = self.context.settings, self.context.scope
        by_type: dict[str, list[str]] = {}
        if scope.objects:
            for root in sorted(matched):
                _, kind, key = root.split(":")
                by_type.setdefault(kind, []).append(key)
        else:
            assert scope.object_type and scope.record_ids
            by_type[scope.object_type] = scope.record_ids
        allowed: dict[str, list[str]] = {}
        wait = _rolling_window if scope.objects else None
        with client(
            settings.api_endpoint, {"Authorization": f"Bearer {settings.access_token.reveal()}"}
        ) as api:
            for kind, keys in by_type.items():
                try:
                    for start in range(0, len(keys), 20):
                        ids = keys[start : start + 20]
                        for user, objects in _viewers(api, kind, ids, wait):
                            reader = f"usr:profile:{self.context.source_id}:{user}"
                            for key in objects:
                                root = f"hubspot:{kind}:{key}"
                                if root in matched and reader in matched[root].readers:
                                    allowed.setdefault(root, []).append(reader)
                except ValueError as error:
                    if not scope.objects:
                        return {}
                    if getattr(error, "status", None) != 403:
                        raise
                    # Both passes must discard even earlier grants for this type.
                    self._unread_parts[kind] = "forbidden"
        return {
            root: Grant(matched[root].revision, tuple(sorted(readers)))
            for root, readers in allowed.items()
        }
