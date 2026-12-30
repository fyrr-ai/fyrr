"""Read Salesforce records by ID or by object query."""

import json
import math
import re
from collections.abc import Iterator
from contextlib import contextmanager
from functools import cached_property
from http.cookiejar import DefaultCookiePolicy

from .. import _http
from .._delegated import FILE_SCAN_FAILURES, DelegatedSnapshot
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import OAuthToken, client
from .config import RECORD_ID, Object, Profile, Scope, Settings

QUERY = "/services/data/v64.0/query"
_FORBIDDEN = object()


def _error_codes(response) -> list[object]:
    body = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
    try:
        errors = json.loads(body)
    except (ValueError, RecursionError):
        # UserInfo can return plain text (Bad_OAuth_Token) with HTTP 403.
        return []
    if not isinstance(errors, list):
        return []
    return [e.get("errorCode") if isinstance(e, dict) else None for e in errors]


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _request(api, method, path, *, _retry, first_page=False, personal_object=False, **kwargs):
    with api.response(method, path, _retry, **kwargs) as response:
        status = response.status_code
        if status == 403:
            if "REQUEST_LIMIT_EXCEEDED" in _error_codes(response):
                raise ValueError("salesforce_daily_rate_limited")
            if first_page or personal_object:
                return _FORBIDDEN
            raise _http.ApiError("http_failure", status=403)
        # Only a personal collection or initial query can prove a denial.
        # A failed continuation must invalidate the entire access pass.
        if personal_object:
            if status == 401:
                raise _http.ApiError("http_failure", status=401)
            if status == 404:
                return _FORBIDDEN
            if status == 400:
                codes = _error_codes(response)
                if codes and all(code in ("INVALID_FIELD", "INVALID_TYPE") for code in codes):
                    return _FORBIDDEN
        return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)


def _value(value) -> str:
    if not isinstance(value, str | int | float) or (
        isinstance(value, float) and not math.isfinite(value)
    ):
        raise ValueError("salesforce_field_invalid")
    return str(value)


def _identity(api) -> tuple[str, str]:
    info = _request(api, "GET", "/services/oauth2/userinfo")
    if isinstance(info, dict) and info.get("active") is False:
        raise _http.ApiError("salesforce_identity_invalid", status=401)
    if (
        not isinstance(info, dict)
        or info.get("active") is not True
        or info.keys() & {"error", "errors", "partial"}
        or not isinstance(org := info.get("organization_id"), str)
        or not re.fullmatch(r"00D[A-Za-z0-9]{15}", org)
        or not isinstance(user := info.get("user_id"), str)
        or not re.fullmatch(r"005[A-Za-z0-9]{15}", user)
    ):
        raise ValueError("salesforce_identity_invalid")
    return org, user


class Salesforce(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _requests = 0
    _personal = False
    _scan_failures = FILE_SCAN_FAILURES | {
        "http_failure",
        "response_invalid",
        "salesforce_daily_rate_limited",
        "salesforce_record_invalid",
        "salesforce_field_invalid",
        "salesforce_collection_invalid",
        "salesforce_identity_invalid",
    }

    @cached_property
    def _token(self):
        settings = self.context.settings
        if app := settings.app:
            return OAuthToken(
                "salesforce",
                f"{settings.api_endpoint}/services/oauth2/token",
                grant_type="client_credentials",
                client_id=app.client_id,
                client_secret=app.client_secret,
            )
        return None

    @contextmanager
    def _client(self, profile: Profile | None = None):
        settings = self.context.settings
        pasted = profile.access_token if profile else settings.access_token
        headers = {"Authorization": f"Bearer {pasted.reveal()}"} if pasted else {}
        with client(settings.api_endpoint, headers, token=None if pasted else self._token) as api:
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            api.pages = self._requests
            try:
                yield api
            finally:
                self._requests = api.pages

    def _access_revisions(self) -> dict[str, str]:
        with self._client() as api:
            self._primary = _identity(api)
        return super()._access_revisions()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        # A second token can still run as the integration user.
        if not isinstance(profile, Profile):
            raise ValueError("salesforce_profile_invalid")
        try:
            with self._client(profile) as api:
                org, user = _identity(api)
        except (ValueError, _http.ApiError) as error:
            if getattr(error, "status", None) in (401, 403, 404):
                return set()
            raise
        if org != self._primary[0] or user == self._primary[1] or user != profile.user_id:
            return set()
        reader = self._delegate(profile)
        reader._personal = True
        # Charge personal queries and retries to the same run as the primary walk.
        reader._requests = self._requests
        try:
            return {
                doc.root_id
                for doc in reader._scan(set())
                if doc.root_id in current
                and reader._document_change(doc).source_revision == current[doc.root_id]
            }
        except _http.ApiError as error:
            if error.status == 401:
                return set()
            raise
        finally:
            self._requests = reader._requests

    def _unread_reason(self, root: str) -> str | None:
        return (
            self._unread_parts.get(root.split(":", 2)[1])
            if root.startswith("salesforce:")
            else None
        )

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        with self._client() as api:
            if scope.objects:
                for obj in scope.objects:
                    yield from self._query(api, obj)
                return
            assert scope.object_name and scope.fields and scope.record_ids
            path = f"/services/data/v64.0/composite/sobjects/{scope.object_name}"
            body = {"ids": scope.record_ids, "fields": ["Id", *scope.fields]}
            records = _request(api, "POST", path, personal_object=self._personal, json=body)
            if records is _FORBIDDEN:
                return
        if not isinstance(records, list) or len(records) != len(scope.record_ids):
            raise ValueError("salesforce_collection_invalid")
        # Validate the whole collection before handing over even one row.
        documents = []
        for identity, record in zip(scope.record_ids, records, strict=True):
            if record is None:
                continue
            if not isinstance(record, dict) or record.get("Id") != identity:
                raise ValueError("salesforce_record_invalid")
            documents.append(self._document(scope.object_name, scope.fields, record))
        yield from documents

    def _query(self, api, obj: Object) -> Iterator[Document]:
        query = f"SELECT Id, {', '.join(obj.fields)} FROM {obj.object_name}"
        if obj.where:
            query += " WHERE " + obj.where
        page = _request(
            api, "GET", QUERY, first_page=True, personal_object=self._personal, params={"q": query}
        )
        if page is _FORBIDDEN:
            self._unread_parts[obj.object_name] = "forbidden"
            return
        seen: set[str] = set()
        count = 0
        total = None
        while True:
            if not isinstance(page, dict) or page.keys() - {
                "records",
                "totalSize",
                "done",
                "nextRecordsUrl",
            }:
                raise ValueError("invalid_page")
            records = _http.entries(page.get("records"), ValueError("invalid_page"))
            count += len(records)
            if total is None:
                total = page.get("totalSize")
            if (
                type(page.get("totalSize")) is not int
                or page["totalSize"] != total
                or count > total
                or len(records) > 2000
                or (not records and total)
                or page.get("done") is not (count == total)
                or ("nextRecordsUrl" in page) != (count < total)
            ):
                raise ValueError("invalid_page")
            for record in records:
                yield self._document(obj.object_name, obj.fields, record)
            if page["done"]:
                return
            url = page["nextRecordsUrl"]
            # Strip only the exact configured origin. Accept plain path segments,
            # never another authority, escapes, dot segments or a query string.
            path = url.removeprefix(api.origin) if isinstance(url, str) else ""
            if (
                not path.startswith("/services/data/")
                or not re.fullmatch(r"/[A-Za-z0-9_./-]+", path)
                or any(part in (".", "..", "") for part in path.split("/")[1:])
                or path in seen
            ):
                raise ValueError("invalid_page")
            seen.add(path)
            page = _request(api, "GET", path)

    def _document(self, name: str, fields: list[str], record: dict) -> Document:
        if (
            record.keys() != {"Id", "attributes", *fields}
            or not isinstance(record["attributes"], dict)
            or record["attributes"].get("type") != name
            or not isinstance(identity := record["Id"], str)
            or not re.fullmatch(RECORD_ID, identity)
        ):
            raise ValueError("salesforce_record_invalid")
        first, *rest = fields
        title = _value(record[first]) if record[first] is not None else ""
        lines = [f"{key}: {_value(record[key])}" for key in rest if record[key] is not None]
        return Document(
            root_id=f"salesforce:{name}:{identity}",
            source_type="salesforce-record",
            source_uri=f"{self.context.settings.api_endpoint}/{identity}",
            title=f"{first}: {title}" if title.strip() else identity,
            text="\n".join(lines),
            project=name,
        )
