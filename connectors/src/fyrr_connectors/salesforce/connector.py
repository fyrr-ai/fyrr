"""Retrieve one collection of Salesforce records without accepting query text."""

import math
import re
from collections.abc import Iterator
from contextlib import contextmanager
from functools import cached_property
from http.cookiejar import DefaultCookiePolicy

from .._delegated import DelegatedSnapshot
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import OAuthToken, client
from .config import Profile, Scope, Settings


def _value(value) -> str:
    if not isinstance(value, str | int | float) or (
        isinstance(value, float) and not math.isfinite(value)
    ):
        raise ValueError("salesforce_field_invalid")
    return str(value)


def _identity(api) -> tuple[str, str]:
    info = api.get("/services/oauth2/userinfo", params={})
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
            yield api

    def _access_revisions(self) -> dict[str, str]:
        with self._client() as api:
            self._primary = _identity(api)
        return super()._access_revisions()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        # A second token can still run as the integration user.
        if not isinstance(profile, Profile):
            raise ValueError("salesforce_profile_invalid")
        with self._client(profile) as api:
            org, user = _identity(api)
        if org != self._primary[0] or user == self._primary[1] or user != profile.user_id:
            return set()
        return super()._visible(profile, current)

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        settings = self.context.settings
        # The object-specific POST retrieves records, with one result per requested ID.
        path = f"/services/data/v64.0/composite/sobjects/{scope.object_name}"
        body = {"ids": scope.record_ids, "fields": ["Id", *scope.fields]}
        with self._client() as api:
            records = api.post_read(path, json=body)
        if not isinstance(records, list) or len(records) != len(scope.record_ids):
            raise ValueError("salesforce_collection_invalid")

        documents = []
        expected = {"Id", "attributes", *scope.fields}
        first, *rest = scope.fields
        for identity, record in zip(scope.record_ids, records, strict=True):
            if record is None:  # Salesforce returns null for unavailable records.
                continue
            if (
                not isinstance(record, dict)
                or record.keys() != expected
                or not isinstance(record["attributes"], dict)
                or record["attributes"].get("type") != scope.object_name
                or record["Id"] != identity
            ):
                raise ValueError("salesforce_record_invalid")

            title = _value(record[first]) if record[first] is not None else ""
            lines = [f"{key}: {_value(record[key])}" for key in rest if record[key] is not None]
            documents.append(
                Document(
                    root_id=f"salesforce:{scope.object_name}:{identity}",
                    source_type="salesforce-record",
                    source_uri=f"{settings.api_endpoint}/{identity}",
                    title=f"{first}: {title}" if title.strip() else identity,
                    text="\n".join(lines),
                    project=scope.object_name,
                )
            )
        # A malformed tail invalidates the batch even with a one-row writer limit.
        yield from documents
