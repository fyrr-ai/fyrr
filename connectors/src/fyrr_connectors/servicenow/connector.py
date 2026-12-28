"""Published ServiceNow articles or selected incidents and customer comments."""

import re
from collections.abc import Callable, Iterator
from dataclasses import replace
from datetime import UTC, date, datetime
from functools import cached_property
from http.cookiejar import DefaultCookiePolicy
from typing import Self

from .._delegated import DelegatedSnapshot
from .._html import text
from .._http import MAX_ENTRIES, entries
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import OAuthToken, client
from .config import SYS_ID, Scope, Settings

_LIMIT = 100
_FIELDS = "sys_id,kb_knowledge_base,active,workflow_state,valid_to,short_description,text"


def _article(row, origin: str, base: str, today: date) -> Document:
    # ServiceNow can ignore an invalid clause of an encoded query.
    try:
        expiry = date.fromisoformat(row.get("valid_to"))
    except (TypeError, ValueError):
        raise ValueError("servicenow_visibility_invalid") from None
    if (
        row.get("kb_knowledge_base") != base
        or row.get("active") != "true"
        or row.get("workflow_state") != "published"
        or row["valid_to"] != expiry.isoformat()
        or expiry < today
    ):
        raise ValueError("servicenow_visibility_invalid")

    identity, title, body = row["sys_id"], row.get("short_description"), row.get("text")
    if not isinstance(title, str) or not title.strip() or not isinstance(body, str):
        title, body = "", "\0"
    return Document(
        f"servicenow:{identity}",
        "servicenow-article",
        f"{origin}/kb_view.do?sys_kb_id={identity}",
        title,
        text(body),
        project=base,
        status="published",
    )


def _rows(client, table: str, query: str, fields: str) -> Iterator[dict]:
    params = {
        "sysparm_fields": fields,
        "sysparm_exclude_reference_link": "true",
        "sysparm_suppress_pagination_header": "true",
        "sysparm_limit": _LIMIT,
    }
    read = total = 0
    previous = ""
    while True:
        # A new row can land anywhere in this order. An offset would then repeat or skip one.
        after = f"^sys_id>{previous}" if previous else ""
        params["sysparm_query"] = f"{query}{after}^ORDERBYsys_id"
        data, headers = client.get_with_headers(f"/api/now/table/{table}", params=params)
        error = ValueError("servicenow_pagination_invalid")
        count = headers.get("X-Total-Count", "")
        if (
            not isinstance(data, dict)
            or data.keys() != {"result"}
            or not re.fullmatch(r"[0-9]{1,6}", count)
        ):
            raise error
        rows = entries(data.get("result"), error)
        left = int(count)
        # The limit applies before ACL checks. A short page cannot prove absence.
        if read + left < total or len(rows) != min(_LIMIT, left) or "Link" in headers:
            raise error
        if read + left > MAX_ENTRIES:
            raise ValueError("document_limit")
        total = read + left
        for row in rows:
            if row.keys() & {"error", "errors", "partial", "warnings"}:
                raise error
            identity = row.get("sys_id")
            if not isinstance(identity, str) or not SYS_ID.fullmatch(identity):
                raise ValueError(
                    f"servicenow_{'article' if table == 'kb_knowledge' else table}_invalid"
                )
            if identity <= previous:
                raise error
            previous = identity
            yield row
        read += len(rows)
        if read == total:
            return


def _incidents(client, ids: list[str], readable: Callable[[Document], bool]) -> Iterator[Document]:
    fields = "sys_id,number,short_description,description,state,comments"
    for row in _rows(client, "incident", "sys_idIN" + ",".join(ids), fields):
        identity = row["sys_id"]
        if identity not in ids:
            raise ValueError("servicenow_incident_invalid")
        link = f"{client.origin}/incident.do?sys_id={identity}"
        match row:
            case {
                "number": str(number),
                "short_description": str(title),
                "description": str(body),
                "state": str(state),
                # Direct journal access alone does not establish field access.
                "comments": str(),
            } if number.strip() and title.strip() and state.strip():
                incident = Document(
                    f"servicenow:incident:{identity}",
                    "servicenow-incident",
                    link,
                    f"{number} {title}",
                    body,
                    project=identity,
                    status=state,
                )
                if not readable(incident):
                    number = ""
                    incident = replace(incident, text="\0")
                yield incident
            case _:
                number = ""
                yield Document(
                    f"servicenow:incident:{identity}", "servicenow-incident", link, "", "\0"
                )
        query = f"element_id={identity}^name=incident^element=comments"
        # Keep child IDs in the listing without fetching text for an unreadable incident.
        journal = "sys_id,name,element_id,element" + (",value" if number else "")
        for entry in _rows(client, "sys_journal_field", query, journal):
            # Reject ignored query clauses before indexing any internal work note.
            match entry:
                case {
                    "name": "incident",
                    "element_id": str(parent),
                    "element": "comments",
                } if parent == identity:
                    value = entry.get("value")
                    if not number or not isinstance(value, str) or not value.strip():
                        value = "\0"
                    yield Document(
                        f"servicenow:comment:{entry['sys_id']}",
                        "servicenow-comment",
                        link,
                        f"{number} comment",
                        value,
                        project=identity,
                    )
                case _:
                    raise ValueError("servicenow_comment_invalid")


def _verify_article(api, identity: str, article: Document) -> None:
    # Table ACLs alone cannot prove knowledge user criteria.
    data = api.get(f"/api/sn_km_api/knowledge/articles/{identity}", params={})
    result = data.get("result") if isinstance(data, dict) else None
    if (
        not isinstance(result, dict)
        or len(data) != 1
        or result.keys() & {"error", "errors", "partial", "warnings"}
        or result.get("sys_id") != identity
        or result.get("short_description") != article.title
        or not isinstance(result.get("content"), str)
        or text(result["content"]) != article.text
    ):
        raise ValueError("servicenow_knowledge_invalid")


class ServiceNow(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    _reader_id: str | None = None

    def _delegate(self, profile: Principal) -> Self:
        delegate = super()._delegate(profile)
        delegate._reader_id = profile.user_id
        return delegate

    def documents(self) -> Iterator[Document]:
        readable: bool | None = None
        for doc in self._selection():
            readable = readable or self._readable(doc)
            # Keep rejected bodies out of the pending batch even when the Arrow row fits.
            yield doc if readable else replace(doc, text="\0")
        # A permissions pass must still revoke every unproved revision.
        if readable is False and not hasattr(self, "_known"):
            if self.context.scope.incident_ids is not None:
                raise ValueError("servicenow_incident_invalid")
            raise ValueError("servicenow_article_invalid")

    @cached_property
    def _token(self):
        settings = self.context.settings
        if app := settings.app:
            return OAuthToken(
                "servicenow",
                f"{settings.api_endpoint}/oauth_token.do",
                grant_type="client_credentials",
                client_id=app.client_id,
                client_secret=app.client_secret,
            )
        return None

    def _selection(self) -> Iterator[Document]:
        scope, settings = self.context.scope, self.context.settings
        headers = {"Accept": "application/json"}
        if settings.access_token:
            headers["Authorization"] = f"Bearer {settings.access_token.reveal()}"
        with client(settings.api_endpoint, headers, token=self._token) as api:
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            if self.context.permissions == "sync" and (self._reader_id or settings.profiles):
                # Distinct tokens can belong to the same integration account.
                query = "sys_id=javascript:gs.getUserID()^active=true"
                users = list(_rows(api, "sys_user", query, "sys_id,active"))
                if len(users) != 1 or users[0].get("active") != "true":
                    raise ValueError("servicenow_identity_invalid")
                user = users[0]["sys_id"]
                if (self._reader_id and user != self._reader_id) or any(
                    user == profile.user_id for profile in settings.profiles
                ):
                    raise ValueError("servicenow_identity_invalid")
            if scope.incident_ids is not None:
                yield from _incidents(api, scope.incident_ids, self._readable)
                return
            base = scope.knowledge_base_id
            assert base is not None
            today = datetime.now(UTC).date()
            query = (
                f"kb_knowledge_base={base}^active=true^workflow_state=published^valid_to>={today}"
            )
            for row in _rows(api, "kb_knowledge", query, _FIELDS):
                article = _article(row, api.origin, base, today)
                if self._reader_id and "\0" not in article.text:
                    try:
                        _verify_article(api, row["sys_id"], article)
                    except ValueError as exc:
                        status, code = getattr(exc, "status", None), str(exc)
                        if status not in (301, 302, 303, 307, 308, 403, 404, 410) and code not in (
                            "response_invalid",
                            "response_limit",
                            "servicenow_knowledge_invalid",
                        ):
                            raise
                        article = replace(article, text="\0")
                yield article
