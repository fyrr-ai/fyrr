"""Read active Dynamics 365 accounts through the Dataverse Web API."""

from collections.abc import Iterator

from .._delegated import DelegatedSnapshot
from .._http import entries
from .._item_scan import ItemError, ItemScan
from .._profiles import Principal
from .._snapshot import Document
from .._snapshot_http import client
from .config import MAX_ACCOUNTS, Profile, Scope, Settings, valid_guid


def _headers(token: str) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "OData-Version": "4.0",
        "OData-MaxVersion": "4.0",
    }


def _identity(endpoint: str, token: str) -> tuple[str, str]:
    with client(endpoint, _headers(token)) as api:
        info = api.get("/api/data/v9.2/WhoAmI", params={})
    if (
        not isinstance(info, dict)
        or info.keys() & {"error", "errors", "partial"}
        or not valid_guid(info.get("OrganizationId"))
        or not valid_guid(info.get("UserId"))
    ):
        raise ValueError("dynamics_365_identity_invalid")
    return info["OrganizationId"], info["UserId"]


class Dynamics365(DelegatedSnapshot[Settings, Scope], ItemScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def _access_revisions(self) -> dict[str, str]:
        settings = self.context.settings
        self._primary = _identity(settings.api_endpoint, settings.access_token.reveal())
        return super()._access_revisions()

    def _visible(self, profile: Principal, current: dict[str, str]) -> set[str]:
        if not isinstance(profile, Profile):
            raise ValueError("dynamics_365_profile_invalid")
        org, user = _identity(self.context.settings.api_endpoint, profile.access_token.reveal())
        # A distinct bearer token can still run as the integration account.
        if org != self._primary[0] or user == self._primary[1] or user != profile.user_id:
            return set()
        return super()._visible(profile, current)

    def _items(self) -> Iterator[Document]:
        ids = self.context.scope.account_ids
        selected = " or ".join(f"accountid eq {i}" for i in ids)
        params = {
            "$select": "accountid,name,description,statecode",
            "$filter": f"statecode eq 0 and ({selected})",
            "$count": "true",
        }
        token = self.context.settings.access_token.reveal()
        headers = _headers(token) | {"Prefer": f"odata.maxpagesize={MAX_ACCOUNTS}"}
        with client(self.context.settings.api_endpoint, headers) as api:
            data = api.get("/api/data/v9.2/accounts", params=params)

        # Even a complete selection fits in one page. Never treat a partial
        # or paged response as evidence that an account was removed.
        error = ValueError("dynamics_365_listing_invalid")
        if (
            not isinstance(data, dict)
            or data.keys() & {"@odata.nextLink", "@odata.deltaLink", "error", "errors", "partial"}
            or data.get("@Microsoft.Dynamics.CRM.totalrecordcountlimitexceeded", False) is not False
            or type(data.get("@odata.count")) is not int
        ):
            raise error
        rows = entries(data.get("value"), error)
        total = data.get("@Microsoft.Dynamics.CRM.totalrecordcount", len(rows))
        if (
            data["@odata.count"] != len(rows)
            or len(rows) > len(ids)
            or type(total) is not int
            or total != len(rows)
        ):
            raise error
        documents = []
        remaining = set(ids)
        for row in rows:
            if row.keys() & {"error", "errors", "partial"}:
                raise error
            if not valid_guid(row.get("accountid")):
                self._skipped = ValueError("dynamics_365_account_invalid")
                continue
            match row:
                case {
                    "accountid": str(identity),
                    "statecode": state,
                } if identity in remaining and type(state) is int and state == 0:
                    remaining.remove(identity)
                    name, body = row.get("name"), row.get("description")
                    if (
                        not isinstance(name, str)
                        or not name.strip()
                        or "description" not in row
                        or not isinstance(body, str | None)
                    ):
                        self._failure = ItemError("dynamics_365_account_invalid")
                        name, body = "", "\0"
                    documents.append(
                        Document(
                            f"dynamics-365:account:{identity}",
                            "dynamics-365-account",
                            f"{api.origin}/main.aspx?etn=account&pagetype=entityrecord"
                            f"&id=%7B{identity}%7D",
                            name,
                            body or "",
                            status="active",
                        )
                    )
                case _:
                    raise ValueError("dynamics_365_account_invalid")
        yield from documents
