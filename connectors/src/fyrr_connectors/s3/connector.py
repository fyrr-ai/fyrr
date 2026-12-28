"""Path-style S3 listings and conditional reads."""

import hashlib
import re
import time
from collections.abc import Iterator
from datetime import datetime
from functools import cached_property, partial
from http.cookiejar import DefaultCookiePolicy
from urllib.parse import quote, urlencode
from xml.etree.ElementTree import Element

from botocore.auth import S3SigV4Auth, SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from requests import PreparedRequest

from .. import _http
from .._delegated import FILE_SCAN_FAILURES, FileProfiles
from .._file_scan import BlockedFile, FileScan
from .._files import FORMATS, TEXT, require_documents
from .._item_scan import ItemError
from .._snapshot import File
from .._snapshot_http import client
from .._xml import parse
from .config import Role, Scope, Settings, valid_key


def _sign(signer, request: PreparedRequest) -> PreparedRequest:
    signed = AWSRequest(
        method=request.method, url=request.url, headers=request.headers, data=request.body
    )
    signer.add_auth(signed)
    request.headers.update(signed.headers.items())
    return request


def _assume(role: Role, region: str):
    caller = Credentials(role.access_key_id.reveal(), role.secret_access_key.reveal())
    form = dict(
        Action="AssumeRole",
        Version="2011-06-15",
        RoleArn=role.role_arn,
        RoleSessionName=role.session_name,
    )
    if role.external_id:
        form["ExternalId"] = role.external_id.reveal()
    invalid = ValueError("s3_credentials_invalid")
    with _http.session() as login:
        # Keep proxy and CA settings without consulting .netrc even on redirects.
        url = f"https://sts.{region}.amazonaws.com/"
        transport = login.merge_environment_settings(url, {}, None, None, None)
        login.trust_env = False
        login.auth = partial(_sign, SigV4Auth(caller, "sts", region))
        with _http.response(
            login, "POST", url, data=form, proxies=transport["proxies"], verify=transport["verify"]
        ) as response:
            if response.status_code in (400, 401, 403):
                raise ValueError("s3_credentials_refused")
            if response.status_code != 200:
                raise ValueError("http_failure")
            raw = _http.read_body(response, 64 << 10, invalid)
    try:
        root = parse(raw, "s3")
        ns = root.tag.removesuffix("AssumeRoleResponse")
        if ns not in ("", "{https://sts.amazonaws.com/doc/2011-06-15/}"):
            raise invalid
        parent = root
        for name in ("AssumeRoleResult", "Credentials"):
            [parent] = parent.findall("{*}" + name)
            if parent.tag != ns + name:
                raise invalid
        key, secret, token, expires = (
            _field(parent, ns + name)
            for name in ("AccessKeyId", "SecretAccessKey", "SessionToken", "Expiration")
        )
        if not all(re.fullmatch(r"[!-~]+", value) for value in (key, secret, token)):
            raise invalid
        if not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|\+00:00)",
            expires,
        ):
            raise invalid
        expiry = datetime.fromisoformat(expires).timestamp()
        seconds = expiry - time.time()
        if not 0 < seconds <= 12 * 3600:
            raise invalid
    except ValueError:
        raise ValueError("s3_credentials_invalid") from None
    return Credentials(key, secret, token), expiry - min(60, seconds / 10)


class _Auth:
    def __init__(self, settings: Settings):
        self.role, self.region = settings.role, settings.region
        self.renew_at = 0.0
        if not self.role:
            assert settings.access_key_id and settings.secret_access_key
            credentials = Credentials(
                settings.access_key_id.reveal(),
                settings.secret_access_key.reveal(),
                settings.session_token.reveal() if settings.session_token else None,
            )
            self.signer = S3SigV4Auth(credentials, "s3", self.region)

    def __call__(self, request: PreparedRequest) -> PreparedRequest:
        if self.role and time.time() >= self.renew_at:
            credentials, self.renew_at = _assume(self.role, self.region)
            self.signer = S3SigV4Auth(credentials, "s3", self.region)
        return _sign(self.signer, request)


_EXPIRED = {"ExpiredToken", "TokenRefreshRequired", "InvalidToken"}
_REFUSED = _EXPIRED | {
    "InvalidAccessKeyId",
    "SignatureDoesNotMatch",
    "InvalidClientTokenId",
    "ExpiredTokenException",
}


class _ForbiddenError(ValueError):
    status = 403


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, *, _retry, **kwargs):
    while True:
        with api.response("GET", path, _retry, **kwargs) as response:
            if response.status_code not in (400, 403):
                return _result(response, _retry)

            # S3 also uses 403 for objects that need to be restored from archive.
            data = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
            try:
                error = parse(data, "s3")
                [field] = error.findall("{*}Code")
                code = (
                    field.text
                    if error.tag.rsplit("}", 1)[-1] == "Error" and not len(field)
                    else None
                )
            except ValueError:
                # A gateway can deny access without an S3 XML error body.
                code = None
            auth = api.session.auth
            if code in _EXPIRED and auth.role and not _retry.refreshed:
                _retry.refreshed = True
                auth.renew_at = 0.0
                continue
            if code in _REFUSED:
                raise ValueError("s3_credentials_refused")
            if response.status_code == 400:
                raise ValueError("http_failure")
            conditional = "If-Match" in kwargs.get("headers", {})
            if code == "InvalidObjectState":
                if conditional:
                    return None, response.headers
                raise ItemError("s3_object_changed")
            if code == "AccessDenied" and conditional:
                raise ItemError("http_failure")
            raise _ForbiddenError("http_failure")


def _result(response, retries):
    if response.status_code in (409, 412, 423):
        raise ItemError("s3_object_changed")
    if response.status_code == 408:
        raise ValueError("transport_failure")
    if response.status_code == 206:
        raise ItemError("s3_partial_response")
    if response.status_code != 200:
        return _http.json_response(response, retries, ValueError, _http.MAX_RESPONSE)
    headers = response.headers
    if "Content-Range" in headers or headers.get("Content-Encoding", "identity") != "identity":
        raise ItemError("s3_partial_response")
    return _http.read_body(response, _http.MAX_RESPONSE, ItemError("response_limit")), headers


def _field(parent: Element, name: str) -> str:
    fields = parent.findall("{*}" + name.rsplit("}", 1)[-1])
    if len(fields) > 1 or (fields and (fields[0].tag != name or len(fields[0]))):
        raise ValueError("s3_page_invalid")
    return (fields[0].text or "") if fields else ""


def _objects(api, scope: Scope, listed) -> Iterator[tuple[str, str, int]]:
    params = {"list-type": "2", "prefix": scope.prefix}
    previous = ""
    seen: set[str] = set()
    while True:
        # SigV4 uses %20 for spaces, including in the prefix and opaque token.
        data, _ = _download(api, "/" + scope.bucket, params=urlencode(params, quote_via=quote))
        page = parse(data, "s3")
        if page.tag not in (
            "ListBucketResult",
            "{http://s3.amazonaws.com/doc/2006-03-01/}ListBucketResult",
        ):
            raise ValueError("s3_page_invalid")
        ns = page.tag.removesuffix("ListBucketResult")
        items = page.findall(ns + "Contents")
        more = _field(page, ns + "IsTruncated")
        token = _field(page, ns + "NextContinuationToken")
        if (
            _field(page, ns + "Name") != scope.bucket
            or _field(page, ns + "Prefix") != scope.prefix
            or _field(page, ns + "KeyCount") != str(len(items))
            or len(items) > 1000
            or _field(page, ns + "ContinuationToken") != params.get("continuation-token", "")
            or any(_field(page, ns + name) for name in ("Delimiter", "EncodingType", "StartAfter"))
            or page.findall("{*}Contents") != items
            or page.find("{*}CommonPrefixes") is not None
            or page.find("{*}Error") is not None
            or more not in ("true", "false")
            or (more == "true") != bool(token)
            or token in seen
            or len(token) > 16384
            or token != token.strip()
        ):
            raise ValueError("s3_page_invalid")
        listed(len(items))
        for item in items:
            key = _field(item, ns + "Key")
            etag = _field(item, ns + "ETag")
            size = _field(item, ns + "Size")
            if (
                not key.startswith(scope.prefix)
                or key <= previous
                or not re.fullmatch(r'"[!#-~]{1,1024}"', etag)
                or not re.fullmatch(r"[0-9]{1,20}", size)
            ):
                raise ValueError("s3_page_invalid")
            previous = key
            if key.lower().endswith(TEXT) or (
                scope.include_documents and key.lower().endswith(FORMATS)
            ):
                yield key, etag, int(size)
        if not token:
            return
        seen.add(token)
        params["continuation-token"] = token


def _read(api, path: str, etag: str, size: int) -> bytes | None:
    body, headers = _download(api, path, headers={"If-Match": etag})
    if body is None:
        return None
    if headers.get("ETag") != etag or len(body) != size:
        raise ItemError("s3_object_changed")
    return body


class S3(FileProfiles[Settings, Scope], FileScan[Settings, Scope]):
    Settings = Settings
    Scope = Scope
    _item_statuses = FileScan._item_statuses - {403}
    _scan_failures = FILE_SCAN_FAILURES | {
        "s3_doctype",
        "s3_xml_invalid",
        "s3_xml_limit",
        "s3_page_invalid",
        "s3_partial_response",
        "s3_object_changed",
    }

    def run(self, kind, cursor):
        try:
            yield from super().run(kind, cursor)
        except ValueError as error:
            # Keep rate and outage codes until personal scans have stopped the pass.
            status = getattr(error, "status", 0)
            if status == 429 or status >= 500:
                error.args = ("http_failure",)
            raise

    @cached_property
    def _auth(self):
        return _Auth(self.context.settings)

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        with self._session(
            client(self.context.settings.api_endpoint, {"Accept-Encoding": "identity"})
        ) as api:
            api.session.auth = self._auth
            api.session.cookies.set_policy(DefaultCookiePolicy(allowed_domains=()))
            for key, etag, size in _objects(api, scope, self._listed):
                path = f"/{scope.bucket}/{quote(key)}"
                uri = "s3:/" + path
                root = "s3:" + hashlib.sha256(uri.encode()).hexdigest()
                if not valid_key(key):
                    yield BlockedFile(root, "s3-object", ItemError("s3_object_invalid"))
                    continue
                yield File(
                    root,
                    "s3-object",
                    uri,
                    key.rsplit("/", 1)[-1],
                    project=scope.bucket,
                    version=etag,
                    size=size,
                    read=partial(_read, api, path, etag, size),
                )
