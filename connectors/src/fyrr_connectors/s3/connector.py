"""Path-style S3 listings and conditional reads."""

import hashlib
import re
from collections.abc import Iterator
from functools import partial
from urllib.parse import quote, urlencode
from xml.etree.ElementTree import Element

from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from requests import PreparedRequest

from .. import _http
from .._delegated import FILE_SCAN_FAILURES, FileProfiles
from .._file_scan import BlockedFile, FileScan
from .._files import FORMATS, require_documents
from .._item_scan import ItemError
from .._snapshot import File
from .._snapshot_http import client
from .._xml import parse
from .config import Scope, Settings, valid_key


def _auth(settings: Settings):
    credentials = Credentials(
        settings.access_key_id.reveal(),
        settings.secret_access_key.reveal(),
        settings.session_token.reveal() if settings.session_token else None,
    )
    signer = S3SigV4Auth(credentials, "s3", settings.region)

    def sign(request: PreparedRequest) -> PreparedRequest:
        signed = AWSRequest(method=request.method, url=request.url, headers=request.headers)
        signer.add_auth(signed)
        request.headers.update(signed.headers.items())
        return request

    return sign


class _ForbiddenError(ValueError):
    status = 403


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, *, _retry, **kwargs):
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with api.session.get(
        api.origin + path, timeout=(10, 30), stream=True, allow_redirects=False, **kwargs
    ) as response:
        if response.status_code == 403:
            # S3 also uses 403 for objects that need to be restored from archive.
            data = _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit"))
            try:
                code = parse(data, "s3").findtext("{*}Code")
            except ValueError:
                # A gateway can deny access without an S3 XML error body.
                code = None
            conditional = "If-Match" in kwargs.get("headers", {})
            if code == "InvalidObjectState":
                if conditional:
                    return None, response.headers
                raise ItemError("s3_object_changed")
            if code == "AccessDenied" and conditional:
                raise ItemError("http_failure")
            raise _ForbiddenError("http_failure")
        if response.status_code in (409, 412, 423):
            raise ItemError("s3_object_changed")
        if response.status_code == 408:
            raise ValueError("transport_failure")
        if response.status_code == 206:
            raise ItemError("s3_partial_response")
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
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
            if key.lower().endswith((".txt", ".md")) or (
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

    def documents(self) -> Iterator[File]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        with self._session(
            client(self.context.settings.api_endpoint, {"Accept-Encoding": "identity"})
        ) as api:
            api.session.auth = _auth(self.context.settings)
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
