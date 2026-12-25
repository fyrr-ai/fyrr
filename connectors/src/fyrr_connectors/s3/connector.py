"""Path-style S3 listings and conditional reads."""

import hashlib
import re
from collections.abc import Iterator
from dataclasses import dataclass, replace
from urllib.parse import quote, urlencode
from xml.etree.ElementTree import Element

from botocore.auth import S3SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.credentials import Credentials
from requests import PreparedRequest

from .. import _http
from .._delegated import DelegatedSnapshot
from .._files import FORMATS, file_text, require_documents
from .._snapshot import Document
from .._snapshot_http import client
from .._xml import parse
from ..arrow import Upsert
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


@_http.retry(_http.RetryPolicy(), lambda: ValueError("transport_failure"))
def _download(api, path, *, _retry, **kwargs):
    api.pages += 1
    if api.pages > _http.MAX_PAGES:
        raise ValueError("invalid_page")
    with api.session.get(
        api.origin + path, timeout=(10, 30), stream=True, allow_redirects=False, **kwargs
    ) as response:
        if response.status_code != 200:
            return _http.json_response(response, _retry, ValueError, _http.MAX_RESPONSE)
        headers = response.headers
        if "Content-Range" in headers or headers.get("Content-Encoding", "identity") != "identity":
            raise ValueError("s3_partial_response")
        return _http.read_body(response, _http.MAX_RESPONSE, ValueError("response_limit")), headers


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
                or not valid_key(key)
                or key <= previous
                or not re.fullmatch(r'"[!#-~]{1,1024}"', etag)
                or not re.fullmatch(r"[0-9]{1,20}", size)
            ):
                raise ValueError("s3_object_invalid")
            previous = key
            if key.lower().endswith((".txt", ".md")) or (
                scope.include_documents and key.lower().endswith(FORMATS)
            ):
                yield key, etag, int(size)
        if not token:
            return
        seen.add(token)
        params["continuation-token"] = token


def _text(api, key: str, path: str, etag: str, size: int, limit: int) -> str:
    if size > min(limit, _http.MAX_RESPONSE):
        return "\0"
    body, headers = _download(api, path, headers={"If-Match": etag})
    if headers.get("ETag") != etag or len(body) != size:
        raise ValueError("s3_object_changed")
    if key.lower().endswith(FORMATS):
        try:
            return file_text(key, body, limit)
        except ValueError as error:
            # A broken parser process is not a denied personal read.
            raise RuntimeError("document_worker_failed") from error
    try:
        return body.decode("utf-8-sig")
    except UnicodeDecodeError:
        return "\0"


@dataclass(frozen=True)
class _Object(Document):
    etag: str

    def upsert(self, readers: tuple[str, ...], limit: int) -> Upsert:
        # Distinguish replacements even when both files render to identical text.
        change = super().upsert(readers, limit)
        revision = hashlib.sha256((change.source_revision + self.etag).encode()).hexdigest()
        return replace(change, source_revision=revision)


class S3(DelegatedSnapshot[Settings, Scope]):
    Settings = Settings
    Scope = Scope

    def documents(self) -> Iterator[Document]:
        scope = self.context.scope
        if scope.include_documents:
            require_documents()
        with client(self.context.settings.api_endpoint, {"Accept-Encoding": "identity"}) as api:
            api.session.auth = _auth(self.context.settings)
            for key, etag, size in _objects(api, scope, self._listed):
                path = f"/{scope.bucket}/{quote(key)}"
                text = _text(api, key, path, etag, size, self.context.limits.document_max_bytes)
                if not text.strip():
                    continue
                uri = "s3:/" + path
                root = "s3:" + hashlib.sha256(uri.encode()).hexdigest()
                yield _Object(
                    root,
                    "s3-object",
                    uri,
                    key.rsplit("/", 1)[-1],
                    text,
                    project=scope.bucket,
                    etag=etag,
                )
