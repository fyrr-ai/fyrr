"""A folder or prefix that lists nothing at all keeps the documents of its source."""

from contextlib import contextmanager
from dataclasses import replace
from types import SimpleNamespace

import pytest
from fake_http import JsonHandler, Serving

from fyrr_connectors import SourceContext, testkit
from fyrr_connectors.azure_blob.connector import AzureBlob
from fyrr_connectors.box.connector import Box
from fyrr_connectors.dropbox.connector import Dropbox
from fyrr_connectors.gcs.connector import GCS
from fyrr_connectors.nextcloud.connector import Nextcloud
from fyrr_connectors.onedrive.connector import OneDrive
from fyrr_connectors.s3.connector import S3
from fyrr_connectors.sharepoint.connector import SharePoint
from fyrr_connectors.smb.connector import SMB

TOKEN = {"env": "FYRR_TEST_EMPTIED"}
SITE = (
    "contoso.sharepoint.com,11111111-1111-4111-8111-111111111111,"
    "22222222-2222-4222-8222-222222222222"
)
DAV = "/remote.php/dav/files/me/docs/"


def s3(filled):
    item = "<Contents><Key>docs/a.jpg</Key><Size>1</Size><ETag>'x'</ETag></Contents>"
    return (
        "<ListBucketResult><Name>team</Name><Prefix>docs/</Prefix>"
        f"<KeyCount>{int(filled)}</KeyCount><IsTruncated>false</IsTruncated>"
        + (item.replace("'", '"') if filled else "")
        + "</ListBucketResult>"
    )


def azure(filled):
    return (
        '<EnumerationResults ServiceEndpoint="ORIGIN/" ContainerName="team"><Prefix>docs/</Prefix>'
        + ("<Blobs><Blob><Name>docs/a.jpg</Name></Blob></Blobs>" if filled else "<Blobs/>")
        + "<NextMarker/></EnumerationResults>"
    )


def nextcloud(filled):
    def folder(path, number, folders):
        return (
            f"<d:response><d:href>{path}</d:href><d:propstat><d:prop>"
            f"<d:resourcetype><d:collection/></d:resourcetype><oc:id>{number:08}demo</oc:id>"
            '<oc:permissions>RG</oc:permissions><oc:size>0</oc:size><d:getetag>"v1"</d:getetag>'
            "<nc:contained-file-count>0</nc:contained-file-count>"
            f"<nc:contained-folder-count>{folders}</nc:contained-folder-count></d:prop>"
            "<d:status>HTTP/1.1 200 OK</d:status></d:propstat></d:response>"
        )

    return (
        '<d:multistatus xmlns:d="DAV:" xmlns:oc="http://owncloud.org/ns" '
        'xmlns:nc="http://nextcloud.org/ns">'
        + folder(DAV, 1, int(filled))
        + (folder(DAV + "sub/", 2, 0) if filled else "")
        + "</d:multistatus>"
    )


def graph(filled):
    return {"value": [{"folder": {}}] if filled else []}


GRAPH_FOLDER = "/v1.0/drives/b!docs/items/folder/children"
LIBRARY = {"drive_id": "b!docs", "folder_id": "folder"}
# The connector, its settings and scope, and what each path answers for an empty folder and
# for one that holds a single entry which is no document.
SOURCES = {
    "s3": (
        S3,
        {"access_key_id": TOKEN, "secret_access_key": {"env": "FYRR_TEST_EMPTIED_2"}},
        {"bucket": "team", "prefix": "docs/"},
        {"/team": s3},
    ),
    "gcs": (
        GCS,
        {"access_token": TOKEN},
        {"bucket": "team", "prefix": "docs/"},
        {
            "/storage/v1/b/team/o": lambda filled: {
                "kind": "storage#objects",
                **({"items": [{"bucket": "team", "name": "docs/a.jpg"}]} if filled else {}),
            }
        },
    ),
    "azure-blob": (
        AzureBlob,
        {"access_token": TOKEN},
        {"container": "team", "prefix": "docs/"},
        {"/team": azure},
    ),
    "nextcloud": (
        Nextcloud,
        {"username": "me", "app_password": TOKEN},
        {"folder": "docs"},
        {DAV: nextcloud},
    ),
    "dropbox": (
        Dropbox,
        {"access_token": TOKEN},
        {"folder_path": "/docs"},
        {
            "/2/files/list_folder": lambda filled: {
                "entries": [{".tag": "folder", "id": "id:one", "name": "one"}] if filled else [],
                "cursor": "end",
                "has_more": False,
            }
        },
    ),
    "box": (
        Box,
        {"access_token": TOKEN},
        {"folder_id": "42"},
        {
            "/2.0/folders/42/items": lambda filled: {
                "entries": [{"type": "folder", "id": "1"}] if filled else [],
                "limit": 1000,
                "next_marker": None,
            }
        },
    ),
    "onedrive": (OneDrive, {"access_token": TOKEN}, LIBRARY, {GRAPH_FOLDER: graph}),
    "sharepoint": (
        SharePoint,
        {"access_token": TOKEN},
        {"site_id": SITE, "library": LIBRARY},
        {
            f"/v1.0/sites/{SITE}": lambda _: {
                "id": SITE,
                "webUrl": "https://contoso.sharepoint.com/sites/docs",
            },
            f"/v1.0/sites/{SITE}/pages/microsoft.graph.sitePage": lambda _: {"value": []},
            f"/v1.0/sites/{SITE}/drives": lambda _: {
                "value": [{"id": "b!docs", "driveType": "documentLibrary"}]
            },
            GRAPH_FOLDER: graph,
        },
    ),
    "smb": (
        SMB,
        {"host": "files.example.org", "username": "me", "password": TOKEN},
        {"share": "Team", "folder": "Docs"},
        {},
    ),
}


@contextmanager
def service(name, walks, monkeypatch):
    """The connector's source over a service whose folder is filled in walk n if `walks[n]`."""
    connector, settings, scope, answers = SOURCES[name]
    monkeypatch.setenv("FYRR_TEST_EMPTIED", "synthetic")
    monkeypatch.setenv("FYRR_TEST_EMPTIED_2", "synthetic-2")
    walk = iter(walks)

    class Handler(JsonHandler):
        def answer(self):
            self.read_body()
            path = self.path.partition("?")[0]
            # The folder itself is listed once in a walk, after everything else.
            body = answers[path](next(walk) if path == list(answers)[-1] else None)
            if isinstance(body, str):
                body = body.replace("ORIGIN", server.endpoint).encode()
            self.send_json(207 if self.command == "PROPFIND" else 200, body)

        do_GET = do_POST = do_PROPFIND = answer

    with Serving(Handler) as server:
        if name == "smb":
            from smbprotocol.exceptions import NoMoreFiles
            from smbprotocol.file_info import FileAttributes

            from fyrr_connectors.smb import connector as module

            def field(value):
                return SimpleNamespace(get_value=lambda: value)

            @contextmanager
            def opened(*_, **__):
                names = [".", "..", *(["sub"] if next(walk) else [])]
                attrs = field(FileAttributes.FILE_ATTRIBUTE_DIRECTORY)
                pages = iter(
                    [
                        [{"file_name": field(n.encode("utf-16-le")), "file_attributes": attrs}]
                        for n in names
                    ]
                )

                def query(*_):
                    if (page := next(pages, None)) is None:
                        raise NoMoreFiles()
                    return page

                yield SimpleNamespace(query_directory=query)

            @contextmanager
            def share(*_):
                yield None

            monkeypatch.setattr(module, "_share", share)
            monkeypatch.setattr(module, "_open", opened)
        else:
            settings = {**settings, "api_endpoint": server.endpoint}
        yield connector, connector.Settings.parse(settings), connector.Scope.parse(scope)


@pytest.mark.parametrize("name", SOURCES)
def test_an_emptied_folder_keeps_its_documents(name, monkeypatch) -> None:
    file, page = f"{name}:x:file:b!docs:1", f"{name}:x:page:1"
    known = {file: "old", page: "old"}
    # The library of a SharePoint source says nothing about the pages of its site.
    kept = {file} if name == "sharepoint" else {file, page}

    def read(kind, walks, known):
        with service(name, walks, monkeypatch) as (connector, settings, scope):
            pages = iter([list(known.items())])
            source = connector(
                SourceContext(
                    source_id="docs",
                    permissions="fixed",
                    readers=("grp:docs",),
                    settings=settings,
                    scope=scope,
                    limits=replace(testkit.DEFAULT_LIMITS, max_rows=1),
                    next_revisions=lambda: next(pages, []),
                    lookup_revisions=lambda roots: {root: known[root] for root in roots},
                )
            )
            deleted, error = set(), None
            try:
                for batch in getattr(source, kind)(None):
                    if kind == "content":
                        deleted |= set(batch.changes.column("root_id").to_pylist())
                    elif batch.complete:
                        deleted = set(known)
            except ValueError as raised:
                error = str(raised)
            return deleted, error

    # A disk can also go away between the two walks of a run.
    for walks in ((False, False), (True, False), (False, True)):
        assert read("content", walks, known) == (set(known) - kept, "file_source_empty")
        assert read("listing", walks, known) == (set(), "file_source_empty")
    # Any entry says that the files are gone on purpose, also one that is no document.
    assert read("content", (True, True), known) == (set(known), None)
    assert read("listing", (True, True), known) == (set(known), None)
    # A source that never held a document may be empty.
    assert read("content", (False, False), {}) == (set(), None)
    assert read("listing", (False, False), {}) == (set(), None)
