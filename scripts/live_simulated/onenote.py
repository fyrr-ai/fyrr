"""One page of a OneNote section that its owner, the indexer, shares with alice.

https://learn.microsoft.com/en-us/graph/api/section-list-pages
https://learn.microsoft.com/en-us/graph/api/page-get
https://learn.microsoft.com/en-us/graph/onenote-input-output-html
https://learn.microsoft.com/en-us/graph/onenote-error-codes
"""

from ._graph import IDS, graph
from ._provider import INDEXER


def fixture(work, marker):
    base = f"/v1.0/users/{IDS[INDEXER]}/onenote"
    section = "1-5c0dd3b9-8d0c-4a0e-9f0a-6f3f6f1f7a11"
    identity = "1-c4a1b7d2e5f64f0d9a3b8c7d6e5f4a3b!21-" + section[2:]
    graph_url = "https://graph.microsoft.com" + base
    page = {
        "id": identity,
        "self": f"{graph_url}/pages/{identity}",
        "createdDateTime": "2026-03-01T09:00:00Z",
        "title": "Notes",
        "createdByAppId": "WLID-000000004C12345A",
        "links": {
            "oneNoteClientUrl": {"href": "onenote:https://example.sharepoint.com/Notes.one"},
            "oneNoteWebUrl": {"href": "https://example.sharepoint.com/Notes.one"},
        },
        "contentUrl": f"{graph_url}/pages/{identity}/content",
        "lastModifiedDateTime": "2026-03-01T10:00:00Z",
        "level": 0,
        "order": 0,
        "parentSection": {
            "id": section,
            "displayName": "Handbook",
            "self": f"{graph_url}/sections/{section}",
        },
    }
    html = f"""<html htmlns="https://www.w3.org/1999/xhtml" lang="en-US">
    <head>
        <title>Notes</title>
    </head>
    <body data-absolute-enabled="true" style="font-family:Calibri;font-size:11px">
        <div data-id="_default" style="position:absolute;left:48px;top:120px;width:624px">
            <p>{marker}</p>
        </div>
    </body>
</html>"""
    path = f"{base}/pages/{identity.replace('!', '%21')}"
    parent = {"$expand": "parentSection"}
    return graph(
        {"owner_id": IDS[INDEXER], "section_id": section},
        {
            f"{base}/sections/{section}/pages": (parent, {"value": [page]}),
            path: (parent, page),
            path + "/content": ({}, html),
        },
        denied=(403, "40003"),
    )
