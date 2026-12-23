"""One file in a OneDrive folder.

https://learn.microsoft.com/en-us/graph/api/driveitem-list-children
https://learn.microsoft.com/en-us/graph/api/driveitem-get-content
"""

from ._graph import graph


def fixture(work, marker):
    folder = "/v1.0/drives/b!docs/items/folder"
    file = "/v1.0/drives/b!docs/items/01ABC"
    item = {
        "id": "01ABC",
        "name": "Notes.md",
        "file": {"mimeType": "text/markdown"},
        "parentReference": {"driveId": "b!docs", "id": "folder"},
        "size": len(marker),
        "eTag": '"{01ABC},1"',
        "webUrl": "https://example-my.sharepoint.com/personal/alice/Documents/Notes.md",
        "lastModifiedDateTime": "2026-03-01T10:00:00Z",
    }
    fields = {
        "$select": "id,name,file,folder,package,remoteItem,deleted,parentReference,"
        "size,eTag,webUrl,lastModifiedDateTime,malware"
    }
    return graph(
        {"drive_id": "b!docs", "folder_id": "folder"},
        {
            folder + "/children": (fields, {"value": [item]}),
            file: (fields, item),
            file + "/content": ({}, marker.encode()),
        },
    )
