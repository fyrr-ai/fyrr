"""One published page of a SharePoint site.

https://learn.microsoft.com/en-us/graph/api/site-get
https://learn.microsoft.com/en-us/graph/api/sitepage-list
https://learn.microsoft.com/en-us/graph/api/sitepage-get
"""

from ._graph import graph


def fixture(work, marker):
    collection = "2c712604-1370-44e7-a1f5-426573fda80a"
    site = f"example.sharepoint.com,{collection},2d2244c3-251a-49ea-93a8-39e1c3a060fe"
    base = "/v1.0/sites/" + site
    url = "https://example.sharepoint.com/sites/docs"
    author = {"user": {"displayName": "Indexer", "email": "indexer@example.com"}}
    page = {
        "@odata.type": "#microsoft.graph.sitePage",
        "eTag": '"{F45354CB-D634-45DF-8B88-2B4E96A1DC45},8"',
        "id": "f45354cb-d634-45df-8b88-2b4e96a1dc45",
        "name": "Home page.aspx",
        "webUrl": url + "/SitePages/Home page.aspx",
        "title": "Home page",
        "pageLayout": "article",
        "promotionKind": "page",
        "thumbnailWebUrl": url + "/thumbnail.png",
        "showComments": False,
        "showRecommendedPages": True,
        "createdDateTime": "2026-03-01T09:00:00Z",
        "lastModifiedDateTime": "2026-03-01T10:00:00Z",
        "createdBy": author,
        "lastModifiedBy": author,
        "parentReference": {"listId": "468fc883-e278-4773-ba09-91351a1e42ed", "siteId": collection},
        "contentType": {"id": "0x0101009D1CB255DA76424F860D91F20E6C4118", "name": "Site Page"},
        "publishingState": {"level": "published", "versionId": "1.0"},
        "reactions": {},
    }
    part = {
        "@odata.type": "#microsoft.graph.textWebPart",
        "id": "f6d0ef70-c977-45e4-ae4b-4676a30d5aab",
        "innerHtml": f"<h2>Notes</h2><p>{marker}</p>",
    }
    section = {
        "layout": "oneColumn",
        "id": "1",
        "emphasis": "none",
        "columns": [{"id": "1", "width": 12, "webparts": [part]}],
    }
    listed = {name: page[name] for name in ("@odata.type", "id", "publishingState")}
    return graph(
        {"site_id": site},
        {
            base: ({"$select": "id,webUrl"}, {"id": site, "webUrl": url}),
            base + "/pages/microsoft.graph.sitePage": (
                {"$select": "id,publishingState"},
                {"value": [listed]},
            ),
            f"{base}/pages/{page['id']}/microsoft.graph.sitePage": (
                {"$expand": "canvasLayout"},
                {**page, "canvasLayout": {"horizontalSections": [section]}},
            ),
        },
    )
