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
    page = {
        "@odata.type": "#microsoft.graph.sitePage",
        "id": "f45354cb-d634-45df-8b88-2b4e96a1dc45",
        "webUrl": url + "/SitePages/Home page.aspx",
        "title": "Home page",
        "lastModifiedDateTime": "2026-03-01T10:00:00Z",
        "parentReference": {"@odata.type": "#microsoft.graph.itemReference", "siteId": collection},
        "publishingState": {
            "@odata.type": "#microsoft.graph.publicationFacet",
            "level": "published",
            "versionId": "1.0",
        },
    }
    part = {
        "@odata.type": "#microsoft.graph.textWebPart",
        "innerHtml": f"<h2>Notes</h2><p>{marker}</p>",
    }
    section = {
        "@odata.type": "#microsoft.graph.horizontalSection",
        "columns": [
            {"@odata.type": "#microsoft.graph.horizontalSectionColumn", "webparts": [part]}
        ],
    }
    canvas = {"@odata.type": "#microsoft.graph.canvasLayout", "horizontalSections": [section]}
    listed = {name: page[name] for name in ("@odata.type", "id", "publishingState")}
    return graph(
        {"site_id": site},
        {
            base: (
                {"$select": "id,webUrl"},
                {"@odata.type": "#microsoft.graph.site", "id": site, "webUrl": url},
            ),
            base + "/pages/microsoft.graph.sitePage": (
                {"$select": "id,publishingState"},
                {"value": [listed]},
            ),
            f"{base}/pages/{page['id']}/microsoft.graph.sitePage": (
                {"$expand": "canvasLayout"},
                {**page, "canvasLayout": canvas},
            ),
        },
    )
