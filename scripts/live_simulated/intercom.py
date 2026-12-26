"""One public article in an Intercom Help Center collection.

https://github.com/intercom/Intercom-OpenAPI/blob/main/descriptions/2.19/api.intercom.io.yaml
https://developers.intercom.com/docs/references/rest-api/api.intercom.io/articles/listarticles
https://developers.intercom.com/docs/references/rest-api/api.intercom.io/help-center/retrievecollection

The reader has no Intercom account: the operator lists who may read the public articles.
So the article's audience changes here, for everyone, and not one reader's access.
"""

from contextlib import contextmanager

from ._provider import INDEXER, provider

WORKSPACE, COLLECTION, ARTICLE = "hfi1bx4l", 10544321, 10371852


@contextmanager
def fixture(work, marker):
    collection = {
        "id": str(COLLECTION),
        "type": "collection",
        "workspace_id": WORKSPACE,
        "name": "Guides",
        "url": f"https://help.example.com/en/collections/{COLLECTION}-guides",
        "order": 0,
        "created_at": 1772355600,
        "updated_at": 1772355600,
        "description": None,
        "icon": "bookmark",
        "parent_id": None,
        "help_center_id": 4076218,
    }
    article = {
        "id": str(ARTICLE),
        "type": "article",
        "workspace_id": WORKSPACE,
        "parent_ids": [COLLECTION],
        "folder_id": None,
        "tags": {"type": "tag.list", "tags": []},
        "exclude_from_article_suggestions": False,
        "help_center_audience": "everyone",
        "scheduled_publish_at": None,
        "scheduled_unpublish_at": None,
        "content_id": "15240983",
        "title": "Notes",
        "description": "",
        "body": f"<p>{marker}</p>",
        "body_markdown": marker,
        "author_id": 8127364,
        "state": "published",
        "created_at": 1772355600,
        "updated_at": 1772359200,
        "url": f"https://help.example.com/en/articles/{ARTICLE}-notes",
        "audience_ids": [],
        "ai_chatbot_availability": True,
        "ai_copilot_availability": True,
        "ai_sales_agent_availability": True,
        "created_by_id": 8127364,
        "updated_by_id": 8127364,
        "has_unpublished_changes": False,
        "draft_updated_at": None,
    }
    pages = {"type": "pages", "page": 1, "per_page": 50, "total_pages": 1}
    answers = {
        (f"/help_center/collections/{COLLECTION}", ()): collection,
        ("/articles", (("page", "1"), ("per_page", "50"))): {
            "type": "list",
            "pages": pages,
            "total_count": 1,
            "data": [article],
        },
    }

    def answer(request):
        found = answers.get((request.path, tuple(sorted(request.query.items()))))
        version = request.headers.get("Intercom-Version")
        if request.method == "GET" and version == "2.19" and found:
            return 200, found
        error = {"code": "not_found", "message": "Resource Not Found"}
        return 404, {"type": "error.list", "request_id": None, "errors": [error]}

    def audience(value):
        article["help_center_audience"] = value

    unauthorized = {"type": "error.list", "errors": [{"code": "unauthorized"}]}
    with provider(answer, unauthorized=unauthorized) as service:
        yield (
            {
                "api_endpoint": service.endpoint,
                "api_token": {"env": INDEXER},
                "profiles": [{"user_id": "alice"}],
            },
            {"workspace_id": WORKSPACE, "collection_id": COLLECTION},
            service.env,
            "usr:profile:live:alice",
            lambda: audience("restricted"),
            lambda: audience("everyone"),
        )
