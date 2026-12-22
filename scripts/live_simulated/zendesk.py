"""One public article in a Zendesk Help Center section, read without a credential.

https://developer.zendesk.com/api-reference/help_center/help-center-api/articles/#list-articles-in-section-by-locale
https://developer.zendesk.com/api-reference/introduction/pagination/
"""

from contextlib import contextmanager

from ._provider import provider

SECTION, ARTICLE = 360004785313, 360012846291
PATH = f"/api/v2/help_center/en-us/sections/{SECTION}/articles.json"


@contextmanager
def fixture(work, marker):
    site = "https://example.zendesk.com"
    article = {
        "id": ARTICLE,
        "url": f"{site}/api/v2/help_center/en-us/articles/{ARTICLE}.json",
        "html_url": f"{site}/hc/en-us/articles/{ARTICLE}-Notes",
        "author_id": 361284509174,
        "comments_disabled": False,
        "draft": False,
        "promoted": False,
        "position": 0,
        "vote_sum": 0,
        "vote_count": 0,
        "section_id": SECTION,
        "created_at": "2026-03-01T09:00:00Z",
        "updated_at": "2026-03-01T10:00:00Z",
        "edited_at": "2026-03-01T10:00:00Z",
        "title": "Notes",
        "source_locale": "en-us",
        "locale": "en-us",
        "outdated": False,
        "outdated_locales": [],
        "user_segment_id": None,
        "user_segment_ids": [],
        "permission_group_id": 1574283,
        "content_tag_ids": [],
        "label_names": [],
        "body": f"<p>{marker}</p>",
    }

    def answer(request):
        if (request.method, request.path) != ("GET", PATH):
            return 404, {}
        if request.query != {"page[size]": "100"}:
            return 400, {}
        # The list has only the articles that the visitor can view.
        articles = [article] if request.allowed else []
        cursor = "WzBd" if articles else None
        link = f"{site}{PATH}?page%5Bafter%5D={cursor}&page%5Bsize%5D=100" if articles else None
        return 200, {
            "articles": articles,
            "meta": {"has_more": False, "after_cursor": cursor, "before_cursor": cursor},
            "links": {"next": link, "prev": link and link.replace("after", "before")},
        }

    with provider(answer, anonymous=True) as service:
        settings = {"api_endpoint": service.endpoint}
        scope = {"locale": "en-us", "section_ids": [SECTION]}
        yield settings, scope, {}, "usr:public:live", service.revoke, service.restore
