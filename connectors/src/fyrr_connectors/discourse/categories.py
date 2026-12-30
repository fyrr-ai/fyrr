"""Resolve category paths against the reader's category tree."""

from collections import defaultdict
from collections.abc import Iterator
from itertools import count

from .._http import MAX_ENTRIES, entries
from ..config import ConfigError
from .config import SLUG


def positive_id(value) -> int:
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("invalid_page")
    return value


def _checked(value) -> dict:
    if not isinstance(value, dict) or value.keys() & {"error", "errors", "partial", "truncated"}:
        raise ValueError("invalid_page")
    return value


def _category_id(row: dict) -> int:
    if type(_checked(row).get("read_restricted")) is not bool:
        raise ValueError("invalid_page")
    return positive_id(row.get("id"))


def _pages(api, parent: int | None) -> Iterator[dict]:
    params = {"include_subcategories": "true"}
    if parent is not None:
        params["parent_category_id"] = str(parent)
    for page in count(1):
        if page > 1:
            params["page"] = str(page)
        data = _checked(api.get("/categories.json", params=params))
        group = _checked(data.get("category_list"))
        rows = entries(group.get("categories"), ValueError("invalid_page"))
        # Discourse can prune Uncategorized after applying the page limit.
        if not rows:
            return
        yield from rows


def _complete(row, children: dict[int, dict]) -> bool:
    """Check the advertised children against an embedded list or a lazy page."""
    error = ValueError("invalid_page")
    ids = row.get("subcategory_ids")
    total = row.get("subcategory_count")
    if ids is not None:
        expected = {positive_id(i) for i in entries(ids, error, int)}
        if len(expected) != len(ids) or not children.keys() <= expected:
            raise error
        if total is None:
            total = len(ids)
        if total != len(ids):
            raise error
    if total is not None:
        if type(total) is not int or total < len(children):
            raise error
        if total > len(children):
            return False
    return row.get("has_children", bool(children)) is bool(children)


def categories(api, paths: list[str], *, authenticated: bool) -> dict[int, bool]:
    error = ValueError("invalid_page")
    children: dict[int | None, dict[int, dict]] = defaultdict(dict)
    seen: set[int] = set()

    def add(row, parent=None):
        identity = _category_id(row)
        actual = row.get("parent_category_id", parent)
        if actual is not None:
            actual = positive_id(actual)
        slug = row.get("slug")
        if slug == "":
            # Category#slug_for_url substitutes the ID when transliteration fails.
            slug = row["slug"] = f"{identity}-category"
        if (
            not isinstance(slug, str)
            or not SLUG.fullmatch(slug)
            or (parent is not None and actual != parent)
            or identity in seen
        ):
            raise error
        if len(seen) >= MAX_ENTRIES:
            raise ValueError("document_limit")
        seen.add(identity)
        children[actual][identity] = row

    for row in _pages(api, None):
        add(row)
    if not children[None]:
        raise error

    selected: dict[int, bool] = {}
    found: set[str] = set()
    requested = set(paths)
    pending: list[tuple[int | None, str, bool, bool]] = [(None, "", "*" in requested, False)]
    while pending:
        parent, prefix, inherited, restricted_branch = pending.pop()
        for identity, row in children[parent].items():
            path = prefix + row["slug"]
            if path in found or path.count("/") >= 3:
                raise error
            found.add(path)
            # A public parent never opts in to restricted children.
            restricted = restricted_branch or (
                authenticated and path in requested and row["read_restricted"]
            )
            selected[identity] = path in requested or (
                inherited and (restricted or not row["read_restricted"])
            )
            for child in entries(row.get("subcategory_list", []), error):
                add(child, identity)
            if not _complete(row, children[identity]):
                # A lazy page can include only a preview. The full list must
                # agree on each previewed child's name and visibility.
                preview = children.pop(identity)
                seen.difference_update(preview)
                for child in _pages(api, identity):
                    add(child, identity)
                full = children[identity]
                if not _complete(row, full) or any(
                    key not in full
                    or full[key]["slug"] != old["slug"]
                    or full[key]["read_restricted"] != old["read_restricted"]
                    for key, old in preview.items()
                ):
                    raise error
            pending.append((identity, path + "/", selected[identity], restricted))
    if selected.keys() != seen:
        raise error
    if "*" not in requested and not requested <= found:
        raise ConfigError("scope.categories", "unknown category path")
    return selected


def uncategorized(api, identity: int, wildcard: bool) -> bool:
    """Only the site's Uncategorized ID can appear outside the category tree."""
    error = ValueError("invalid_page")
    site = _checked(api.get("/site.json", params={}))
    if positive_id(site.get("uncategorized_category_id")) != identity:
        raise error

    # Lazy loading can omit the category metadata from the site response too.
    rows = [row for row in entries(site.get("categories", []), error) if row.get("id") == identity]
    if not rows:
        if not wildcard:
            return False
        data = _checked(api.get(f"/c/{identity}/show.json", params={}))
        rows = [_checked(data.get("category"))]
    if len(rows) != 1 or _category_id(rows[0]) != identity:
        raise error
    return wildcard and not rows[0]["read_restricted"]
