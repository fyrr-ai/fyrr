"""Locate one direct const arrow in an already completed GitHub URI read."""

from pathlib import PurePosixPath
from time import monotonic
from urllib.parse import quote

import tree_sitter_typescript as ts
from lookup import blob_sha, encode, location
from tree_sitter import Language, Parser, Query, QueryCursor

from fyrr_connectors.github.code_extract import PARSE_BYTES, identify
from fyrr_connectors.github.feeds import Repository
from fyrr_connectors.github.tree import FileRef

_RECORD = {"record_id", "revision", "text"}


def _string(value):
    return isinstance(value, str) and bool(value)


def completed_source(uri, replies):
    """Join one completed traversal, either single records or file pages."""
    if not _string(uri) or not isinstance(replies, (list, tuple)) or not 1 <= len(replies) <= 64:
        return None
    chunks = []
    seen = set()
    previous = None
    for i, reply in enumerate(replies):
        match reply:
            case {"items": [dict() as item]} if len(reply) == 1:
                if i == 0:
                    committed = item.get("committed_at")
                    packed = "parts" in item
            case _:
                return None
        try:
            if len(encode(reply)) + 1 > 8192:  # CLI appends LF
                return None
        except (TypeError, ValueError, RecursionError):
            return None
        more = i + 1 < len(replies)
        if (
            item.get("status") != "ok"
            or item.get("uri") != uri
            or not _string(committed)
            or item.get("committed_at") != committed
            or item.get("truncated") is not more
            or ("next_cursor" in item) != more
            or (more and not _string(item["next_cursor"]))
            or ("parts" in item) != packed
        ):
            return None
        if packed and item.keys() & _RECORD:
            return None
        parts = item["parts"] if packed else [item]
        if not isinstance(parts, list) or not parts:
            return None
        for part in parts:
            if not isinstance(part, dict) or part.get("uri", uri) != uri:
                return None
            if packed and part.keys() - _RECORD - {"uri"}:
                return None
            if not all(_string(part.get(k)) for k in _RECORD):
                return None
            # A split record must continue immediately with the same revision.
            record = part["record_id"], part["revision"]
            if record != previous:
                if part["record_id"] in seen:
                    return None
                seen.add(part["record_id"])
                previous = record
            chunks.append(part["text"])
    return "".join(chunks).encode()


def find_arrow(repo: Repository, ref: FileRef, replies: list[dict], name: str):
    """Use only the current caller's completed URI replies and an independent tree entry."""
    if (
        not repo
        or not ref
        or repo.id != ref.repo_id
        or not ref.path
        or not ref.commit
        or ref.language is None
        or not isinstance(name, str)
        or not 0 < len(name) <= 768
    ):
        return None
    language = ref.language or identify(ref.path, b"")
    grammar = {"typescript": ts.language_typescript, "tsx": ts.language_tsx}.get(language)
    if not grammar or ".d." in PurePosixPath(ref.path).name:
        return None
    uri = f"https://github.com/{repo.name}/blob/{ref.commit}/{quote(ref.path)}"
    data = completed_source(uri, replies)
    try:
        target = name.encode()
    except UnicodeEncodeError:
        return None
    if (
        data is None
        or ref.size not in (None, len(data))
        or len(data) > PARSE_BYTES
        or b"\0" in data
        or b"\\u" in data
        or blob_sha(data) != ref.blob
    ):
        return None
    span = _declaration(Language(grammar()), data, target)
    if span is None:
        return None
    return dict(
        match_source="syntax",
        uri=uri,
        path=ref.path,
        blob_sha=ref.blob,
        language=language,
        name=name,
        **span,
    )


def _declaration(grammar, data, name):
    deadline = monotonic() + 0.25

    def expired(*_):
        return monotonic() >= deadline

    try:
        root = (
            Parser(grammar)
            .parse(lambda i, _: data[i : i + 4096], progress_callback=expired)
            .root_node
        )
    except ValueError:
        return None
    if root.has_error or root.end_byte != len(data) or expired():
        return None
    # Decline other occurrences, including potential shadows, except direct calls.
    query = Query(
        grammar, "[(identifier) (type_identifier) (shorthand_property_identifier_pattern)] @id"
    )
    cursor = QueryCursor(query, match_limit=1024)
    ids = cursor.captures(root, progress_callback=expired).get("id", [])
    if cursor.did_exceed_match_limit or expired() or len(ids) > 512:
        return None
    found = None
    for node in ids:
        if data[node.start_byte : node.end_byte] != name:
            continue
        decl = node.parent
        if decl.type == "call_expression" and decl.child_by_field_name("function") == node:
            continue
        if found or decl.type != "variable_declarator" or decl.child_by_field_name("name") != node:
            return None
        value = decl.child_by_field_name("value")
        statement = decl.parent
        if not value or value.type != "arrow_function" or statement.type != "lexical_declaration":
            return None
        scope = statement.parent
        if scope.type == "export_statement":
            scope = scope.parent
        if statement.child(0).type != "const" or scope != root:
            return None
        signature = data[decl.start_byte : value.child_by_field_name("body").start_byte]
        if len(signature) > 768:
            return None
        found = dict(
            signature=signature.decode().rstrip(),
            **location(data, decl.start_byte, decl.end_byte),
        )
    return found
