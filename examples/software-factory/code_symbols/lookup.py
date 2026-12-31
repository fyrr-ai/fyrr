"""Small closed-namespace experiment. Each file has one grant across all its sections."""

import hashlib
import json
from fnmatch import fnmatchcase

SCOPE = {"tenant": "fixture", "ref": "refs/heads/main"}
KEYS = ("qualified_name", "symbol_name", "kind", "enclosing_symbol", "language")
BASE = (*SCOPE, "repo", "path", "blob_sha", "extractor_version", "coverage")
BUDGET = 4096
LIMIT = 75


def blob_sha(data):
    return hashlib.sha1(f"blob {len(data)}\0".encode() + data).hexdigest()


def encode(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode()


def location(data, start, end):
    if not 0 <= start < end <= len(data):
        raise ValueError("outside blob")
    return dict(
        start_byte=start,
        end_byte=end,
        start_line=1 + data.count(b"\n", 0, start),
        end_line=1 + data.count(b"\n", 0, end - 1),
    )


def attributes(sections):
    return {
        **dict.fromkeys(BASE, "string"),
        "generated": "bool",
        "facts": {"array": "string"},
        **dict.fromkeys(KEYS, {"array": "string"} if sections else "string"),
    }


def documents(file, sections):
    """Same passages in either layout. Keep the preamble and gaps in the text index."""
    data, facts = file.data, file.facts
    common = dict(
        **SCOPE,
        repo=file.repo,
        path=file.path,
        blob_sha=blob_sha(data),
        extractor_version=file.version,
        coverage=file.coverage,
        generated=file.generated,
        readers=[file.reader],
    )
    root = f"{file.repo}/{file.path}"
    starts = [0] + [f["ranges"][0][0] for f in facts[1:]]
    chunks = [data[i:j].decode() for i, j in zip(starts, [*starts[1:], len(data)], strict=True)]
    labels = [encode(f).decode() for f in facts]
    if sections:
        passages = [
            dict(text=text, location=dict(kind="byte", index=i))
            for i, text in zip(starts, chunks, strict=True)
        ]
        yield dict(
            common,
            id=root,
            sections=passages,
            facts=labels,
            **{k: sorted({f[k] for f in facts}) for k in KEYS},
        )
    else:
        for i, text in enumerate(chunks):
            fact = facts[i] if facts else {}
            yield dict(
                common,
                id=f"{root}:{i}",
                text=text,
                facts=labels[i : i + 1],
                **{k: fact[k] for k in KEYS if fact},
            )


def lookup(
    query,
    pin,
    sections,
    *,
    name=None,
    qualified=None,
    path=None,
    repo=None,
    pattern=None,
    literal=None,
    identifier=None,
    words=None,
    hybrid=False,
    body=0,
    cursor=None,
):
    """query is bound to the caller. pin supplies a trusted publication and frozen blobs."""
    filters = {
        **SCOPE,
        "path": path,
        "repo": repo,
        "symbol_name": name,
        "qualified_name": qualified,
    }
    for key, value in (pattern or {}).items():
        if key not in (*KEYS, "signature"):
            raise ValueError("unknown structural field")
        if key in KEYS and filters.get(key) is None and not any(c in value for c in "*?["):
            filters[key] = value
    # For a file lookup keep coverage even when an unfinished edit has no matching fact.
    conditions = [
        {"field": k, "op": "contains" if sections and k in KEYS else "eq", "value": v}
        for k, v in filters.items()
        if v is not None and not (path and not words and k in KEYS)
    ]
    order: dict = {"order_by": [{"field": "root_id", "direction": "asc"}]}
    if identifier is not None:
        if any(v is not None for v in (name, qualified, pattern, literal, words)) or hybrid or body:
            raise ValueError("identifier takes only repository and path filters")
        order = {
            "query": identifier,
            "retrieval": "lexical",
            "query_match": "identifier",
            "excerpt_chars": 512,
            "text_hits": 1,
        }
    elif words:
        order = {"query": words, "output": "excerpt", "excerpt_chars": 120}
        if not hybrid:
            order["retrieval"] = "lexical"
    else:
        order["output"] = "metadata"
    limit = 1 if identifier is not None else LIMIT if words else 250
    try:
        result = query(
            filter={"and": conditions},
            fields={
                "include": [*BASE, "generated"]
                if words or literal is not None or identifier is not None
                else [*BASE, "generated", "facts"]
            },
            limit=limit,
            consistency="strong",
            **order,
        )
    except (OSError, RuntimeError):
        return {"state": "unavailable"}
    if identifier is not None and result.get("error") == "scan_limit_exceeded":
        return {"state": "partial", "items": []}
    meta = result["metadata"]
    if meta["publication_id"] != pin.publication or meta["stale_version"]:
        return {"state": "changed"}
    partial = bool(meta["degraded"] or (identifier is None and len(result["hits"]) == limit))
    if identifier is not None and result.get("truncated"):
        return {"state": "partial", "items": []}
    items, seen = [], set()
    for hit in result["hits"]:
        attrs = hit["attributes"].copy()
        key = attrs["repo"], attrs["path"]
        if key not in pin.blobs:
            return {"state": "unavailable"}
        data = pin.blobs[key]
        if blob_sha(data) != attrs["blob_sha"]:
            return {"state": "changed"}
        attrs["revision"] = pin.revisions[key[0]]
        if words or identifier is not None:
            excerpt = hit["excerpt"]
            raw = excerpt["text"].encode()
            start = data.find(raw)
            if identifier is not None:
                if not raw or start < 0:
                    return {"state": "changed"}
                # The record citation stays valid even when the file location is ambiguous.
                attrs.update(
                    source_id=hit["source_id"],
                    root_id=hit["root_id"],
                    record_id=hit["record_id"],
                    record_revision=hit["revision"],
                    start=excerpt["start"],
                    end=excerpt["end"],
                )
            if start >= 0 and start == data.rfind(raw):
                attrs.update(location(data, start, start + len(raw)))
            elif identifier is not None:
                partial = True
            items.append(dict(attrs, match_source="text", excerpt=excerpt["text"]))
        elif literal is not None:
            if key in seen or not literal:
                continue
            seen.add(key)
            needle = literal.encode()
            start = data.find(needle)
            while start >= 0 and len(items) < LIMIT:
                items.append(
                    dict(
                        attrs,
                        match_source="text",
                        text=literal,
                        **location(data, start, start + len(needle)),
                    )
                )
                start = data.find(needle, start + 1)
            partial |= start >= 0
        else:
            partial |= attrs["coverage"] == "partial"
            if attrs["coverage"] == "unavailable":
                if path:
                    return {"state": "unavailable"}
                partial = True
                continue
            for label in attrs.pop("facts"):
                fact = json.loads(label)
                if any(v is not None and fact[k] != v for k, v in filters.items() if k in KEYS):
                    continue
                if pattern and not all(fnmatchcase(fact[k], v) for k, v in pattern.items()):
                    continue
                ranges = fact.pop("ranges")
                try:
                    spans = [location(data, i, j) for i, j in ranges]
                    text = "".join(data[i:j].decode() for i, j in ranges)
                except ValueError:
                    return {"state": "changed"}
                if not spans or not text.startswith(fact["signature"]):
                    return {"state": "changed"}
                item = dict(attrs, **fact, **(spans[0] if len(spans) == 1 else {"spans": spans}))
                if body > 0:
                    prefix = text.encode()[: len(fact["signature"].encode()) + min(body, 1024)]
                    item.update(
                        text=prefix.decode(errors="ignore"),
                        truncated=len(prefix) < len(text.encode()),
                    )
                items.append(item)
    if not words and identifier is None:
        items.sort(
            key=lambda i: (
                i["repo"],
                i["path"],
                (i["spans"][0] if "spans" in i else i)["start_byte"],
            )
        )
    ambiguous = (name is not None or qualified is not None) and len(items) > 1
    state = "partial" if partial else "ambiguous" if ambiguous else "ok" if items else "missing"
    return paginate(state, items, pin.publication, cursor)


def paginate(state, items, publication, cursor):
    page = {"state": state, "items": []}
    token = hashlib.sha256(encode([publication, items])).hexdigest()
    offset = 0
    if cursor is not None:
        if not isinstance(cursor, dict) or cursor.get("token") != token:
            return {"state": "changed"}
        offset = cursor.get("offset", 0)
        if type(offset) is not int or not 0 < offset < len(items):
            return {"state": "changed"}
    for i, item in enumerate(items[offset:], offset):
        if len(encode(page)) + len(encode(item)) + 128 > BUDGET:
            if not page["items"]:
                return {"state": "partial"}
            page["next"] = {"token": token, "offset": i}
            break
        page["items"].append(item)
    return page
