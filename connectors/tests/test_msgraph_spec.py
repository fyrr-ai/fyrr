"""OneDrive and SharePoint Graph v1.0 responses, including both loopback servers."""

import json
import re
from copy import deepcopy
from pathlib import Path
from urllib.parse import urlsplit

import pytest
import requests
import test_onedrive as od
import test_sharepoint as sp
from fake_http import JsonHandler
from file_scans import scan
from jsonschema import Draft7Validator

from fyrr_connectors import testkit

onedrive_graph = od.graph
sharepoint_graph = sp.graph


def strict(field):
    if field.get("type") == "object":
        field["additionalProperties"] = False
    if field.get("nullable"):
        return {"anyOf": [field, {"type": "null"}]}
    return field


SPEC = json.loads(
    (Path(__file__).parent / "specs/msgraph/responses.json").read_text(), object_hook=strict
)
SCHEMAS = SPEC["components"]["schemas"]
VALIDATOR = Draft7Validator(SPEC)
ROUTES = {
    re.compile(re.sub(r"\{[^}]+\}", "[^/]+", path)): name
    for path, name in SPEC["responses"].items()
}


def validate(path, body, status=200):
    path = urlsplit(path).path.removeprefix("/v1.0").replace("microsoft.graph.", "graph.")
    name = (
        "ODataErrors.ODataError"
        if status >= 400
        else next(name for route, name in ROUTES.items() if route.fullmatch(path))
    )
    if name == "binary":
        assert isinstance(body, bytes)
    else:
        VALIDATOR.evolve(schema=SCHEMAS[name]).validate(body)
    return name


@pytest.fixture
def answers(monkeypatch):
    answers = []
    send = JsonHandler.send_json

    def capture(handler, status, body, *args):
        answers.append((handler.path, deepcopy(body), status))
        send(handler, status, body, *args)

    monkeypatch.setattr(JsonHandler, "send_json", capture)
    yield answers
    for answer in answers:
        validate(*answer)


def fields(schema, obj, selected=()):
    for key, field in schema["properties"].items():
        # A $select projection uses only a subset of the entity schema.
        if key in schema.get("required", []):
            continue
        if key not in obj and key not in selected and key != "@odata.nextLink":
            continue
        yield (key,), False
        if "anyOf" in field:
            yield (key,), True
            field = field["anyOf"][0]
        child = obj.get(key)
        if isinstance(child, list) and child:
            for path, null in fields(SCHEMAS[field["items"]["$ref"].split("/")[-1]], child[0]):
                yield (key, 0, *path), null
        elif isinstance(child, dict):
            for path, null in fields(SCHEMAS[field["$ref"].split("/")[-1]], child):
                yield (key, *path), null


def variants(path, body, selected=()):
    name = validate(path, body)
    for keys, null in fields(SCHEMAS[name], body, selected):
        answer = deepcopy(body)
        target = answer
        for key in keys[:-1]:
            target = target[key]
        if null:
            target[keys[-1]] = None
        else:
            target.pop(keys[-1], None)
        validate(path, answer)
        yield keys, null, answer


def incomplete(keys, null):
    # A missing result array or a continuation with no usable target cannot prove deletion.
    if keys == ("value",):
        return "graph_response_invalid"
    if keys == ("@odata.nextLink",) and null:
        return "graph_next_link_invalid"
    return None


def test_onedrive_optional_fields(onedrive_graph, subtests, answers):
    run, responses, calls = onedrive_graph
    responses[od.CHILDREN] = od.direct_files()
    run()
    assert [urlsplit(path).path for path, _, _ in answers] == [od.CHILDREN, od.CONTENT, od.ITEM]
    responses[od.CHILDREN] = {"value": [od.FILE]}
    root = "/v1.0/drives/b!docs/root"
    responses[root] = {
        **od.DRIVE_ROOT,
        "parentReference": od.graph_object("itemReference", driveId="b!docs"),
        "folder": od.graph_object("folder", childCount=1),
    }
    # The root request selects these absent facets. Send one explicit null at a time.
    facets = ("file", "remoteItem", "deleted", "package")
    for keys, null, answer in variants(root, responses[root], facets):
        with subtests.test(root=keys, null=null):
            responses[root] = answer
            scope = {"drive_id": "b!docs", "include_subfolders": True}
            if keys in (("id",), ("root",), ("folder",), ("parentReference", "driveId")):
                # A root with an unverifiable parent or type could hide the whole tree.
                with pytest.raises(ValueError, match="onedrive_item_invalid"):
                    run(scope=scope)
            else:
                [row] = run(scope=scope).documents[0]["body"]["changes"]
                assert "東京" in row["sections"][0]["text"]

    good = dict(od.FILE, id="ok")
    responses.update({od.BASE + "/ok": good, od.BASE + "/ok/content": od.BODY})
    file = dict(
        od.FILE,
        file={**od.FILE["file"], "mimeType": "text/markdown"},
        package=None,
        remoteItem=None,
        deleted=None,
        malware=None,
        folder=None,
    )
    responses[od.CHILDREN] = {"value": [file, good]}
    responses[od.ITEM] = file
    for path in (od.CHILDREN, od.ITEM):
        original = responses[path]
        for keys, null, answer in variants(path, original):
            with subtests.test(path=path, field=keys, null=null):
                calls.clear()
                responses[path] = answer
                field = keys[2:] if keys[:2] == ("value", 0) else keys
                error = incomplete(keys, null)
                # Only a child in this drive and folder has a stable, in-scope ID.
                identity = field == ("id",) or field[0] == "parentReference"
                if path == od.CHILDREN and identity:
                    error = "onedrive_item_invalid"
                if error:
                    with pytest.raises(ValueError, match=error):
                        run()
                    continue
                row, sibling = run().documents[0]["body"]["changes"]
                assert "東京" in sibling["sections"][0]["text"]
                blocked = identity or field[-1] in {
                    "file",
                    "name",
                    "size",
                    "eTag",
                    "webUrl",
                    "lastModifiedDateTime",
                }
                assert row["sections"] == [
                    {"text": "\0" if blocked else "Příručka.MD\n\n# Úvod 東京"}
                ]
                assert (
                    calls.count(od.CONTENT)
                    == calls.count(od.ITEM)
                    == int(path == od.ITEM or not blocked)
                )
        responses[path] = original


def test_sharepoint_optional_fields(sharepoint_graph, subtests, answers):
    responses = sharepoint_graph.responses
    responses.update(sp.library_files())
    responses[sp.LIST]["value"] = sp.unpublished_pages()
    sharepoint_graph.run("content", sp.LIBRARY)
    assert any("$skiptoken" in path for path, _, _ in answers)
    responses[sp.DRIVES] = {"value": [sp.DRIVE]}
    state = dict(sp.PAGE["publishingState"], checkedOutBy=None)
    responses[sp.LIST] = {"value": [dict(sp.PAGE, publishingState=state)]}
    responses[sp.DETAIL]["publishingState"] = state
    for path in (sp.SITE_PATH, sp.LIST, sp.DETAIL, sp.DRIVES):
        original = responses[path]
        for keys, null, answer in variants(path, original):
            with subtests.test(path=path, field=keys, null=null):
                responses[path] = answer
                sharepoint_graph.calls.clear()
                error = incomplete(keys, null)
                # No site or library proof, no scan. Missing IDs cannot establish
                # absence, and a detail without the listed ID could be another page.
                if path == sp.SITE_PATH:
                    error = "sharepoint_site_invalid"
                elif path == sp.DRIVES and keys[:2] == ("value", 0):
                    error = "sharepoint_library_invalid"
                elif keys == ("value", 0, "id"):
                    error = "sharepoint_id_invalid"
                elif keys == ("id",):
                    error = "sharepoint_page_changed"
                if error:
                    with pytest.raises(ValueError, match=error):
                        sharepoint_graph.run("content", sp.LIBRARY)
                    continue
                result = sharepoint_graph.run("content", sp.LIBRARY)
                page, file = result.documents[0]["body"]["changes"]
                assert file["sections"] == [{"text": "Notes.md\n\nTým 🦊"}]
                blocked = keys[-1] in {
                    "level",
                    "versionId",
                    "publishingState",
                    "webUrl",
                    "parentReference",
                    "siteId",
                    "canvasLayout",
                    "horizontalSections",
                    "columns",
                    "webparts",
                    "innerHtml",
                }
                title = sp.ID if keys == ("title",) else "Příručka"
                text = title + "\n\nnastavení & 東京"
                if keys[-1] != "verticalSection":
                    text += "\n\nVíce"
                assert page["sections"] == [{"text": "\0" if blocked else text}]
                if keys == ("lastModifiedDateTime",):
                    assert "updated_at" not in page["metadata"]
                assert len(sharepoint_graph.calls) == 7 - (blocked and path == sp.LIST)
        responses[path] = original


@pytest.mark.usefixtures("answers")
def test_delegated_evidence(sharepoint_graph, subtests):
    responses = sharepoint_graph.responses
    responses.update(sp.library_files())
    responses[sp.LIST] = {"value": [sp.PAGE]}
    settings = sharepoint_graph.source["settings"]
    settings["profiles"] = settings["profiles"][:1]
    scope = sharepoint_graph.source["scope"]
    known = {}

    def source():
        return scan("sharepoint", settings, scope, known, readers=())

    for row in next(source().content(None)).changes.to_pylist():
        known[row["root_id"]] = row["source_revision"]
    me = "/v1.0/me"
    profile = od.graph_object("user", id=sp.USERS["alice"], accountEnabled=True)
    view = sharepoint_graph.views["alice"]
    view[me] = profile
    assert all(doc.readers for doc in next(source().permissions(None)).documents)
    responses[sp.DRIVES] = {"value": [sp.DRIVE]}
    for path in (me, sp.SITE_PATH, sp.LIST, sp.DETAIL, sp.DRIVES, sp.CHILDREN):
        for keys, null, answer in variants(path, profile if path == me else responses[path]):
            if path != me and keys[-1] not in {
                "publishingState",
                "versionId",
                "level",
                "webUrl",
                "parentReference",
                "driveId",
                "driveType",
                "siteId",
                "id",
                "eTag",
            }:
                continue
            with subtests.test(path=path, field=keys, null=null):
                view.clear()
                view[me] = profile
                view[path] = answer
                [batch] = source().permissions(None)
                assert len(batch.documents) == 2
                for doc in batch.documents:
                    if path in (me, sp.SITE_PATH, sp.DRIVES) or (":file:" in doc.root_id) == (
                        path == sp.CHILDREN
                    ):
                        assert not doc.readers
                    elif path in (sp.LIST, sp.DETAIL) and keys[-1] != "id":
                        assert doc.readers  # Quarantining a page leaves the library readable.


@pytest.mark.parametrize("provider", ["onedrive", "sharepoint"])
def test_simulated_answers(provider, monkeypatch, tmp_path, answers):
    monkeypatch.syspath_prepend(str(Path(__file__).parents[2] / "scripts"))
    from live_simulated import onedrive, sharepoint

    module = onedrive if provider == "onedrive" else sharepoint
    with module.fixture(tmp_path, "東京") as (settings, scope, env, reader, revoke, restore):
        for key, value in env.items():
            monkeypatch.setenv(key, value)
        assert requests.get(settings["api_endpoint"] + "/v1.0/me", timeout=5).status_code == 401
        for action in (None, revoke, restore):
            if action:
                action()
            result = testkit.run_sync(
                provider,
                "permissions",
                settings=settings,
                scope=scope,
                permissions="sync",
                readers=(),
            )
            if action == revoke:
                assert not result.documents[0]["body"]["documents"]
            else:
                assert result.documents[0]["body"]["documents"][0]["readers"] == [reader]
    assert any(path.startswith("/v1.0/me?") and status == 200 for path, _, status in answers)
    if provider == "onedrive":
        sizes = {
            body["size"]
            for _, body, status in answers
            if status == 200 and isinstance(body, dict) and "size" in body
        }
        assert sizes == {len("東京".encode())}
