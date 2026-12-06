"""Differential probe for #934: the Notion connector of a base revision against
the working tree, on random worlds of the fake Notion with synced originals and
copies in random order, edits made while a sync runs, 403s and deletes.

    .venv/bin/python tests/notion/probe_synced_copy.py [--base origin/main] [--worlds 400]

Each world runs a content sync, changes between runs (an edit, a trash, a
removal), a second content sync with an edit while it runs, and a listing, once
with each revision, each in its own process. "Shown" pages are those the working
tree reads after a run's other work because only a synced copy shown before
their original reached them (`Tree.shown`). It checks, per run, that the base's
requests (order and arguments) and batches (changes, boundaries, cursors) are
the working tree's first ones, that what follows is of shown pages only, under
the base's last cursor, and upserts only, that both raise the same error, that the listings and
their requests (but for shown pages) are equal, and that nothing the base emits
comes in a later run on the working tree."""

from __future__ import annotations

import argparse
import json
import os
import random
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
CONNECTORS = HERE.parent.parent

#: The page each request is made for; None outside a page (search, roots).
CONTEXT: list[str | None] = [None]


def world(seed: int) -> dict[str, Any]:
    """A random world and scenario, as data both sides build alike."""
    rng = random.Random(seed)
    pages = [f"p{n}" for n in range(rng.randint(1, 3))]
    originals: list[tuple[str, str]] = []
    anchors: list[tuple[str, str, bool]] = []  # (page, block name, inside an original)
    layout: dict[str, list[dict[str, Any]]] = {}
    for page in pages:
        items: list[dict[str, Any]] = [{"kind": "paragraph", "text": f"{page} intro"}]
        for n in range(rng.randint(0, 2)):
            name = f"o{n}"
            originals.append((page, name))
            anchors += [(page, f"{name}c", True), (page, f"{name}t", True), (page, name, True)]
            items.append({"kind": "original", "name": name})
        if rng.random() < 0.5:
            anchors.append((page, "plain", False))
            items.append({"kind": "toggle", "name": "plain"})
        layout[page] = items
    for page in pages:
        for _ in range(rng.randint(0, 2)):
            if originals:
                source = rng.choice(originals)
                if rng.random() < 0.7:
                    source = rng.choice([o for o in originals if o[0] == page] or [source])
                layout[page].append({"kind": "copy", "of": f"{source[0]}/{source[1]}"})
        rng.shuffle(layout[page])
    children = []
    for n in range(rng.randint(0, 5) if anchors else 0):
        page, under, _ = rng.choice(anchors)
        children.append({"name": f"k{n}", "parent": page, "under": under})
    if children and rng.random() < 0.5:
        children.append({"name": "deep", "parent": rng.choice(children)["name"], "under": ""})
    names = [c["name"] for c in children] + pages
    return {
        "seed": seed,
        "layout": layout,
        "children": children,
        "lag": rng.random() < 0.5,
        "hidden": [n for n in names if rng.random() < 0.3],
        "forbidden": [n for n in names if rng.random() < 0.04],
        "between": [
            (rng.choice(["edit", "trash", "remove", "touch"]), rng.choice(names))
            for _ in range(rng.randint(0, 2))
        ],
        "during": (
            rng.choice(["edit", "trash", "add", "add under"]),
            rng.choice(pages),
            rng.choice(names),
        ),
        # Where a page added while the sync runs hangs: a block of an original too.
        "late": rng.choice(anchors)[:2] if anchors else None,
    }


def _blocks(spec: dict[str, Any], page: str, extra: str = "") -> list[dict[str, Any]]:
    from fake_notion import block

    out = []
    for item in spec["layout"][page]:
        if item["kind"] == "paragraph":
            out.append(block("paragraph", item["text"] + extra))
        elif item["kind"] == "toggle":
            out.append(block("toggle", "Plain", name=item["name"]))
        elif item["kind"] == "original":
            name = item["name"]
            out.append(
                block(
                    "synced_block",
                    "",
                    block("paragraph", f"Shared {page}/{name}."),
                    block("column_list", "", block("column", "", name=f"{name}c")),
                    block("toggle", "Open", name=f"{name}t"),
                    name=name,
                )
            )
        else:
            out.append(block("synced_block", synced_from=item["of"]))
    return out


def run_side(spec: dict[str, Any]) -> dict[str, Any]:
    """Build the world, run the scenario, return what happened."""
    sys.path.insert(0, str(HERE))
    from fake_notion import FakeNotion, block, ident
    from notion_kit import Index

    from fyrr_connectors.arrow import rows_to_json
    from fyrr_connectors.notion import changes, client, connector, tree

    notion = FakeNotion()
    notion.user("ada", "Ada Example")
    notion.page("root", title="Handbook")
    real = client.session
    client.session = lambda token: notion.attach(real(token))
    client.time.sleep = notion.sleeps.append
    client.MIN_INTERVAL_SECONDS = 0.0
    os.environ["FYRR_TEST_NOTION_TOKEN"] = notion.token
    for page in spec["layout"]:
        notion.page(page, "root", blocks=[])
    for page in spec["layout"]:
        notion._write(page, _blocks(spec, page))
    for child in spec["children"]:
        notion.page(
            child["name"],
            child["parent"],
            under=child["under"],
            blocks=[block("paragraph", f"Note {child['name']}.")],
        )
    notion.lag = spec["lag"]
    notion.hidden.update(ident(name) for name in spec["hidden"])
    forbidden = {ident(name) for name in spec["forbidden"]}
    notion.fail(
        lambda path, _: any(node in path for node in forbidden), 403, "restricted_resource", 10**6
    )

    # Attribute every request to the page it is made for.
    record = notion.handle

    def handle(method: str, path: str, arguments: Any, headers: Any) -> Any:
        count = len(notion.requests)
        try:
            return record(method, path, arguments, headers)
        finally:
            contexts.extend([CONTEXT[0]] * (len(notion.requests) - count))

    contexts: list[str | None] = []
    notion.handle = handle  # type: ignore[method-assign]

    def setting(method_name: str, pick: Any) -> None:
        original = getattr(tree.Tree, method_name)

        def wrapped(self: Any, *args: Any, **kwargs: Any) -> Any:
            CONTEXT[0] = pick(*args)
            return original(self, *args, **kwargs)

        setattr(tree.Tree, method_name, wrapped)

    setting("page", lambda page_id: page_id)
    setting("scope", lambda ref: ref.id)
    setting("root_of", lambda node, *_: node)
    setting("body", lambda page_id, _text: page_id)
    walk = tree.Tree.walk

    def walking(self: Any, *args: Any, **kwargs: Any) -> Any:
        for visit in walk(self, *args, **kwargs):
            CONTEXT[0] = visit.ref.id
            yield visit

    tree.Tree.walk = walking  # type: ignore[method-assign]
    found = connector.changed

    def searching(*args: Any) -> Any:
        hints = found(*args)
        while True:
            CONTEXT[0] = None
            try:
                yield next(hints)
            except StopIteration:
                return

    connector.changed = searching
    trees: list[Any] = []
    init = tree.Tree.__init__

    def keep(self: Any, *args: Any) -> None:
        init(self, *args)
        trees.append(self)

    tree.Tree.__init__ = keep  # type: ignore[method-assign]
    del changes

    index = Index(notion)
    names = notion.names

    def run(during: Any = None) -> dict[str, Any]:
        start = len(notion.requests)
        trees.clear()
        CONTEXT[0] = None
        emitted, error, cursors, batches = [], None, [], []
        if during is not None:
            during()
        try:
            for batch in index.run(cursor=index.cursor):
                changes = []
                for change in rows_to_json(batch.changes):
                    change["root"] = names.get(change["root_id"], change["root_id"])
                    changes.append(change)
                emitted += changes
                batches.append([changes, batch.cursor])
                index.apply(batch)
                cursors.append(batch.cursor)
        except Exception as caught:
            error = f"{type(caught).__name__}: {caught}"
        shown = sorted(names.get(node, node) for t in trees for node in getattr(t, "shown", set()))
        requests = [
            [method, path, arguments, names.get(context, context) if context else None]
            for (method, path, arguments), context in zip(
                notion.requests[start:], contexts[start:], strict=True
            )
        ]
        return {
            "changes": emitted,
            "error": error,
            "cursors": cursors,
            "batches": batches,
            "shown": shown,
            "requests": requests,
        }

    runs = [run()]
    for action, name in spec["between"]:
        node = ident(name)
        if node not in notion.pages:
            continue
        if action == "edit" and name in spec["layout"]:
            notion._write(name, _blocks(spec, name, " edited"))
            notion._edited(node)
        elif action == "trash":
            notion.trash(name)
        elif action == "remove":
            notion.remove(name)
        else:
            notion._edited(node)
    action, page, name = spec["during"]

    def during() -> None:
        def change() -> None:
            if action == "edit":
                notion._write(page, _blocks(spec, page, " late"))
                notion._edited(ident(page))
            elif action == "trash" and ident(name) in notion.pages:
                notion.trash(name)
            elif action == "add":
                notion.page("late", page, blocks=[block("paragraph", "Late.")])
            elif action == "add under" and spec["late"]:
                parent, under = spec["late"]
                notion.page("late", parent, under=under, blocks=[block("paragraph", "Late.")])

        notion.after(lambda path, _: path.endswith(f"{ident(page)}/children"), change)

    if ident(page) in notion.pages:
        runs.append(run(during))
    else:
        runs.append(run())
    start = len(notion.requests)
    CONTEXT[0] = None
    try:
        listing = index.listing()
    except Exception as caught:
        listing = [f"{type(caught).__name__}: {caught}"]
    return {
        "runs": runs,
        "listing": listing,
        "listing_requests": [
            [method, path, arguments, names.get(context, context) if context else None]
            for (method, path, arguments), context in zip(
                notion.requests[start:], contexts[start:], strict=True
            )
        ],
    }


def run_world(spec: dict[str, Any]) -> dict[str, Any]:
    """`run_side` with every function it wraps put back afterwards."""
    from fyrr_connectors.notion import client, connector, tree

    saved = [
        (tree.Tree, name, getattr(tree.Tree, name))
        for name in ("__init__", "page", "scope", "root_of", "body", "walk")
    ]
    saved += [(connector, "changed", connector.changed), (client, "session", client.session)]
    saved += [(client, "MIN_INTERVAL_SECONDS", client.MIN_INTERVAL_SECONDS)]
    saved += [(client.time, "sleep", client.time.sleep)]
    try:
        return run_side(spec)
    finally:
        for owner, name, value in saved:
            setattr(owner, name, value)


def side(src: Path, specs: list[dict[str, Any]], out: Path) -> None:
    env = dict(os.environ, PYTHONPATH=f"{src}{os.pathsep}{HERE}")
    subprocess.run(
        [sys.executable, __file__, "--side", str(out)],
        input=json.dumps(specs),
        text=True,
        env=env,
        check=True,
        cwd=CONNECTORS,
    )


def compare(base: dict[str, Any], head: dict[str, Any]) -> dict[str, Any]:
    """What differs from the base beyond the shown pages, which the head reads
    after all else a run does: the base's requests and batches (changes, their
    order, boundaries and cursors) must be the head's first ones, and what
    follows them be of shown pages only, with the base's last cursor."""
    found: dict[str, Any] = {"differences": [], "shown": 0, "shown_changes": 0}
    found |= {"shown_requests": 0}
    first: dict[str, int] = {}
    every: set[str] = set()
    for number, (b, h) in enumerate(zip(base["runs"], head["runs"], strict=True)):
        shown = set(h["shown"])
        every |= shown
        found["shown"] += len(shown)
        assert not b["shown"], "the base has no shown pages"

        def line(problem: str, number: int = number) -> None:
            found["differences"].append(f"run {number}: {problem}")

        reads = [r[:3] for r in b["requests"]]
        head_reads = [r[:3] for r in h["requests"]]
        if head_reads[: len(reads)] != reads:
            at = next(i for i, (x, y) in enumerate(zip(reads, head_reads, strict=False)) if x != y)
            line(f"requests differ at {at}: {reads[at]} vs {head_reads[at]}")
        after = h["requests"][len(reads) :]
        if any(r[3] not in shown for r in after):
            line("a request after the base's is not of a shown page")
        found["shown_requests"] += len(after)
        if h["batches"][: len(b["batches"])] != b["batches"]:
            line("the base's batches are not the head's first")
        last = (b["cursors"] or [None])[-1]
        for changes, cursor in h["batches"][len(b["batches"]) :]:
            found["shown_changes"] += len(changes)
            if any(c["root"] not in shown for c in changes) or (last and cursor != last):
                line("a batch after the base's is not of shown pages at its last cursor")
            if any(c["op"] != "upsert" for c in changes):
                line("a batch after the base's deletes")
        if b["error"] != h["error"]:
            line(f"error {b['error']} vs {h['error']}")
        for change in h["changes"]:
            first.setdefault(f"{change['op']} {change['root']}", number)
        for change in b["changes"]:
            key = f"{change['op']} {change['root']}"
            if first.get(key, 99) > number:
                line(f"{key} comes later on the head")
    # The listing looks up by ID what fyrr holds and it does not find: a shown
    # page that the head published is one more.
    listed = [
        [side["listing"], [r[:3] for r in side["listing_requests"] if r[3] not in every]]
        for side in (base, head)
    ]
    if listed[0] != listed[1]:
        found["differences"].append("listing differs")
    return found


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default="origin/main")
    parser.add_argument("--worlds", type=int, default=400)
    parser.add_argument("--first", type=int, default=0)
    parser.add_argument("--side")
    arguments = parser.parse_args()
    if arguments.side:
        specs = json.load(sys.stdin)
        Path(arguments.side).write_text(json.dumps([run_world(spec) for spec in specs]))
        return
    specs = [world(seed) for seed in range(arguments.first, arguments.first + arguments.worlds)]
    with tempfile.TemporaryDirectory() as scratch:
        work = Path(scratch)
        archive = subprocess.run(
            ["git", "archive", arguments.base, "connectors/src"],
            check=True,
            capture_output=True,
            cwd=CONNECTORS.parent,
        ).stdout
        subprocess.run(["tar", "-x", "-C", scratch], input=archive, check=True)
        side(work / "connectors" / "src", specs, work / "base.json")
        side(CONNECTORS / "src", specs, work / "head.json")
        base = json.loads((work / "base.json").read_text())
        head = json.loads((work / "head.json").read_text())
    totals = {"worlds": len(specs), "with shown pages": 0, "shown pages": 0}
    totals |= {"shown changes": 0, "shown requests": 0, "differences": 0}
    totals |= {"base runs with an error": 0, "copy before its original": 0}
    totals |= {"base deletes": 0}
    for spec, b, h in zip(specs, base, head, strict=True):
        found = compare(b, h)
        layout = spec["layout"]
        totals["copy before its original"] += any(
            item["kind"] == "copy"
            and item["of"].startswith(f"{page}/")
            and {"kind": "original", "name": item["of"].split("/")[1]} in items[i:]
            for page, items in layout.items()
            for i, item in enumerate(items)
        )
        totals["with shown pages"] += found["shown"] > 0
        totals["shown pages"] += found["shown"]
        totals["shown changes"] += found["shown_changes"]
        totals["shown requests"] += found["shown_requests"]
        totals["base runs with an error"] += sum(1 for r in b["runs"] if r["error"])
        totals["base deletes"] += sum(
            1 for r in b["runs"] for c in r["changes"] if c["op"] == "delete"
        )
        for line in found["differences"]:
            totals["differences"] += 1
            print(f"world {spec['seed']}: {line}")
    for key, value in totals.items():
        print(f"{key}: {value}")
    sys.exit(1 if totals["differences"] else 0)


if __name__ == "__main__":
    main()
