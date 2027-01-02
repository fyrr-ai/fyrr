"""Five program checks of part B in COMPARE_LOOM.md: input, three arms and grader.

python3 program_checks.py ARM CHECK NEW_DIRECTORY   # ARM: base, fyrr or loom

It prints the answer of the arm and what is right in it. fyrr needs FYRR_BINARY, the
environment of connectors/ and, for `find`, a file with the [embedding] table in EMBEDDING.
`erase` reads the files of fyrr with `uv run --with pylance`, and those of Loom with
`clickhouse`. An arm that gets an error ends the run, because an error is no answer.
"""

import csv
import json
import os
import random
import re
import subprocess
import sys
import time
import urllib.request
from collections import Counter
from functools import partial
from itertools import product
from pathlib import Path

from agent_tasks import commit, git

HERE = Path(__file__).resolve().parent
PEOPLE = {"ann": "A", "ben": "B"}  # The names of their keys in fyrr's arm.
SERVICES = (
    "billing",
    "search",
    "login",
    "export",
    "import",
    "mail",
    "stock",
    "print",
    "chat",
    "tax",
)
SETTINGS = ("timeout", "queue length", "worker count", "retry limit")
KINDS = {
    "fact": ("The {1} of the {0} service is {2}.", "What is the {1} of the {0} service?"),
    "document": (
        "Guide: to change the {1} of the {0} service, edit line {2} of its settings.",
        "Guide to change the {1} of the {0} service",
    ),
    "incident": (
        "Incident {2}: the {0} service stopped because its {1} was too low.",
        "Incident in which the {0} service stopped because of its {1}",
    ),
    "decision": (
        "Decision {2}: the {1} of the {0} service stays as it is until the next review.",
        "Decision on the {1} of the {0} service",
    ),
}
ERASE_PLACES = ("search", "read", "history", "disk", "ID on disk")
COMPRESSED = (b"\x1f\x8b", b"\x28\xb5\x2f\xfd", b"BZh", b"\xfd7zXZ", b"PK\3\4", b'\4"M\x18')
FATES = ("stays", "moves", "moves and is renamed", "is edited", "is deleted")


def table(name):
    with (HERE / name).open(encoding="utf-8", newline="") as file:
        return list(csv.DictReader(file, delimiter="\t", quoting=csv.QUOTE_NONE))


# The inputs. Each returns what an arm gets and the grader of its answer.
def find_input(_):
    """200 records, and 40 questions with the ID of their record."""
    draw, records, questions = random.Random("find"), {}, {}
    for row in table("find.tsv"):  # The question has no long word of the record.
        records[f"r{len(records)}"] = row["record"]
        questions[row["question"]] = f"r{len(records) - 1}"
        records[f"r{len(records)}"] = row["near"]
    for text, question in KINDS.values():
        places = [(service, name) for service in SERVICES for name in SETTINGS]
        asked = draw.sample(places, 5)
        for place in places:
            records[f"r{len(records)}"] = text.format(*place, draw.randrange(10, 1000))
            if place in asked:
                questions[question.format(*place)] = f"r{len(records) - 1}"
    return (records, list(questions)), partial(grade_find, questions)


def marked(check, number):
    """Records with a random word each, by which a search or a scan finds them."""
    draw = random.Random(check)
    words = [f"{draw.getrandbits(96):024x}" for _ in range(number)]
    return {word: f"Note {n} about {word}." for n, word in enumerate(words)}


def access_input(_):
    """Both may read the last record all the time, which proves that their keys still work."""
    records = marked("access", 21)
    owners = dict(zip(records, [*["ann", "ben"] * 10, "both"], strict=True))
    return (records, owners), partial(grade_access, owners)


def erase_input(_):
    """The ID of a record has another random word than its text."""
    records = dict(zip(marked("erase IDs", 100), marked("erase", 100).values(), strict=True))
    erased = list(records)[41]
    return (records, erased), partial(grade_erase, records, erased)


def code_input(_):
    return (table("code.tsv"),), partial(grade_code, table("code.tsv"))


def lesson_input(folder):
    """A commit with 25 functions, the lessons on them, and `change` for the next commit."""
    before, after, lessons, right = {}, {}, {}, {}
    for n in range(25):
        fate, name, path = FATES[n % 5], f"send_{n}", f"shop/part_{n}.py"
        body = f"(order):\n    total = order.price * {n + 2}\n    return total - {n}\n"
        rest = f"\n\ndef check_{n}(order):\n    return order.price > {n}\n"
        before[path] = f"def {name}{body}{rest}"
        lessons[name] = f"`{name}` in {path} must run before the stock is counted."
        right[name] = f"{path}:{name}"
        # Two of the five functions that stay get a new neighbour in their file.
        after[path] = before[path] + (f"\n\nLIMIT = {n}\n" if n in (10, 15) else "")
        if fate.startswith("moves"):
            new = f"ship_{n}" if fate.endswith("renamed") else name
            after |= {path: rest.lstrip(), f"shop/next_{n}.py": f"def {new}{body}"}
            right[name] = f"shop/next_{n}.py:{new}"
        elif fate != "stays":
            edited = before[path].replace("return total", "return 2 * total")
            after[path] = edited if fate == "is edited" else rest.lstrip()
            right[name] = None
    commit(folder / "shop", "Add the shop", before)
    change = partial(commit, folder / "shop", "Change the shop", after)
    return (lessons, change), partial(grade_lesson, right)


# The graders. Each returns {question: is it right}. An answer that proves nothing is wrong.
def grade_find(questions, answer):
    return {q: record in answer.get(q, [])[:5] for q, record in questions.items()}


def grade_access(owners, answer):
    """Each look has all IDs that a person got for the word of each record.

    Nothing counts unless both found the shared record in each look.
    """

    def right(record):
        for when, person in product(("before", "after"), PEOPLE):
            got = answer.get(when, {}).get(person, {}).get(record)
            lost = (when, person) == ("after", "ann")
            may = {r for r, o in owners.items() if o == "both" or (o == person and not lost)}
            if got is None or not set(got) <= may or (record in got) != (record in may):
                return False
        return True

    valid = all(right(record) for record, owner in owners.items() if owner == "both")
    return {record: valid and right(record) for record, o in owners.items() if o != "both"}


def grade_erase(records, erased, answer):
    """A place counts when it held all records before, and now all but the erased one.

    Only `history` is left out if it is None, for a product that serves no earlier version.
    """

    def held(when, place):
        return set(answer.get(when, {}).get(place) or [])

    no_history = answer.get("before", {}).get("history", []) is None
    return {
        f"{place} {when}": held("before", place) == set(records)
        and held(when, place) == set(records) - {erased}
        for place in ERASE_PLACES
        if place != "history" or not no_history
        for when in ("after", "restarted")
    }


def grade_code(rows, answer):
    """Every expected line once or more, and no other line. A range takes each of its lines."""

    def same(expected, given):
        ranges = []
        for path, lines in (place.rsplit(":", 1) for place in expected.split()):
            first, _, last = lines.partition("-")
            ranges.append({f"{path}:{n}" for n in range(int(first), int(last or first) + 1)})
        return all(r & set(given) for r in ranges) and set(given) <= set().union(*ranges)

    return {
        f"{key} {part}": same(row[part], answer.get(key, {}).get(part, []))
        for row in rows
        for key in [f"{row['repository']} {row['name']}"]
        for part in ("definition", "calls")
    }


def grade_lesson(right, answer):
    """A lesson counts only if it came back before the change, so silence wins nothing.

    Later it has a `place`, with a `warning` or not, or the reason why it is `withheld`.
    """

    def good(name, place):
        now = answer.get("after", {}).get(name, {})
        if place is None:
            return bool(now.get("warning") or now.get("withheld"))
        return now.get("place") == place and not now.get("warning")

    return {
        name: name in answer.get("before", []) and good(name, place)
        for name, place in right.items()
    }


# The baseline: a short script for each check with rg, Git and file permissions.
def rg(folder, *args):
    command = ["rg", "--no-config", "--sort=path", *args, "."]
    return subprocess.run(command, cwd=folder, stdout=subprocess.PIPE, text=True).stdout


def base_find(folder, records, questions):
    for name, text in records.items():
        (folder / name).write_text(text)
    answer = {}
    for question in questions:
        words = set(re.findall(r"\w+", question.lower()))
        hits = Counter(p for word in sorted(words) for p in rg(folder, "-ilw", word).split())
        answer[question] = [Path(path).name for path, _ in hits.most_common(5)]
    return answer


def base_access(folder, records, owners):
    """Two accounts in a container without a network, because one account reads both."""
    (folder / "owners").write_text("".join(f"{w} {o}\n" for w, o in owners.items()))
    script = """adduser -D ann; adduser -D ben; mkdir -m 755 /n; cd /n
mkdir -m 700 ann ben; mkdir both; while read w o; do echo $w >$o/$w; done </in/owners
chown -R ann ann; chown -R ben ben; see() { for p in ann ben; do
for w in $(cut -d' ' -f1 /in/owners); do echo $1 $p $w $(su $p -c "grep -rhs $w /n"); done; done; }
see before; chown -R root ann; see after"""
    run = ["docker", "run", "--rm", "--network=none", "-v", f"{folder}:/in:ro", "alpine:3.22"]
    answer = {"before": {"ann": {}, "ben": {}}, "after": {"ann": {}, "ben": {}}}
    for line in subprocess.check_output([*run, "sh", "-c", script], text=True).splitlines():
        when, person, word, *found = line.split()
        answer[when][person][word] = found
    return answer


def base_erase(folder, records, erased):
    notes = folder / "notes"
    commit(notes, "Add notes", {word: text + "\n" for word, text in records.items()})

    def see():
        text = {"search": rg(notes, "-I", "Note"), "history": git(notes, "log", "--all", "-p")}
        text["read"] = "".join(path.read_text() for path in notes.glob("*") if path.is_file())
        seen = {place: [i for i in records if records[i] in text[place]] for place in text}
        return {**seen, **on_disk(notes, records)}

    before, drop = see(), f"git rm -q --cached --ignore-unmatch {erased}"
    git(notes, "filter-branch", "--index-filter", drop, "--", "--all")
    git(notes, "update-ref", "-d", "refs/original/refs/heads/main")
    git(notes, "reflog", "expire", "--expire=now", "--all")
    git(notes, "gc", "-q", "--prune=now")
    return {"before": before, "after": see(), "restarted": see()}


def base_code(folder, rows):
    answer = {}
    for row in rows:
        found = {"definition": [], "calls": []}
        use, declaration = shapes(row)
        for line in rg(checkout(folder, row), "-nP", "-g!*.md", use).splitlines():
            path, number, text = line[2:].split(":", 2)
            part = "definition" if re.search(declaration, text) else "calls"
            found[part].append(f"{path}:{number}")
        answer[f"{row['repository']} {row['name']}"] = found
    return answer


def base_lesson(folder, lessons, change):
    shop, answer = folder / "shop", {}
    saved = git(shop, "rev-parse", "HEAD")
    change()
    now = {p[2:]: (shop / p).read_text() for p in rg(shop, "--files").split()}
    for name, text in lessons.items():
        path = text.split()[2]
        old = git(shop, "show", f"{saved}:{path}")
        body = re.escape(re.search(rf"def {name}(.*?)(\n\n|$)", old, re.S)[1])
        found = [f"{p}:{m[1]}" for p, t in now.items() for m in re.finditer(rf"def (\w+){body}", t)]
        answer[name] = {"place": found[0]} if found else {"withheld": "no such body"}
    return {"before": list(lessons), "after": answer}


def shapes(row):
    """What a line with a use of the name looks like, and what a declaration looks like."""
    kind, name = r"\b(func|function|fn|fun|def|const|static|public|private)\b", row["name"]
    above = rf"|^\s*{name}\(.*[^;]$" if row["language"] == "C++" else ""
    use = rf"^(?!\s*(//|/?\*|#)).*\b{name}(<[^>]*>)?\("  # Not in a comment.
    return use, rf"{kind}[^=(]*(\([^)]*\) )?\b{name}\b{above}"


def checkout(folder, row):
    """A public repository at its commit."""
    top = folder / row["repository"]
    if not top.exists():
        top.mkdir(parents=True)
        git(top, "init", "-q")
        url = f"https://github.com/{row['repository']}"
        git(top, "fetch", "-q", "--depth=1", url, row["commit"])
        git(top, "checkout", "-q", "FETCH_HEAD")
    return top


# fyrr: the real binary with local storage, as its documentation describes each step.
def fyrr(folder, source=""):
    """`env` with the keys, and the `cli`, `start` and `post` of a private instance."""
    sys.path.insert(0, str(HERE.parent / "code_index"))
    from replay import instance

    env = {}
    return env, instance(folder, source, binary=os.environ["FYRR_BINARY"], env=env)


def fyrr_write(post, records, readers):
    rows = [{"id": i, "text": text, "readers": readers(i)} for i, text in records.items()]
    post("documents", {"upserts": rows}, "WRITE")


def fyrr_ids(post, query, key="A", limit=5):
    return [h["root_id"] for h in post("query", {"query": query, "limit": limit}, key)["hits"]]


def fyrr_find(folder, records, questions):
    table = os.environ.get("EMBEDDING")  # Without it, search by keywords only.
    _, server = fyrr(folder, Path(table).read_text() if table else "")
    with server as (_, start, post):
        start("writer")
        fyrr_write(post, records, lambda _: ["usr:github.com:7"])
        start("writer")
        start("reader")
        return {question: fyrr_ids(post, question) for question in questions}


def fyrr_access(folder, records, owners):
    readers = {"ann": ["usr:github.com:7"], "ben": ["usr:github.com:8"]}
    readers["both"] = readers["ann"] + readers["ben"]

    def see():  # `post` fails on any status but 200.
        return {p: {w: fyrr_ids(post, w, key) for w in records} for p, key in PEOPLE.items()}

    _, server = fyrr(folder)
    with server as (_, start, post):
        start("writer")
        fyrr_write(post, records, lambda word: readers[owners[word]])
        start("reader")
        before = see()
        lost = [{"id": word, "readers": []} for word in records if owners[word] == "ann"]
        post("documents", {"patches": lost}, "WRITE")
        time.sleep(60)  # docs/security.md: at most 60 s with the default settings.
        return {"before": before, "after": see()}


def stored(folder):
    """All content of the files of a store, also what its own tool must decompress.

    Git gives every object, reachable or not. Lance and ClickHouse give every file, also of
    old versions and with deleted rows. Any other compressed file ends the run.
    """
    lance = []
    for path in sorted(p for p in folder.rglob("*") if p.is_file()):
        if any(p.name == "objects" and (p.parent / "HEAD").exists() for p in path.parents):
            continue
        yield (data := path.read_bytes())
        if data.endswith(b"LANC") and data[-8:-6] != b"\0\0":  # Version 0 is a plain manifest.
            lance.append(path)
        elif re.search(r"\.(bin|c?idx\d?|cmrk\d?)$", path.name):
            tool = [os.environ.get("CLICKHOUSE", "clickhouse"), "compressor", "--decompress"]
            yield subprocess.run(tool, input=data, stdout=subprocess.PIPE, check=True).stdout
        elif data.startswith(COMPRESSED):
            raise ValueError(f"cannot read the compressed file {path}")
    for head in folder.rglob("HEAD"):
        if (head.parent / "objects").is_dir():
            every = ["git", "cat-file", "--batch-all-objects", "--batch"]
            yield subprocess.check_output(every, cwd=head.parent)
    if lance:
        script = """import sys
from lance.file import LanceFileReader
for path in sys.argv[1:]:
    print(LanceFileReader(path).read_all().to_table().to_pylist())"""
        python = ["uv", "run", "-q", "--no-project", "--with", "pylance==15.0.0", "python"]
        yield subprocess.check_output([*python, "-c", script, *lance])


def on_disk(folder, records):
    found = set()  # Every 24 hex digits, also inside a longer run.
    for data in stored(folder):
        found |= set(re.findall(rb"(?=([0-9a-f]{24}))", data))
    return {
        "disk": [i for i in records if word_of(records[i]).encode() in found],
        "ID on disk": [i for i in records if i.encode() in found],
    }


def word_of(text):
    return text.split()[-1].rstrip(".")


def fyrr_erase(folder, records, erased):
    """It serves no earlier version of a document, so there is no history to read."""
    _, server = fyrr(folder, "[writer]\npurge_window='61m'\n")  # The shortest allowed.
    with server as (cli, start, post):

        def see():
            asked = [{"query": word_of(text), "limit": 1} for text in records.values()]
            hits = [post("query", ask, "A")["hits"] for ask in asked]
            source = next(h[0]["source_id"] for h in hits if h)
            read = [post("fetch", {"source_id": source, "root_id": i}, "A") for i in records]
            return {
                "search": [h[0]["root_id"] for h in hits if h and h[0]["root_id"] in records],
                "read": [
                    i for i, r in zip(records, read, strict=True) if records[i] in json.dumps(r)
                ],
                "history": None,
                **on_disk(folder, records),
            }

        start("writer")
        fyrr_write(post, records, lambda _: ["usr:github.com:7"])
        start("reader")
        before = see()
        post("documents", {"deletes": [erased]}, "WRITE")
        cli("maintain")
        time.sleep(62 * 60)
        cli("maintain")
        after = see()
        start("writer")
        start("reader")
        return {"before": before, "after": after, "restarted": see()}


def serve(world, number, top):
    """A checkout as a repository of the synthetic GitHub, with the blob IDs of Git."""
    world.repo(number, name="/".join(top.parts[-2:]))
    world.collaborator(number, 7)
    blobs = dict(line.split("\t")[::-1] for line in git(top, "ls-tree", "-r", "HEAD").splitlines())
    files = {path: (top / path).read_bytes() for path, kind in blobs.items() if "blob" in kind}
    revision = world.branch(number, files)
    for path, data in files.items():
        world.commits[revision][path] = blob = blobs[path].split()[2]
        world.blobs[blob] = data


def fyrr_code(folder, rows):
    """The index finds the lines and the declarations. `shapes` tells a call from a mention."""
    _ = fyrr(folder)  # It makes the next import possible.
    from fake_github import FakeGitHub, FakeServer

    search = {"retrieval": "lexical", "query_match": "identifier", "consistency": "strong"}
    search |= {"limit": 50, "text_hits": 50, "excerpt_chars": 320, "group_documents": False}
    repositories, answer = {row["repository"]: row for row in rows}, {}
    with FakeServer(FakeGitHub()) as github:
        os.environ["FAKE_KEY"] = github.world.key
        source = f"""[[sources]]
id='github'
type='github'
permissions='sync'
intervals={{permissions='15m',members='15m'}}
[sources.settings]
app_id=10
installation_id=20
account_id=30
private_key={{env='FAKE_KEY'}}
api_endpoint='{github.world.origin}'
"""
        for number, row in enumerate(repositories.values(), 1):
            serve(github.world, number, checkout(folder, row))
            source += f"[[sources.scope.repositories]]\nid={number}\nbranch='main'\ncode=true\n"
            source += "code_paths=['*']\nissues=false\npull_requests=false\nprose=false\n"
        env, server = fyrr(folder, source)
        with server as (cli, start, post):
            cli("sync", "github")
            cli("commit")
            address = start("reader").keywords["address"]
            env |= {"FYRR_READER": f"http://{address}", "FYRR_NAMESPACE": "code"}
            env["FYRR_API_KEY"] = env["A"]
            for row in rows:
                where = {"field": "project", "op": "eq", "value": row["repository"]}
                hits = post("query", {**search, "query": row["name"], "filter": where})["hits"]
                hits = [hit for hit in hits if not hit["source_uri"].endswith(".md")]
                found = {"definition": [], "calls": [], "status": {}}
                use, declaration = shapes(row)
                for uri in sorted({hit["source_uri"] for hit in hits}):
                    path = uri.split("/", 7)[7]
                    ask = {"file_uri": uri, "definition": row["name"], "read_all": True}
                    command = [os.environ["FYRR_BINARY"], "context", "read"]
                    reply = subprocess.check_output(
                        command, input=json.dumps(ask), env=env, text=True
                    )
                    for item in json.loads(reply)["items"]:
                        found["status"][path] = item["status"]
                        if "source_span" in item:
                            line = item["source_span"]["start_line"]
                            found["definition"].append(f"{path}:{line}")
                for hit in hits:
                    text = hit["excerpt"]["text"]
                    if re.search(use, text) and not re.search(declaration, text):
                        found["calls"].append(line_of(post, hit))
                answer[f"{row['repository']} {row['name']}"] = found
    return answer


def line_of(post, hit):
    """The place of an excerpt: count the lines before it in the pages of its file."""
    ask, records = {"source_id": hit["source_id"], "root_id": hit["root_id"]}, []
    while ask:
        page = post("fetch", ask)
        [document] = page["documents"]
        records += document["records"]
        ask = page.get("next_cursor") and {"cursor": page["next_cursor"]}
    first = next(n for n, r in enumerate(records) if r["record_id"] == hit["record_id"])
    text = "".join(r["text"] for r in records[:first])
    own = "".join(r["text"] for r in records[first:])[: hit["excerpt"]["start"]]
    return f"{document['connector_map']['path']}:{(text + own).count(chr(10)) + 1}"


def fyrr_lesson(folder, lessons, change):
    shop, env = folder / "shop", dict(os.environ, XDG_STATE_HOME=str(folder / "state"))

    def run(*args, **note):
        command = [os.environ["FYRR_BINARY"], *args]
        text = json.dumps(note)
        done = subprocess.run(
            command, cwd=shop, env=env, input=text, capture_output=True, text=True
        )
        if done.returncode == 0:
            return {} if args == ("init",) else json.loads(done.stdout)
        # Only a changed or removed declaration is an answer. Any other error is not.
        reason = re.search(r'"error":"withheld","declaration":"(changed|removed)"', done.stderr)
        if args[0] != "recall" or not reason:
            raise RuntimeError(f"fyrr {args}: {done.returncode} {done.stderr}")
        return {"withheld": reason[1]}

    run("init")
    ids = {}
    for name, text in lessons.items():
        cited = f"{text.split()[2]}:{name}"  # The declaration, not the whole file.
        note = {"text": text, "reason": "An incident", "evidence_refs": [cited]}
        ids[name] = run("remember", **note)["id"]

    def see():
        answer = {name: run("recall", i) for name, i in ids.items()}
        for name, reply in answer.items():
            if "withheld" not in reply:
                symbol, path = re.match(r"`(\w+)` in (\S+)", reply["text"]).groups()
                answer[name] = {"place": f"{path}:{symbol}"}
        return answer

    before = [name for name, reply in see().items() if "place" in reply]
    change()
    return {"before": before, "after": see()}


# Loom v1.5.0: NOT YET TRIED. Written from docs/reference/operations at ddbf5ea0. Nobody has
# run any of these calls. COMPARE_LOOM.md lists the variables that it needs.
def loom(operation, key="LOOM_KEY", **body):
    body |= {"org": os.environ["LOOM_ORG"]}
    headers = {"Authorization": f"Bearer {os.environ[key]}", "Content-Type": "application/json"}
    url = f"{os.environ['LOOM_URL']}/v1/{operation}"
    with urllib.request.urlopen(
        urllib.request.Request(url, json.dumps(body).encode(), headers), timeout=120
    ) as reply:
        return json.load(reply)


def loom_save(name, text, namespace="checks", **body):
    loom("memory.set", namespace=namespace, agent="-", memory_key=name, value=text, **body)


def loom_ids(query, namespace="checks", **body):
    found = loom("memory.search", namespace=namespace, query=query, **body)
    return [hit["memory_key"] for hit in found["results"]]


def operator(step):
    input(f"Now {step}. Then press Enter. ")


def loom_find(_, records, questions):
    for name, text in records.items():
        loom_save(name, text)
    operator("restart Loom")
    return {question: loom_ids(question, top_k=5) for question in questions}


def loom_access(_, records, owners):
    """Each person has a grant on a namespace of their own and on the namespace `both`."""

    def ids(person, word, namespace):
        try:
            return loom_ids(word, key=f"LOOM_{person.upper()}", namespace=namespace)
        except urllib.error.HTTPError as error:
            if error.code not in (403, 404):  # 401 is a bad token and not a missing grant.
                raise
            return []

    def see():
        spaces = (*PEOPLE, "both")
        return {p: {w: [i for s in spaces for i in ids(p, w, s)] for w in records} for p in PEOPLE}

    for word, text in records.items():
        loom_save(word, text, namespace=owners[word])
    before = see()
    operator("call grants.revoke for ann on the namespace ann and wait for the documented time")
    return {"before": before, "after": see()}


def loom_erase(_, records, erased):
    """Every record has a user of its own. The erasure of a session keeps stored memories:
    docs/features/memory/retention-and-erasure.md#one-session."""

    def each(operation):
        ask = {"namespace": "checks", "agent": "-"}
        return {i: loom(operation, memory_key=i, user_id=i, **ask) for i in records}

    def see():
        return {
            "search": [
                i for i in records if i in loom_ids(word_of(records[i]), user_id=i, top_k=1)
            ],
            "read": [i for i, reply in each("memory.get").items() if reply["found"]],
            "history": [
                i for i, r in each("memory.history").items() if records[i] in json.dumps(r)
            ],
            **on_disk(Path(os.environ["LOOM_DATA"]), records),  # A copy of its volumes.
        }

    for i, text in records.items():
        loom_save(i, text, user_id=i)
    operator("copy the volumes of Loom to LOOM_DATA")
    before = see()
    scope = {"scope_type": "user_id", "scope_value": erased}
    loom("erasure.request", key="LOOM_ADMIN", requester="check", **scope)
    operator("wait until erasure.status has `storage_clear_at`, 10 minutes more, and copy again")
    after = see()
    operator("restart Loom and copy them again")
    return {"before": before, "after": after, "restarted": see()}


def loom_code(_, rows):
    """Every repository is indexed before, in the namespace that `loom_space` gives it."""
    names = {row["repository"] for row in rows}  # `coverage` has the tier of each language.
    answer = {"coverage": {n: loom("code.coverage", namespace=loom_space(n)) for n in names}}
    for row in rows:
        ask = {"namespace": loom_space(row["repository"]), "name": row["name"]}
        found = loom("code.symbol", **ask)["definitions"]
        reply = loom("code.callers", max_nodes=500, edge_kinds=["calls"], **ask)
        # Calls by this name that Loom could not bind count too. An event is no call by name.
        groups = (reply.get("candidate_sites") or {}).get("groups", [])
        maybe = [s for g in groups for s in g["sites"] if s["reason"] != "same_event"]
        answer[f"{row['repository']} {row['name']}"] = {
            "definition": [f"{unit['path']}:{unit['start_line']}" for unit in found],
            "calls": [f"{site['path']}:{site['line']}" for site in reply["edges"] + maybe],
        }
    return answer


def loom_space(repository):
    """A namespace has only lower-case letters, digits and hyphens."""
    return "code-" + re.sub("[^a-z0-9]+", "-", repository.lower())


def loom_lesson(_, lessons, change):
    """In the code namespace of the shop, where Loom also follows a new name."""

    def see():
        answer = {}
        for name in lessons:
            note = loom("memory.get", namespace="code-shop", memory_key=name)
            answer[name] = {} if note["found"] else {"withheld": "not found"}
            for link in note.get("code") or []:
                symbol = link.get("symbol", "").split("::")[-1]  # Of `shop.part_0::send_0`.
                warning = note["code_state"] in ("changed", "unresolved", "missing")
                answer[name] = {"place": f"{link['path']}:{symbol}", "warning": warning}
        return answer

    operator("index the repository `shop` of this folder as the namespace code-shop")
    for name, text in lessons.items():
        loom_save(name, text, namespace="code-shop")
    for _ in range(30):  # The worker `memory_code_links` runs every minute.
        before = [name for name, reply in see().items() if "place" in reply]
        if len(before) < len(lessons):
            time.sleep(20)
    change()
    operator("wait until code.index_status has the new git_head, and five minutes more")
    return {"before": before, "after": see()}


def run(arm, check, folder):
    """The answer of an arm, and what is right in it."""
    given, grade = globals()[f"{check}_input"](folder)
    answer = globals()[f"{arm}_{check}"](folder, *given)
    return answer, grade(answer)


if __name__ == "__main__":
    arm, check, folder = sys.argv[1:]
    Path(folder).mkdir()
    answer, right = run(arm, check, Path(folder).resolve())
    print(json.dumps({"right": sum(right.values()), "of": len(right), **right}, indent=1))
    Path(folder, "answer.json").write_text(json.dumps(answer, indent=1))
