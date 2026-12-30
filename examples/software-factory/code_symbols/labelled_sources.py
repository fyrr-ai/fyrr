"""Hand labels, independent of any grammar. Offsets count original UTF-8 bytes."""

from dataclasses import dataclass

# Language, file, comment marker, source before/inside/after the annotated declaration,
# expected bare name and signature. Every file also has a commented-out decoy.
MATRIX = [
    ("rust", "lib.rs", "//", "", "fn žluť() {}", "", "žluť", "fn žluť()"),
    ("python", "a.py", "#", "", "def π():\r\n    return 'def ghost()'", "", "π", "def π():"),
    ("javascript", "a.js", "//", "", "function js() {}", "", "js", "function js()"),
    ("typescript", "a.ts", "//", "", "function ts(): void {}", "", "ts", "function ts(): void"),
    ("jsx", "a.jsx", "//", "", "function View(){return <b/>}", "", "View", "function View()"),
    ("tsx", "a.tsx", "//", "", "function Tab(){return <i/>}", "", "Tab", "function Tab()"),
    ("c", "a.c", "//", "", "int cfn(void){return 1;}", "", "cfn", "int cfn(void)"),
    ("cpp", "a.cpp", "//", "", "void cpp() {}", "", "cpp", "void cpp()"),
    ("go", "a.go", "//", "package demo\r\n", "func Go() {}", "", "Go", "func Go()"),
    ("java", "A.java", "//", "class A { ", "void run() {}", " }", "run", "void run()"),
    ("kotlin", "a.kt", "//", "", "fun hello() {}", "", "hello", "fun hello()"),
    ("scala", "A.scala", "//", "", "def scalaFn() = 1", "", "scalaFn", "def scalaFn()"),
    ("csharp", "A.cs", "//", "class A { ", "void Run() {}", " }", "Run", "void Run()"),
    ("swift", "a.swift", "//", "", "func swiftFn() {}", "", "swiftFn", "func swiftFn()"),
    ("php", "a.php", "//", "", "function phpFn() {}", "", "phpFn", "function phpFn()"),
    ("ruby", "a.rb", "#", "class A; ", "def rubyFn; end", "; end", "rubyFn", "def rubyFn"),
    ("lua", "a.lua", "--", "", "function luaFn() end", "", "luaFn", "function luaFn()"),
    ("shell", "script.sh", "#", "", "deploy() { :; }", "", "deploy", "deploy()"),
    ("zig", "extra.zig", "//", "", "fn extra() void {}", "", "extra", "fn extra() void"),
]


@dataclass
class File:
    path: str
    data: bytes
    facts: list
    repo: str = "demo"
    reader: str = "usr:ann"
    generated: bool = False
    coverage: str = "ok"
    version: str = "manual-v1"


def symbol(language, qualified, signature, *ranges, kind="function", source="syntax"):
    parent, _, name = qualified.rpartition(".")
    return dict(
        language=language,
        qualified_name=qualified,
        symbol_name=name,
        signature=signature,
        kind=kind,
        enclosing_symbol=parent,
        match_source=source,
        ranges=ranges,
    )


def matrix():
    for lang, path, comment, before, text, after, name, signature in MATRIX:
        header = "<?php\r\n" if lang == "php" else ""
        prefix = (
            header + comment + " π " + text.replace(name, "ghost").splitlines()[0] + "\r\n" + before
        ).encode()
        parent = before.startswith("class")
        fact = symbol(
            lang,
            "A." + name if parent else name,
            signature,
            (len(prefix), len(prefix) + len(text.encode())),
            kind="method" if parent else "function",
        )
        data = prefix + (text + after).encode()
        facts = [fact]
        if parent:
            start = len(prefix) - len(before.encode())
            facts.insert(0, symbol(lang, "A", "class A", (start, len(data)), kind="class"))
        yield File(path, data, facts)


LONG = "z" * 64
NAMES = [f"probe{i:02}" for i in range(50)]


def corpus():
    yield from matrix()
    data = b""
    facts = []
    for name in NAMES:
        sig = f"def {name}():"
        line = f"{sig} pass".encode()
        facts.append(symbol("python", name, sig, (len(data), len(data) + len(line))))
        data += line + b"\n"
    yield File("comments.py", ("# " + " ".join(NAMES)).encode(), [])
    yield File("one.py", data, facts)
    yield File("copy.py", data, facts, generated=True)
    yield File("denied.py", data, facts, repo="other", reader="usr:ben")
    data = f"fn {LONG}() {{\n".encode() + "  // čaj\n".encode() * 500 + b"  needle();\n}"
    yield File("big.rs", data, [symbol("rust", LONG, f"fn {LONG}()", (0, len(data)))])
    data = b"from a import pi as alias\ndef outer():\n    def inner(): pass\ndef unfinished("
    yield File(
        "nested.py",
        data,
        [
            symbol("python", "alias", "from a import pi as alias", (0, 25), kind="import"),
            symbol("python", "outer", "def outer():", (26, 60)),
            symbol("python", "outer.inner", "def inner():", (43, 60)),
        ],
        coverage="partial",
    )
    data = b"class B { void run() {} void run(int x) {} }"
    yield File(
        "B.java",
        data,
        [
            symbol("java", "B", "class B", (0, len(data)), kind="class"),
            symbol("java", "B.run", "void run()", (10, 23), kind="method"),
            symbol("java", "B.run", "void run(int x)", (24, 42), kind="method"),
        ],
    )
    data = b"<script lang='ts'>const q = sql`SELECT ${column} FROM orders`;</script>"
    yield File(
        "App.vue",
        data,
        [
            symbol("typescript", "q", "const q", (18, 62), kind="variable"),
            symbol("sql", "q.orders", "SELECT  FROM orders", (32, 39), (48, 60), kind="query"),
        ],
    )
    yield File("unknown.raw", b"unparsed", [], coverage="unavailable")
