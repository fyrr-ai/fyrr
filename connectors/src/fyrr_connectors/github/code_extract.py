"""Revision-local syntax. Offsets refer to the unmodified Git blob, including CRLF."""

from __future__ import annotations

import json
import re
import time
from functools import cache
from importlib import import_module
from pathlib import PurePosixPath
from typing import TYPE_CHECKING, Any

from ..arrow import Location, Section
from ..validate import MAX_CONNECTOR_MAP_BYTES

if TYPE_CHECKING:
    from tree_sitter import Language, Node, Query, Range

# Bump both for shared changes, only the affected version for language-specific rules.
EXTRACTOR_VERSION = "ts-7"
NOTEBOOK_VERSION = "ts-8"
PARSE_BYTES = 256 * 1024
SECTION_BYTES = 4096
_LANGUAGES = {
    ".rs": "rust",
    ".py": "python",
    ".pyw": "python",
    ".ipynb": "ipynb",
    ".pyi": "python",
    ".ts": "typescript",
    ".tsx": "tsx",
    ".kt": "kotlin",
    ".kts": "kotlin",
    ".cs": "csharp",
    ".php": "php",
    ".vue": "vue",
    ".svelte": "svelte",
    ".astro": "astro",
    ".tf": "hcl",
    ".tfvars": "hcl",
    ".hcl": "hcl",
    ".js": "javascript",
    ".mjs": "javascript",
    ".cjs": "javascript",
    ".jsx": "jsx",
    ".c": "c",
    ".cpp": "cpp",
    ".cc": "cpp",
    ".cxx": "cpp",
    ".hpp": "cpp",
    ".hxx": "cpp",
    ".ipp": "cpp",
    ".inl": "cpp",
    ".scala": "scala",
    ".sc": "scala",
    ".swift": "swift",
    ".lua": "lua",
    ".go": "go",
    ".java": "java",
    ".rb": "ruby",
    ".rake": "ruby",
    ".gemspec": "ruby",
    ".sh": "shell",
    ".bash": "shell",
    ".bats": "shell",
    ".sql": "sql",
    ".css": "css",
    ".toml": "toml",
    ".md": "markdown",
    ".yaml": "yaml",
    ".yml": "yaml",
    ".json": "json",
}
# Definition nodes from the grammars' tags queries. Capture each declaration once.
_C_TAGS = """(function_definition) @function
    (struct_specifier name: (_) body: (_)) @struct
    (union_specifier name: (_) body: (_)) @union
    (enum_specifier name: (_) body: (_)) @enum"""
_TAGS = {
    "c": _C_TAGS,
    "cpp": _C_TAGS
    + """
        (namespace_definition name: (_)) @module
        (class_specifier name: (_) body: (_)) @class""",
    "scala": """(class_definition) @class (object_definition) @object
        (enum_definition) @enum (trait_definition) @trait
        (function_definition) @function (function_declaration) @method""",
    "swift": """(class_declaration) @class (protocol_declaration) @protocol
        (function_declaration) @function (protocol_function_declaration) @method""",
    "ruby": """(class) @class (module) @module (method) @method (singleton_method) @method""",
    "lua": "(function_declaration) @function",
    "shell": "(function_definition) @function",
    "sql": """(create_table (object_reference)) @table
        [(relation (object_reference) @table_reference)
         (insert (object_reference) @table_reference)
         (from (object_reference) @table_reference)]""",
    "markdown": """(atx_heading heading_content: (inline)) @heading
        (setext_heading) @heading""",
    "yaml": """(document [(block_node (block_mapping) @mapping)
                         (flow_node (flow_mapping) @mapping)])""",
    "hcl": """(config_file (body (attribute) @attribute))
        ((config_file (body (block (identifier) @_filter . (string_lit) . (block_start)) @variable))
         (#eq? @_filter "variable"))""",
    "dockerfile": "(from_instruction as: (image_alias)) @stage",
    "make": """((rule (targets . (word) @_filter .)) @target
        (#not-match? @_filter "^[.]"))""",
    "rust": """(function_item) @function (function_signature_item) @method
        (impl_item) @impl (struct_item) @struct (trait_item) @trait (mod_item) @module
        (union_item) @union (enum_item) @enum (type_item) @type (macro_definition) @macro""",
    "python": "(class_definition) @class (function_definition) @function",
    "typescript": """(class_declaration) @class (function_declaration) @function
        (abstract_class_declaration) @class (abstract_method_signature) @method
        (module) @module (internal_module) @module
        (method_definition) @method (interface_declaration) @interface
        (method_signature) @method (function_signature) @function
        (type_alias_declaration) @type (enum_declaration) @enum""",
    "javascript": """(class_declaration) @class (method_definition) @method
        (function_declaration) @function (generator_function_declaration) @function
        (variable_declarator name: (identifier)
            value: [(arrow_function) (function_expression) (generator_function)]) @function""",
    "go": """(function_declaration) @function (method_declaration) @method
        (method_elem) @method (type_spec) @type (type_alias) @type""",
    "java": """(class_declaration) @class (interface_declaration) @interface
        (record_declaration) @record (enum_declaration) @enum
        (constructor_declaration) @constructor (method_declaration) @method""",
    "csharp": """(namespace_declaration) @module (file_scoped_namespace_declaration) @module
        (class_declaration) @class (struct_declaration) @struct (record_declaration) @record
        (interface_declaration) @interface (enum_declaration) @enum
        (constructor_declaration) @constructor (method_declaration) @method
        (local_function_statement) @function""",
    "kotlin": """(class_declaration "class") @class (class_declaration "interface") @interface
        (object_declaration) @object (function_declaration) @function (type_alias) @type""",
    "php": """(namespace_definition name: (namespace_name)) @module
        (class_declaration) @class (interface_declaration) @interface
        (trait_declaration) @trait (enum_declaration) @enum
        (function_definition) @function (method_declaration) @method""",
}


def identify(path: str, prefix: bytes) -> str:
    name = PurePosixPath(path)
    if name.name == "Makefile":
        return "make"
    if name.name == "Dockerfile":
        return "dockerfile"
    if name.name in {"Gemfile", "Rakefile"}:
        return "ruby"
    if name.name == ".bashrc":
        return "shell"
    suffix = name.suffix.lower()
    if suffix == ".h":
        return "cpp" if re.search(rb"\b(namespace|template|class)\b", prefix) else "c"
    if suffix in _LANGUAGES:
        return _LANGUAGES[suffix]
    if prefix.startswith(b"#!"):
        line = prefix.partition(b"\n")[0]
        if re.search(rb"\bpython[0-9.]*\b", line):
            return "python"
        if re.search(rb"\b(ba|z)?sh\b", line):
            return "shell"
    return "unknown"


def _load_grammar(key: str, module: str, factory: str) -> tuple[Language, Query] | None:
    from tree_sitter import Language, Query

    try:
        language = Language(getattr(import_module(module), factory)())
    except (ImportError, AttributeError, TypeError, ValueError):
        return None
    return language, Query(language, _TAGS["typescript" if key == "tsx" else key])


@cache
def _grammars() -> dict[str, tuple[Language, Query] | None]:
    try:
        import_module("tree_sitter")
    except ImportError:
        return {}
    # Cache each language independently, including missing optional packages.
    result: dict[str, tuple[Language, Query] | None] = {}
    for key, module, factory in (
        ("rust", "tree_sitter_rust", "language"),
        ("python", "tree_sitter_python", "language"),
        ("typescript", "tree_sitter_typescript", "language_typescript"),
        ("tsx", "tree_sitter_typescript", "language_tsx"),
        ("javascript", "tree_sitter_javascript", "language"),
        ("go", "tree_sitter_go", "language"),
        ("java", "tree_sitter_java", "language"),
        ("csharp", "tree_sitter_c_sharp", "language"),
        ("kotlin", "tree_sitter_kotlin", "language"),
        ("php", "tree_sitter_php", "language_php"),
        ("c", "tree_sitter_c", "language"),
        ("cpp", "tree_sitter_cpp", "language"),
        ("scala", "tree_sitter_scala", "language"),
        ("swift", "tree_sitter_swift", "language"),
        ("ruby", "tree_sitter_ruby", "language"),
        ("lua", "tree_sitter_lua", "language"),
        ("shell", "tree_sitter_bash", "language"),
        ("sql", "tree_sitter_sql", "language"),
        ("yaml", "tree_sitter_yaml", "language"),
        ("markdown", "tree_sitter_markdown", "language"),
        ("hcl", "tree_sitter_hcl", "language"),
        ("make", "tree_sitter_make", "language"),
        ("dockerfile", "tree_sitter_dockerfile", "language"),
    ):
        result[key] = _load_grammar(key, module, factory)
    result["jsx"] = result["javascript"]
    return result


def version(language: str, *, oversized: bool = False) -> str:
    grammars = _grammars()
    if not grammars:
        return "text-" + EXTRACTOR_VERSION
    rules = EXTRACTOR_VERSION
    if language == "ipynb" and not oversized and grammars.get("python"):
        rules = NOTEBOOK_VERSION
    # Invalidate fallback records when an installation gains a grammar.
    missing = sum(1 << i for i, grammar in enumerate(grammars.values()) if grammar is None)
    return f"{rules}-{missing:x}" if missing else rules


def _go_receiver(node: Node) -> Node | None:
    # A method is a sibling of its receiver type, even for *Cup[T].
    receiver = node.child_by_field_name("receiver")
    if not receiver:
        return None
    param = next((c for c in receiver.named_children if c.type == "parameter_declaration"), None)
    target = param.child_by_field_name("type") if param else None
    if target and target.type == "pointer_type":
        target = target.named_child(target.named_child_count - 1)
    if target and target.type == "generic_type":
        target = target.child_by_field_name("type")
    return target if target and target.type == "type_identifier" else None


def _c_function_name(node: Node) -> Node | None:
    # Follow the declarator, never the return type or identifiers in parameters.
    while node.type not in {
        "identifier",
        "field_identifier",
        "qualified_identifier",
        "destructor_name",
        "operator_name",
        "operator_cast",
        "template_function",
    }:
        if node.type in {"reference_declarator", "parenthesized_declarator"}:
            child = next((c for c in node.named_children if not c.is_extra), None)
        else:
            child = node.child_by_field_name("declarator")
        if child is None:
            return None
        node = child
    return node


def _scoped_name(data: bytes, node: Node) -> list[str]:
    if node.type == "operator_cast":
        # Keep pointer and reference qualifiers on the target type, but not () const.
        declarator = node.child_by_field_name("declarator")
        while declarator:
            if declarator.type == "abstract_function_declarator":
                return [data[node.start_byte : declarator.start_byte].decode().rstrip()]
            declarator = next(
                (c for c in declarator.named_children if c.type.startswith("abstract_")), None
            )
    # Preserve the signature verbatim but omit spaces and comments around ::, . and :.
    if node.type in {
        "qualified_identifier",
        "object_reference",
        "nested_namespace_specifier",
        "scope_resolution",
        "method_index_expression",
        "dot_index_expression",
    }:
        return [
            part for c in node.named_children if not c.is_extra for part in _scoped_name(data, c)
        ]
    return [data[node.start_byte : node.end_byte].decode()]


# Scan the original bytes. Quoted attributes can contain '>' or even a complete tag.
_TAG = re.compile(
    rb"""\{|<!--.*?(?:-->|\Z)|<(/?[a-z][\w:.-]*)(?=[\s/>])((?:[^<>"']|"[^"]*"|'[^']*')*+)>""",
    re.I | re.S,
)
_ATTR = re.compile(rb"""([\w:.-]+)(?:\s*=\s*("[^"]*"|'[^']*'|[^\s>]+))?""")
# Consume escapes even outside strings so a run of escaped quotes cannot restart
# a failed string match at every quote. Only template literals span raw newlines.
_LITERAL = (
    rb"""\\["']|//[^\n]*|/\*.*?(?:\*/|\Z)"""
    rb"""|(?<=[(=,:])\s*/(?![*/])(?:\\.|[^\\/\r\n])++/"""
    rb"""|(["'])(?:\\(?:\r\n|.)|(?!\1)[^\\\r\n])*+\1|`(?:\\.|[^`\\])*+(?:`|\Z)"""
)
_OPEN_SCRIPT = re.compile(rb"<script(?=[\s/>])", re.I)
_CLOSE_SCRIPT = re.compile(rb"</script\s*>", re.I)
_SCRIPT = re.compile(
    _LITERAL + b"|" + _OPEN_SCRIPT.pattern + b"|" + _CLOSE_SCRIPT.pattern, re.I | re.S
)
_EXPRESSION = re.compile(_LITERAL + rb"|[{}]", re.S)
_FINAL_SCRIPT = re.compile(rb"</script\s*>\s*\Z", re.I)
_STYLE = re.compile(rb"</style\s*>", re.I)
_FENCE = re.compile(rb"^---[ \t]*\r?$", re.M)


def _script_end(data: bytes, pos: int, deadline: float) -> re.Match[bytes] | None:
    saw_close = False
    for token in _SCRIPT.finditer(data, pos):
        if time.monotonic() >= deadline:
            return None
        if token[0].startswith(b"</"):
            return token
        if saw_close and b"<script" in token[0].lower():
            return None
        # A comment or misidentified quote can swallow a block boundary.
        # Fail closed if a new script starts before we find a definite end.
        if close := _CLOSE_SCRIPT.search(data, token.start(), token.end()):
            saw_close = True
            if _OPEN_SCRIPT.search(data, close.end(), token.end()):
                return None
            if token[0].startswith(b"//") and re.compile(rb"\s*\Z").match(data, token.end()):
                return _FINAL_SCRIPT.search(data, token.start())
    return None


def _component_blocks(
    data: bytes, language: str, deadline: float
) -> list[tuple[int, int, str]] | None:
    blocks = []
    pos = depth = 0
    if language == "astro" and (opening := _FENCE.match(data)):
        closing = _FENCE.search(data, opening.end())
        if not closing:
            return None
        blocks.append((opening.end(), closing.start(), "typescript"))
        pos = closing.end()
    while tag := _TAG.search(data, pos):
        if time.monotonic() >= deadline:
            return None
        pos = tag.end()
        if tag[0] == b"{":
            if language == "vue" and depth and not data.startswith(b"{{", tag.start()):
                continue
            # A template expression can itself contain a string of HTML.
            braces = 1
            for token in _EXPRESSION.finditer(data, pos):
                if time.monotonic() >= deadline:
                    return None
                braces += (token[0] == b"{") - (token[0] == b"}")
                if not braces:
                    pos = token.end()
                    break
            else:
                return None
            continue
        if not tag[1] or tag[2].endswith(b"/"):
            continue
        name = tag[1].lower()
        if name == b"template":
            depth += 1
        elif name == b"/template":
            depth = max(0, depth - 1)
        elif name == b"style":
            end = _STYLE.search(data, pos)
            if not end:
                return None
            pos = end.end()
        elif name == b"script":
            end = _script_end(data, pos, deadline)
            if not end:
                return None
            if not depth:
                attrs = {k.lower(): v.strip(b"\"'").lower() for k, v in _ATTR.findall(tag[2])}
                lang = attrs.get(b"lang", b"ts" if language == "astro" else b"js")
                if lang in {b"js", b"ts"} and attrs.get(b"type", b"module") in {
                    b"module",
                    b"text/javascript",
                    b"application/javascript",
                }:
                    blocks.append(
                        (pos, end.start(), "typescript" if lang == b"ts" else "javascript")
                    )
            pos = end.end()
    return blocks


# The YAML scanner has a fixed stack. Maps and sequences can share a column,
# and error recovery can recognize block indicators anywhere on a line.
_YAML_BLOCK = re.compile(rb"(?:\xef\xbb\xbf)?(?:---[ \t])?(?:[ \t]|[-?:](?=[ \t])){80}")
_YAML_INDICATOR = re.compile(rb"[-?:][ \t]++")


def _deep_yaml(data: bytes, deadline: float) -> bool:
    for line in data.splitlines():
        if len(line) < 80:
            continue
        if _YAML_BLOCK.match(line):
            return True
        count = int(line.endswith((b"-", b"?", b":")))
        run = end = 0
        for marker in _YAML_INDICATOR.finditer(line):
            count += 1
            run = run + 1 if marker.start() == end else 1
            end = marker.end()
            if run >= 50 or count >= 80:
                return True
    depth = 0
    for byte in data:
        if byte in b"[{":
            depth += 1
            if depth >= 100:
                return True
        elif depth and byte in b"]}":
            depth -= 1
    return time.monotonic() >= deadline


_Symbols = dict[int, dict[str, Any]]


def _cell_source(data: bytes, parts: Any, starts: Any, deadline: float) -> tuple[bytes, list[int]]:
    if isinstance(parts, str):
        parts, starts = [parts], [starts]
    if not isinstance(parts, list):
        raise ValueError

    # Escaped bytes have no verbatim location. Each token starts a new
    # run, so a span crossing even two adjacent strings has a gap.
    locations: list[int] = []
    for part, raw in zip(parts, starts, strict=True):
        if not isinstance(part, str):
            raise ValueError
        for i, char in enumerate(part):
            if i % 4096 == 0 and time.monotonic() >= deadline:
                raise TimeoutError
            width = len(char.encode())
            if data[raw] == ord("\\"):
                locations.extend([-1] * width)
                if data[raw + 1] == ord("u"):
                    raw += 12 if width == 4 else 6  # A surrogate pair uses two escapes.
                else:
                    raw += 2
            else:
                locations.extend(range(raw, raw + width))
                raw += width
    return "".join(parts).encode(), locations


# After validation, pair keys and values with tokens in document order. Reject
# duplicate keys because a dict would silently discard one of the source offsets.
_PYTHON_KERNELS = {"python", "python3", "ipython"}
_JSON_STRING = re.compile(rb'"(?:[^"\\]++|\\.)*+"')


@cache
def _cell_query(grammar: Language) -> Query:
    from tree_sitter import Query

    # Tree-sitter accepts empty suites such as a trailing "def f():" or "if x:".
    return Query(grammar, _TAGS["python"] + " (block) @_block")


def _notebook(data: bytes, deadline: float) -> tuple[_Symbols, str | None]:
    def check_time() -> None:
        if time.monotonic() >= deadline:
            raise TimeoutError

    def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        check_time()
        obj = dict(pairs)
        if len(obj) != len(pairs):
            raise ValueError
        return obj

    def invalid_constant(_: str) -> None:
        raise ValueError

    tokens = _JSON_STRING.finditer(data)

    def offsets(value: Any, depth: int = 0) -> Any:
        check_time()
        if depth > 64:
            raise ValueError
        if isinstance(value, str):
            return next(tokens).start() + 1
        if isinstance(value, list):
            return [offsets(item, depth + 1) for item in value]
        if isinstance(value, dict):
            result = {}
            for key, item in value.items():
                next(tokens)  # key
                result[key] = offsets(item, depth + 1)
            return result
        return None

    try:
        check_time()
        book = json.loads(data, object_pairs_hook=unique, parse_constant=invalid_constant)
        check_time()
        if not isinstance(book, dict) or not isinstance(book.get("cells"), list):
            raise ValueError
        metadata = book.get("metadata", {})
        if not isinstance(metadata, dict):
            raise ValueError
        for field, key in (("kernelspec", "language"), ("language_info", "name")):
            info = metadata.get(field, {})
            if not isinstance(info, dict):
                raise ValueError
            language = info.get(key, "python")
            if not isinstance(language, str) or language.lower() not in _PYTHON_KERNELS:
                return {}, "unsupported_grammar"

        positions = offsets(book)["cells"]
        symbols: _Symbols = {}
        partial = None
        previous = total = 0
        line = 1
        for cell, position in zip(book["cells"], positions, strict=True):
            check_time()
            if not isinstance(cell, dict):
                raise ValueError
            if cell.get("cell_type") != "code":
                continue
            source, locations = _cell_source(
                data, cell.get("source"), position.get("source"), deadline
            )
            check_time()
            if not source:
                continue
            found, reason = _parse(source, "ipynb", deadline)
            total += len(found)
            if total > 512:
                return {}, "parse_limit"
            if reason == "incomplete_parse":
                partial = reason
                continue
            if reason:
                return {}, reason
            for start, symbol in found.items():
                check_time()
                span = symbol["source_span"]
                end = span["end_byte"]
                original = locations[start]
                stop = original + end - start
                # Python signatures are prefixes of their definition.
                if (
                    original < 0
                    or locations[end - 1] != stop - 1
                    or data[original:stop] != source[start:end]
                ):
                    partial = "incomplete_parse"
                    continue
                # A verbatim JSON string cannot contain a physical newline.
                line += data.count(b"\n", previous, original)
                previous = original
                span.update(start_byte=original, end_byte=stop, start_line=line, end_line=line)
                symbols[original] = symbol
        check_time()
        return symbols, partial
    except (ValueError, RecursionError):
        return {}, "incomplete_parse"
    except TimeoutError:
        return {}, "parse_limit"


def _definitions(data: bytes, language: str, embedded: _Symbols) -> tuple[_Symbols, str | None]:
    grammars = _grammars()
    if not grammars:
        return {}, "missing_extra"
    component = language in {"vue", "svelte", "astro"}
    if not component and language != "ipynb" and language not in grammars:
        return {}, "unsupported_grammar"
    if len(data) > PARSE_BYTES:
        return {}, "parse_limit"
    deadline = time.monotonic() + 0.25
    if language == "ipynb":
        return _notebook(data, deadline)
    if language == "yaml" and _deep_yaml(data, deadline):
        return {}, "parse_limit"
    if not component:
        return _parse(data, language, deadline, embedded=embedded)
    blocks = _component_blocks(data, language, deadline)
    if time.monotonic() >= deadline:
        return {}, "parse_limit"
    if blocks is None:
        return {}, "incomplete_parse"
    if not blocks:
        return {}, "unsupported_grammar"

    from tree_sitter import Range

    previous = row = line_start = 0

    def point(offset: int) -> tuple[int, int]:
        nonlocal previous, row, line_start
        if lines := data.count(b"\n", previous, offset):
            row += lines
            line_start = data.rfind(b"\n", previous, offset) + 1
        previous = offset
        return row, offset - line_start

    symbols = {}
    for start, end, lang in blocks:
        if time.monotonic() >= deadline:
            return {}, "parse_limit"
        if start == end:
            continue
        # A separate parser per range keeps scopes and syntax errors local to one script.
        region = Range(point(start), point(end), start, end)
        found, reason = _parse(data, lang, deadline, region)
        if reason:
            return {}, reason
        symbols.update(found)
        if len(symbols) > 512:
            return {}, "parse_limit"
    return symbols, None


def _make_end(data: bytes, rule: Node) -> int:
    # The grammar attaches following conditionals to the recipe, even when
    # they define separate targets. Keep conditionals containing only commands.
    recipe = next((child for child in rule.named_children if child.type == "recipe"), None)
    if recipe:
        for branch in recipe.named_children:
            if branch.type != "conditional":
                continue
            pending = [branch]
            while pending:
                child = pending.pop()
                if child.type == "rule":
                    prefix = data[rule.start_byte : branch.start_byte]
                    return rule.start_byte + len(prefix.rstrip(b" \t\r\n"))
                pending.extend(child.named_children)
    return min(rule.end_byte, len(data))


_SQL_LITERALS = {
    "python": """((call function: (attribute attribute: (identifier) @_filter)
            arguments: (argument_list . (string) @_sql))
         (#eq? @_filter "execute"))""",
    "shell": """((command name: (command_name) @_command . argument: (word) @_filter .
            argument: [(raw_string) (string)] @_sql)
         (#eq? @_command "psql") (#eq? @_filter "-c"))""",
}


@cache
def _literal_query(grammar: Language, language: str) -> Query:
    from tree_sitter import Query

    return Query(grammar, _SQL_LITERALS[language])


def _sql_range(data: bytes, language: str, literal: Node) -> Range | None:
    from tree_sitter import Range

    start, end = literal.start_byte, literal.end_byte
    if data[start] not in b"\"'" or b"\\" in data[start:end]:
        return None
    if language == "python":
        # No prefixes (including f-strings). Both triple and single quotes are verbatim.
        opening, closing = literal.child(0), literal.child(literal.child_count - 1)
        if opening.end_byte >= closing.start_byte:
            return None
        return Range(opening.end_point, closing.start_point, opening.end_byte, closing.start_byte)
    # Bash can split a single word into sibling nodes across a line continuation.
    if data[end : end + 1] == b"\\" or data[start - 1] not in b" \t":
        return None
    if literal.type == "string" and any(c.type != "string_content" for c in literal.named_children):
        return None
    if end - start <= 2:
        return None
    a, b = literal.start_point, literal.end_point
    return Range((a.row, a.column + 1), (b.row, b.column - 1), start + 1, end - 1)


def _yaml_scalar(node: Node | None) -> Node | None:
    if node and node.type == "flow_node":
        for child in node.named_children:
            if child.type in {"plain_scalar", "single_quote_scalar", "double_quote_scalar"}:
                return child
    return None


def _yaml_captures(data: bytes, mappings: list[Node], deadline: float) -> dict[str, list[Node]]:
    def pairs(mapping: Node) -> list[tuple[bytes, Node]]:
        result = []
        for pair in mapping.named_children:
            if time.monotonic() >= deadline:
                break
            key = _yaml_scalar(pair.child_by_field_name("key"))
            if key and key.end_byte - key.start_byte <= 256:
                text = data[key.start_byte : key.end_byte]
                if key.type != "plain_scalar":
                    text = text[1:-1]
                if text != b"<<":
                    result.append((text, pair))
        return result

    def value_of(pair: Node, types: set[str]) -> Node | None:
        value = pair.child_by_field_name("value")
        if not value:
            return None
        return next((child for child in value.named_children if child.type in types), None)

    # Only descend into jobs or resource metadata. Never expand aliases or merge keys.
    captures: dict[str, list[Node]] = {}
    mapping_types = {"block_mapping", "flow_mapping"}
    for mapping in mappings:
        entries = pairs(mapping)
        keys = {key for key, _ in entries}
        resource = {b"apiVersion", b"kind", b"metadata"} <= keys
        container = b"metadata" if resource else b"jobs"
        group = next((pair for key, pair in entries if key == container), None)
        nested = value_of(group, mapping_types) if group else None
        if not nested:
            captures.setdefault("key", []).extend(pair for _, pair in entries)
        elif resource:
            captures.setdefault("resource", []).extend(
                item for field, item in pairs(nested) if field == b"name"
            )
        else:
            captures.setdefault("job", []).extend(
                item for _, item in pairs(nested) if value_of(item, mapping_types | {"alias"})
            )
    return captures


def _parse(
    data: bytes,
    language: str,
    deadline: float,
    region: Range | None = None,
    *,
    embedded: _Symbols | None = None,
) -> tuple[_Symbols, str | None]:
    parser = _grammars().get("python" if language == "ipynb" else language)
    if parser is None:
        return {}, "missing_extra"
    from tree_sitter import Parser, QueryCursor

    grammar, query = parser
    if language == "ipynb":
        query = _cell_query(grammar)
    # These line grammars require a final LF. Never publish that sentinel.
    source = data
    if language in {"make", "dockerfile", "markdown"} and not data.endswith(b"\n"):
        source += b"\n"
    engine = Parser(grammar)
    if region:
        engine.included_ranges = [region]
    try:
        root = engine.parse(
            lambda offset, _: source[offset : offset + 4096],
            progress_callback=lambda *_: time.monotonic() >= deadline,
        ).root_node
    except ValueError:
        return {}, "parse_limit"
    if root.has_error:
        return {}, "incomplete_parse"
    cursor = QueryCursor(query, match_limit=1024)
    captures = cursor.captures(root, progress_callback=lambda _: time.monotonic() >= deadline)
    captures.pop("_filter", None)
    blocks = captures.pop("_block", ())
    if language == "yaml":
        captures = _yaml_captures(data, captures.get("mapping", []), deadline)
    if language == "sql" and region is None:
        captures.pop("table_reference", None)
    if (
        cursor.did_exceed_match_limit
        or time.monotonic() >= deadline
        or sum(map(len, captures.values())) > 512
    ):
        return {}, "parse_limit"
    nodes = sorted((n.start_byte, kind, n) for kind, group in captures.items() for n in group)
    symbols: _Symbols = {}
    parents: list[tuple[int, str, str]] = []
    namespace = None
    for start, kind, node in nodes:
        if time.monotonic() >= deadline:
            return {}, "parse_limit"
        while parents and start >= parents[-1][0]:
            parents.pop()
        type_name = kind == "impl" or (language == "kotlin" and kind == "type")
        name = node.child_by_field_name("type" if type_name else "name")
        if language in {"c", "cpp"} and kind == "function":
            name = _c_function_name(node)
        elif language == "yaml":
            name = _yaml_scalar(node.child_by_field_name("value" if kind == "resource" else "key"))
        elif language == "markdown":
            name = node.child_by_field_name("heading_content")
            if name and name.type == "paragraph":
                name = name.named_child(0)
        elif language == "sql":
            name = (
                node
                if kind == "table_reference"
                else next(c for c in node.named_children if c.type == "object_reference")
            )
        elif language == "hcl":
            name = (
                node.named_child(0)
                if kind == "attribute"
                else next(c for c in node.named_children if c.type == "string_lit")
            )
        elif language == "dockerfile":
            name = node.child_by_field_name("as")
        elif language == "make":
            name = node.named_child(0).named_child(0)
        if language in {"yaml", "markdown"} and (not name or name.end_byte - start > 256):
            continue
        if not name or name.end_byte - name.start_byte > 256 or len(parents) >= 16:
            return {}, "symbol_limit"
        parent = parents[-1][1] if parents else namespace
        if language in {"cpp", "lua", "ruby", "sql"}:
            # A local name can contain dots, as in f<1.5> or S<Ts...>.
            parts = _scoped_name(data, name)
            if not parts:
                return {}, "symbol_limit"
            *scopes, local = parts
            if scopes:
                scope = ".".join(scopes)
                parent = f"{parent}.{scope}" if parent else scope
        else:
            local = data[name.start_byte : name.end_byte].decode()
        body = node.child_by_field_name("body")
        if language == "yaml":
            if name.type != "plain_scalar":
                local = local[1:-1]
            if not local or "\n" in local or "\\" in local or "''" in local:
                continue
        elif language == "markdown":
            if node.type == "atx_heading":
                local = re.sub(r"(?:^|[ \t]+)#+$", "", local)
            local = local.strip()
            if not local:
                continue
        elif language == "hcl":
            local = local.removeprefix('"').removesuffix('"')
            if not local:
                continue
            body = name.next_sibling
        elif language == "swift" and kind == "class":
            declaration = node.child_by_field_name("declaration_kind")
            if declaration:
                kind = declaration.type
        elif language == "scala" and kind == "function":
            body = next((c for c in node.children if c.type == "="), body)
        elif language == "ruby":
            # Even an empty method ends in 'end', sometimes preceded by ';'.
            header = node.child_by_field_name("parameters") or node.child_by_field_name(
                "superclass"
            )
            body = (header or name).next_sibling
        elif language == "lua":
            parameters = node.child_by_field_name("parameters")
            if parameters:
                body = parameters.next_sibling
            if name.type == "method_index_expression":
                kind = "method"
        elif node.type == "variable_declarator":
            value = node.child_by_field_name("value")
            if value:
                body = value.child_by_field_name("body")
        elif language == "go" and kind == "type":
            target = node.child_by_field_name("type")
            if target and target.type in {"struct_type", "interface_type"}:
                kind = target.type.removesuffix("_type")
                body = target.child(1)
            # Include 'type' on standalone declarations, but not a group of specs.
            if node.prev_sibling and node.prev_sibling.type == "type" and node.parent:
                node = node.parent
                start = node.start_byte
        elif language == "go" and node.type == "method_declaration":
            receiver = _go_receiver(node)
            if not receiver or receiver.end_byte - receiver.start_byte > 256:
                return {}, "symbol_limit"
            parent = data[receiver.start_byte : receiver.end_byte].decode()
        elif language == "kotlin":
            # Kotlin bodies are unnamed fields, including expression bodies.
            last = node.named_child(node.named_child_count - 1)
            if last.type in {"class_body", "enum_class_body", "function_body"}:
                body = last
            first = node.named_child(0)
            if first.type == "modifiers" and any(
                c.type == "class_modifier" and c.child(0).type == "enum"
                for c in first.named_children
            ):
                kind = "enum"
        elif language == "php" and node.type == "namespace_definition":
            # PHP's semicolon form scopes subsequent siblings until the next namespace.
            parent = None
            namespace = None if body else local
        elif node.type == "file_scoped_namespace_declaration":
            body = name.next_sibling
        if (
            kind == "function"
            and parents
            and (
                parents[-1][2] in {"impl", "trait", "class", "interface", "object", "enum"}
                or (language == "cpp" and parents[-1][2] in {"struct", "union"})
                or (language == "swift" and parents[-1][2] in {"struct", "actor", "extension"})
            )
        ):
            kind = "method"
        qualified = f"{parent}.{local}" if parent else local
        stop = body.start_byte if body else node.end_byte
        if language in {"yaml", "markdown", "sql"}:
            stop = name.end_byte
        if language == "make":
            # Make targets never introduce a lexical scope.
            stop = node.child(1).end_byte
            end = _make_end(data, node)
            end_line = node.start_point.row + 1 + data.count(b"\n", start, end - 1)
        else:
            # CREATE TABLE AS SELECT does not scope the tables it reads.
            if language != "sql":
                parents.append((node.end_byte, qualified, kind))
            end = min(node.end_byte, len(data))
            end_line = node.end_point.row + int(node.end_point.column > 0)
        signature = data[start:stop]
        if len(signature) > 768:
            if language != "sql":
                return {}, "symbol_limit"
            signature = data[name.start_byte : name.end_byte]
        symbols[start] = dict(
            qualified_name=qualified,
            kind=kind,
            signature=signature.decode().rstrip(),
            enclosing_symbol=parent,
            source_span=dict(
                start_byte=start,
                end_byte=end,
                start_line=node.start_point.row + 1,
                end_line=end_line,
            ),
        )
    if time.monotonic() >= deadline:
        return {}, "parse_limit"
    if blocks and any(block.start_byte == block.end_byte for block in blocks):
        # The notebook counts these captures against its limit, then skips the cell.
        return symbols, "incomplete_parse"
    if embedded is not None and language in _SQL_LITERALS and _grammars().get("sql"):
        _embedded_sql(data, language, grammar, root, deadline, embedded)
    return symbols, None


def _embedded_sql(
    data: bytes, language: str, grammar: Language, root: Node, deadline: float, embedded: _Symbols
) -> None:
    from tree_sitter import QueryCursor

    # Spend only the time left after all host definitions are known.
    cursor = QueryCursor(_literal_query(grammar, language), match_limit=1024)
    literals = cursor.captures(root, progress_callback=lambda _: time.monotonic() >= deadline)
    candidates = literals.get("_sql", [])
    if cursor.did_exceed_match_limit or len(candidates) > 512:
        return
    for literal in sorted(candidates, key=lambda n: n.start_byte):
        if time.monotonic() >= deadline:
            return
        if sql := _sql_range(data, language, literal):
            found, reason = _parse(data, "sql", deadline, sql)
            if reason == "parse_limit" or len(embedded) + len(found) > 512:
                return
            embedded.update(found)


def _section(data: bytes, start: int, end: int, line: int) -> Section:
    return Section(
        text=data[start:end].decode(),
        location=Location(kind="code", index=line, label=f"bytes {start}-{end}"),
    )


def _record_size(record: dict[str, Any]) -> int:
    return len(json.dumps(record, ensure_ascii=False, separators=(",", ":")).encode()) + 1


def _add_sql(
    data: bytes, host: list[dict[str, Any]], sections: list[Section], embedded: _Symbols, spare: int
) -> None:
    # Split existing sections only. Shortening a prefix cannot increase its JSON size.
    index = 0
    for start, symbol in sorted(embedded.items()):
        while host[index]["source_span"]["end_byte"] <= start:
            index += 1
        span = host[index]["source_span"]
        line = symbol["source_span"]["start_line"]
        suffix = dict(source_span=dict(span, start_byte=start, start_line=line), code_symbol=symbol)
        spare -= _record_size(suffix)
        if spare < 0:
            break
        if start == span["start_byte"]:
            host[index].setdefault("code_symbol", symbol)
        else:
            span.update(end_byte=start, end_line=line - int(data[start - 1] == 10))
            sections[index] = _section(data, span["start_byte"], start, span["start_line"])
            index += 1
            host.insert(index, suffix)
            sections.insert(index, _section(data, start, suffix["source_span"]["end_byte"], line))


def extract(
    path: str,
    data: bytes | None,
    override: str,
    metadata: dict[str, Any],
    *,
    oversized: bool = False,
) -> list[Section]:
    language = override or identify(path, (data or b"")[:1024])
    metadata.update(language=language, extractor_version=version(language, oversized=oversized))
    reason = None
    if data is None:
        reason = "size_limit"
    elif b"\0" in data:
        reason = "binary"
    else:
        try:
            data.decode()
        except UnicodeDecodeError:
            reason = "invalid_utf8"
    if reason:
        metadata.update(extraction_status="text_fallback", reason=reason)
        return [Section(text=reason, location=Location(kind="code_status"))]
    assert data is not None
    embedded: _Symbols = {}
    symbols, reason = _definitions(data, language, embedded)
    # Leave space for status and the writer's author account. Expose a
    # contiguous prefix if the map fills up, never truncate the source.
    budget = MAX_CONNECTOR_MAP_BYTES - len(json.dumps(metadata, ensure_ascii=False).encode()) - 256
    records: list[dict[str, Any]] = []
    metadata["sections"] = records
    sections = []
    line = 1
    start = 0
    for boundary in [*symbols, len(data)]:
        while start < boundary:
            end = min(start + SECTION_BYTES, boundary)
            if end < boundary:
                while data[end] & 0xC0 == 0x80:
                    end -= 1
                end = data.rfind(b"\n", start + SECTION_BYTES // 2, end) + 1 or end
            next_line = line + data.count(b"\n", start, end)
            coords = dict(
                start_byte=start,
                end_byte=end,
                start_line=line,
                end_line=next_line - int(data[end - 1] == 10),
            )
            record: dict[str, Any] = {"source_span": coords}
            if symbol := symbols.get(start):
                record["code_symbol"] = symbol
            budget -= _record_size(record)
            if budget >= 0:
                records.append(record)
            else:
                reason = reason or "metadata_limit"
            sections.append(_section(data, start, end, line))
            line = next_line
            start = end
    if embedded and not reason:
        _add_sql(data, records, sections, embedded, budget)
    if language == "shell":
        # The Bash grammar can misread a file without an error. Use its functions
        # only to cut sections, and count their names so that the cuts stay the same.
        for record in records:
            if record.get("code_symbol", {}).get("kind") == "function":
                del record["code_symbol"]
        reason = reason or "unsupported_grammar"
    status = "parsed"
    if reason:
        status = (
            "partial"
            if reason in {"incomplete_parse", "symbol_limit", "metadata_limit"}
            else "text_fallback"
        )
        metadata["reason"] = reason
    metadata["extraction_status"] = status
    return sections
